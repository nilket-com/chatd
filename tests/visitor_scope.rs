//! ADR 0018 integration tests: visitor conversation scope, restart scoping on pre-existing data,
//! status/peers redaction (JSON and text), multi-scope overlap, single-ID retirement, and ssh-gate.

use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixDatagram;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use chatd::client::Client;
use chatd::proto::{BindMode, DeliveryPolicy, ErrorCode, HealthState, Kind, Request, Response, SendReq};

const DAEMON: &str = env!("CARGO_BIN_EXE_chatd");
const CLI: &str = env!("CARGO_BIN_EXE_chatctl");
static NEXT: AtomicU64 = AtomicU64::new(0);

const OK_TURN: &str = r#"{"timestamp":"2026-10-19T14:02:10.500Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t3","last_agent_message":"done","error":null}}"#;

struct Env {
	dir: PathBuf,
	daemon: Option<Child>,
}

impl Env {
	fn new(config_body: &str) -> Env {
		let dir = std::env::temp_dir().join(format!("chatd-scope-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::SeqCst)));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(dir.join("run")).unwrap();
		std::fs::create_dir_all(dir.join("sessions/2026/10/19")).unwrap();
		let e = Env { dir, daemon: None };
		e.write_config(config_body);
		e
	}

	fn write_config(&self, extra: &str) {
		std::fs::write(
			self.dir.join("config.toml"),
			format!(
				"heartbeat_ms = 300\nadapter_timeout_ms = 1500\npush_min_interval_ms = 0\npush_inflight_ms = 0\nsend_rate_per_min = 0\nsend_rate_per_hour = 0\ncodex_sessions_dir = \"{}\"\n{extra}",
				self.dir.join("sessions").display()
			),
		)
		.unwrap();
	}

	fn envs(&self, cmd: &mut Command) {
		cmd.env("CHATD_STATE_DIR", self.dir.join("state"))
			.env("CHATD_SOCKET", self.dir.join("run").join("chatd.sock"))
			.env("CHATD_CONFIG", self.dir.join("config.toml"))
			.env("CHATD_NO_JOURNAL", "1")
			.env("CHATCTL_STATE_DIR", self.dir.join("ctl"))
			.env_remove("CHATD_AS")
			.env_remove("SSH_ORIGINAL_COMMAND")
			.env_remove("NOTIFY_SOCKET");
	}

	fn start(&mut self) {
		let path = self.dir.join(format!("notify-{}.sock", NEXT.fetch_add(1, Ordering::SeqCst)));
		let sock = UnixDatagram::bind(&path).unwrap();
		sock.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
		let mut cmd = Command::new(DAEMON);
		self.envs(&mut cmd);
		cmd.env("NOTIFY_SOCKET", &path).stdout(Stdio::null()).stderr(Stdio::null());
		self.daemon = Some(cmd.spawn().unwrap());
		let t0 = Instant::now();
		let mut buf = [0u8; 256];
		loop {
			assert!(t0.elapsed() < Duration::from_secs(15), "chatd never became ready");
			if let Ok(n) = sock.recv(&mut buf)
				&& String::from_utf8_lossy(&buf[..n]).contains("READY=1")
			{
				return;
			}
			assert!(self.daemon.as_mut().unwrap().try_wait().unwrap().is_none(), "chatd exited during startup");
		}
	}

	fn term(&mut self) {
		if let Some(mut d) = self.daemon.take() {
			unsafe { libc::kill(d.id() as i32, libc::SIGTERM) };
			d.wait().unwrap();
		}
	}

	fn socket(&self) -> PathBuf {
		self.dir.join("run").join("chatd.sock")
	}

	fn call(&self, req: Request) -> Response {
		Client::connect(&self.socket(), Some(Duration::from_secs(10))).unwrap().call(req).unwrap()
	}

	fn cli_with(&self, extra_env: &[(&str, &str)], args: &[&str], stdin: &str) -> Output {
		let mut cmd = Command::new(CLI);
		self.envs(&mut cmd);
		for (k, v) in extra_env {
			cmd.env(k, v);
		}
		cmd.args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
		let mut child = cmd.spawn().unwrap();
		child.stdin.take().unwrap().write_all(stdin.as_bytes()).unwrap();
		child.wait_with_output().unwrap()
	}

	fn cli(&self, args: &[&str], stdin: &str) -> Output {
		self.cli_with(&[], args, stdin)
	}

	fn send_req(&self, from: &str, to: &str, conv: &str, kind: Kind, key: &str, body: &str) -> Response {
		self.call(Request::Send(SendReq {
			from: from.into(),
			to: Some(to.into()),
			conversation: Some(conv.into()),
			kind,
			reply_to: None,
			idempotency_key: key.into(),
			summary: None,
			body: body.into(),
		}))
	}
}

impl Drop for Env {
	fn drop(&mut self) {
		if let Some(mut d) = self.daemon.take() {
			let _ = d.kill();
			let _ = d.wait();
		}
		let _ = std::fs::remove_dir_all(&self.dir);
	}
}

fn wait_for(what: &str, mut f: impl FnMut() -> bool) {
	let t0 = Instant::now();
	while !f() {
		assert!(t0.elapsed() < Duration::from_secs(10), "timed out waiting for {what}");
		std::thread::sleep(Duration::from_millis(50));
	}
}

#[test]
fn visitor_scope_enforced_across_all_operations_redaction_and_multi_scope_overlap() {
	let cfg = r#"
health_interval_ms = 0
participants = ["claude", "codex", "visitor", "dual"]
[participant.claude]
product = "claude"
[participant.codex]
product = "codex"
[participant.visitor]
product = "claude"
allowed_conversations = ["strix"]
[participant.dual]
product = "claude"
allowed_conversations = ["alpha", "strix"]
"#;
	let mut e = Env::new(cfg);
	e.start();

	// Bind codex as push so we can verify status/peers preserves push transport & path_ready while redacting details.
	let fake_exe = e.dir.join("fake-codex");
	std::fs::write(&fake_exe, "#!/bin/sh\nexit 0\n").unwrap();
	std::fs::set_permissions(&fake_exe, std::fs::Permissions::from_mode(0o755)).unwrap();
	assert!(matches!(
		e.call(Request::EndpointBind {
			name: "codex".into(),
			session: "secret-codex-session".into(),
			exe: fake_exe.to_string_lossy().into(),
			mode: BindMode::Plain,
		}),
		Response::Bound(_)
	));

	// Home traffic in nilket (outside visitor's scope) and strix (inside).
	let Response::Stored(nilket_msg) = e.send_req("claude", "codex", "nilket", Kind::Info, "home-nilket", "secret nilket body") else {
		panic!()
	};
	let Response::Stored(strix_to_vis) = e.send_req("claude", "visitor", "strix", Kind::Request, "home-strix", "slot request") else {
		panic!()
	};

	// Send scope enforcement: both directions refused outside allowed_conversations.
	assert!(matches!(
		e.send_req("visitor", "claude", "nilket", Kind::Info, "bad-vis-send", "nope"),
		Response::Error { code: ErrorCode::BadRequest, .. }
	));
	assert!(matches!(
		e.send_req("claude", "visitor", "nilket", Kind::Info, "bad-home-to-vis", "nope"),
		Response::Error { code: ErrorCode::BadRequest, .. }
	));
	// Visitor can send and reply inside strix.
	let Response::Stored(vis_reply) = e.call(Request::Send(SendReq {
		from: "visitor".into(),
		to: None,
		conversation: None,
		kind: Kind::Final,
		reply_to: Some(strix_to_vis.id.clone()),
		idempotency_key: "vis-reply".into(),
		summary: None,
		body: "slot granted".into(),
	})) else {
		panic!()
	};
	assert!(vis_reply.seq > strix_to_vis.seq);

	// Receive: foreign UUID still returns NotFound (no probing leak).
	assert!(matches!(
		e.call(Request::Receive { as_: "visitor".into(), id: nilket_msg.id.clone() }),
		Response::Error { code: ErrorCode::NotFound, .. }
	));

	// LogScoped: disallowed conversation refused; unfiltered clamped strictly to strix (no nilket or NULL conv).
	assert!(matches!(
		e.call(Request::LogScoped { as_: "visitor".into(), conversation: Some("nilket".into()), since_seq: None, limit: 100 }),
		Response::Error { code: ErrorCode::BadRequest, .. }
	));
	let Response::Log { events } = e.call(Request::LogScoped { as_: "visitor".into(), conversation: None, since_seq: None, limit: 100 })
	else {
		panic!()
	};
	assert!(!events.is_empty());
	assert!(events.iter().all(|ev| ev.conversation.as_deref() == Some("strix")), "scoped log must only contain strix events: {events:?}");

	// Open two home watchers for claude: one on nilket (must be hidden from visitor) and one on strix (visible).
	let mut w_nilket = Client::connect(&e.socket(), Some(Duration::from_secs(5))).unwrap();
	w_nilket
		.send(Request::Watch { as_: "claude".into(), conversation: Some("nilket".into()), resume_token: None, exclusive: false })
		.unwrap();
	assert!(matches!(w_nilket.recv().unwrap(), Response::SnapshotBegin { .. }));
	let mut w_strix = Client::connect(&e.socket(), Some(Duration::from_secs(5))).unwrap();
	w_strix
		.send(Request::Watch { as_: "claude".into(), conversation: Some("strix".into()), resume_token: None, exclusive: false })
		.unwrap();
	assert!(matches!(w_strix.recv().unwrap(), Response::SnapshotBegin { .. }));

	// Watch: explicit disallowed conversation refused (exit 5 via CLI too).
	let bad_wait = e.cli(&["wait", "--as", "visitor", "--conversation", "nilket", "--timeout", "2"], "");
	assert_eq!(bad_wait.status.code(), Some(5), "stderr: {}", String::from_utf8_lossy(&bad_wait.stderr));

	// Multi-scope overlap for `dual` (["alpha", "strix"]):
	// 1) dual watching alpha does NOT overlap dual watching strix.
	let mut w_dual_alpha = Client::connect(&e.socket(), Some(Duration::from_secs(5))).unwrap();
	w_dual_alpha
		.send(Request::Watch { as_: "dual".into(), conversation: Some("alpha".into()), resume_token: None, exclusive: true })
		.unwrap();
	assert!(matches!(w_dual_alpha.recv().unwrap(), Response::SnapshotBegin { other_watchers: Some(0), .. }));

	let mut w_dual_strix = Client::connect(&e.socket(), Some(Duration::from_secs(5))).unwrap();
	w_dual_strix
		.send(Request::Watch { as_: "dual".into(), conversation: Some("strix".into()), resume_token: None, exclusive: true })
		.unwrap();
	assert!(matches!(w_dual_strix.recv().unwrap(), Response::SnapshotBegin { other_watchers: Some(0), .. }));

	// 2) dual watching unfiltered (effective set {"alpha","strix"}) DOES overlap both -> refused with Conflict!
	let mut w_dual_all = Client::connect(&e.socket(), Some(Duration::from_secs(5))).unwrap();
	w_dual_all.send(Request::Watch { as_: "dual".into(), conversation: None, resume_token: None, exclusive: true }).unwrap();
	assert!(matches!(w_dual_all.recv().unwrap(), Response::Error { code: ErrorCode::Conflict, .. }));

	// Drop strix watcher; send to dual in alpha vs strix checks exact DeliveryPolicy::Pull matching_watcher.
	drop(w_dual_strix);
	wait_for("dual strix watcher removed", || {
		let Response::Status(s) =
			e.call(Request::Status { as_: None, conversation: None, limit: 10, unacknowledged_after: None, unanswered_after: None })
		else {
			panic!()
		};
		s.watchers.iter().filter(|w| w.participant == "dual").count() == 1
	});
	let Response::Stored(r_alpha) = e.send_req("claude", "dual", "alpha", Kind::Info, "dual-a", "hi alpha") else { panic!() };
	assert!(matches!(r_alpha.delivery.unwrap().policy, DeliveryPolicy::Pull { matching_watcher: true, .. }));
	let Response::Stored(r_strix) = e.send_req("claude", "dual", "strix", Kind::Info, "dual-s", "hi strix") else { panic!() };
	assert!(matches!(r_strix.delivery.unwrap().policy, DeliveryPolicy::Pull { matching_watcher: false, .. }));

	// Status & Peers redaction for `visitor` (both JSON and text!).
	let status_json_out = e.cli(&["--json", "status", "--as", "visitor"], "");
	assert_eq!(status_json_out.status.code(), Some(0));
	let sv: serde_json::Value = serde_json::from_slice(&status_json_out.stdout).unwrap();
	assert_eq!(sv["endpoints"].as_array().unwrap().len(), 0, "endpoints omitted for scoped caller");
	assert!(
		!sv["watchers"].as_array().unwrap().iter().any(|w| w["conversation"] == "nilket"),
		"nilket watcher hidden from visitor: {}",
		sv["watchers"]
	);
	let parts = sv["participants"].as_array().unwrap();
	let codex_row = parts.iter().find(|p| p["name"] == "codex").unwrap();
	assert_eq!(codex_row["transport"], "push", "actual push transport preserved");
	assert_eq!(codex_row["path_ready"], true, "actual path_ready preserved");
	assert!(codex_row["session"].is_null(), "session redacted");
	assert!(codex_row["health"].is_null(), "health redacted");
	assert!(codex_row["queued_for_wake"].is_null(), "queued_for_wake redacted");
	let claude_row = parts.iter().find(|p| p["name"] == "claude").unwrap();
	assert_eq!(claude_row["watchers"], 1, "only visible strix watcher counted, not hidden nilket watcher");
	let vis_row = parts.iter().find(|p| p["name"] == "visitor").unwrap();
	assert_eq!(vis_row["allowed_conversations"], serde_json::json!(["strix"]));

	let status_txt = String::from_utf8_lossy(&e.cli(&["status", "--as", "visitor"], "").stdout).into_owned();
	assert!(!status_txt.contains("nilket") && !status_txt.contains("secret-codex-session"), "{status_txt}");
	assert!(!status_txt.contains("queued for next wake:"), "unavailable metric omitted in text: {status_txt}");

	let peers_txt = String::from_utf8_lossy(&e.cli(&["peers", "--as", "visitor"], "").stdout).into_owned();
	assert!(peers_txt.contains("scope: strix"), "{peers_txt}");
	assert!(peers_txt.lines().any(|l| l.starts_with("codex") && l.contains("push") && l.contains("yes")), "{peers_txt}");

	let peers_json: serde_json::Value = serde_json::from_slice(&e.cli(&["--json", "peers", "--as", "visitor"], "").stdout).unwrap();
	let pj_codex = peers_json.as_array().unwrap().iter().find(|p| p["name"] == "codex").unwrap();
	assert_eq!((pj_codex["transport"].as_str(), pj_codex["path_ready"].as_bool()), (Some("push"), Some(true)));
	assert!(pj_codex["session"].is_null() && pj_codex["health"].is_null() && pj_codex["queued_for_wake"].is_null());

	drop(w_nilket);
	drop(w_strix);
	drop(w_dual_alpha);
}

#[test]
fn restart_with_new_scope_filters_preexisting_pull_push_digest_and_stall_work() {
	let session = "00000000-0000-4000-8000-000000005c0p";
	let initial_cfg = r#"
health_interval_ms = 150
health_stall_ms = 500
health_stall_window_ms = 120000
participants = ["claude", "visitor", "scoped-push"]
[participant.claude]
product = "claude"
[participant.visitor]
product = "claude"
[participant.scoped-push]
product = "codex"
"#;
	let mut e = Env::new(initial_cfg);
	let rollout = e.dir.join(format!("sessions/2026/10/19/rollout-2026-10-19T07-57-27-{session}.jsonl"));
	std::fs::write(&rollout, format!("{OK_TURN}\n")).unwrap();
	std::fs::OpenOptions::new().append(true).open(&rollout).unwrap().set_modified(SystemTime::now() - Duration::from_secs(3600)).unwrap();
	e.start();

	// While unrestricted, create pending messages both inside "strix" and outside "nilket".
	let Response::Stored(vis_nilket) = e.send_req("claude", "visitor", "nilket", Kind::Request, "v-nil", "old nilket") else { panic!() };
	let Response::Stored(vis_strix) = e.send_req("claude", "visitor", "strix", Kind::Request, "v-str", "old strix") else { panic!() };
	let Response::Stored(push_nilket_req) = e.send_req("claude", "scoped-push", "nilket", Kind::Request, "p-nil-req", "old nilket req")
	else {
		panic!()
	};
	let Response::Stored(push_nilket_info) = e.send_req("claude", "scoped-push", "nilket", Kind::Info, "p-nil-info", "old nilket info")
	else {
		panic!()
	};
	let Response::Stored(push_strix_info) = e.send_req("claude", "scoped-push", "strix", Kind::Info, "p-str-info", "old strix info") else {
		panic!()
	};
	let Response::Stored(push_strix_req) = e.send_req("claude", "scoped-push", "strix", Kind::Request, "p-str-req", "old strix req") else {
		panic!()
	};

	// Stop daemon, apply allowed_conversations = ["strix"] to both visitor and scoped-push, and restart.
	e.term();
	let scoped_cfg = r#"
health_interval_ms = 150
health_stall_ms = 500
health_stall_window_ms = 120000
participants = ["claude", "visitor", "scoped-push"]
[participant.claude]
product = "claude"
[participant.visitor]
product = "claude"
allowed_conversations = ["strix"]
[participant.scoped-push]
product = "codex"
allowed_conversations = ["strix"]
"#;
	e.write_config(scoped_cfg);
	e.start();

	// 1. Pull participant (`visitor`): pre-existing nilket message is refused on receive/ack and omitted from watch/status/log.
	assert!(matches!(
		e.call(Request::Receive { as_: "visitor".into(), id: vis_nilket.id.clone() }),
		Response::Error { code: ErrorCode::BadRequest, .. }
	));
	assert!(matches!(
		e.call(Request::Ack { as_: "visitor".into(), ids: vec![vis_strix.id.clone(), vis_nilket.id.clone()] }),
		Response::Error { code: ErrorCode::BadRequest, .. }
	));
	// Atomic rollback: vis_strix was NOT acked when the batch included disallowed vis_nilket.
	let Response::Message(still_unacked) = e.call(Request::Receive { as_: "visitor".into(), id: vis_strix.id.clone() }) else { panic!() };
	assert!(still_unacked.received_at_ms.is_none());

	let mut wc = Client::connect(&e.socket(), Some(Duration::from_secs(5))).unwrap();
	wc.send(Request::Watch { as_: "visitor".into(), conversation: None, resume_token: None, exclusive: false }).unwrap();
	let Response::SnapshotBegin { unacknowledged_total, .. } = wc.recv().unwrap() else { panic!() };
	assert_eq!(unacknowledged_total, 1, "unfiltered watch counts only in-scope strix message");
	let Response::SnapshotPage { unacknowledged } = wc.recv().unwrap() else { panic!() };
	assert_eq!(unacknowledged.len(), 1);
	assert_eq!(unacknowledged[0].id, vis_strix.id);
	drop(wc);

	// 2. Push participant (`scoped-push`): bind endpoint now and verify adapter pushes ONLY strix req + digests ONLY strix info.
	let argv_log = e.dir.join("scoped-push-argv.log");
	let exe = e.dir.join("fake-scoped-push");
	std::fs::write(&exe, format!("#!/bin/sh\nprintf '%s\\n' \"$@\" >> {}\n", argv_log.display())).unwrap();
	std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
	assert!(matches!(
		e.call(Request::EndpointBind {
			name: "scoped-push".into(),
			session: session.into(),
			exe: exe.to_string_lossy().into(),
			mode: BindMode::Plain,
		}),
		Response::Bound(_)
	));
	wait_for("strix push submitted", || std::fs::read_to_string(&argv_log).is_ok_and(|t| t.contains(&push_strix_req.id)));
	std::thread::sleep(Duration::from_millis(400));
	let argv = std::fs::read_to_string(&argv_log).unwrap();
	assert!(argv.contains(&push_strix_req.id), "in-scope strix request pushed: {argv}");
	assert!(argv.contains(&push_strix_info.id), "in-scope strix info digested: {argv}");
	assert!(!argv.contains(&push_nilket_req.id), "out-of-scope nilket request must NOT be pushed: {argv}");
	assert!(!argv.contains(&push_nilket_info.id), "out-of-scope nilket info must NOT be digested: {argv}");

	// 3. Stall detection on `scoped-push`: answering strix request clears STALLED even though old nilket request remains unanswered!
	wait_for("scoped-push STALLED on open strix req", || {
		let Response::Status(s) =
			e.call(Request::Status { as_: None, conversation: None, limit: 10, unacknowledged_after: None, unanswered_after: None })
		else {
			panic!()
		};
		s.participants
			.unwrap()
			.into_iter()
			.find(|p| p.name == "scoped-push")
			.and_then(|p| p.health)
			.is_some_and(|h| h.state == HealthState::Stalled)
	});
	// Answer the in-scope strix request (out-of-scope nilket request stays open in DB).
	assert!(matches!(
		e.call(Request::Send(SendReq {
			from: "scoped-push".into(),
			to: None,
			conversation: None,
			kind: Kind::Final,
			reply_to: Some(push_strix_req.id.clone()),
			idempotency_key: "ans-strix".into(),
			summary: None,
			body: "done".into(),
		})),
		Response::Stored(_)
	));
	wait_for("scoped-push clears to OK despite out-of-scope nilket request", || {
		let Response::Status(s) =
			e.call(Request::Status { as_: None, conversation: None, limit: 10, unacknowledged_after: None, unanswered_after: None })
		else {
			panic!()
		};
		s.participants
			.unwrap()
			.into_iter()
			.find(|p| p.name == "scoped-push")
			.and_then(|p| p.health)
			.is_some_and(|h| h.state == HealthState::Ok)
	});
}

#[test]
fn single_id_retire_matches_bulk_final_semantics_and_ownership() {
	let mut e = Env::new("health_interval_ms = 0\n");
	e.start();

	// Order A: request -> final reply -> retire --id refused with Conflict (exit 5).
	let Response::Stored(req_a) = e.send_req("claude", "codex", "c", Kind::Request, "req-a", "please do A") else { panic!() };
	assert!(matches!(
		e.call(Request::Send(SendReq {
			from: "codex".into(),
			to: None,
			conversation: None,
			kind: Kind::Final,
			reply_to: Some(req_a.id.clone()),
			idempotency_key: "fin-a".into(),
			summary: None,
			body: "done A".into(),
		})),
		Response::Stored(_)
	));
	let out_a = e.cli(&["retire", "--as", "claude", "--id", &req_a.id, "--reason", "too late"], "");
	assert_eq!(out_a.status.code(), Some(5), "retiring after final must conflict: {}", String::from_utf8_lossy(&out_a.stderr));
	assert!(String::from_utf8_lossy(&out_a.stderr).contains("Conflict"));

	// Order B: request -> retire --id succeeds -> later final reply -> exact replay succeeds idempotently, differing reason conflicts.
	let Response::Stored(req_b) = e.send_req("claude", "codex", "c", Kind::Request, "req-b", "no reply needed") else { panic!() };
	// Recipient cannot retire sender's request; non-request info cannot be retired.
	let by_recipient = e.cli(&["retire", "--as", "codex", "--id", &req_b.id, "--reason", "not sender"], "");
	assert_eq!(by_recipient.status.code(), Some(5));
	let Response::Stored(info_m) = e.send_req("claude", "codex", "c", Kind::Info, "info-m", "fyi") else { panic!() };
	let on_info = e.cli(&["retire", "--as", "claude", "--id", &info_m.id, "--reason", "not a request"], "");
	assert_eq!(on_info.status.code(), Some(5));

	let out_b1 = e.cli(&["retire", "--as", "claude", "--id", &req_b.id, "--reason", "no reply needed"], "");
	assert_eq!(out_b1.status.code(), Some(0), "{}", String::from_utf8_lossy(&out_b1.stderr));
	assert!(matches!(
		e.call(Request::Send(SendReq {
			from: "codex".into(),
			to: None,
			conversation: None,
			kind: Kind::Final,
			reply_to: Some(req_b.id.clone()),
			idempotency_key: "fin-b".into(),
			summary: None,
			body: "late reply".into(),
		})),
		Response::Stored(_)
	));
	let replay = e.cli(&["retire", "--as", "claude", "--id", &req_b.id, "--reason", "no reply needed"], "");
	assert_eq!(replay.status.code(), Some(0), "exact replay after later final stays idempotent");
	let diff_reason = e.cli(&["retire", "--as", "claude", "--id", &req_b.id, "--reason", "other reason"], "");
	assert_eq!(diff_reason.status.code(), Some(5), "differing reason must conflict");
}

#[test]
fn ssh_gate_end_to_end_cli_enforcement() {
	let cfg = r#"
health_interval_ms = 0
participants = ["claude", "codex", "rune-claude"]
[participant.rune-claude]
product = "claude"
allowed_conversations = ["strix"]
"#;
	let mut e = Env::new(cfg);
	e.start();

	let Response::Stored(_) = e.send_req("claude", "codex", "nilket", Kind::Info, "secret-nilket", "private") else { panic!() };
	let Response::Stored(to_vis) = e.send_req("claude", "rune-claude", "strix", Kind::Info, "strix-hi", "welcome") else { panic!() };

	// Poison CHATD_AS=claude in env to prove ssh-gate overrides it and pins rune-claude.
	let gate = |orig: &str, stdin: &str| {
		e.cli_with(&[("CHATD_AS", "claude"), ("SSH_ORIGINAL_COMMAND", orig)], &["ssh-gate", "--as", "rune-claude"], stdin)
	};

	// health & new-key succeed with no identity flag, refuse explicit --as.
	assert_eq!(gate("chatctl health", "").status.code(), Some(0));
	assert_eq!(gate("chatctl new-key", "").status.code(), Some(0));
	assert_eq!(gate("chatctl health --as rune-claude", "").status.code(), Some(5));

	// send via stdin (omitting --as and using --from alias) succeeds; impersonation & --body-file & disallowed conv refused.
	let s1 = gate("chatctl --json send --to claude --conversation strix --idempotency-key gk1", "hello from nano\n");
	assert_eq!(s1.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&s1.stderr));
	let s2 = gate("chatctl send --from rune-claude --to claude --conversation strix --idempotency-key gk2", "alias ok\n");
	assert_eq!(s2.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&s2.stderr));
	assert_eq!(gate("chatctl send --from claude --to codex --conversation strix", "spoof\n").status.code(), Some(5));
	assert_eq!(gate("chatctl send --to claude --conversation nilket", "wrong conv\n").status.code(), Some(5));
	assert_eq!(gate("chatctl send --to claude --conversation strix --body-file /etc/hostname", "").status.code(), Some(5));

	// ack preserves --from as sender filter while pinning --as rune-claude.
	let ack_prev = gate(&format!("chatctl ack --before-seq {} --from claude", to_vis.seq + 1), "");
	assert_eq!(ack_prev.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&ack_prev.stderr));
	assert!(String::from_utf8_lossy(&ack_prev.stdout).contains("preview: 1 matched"));

	// lookup pins --sender to rune-claude.
	let lk_ok = gate("chatctl lookup --idempotency-key gk1", "");
	assert_eq!(lk_ok.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&lk_ok.stderr));
	assert_eq!(gate("chatctl lookup --sender claude --idempotency-key secret-nilket", "").status.code(), Some(5));

	// log, status, peers automatically inject --as rune-claude and hide nilket.
	let log_out = gate("chatctl --json log", "");
	assert_eq!(log_out.status.code(), Some(0));
	let log_txt = String::from_utf8_lossy(&log_out.stdout);
	assert!(!log_txt.contains("nilket") && log_txt.contains("strix"), "{log_txt}");
	assert_eq!(gate("chatctl status", "").status.code(), Some(0));
	assert_eq!(gate("chatctl peers", "").status.code(), Some(0));

	// Refused subcommands, metacharacters, and empty SSH_ORIGINAL_COMMAND.
	for bad in [
		"chatctl config preview",
		"chatctl endpoint register --as rune-claude --session s --exe /bin/true",
		"chatctl backup /tmp/out.db",
		"chatctl redeliver 01a2",
		"chatctl journal -n 5",
		"chatctl ssh-gate --as claude",
		"chatctl health; id",
		"",
	] {
		assert_eq!(gate(bad, "").status.code(), Some(5), "must refuse {bad:?}");
	}
}
