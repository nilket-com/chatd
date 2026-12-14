//! ADR 0019 integration tests: multi-conversation watch/wait, resume token compatibility,
//! exact `--no-health` and health-always-wakes semantics, exclusive overlap on `health`,
//! scoped visitor WatchSet + ssh-gate, old-daemon upgrade diagnostic, and `broker_name`.

use std::io::{BufRead, BufReader, BufWriter, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixDatagram, UnixListener};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chatd::client::Client;
use chatd::proto::{
	ErrorCode, HealthState, Kind, PROTOCOL_VERSION, Request, Response, SendReq, ServerFrame, StatusLine, read_frame, write_frame,
};

const DAEMON: &str = env!("CARGO_BIN_EXE_chatd");
const CLI: &str = env!("CARGO_BIN_EXE_chatctl");
static NEXT: AtomicU64 = AtomicU64::new(0);
const SESSION: &str = "00000000-0000-4000-8000-0000000c0dex";
const INTERVAL_MS: u64 = 120;

const OK_TURN: &str = r#"{"timestamp":"2026-10-19T14:02:10.500Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t3","last_agent_message":"done","error":null}}"#;
const FILTERED_TURN: &str = r#"{"timestamp":"2026-10-19T13:16:36.687Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t2","last_agent_message":null,"error":{"message":"flagged","codex_error_info":"cyber_policy"}}}"#;

struct Env {
	dir: PathBuf,
	daemon: Option<Child>,
}

impl Env {
	fn new(extra: &str) -> Env {
		let dir = std::env::temp_dir().join(format!("chatd-watchset-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::SeqCst)));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(dir.join("run")).unwrap();
		std::fs::create_dir_all(dir.join("sessions/2026/10/19")).unwrap();
		std::fs::write(
			dir.join("config.toml"),
			format!(
				"heartbeat_ms = 300\nadapter_timeout_ms = 1500\npush_min_interval_ms = 0\npush_inflight_ms = 0\nsend_rate_per_min = 0\nsend_rate_per_hour = 0\ncodex_sessions_dir = \"{}\"\n{extra}",
				dir.join("sessions").display()
			),
		)
		.unwrap();
		Env { dir, daemon: None }
	}

	fn rollout(&self) -> PathBuf {
		self.dir.join(format!("sessions/2026/10/19/rollout-2026-10-19T07-57-27-{SESSION}.jsonl"))
	}

	fn append_rollout(&self, line: &str) {
		let mut f = std::fs::OpenOptions::new().create(true).append(true).open(self.rollout()).unwrap();
		writeln!(f, "{line}").unwrap();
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

	fn socket(&self) -> PathBuf {
		self.dir.join("run").join("chatd.sock")
	}

	fn call(&self, req: Request) -> Response {
		Client::connect(&self.socket(), Some(Duration::from_secs(10))).unwrap().call(req).unwrap()
	}

	fn spawn_cli(&self, extra_env: &[(&str, &str)], args: &[&str]) -> Child {
		let mut cmd = Command::new(CLI);
		self.envs(&mut cmd);
		for (k, v) in extra_env {
			cmd.env(k, v);
		}
		cmd.args(args).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
	}

	fn cli_with(&self, extra_env: &[(&str, &str)], args: &[&str]) -> Output {
		self.spawn_cli(extra_env, args).wait_with_output().unwrap()
	}

	fn cli(&self, args: &[&str]) -> Output {
		self.cli_with(&[], args)
	}

	fn send_msg(&self, from: &str, to: &str, conv: &str, kind: Kind, key: &str, body: &str) -> i64 {
		match self.call(Request::Send(SendReq {
			from: from.into(),
			to: Some(to.into()),
			conversation: Some(conv.into()),
			kind,
			reply_to: None,
			idempotency_key: key.into(),
			summary: None,
			body: body.into(),
		})) {
			Response::Stored(r) => r.seq,
			other => panic!("unexpected send response: {other:?}"),
		}
	}

	fn register_codex(&self) {
		let exe = self.dir.join("fake-codex");
		std::fs::write(&exe, "#!/bin/sh\nexit 0\n").unwrap();
		std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
		let r = self.call(Request::EndpointRegister { name: "codex".into(), session: SESSION.into(), exe: exe.to_string_lossy().into() });
		assert!(matches!(r, Response::Registered(_)), "{r:?}");
	}

	fn status(&self, who: Option<&str>) -> chatd::proto::StatusView {
		match self.call(Request::Status {
			as_: who.map(str::to_string),
			conversation: None,
			limit: 200,
			unacknowledged_after: None,
			unanswered_after: None,
		}) {
			Response::Status(s) => s,
			other => panic!("{other:?}"),
		}
	}

	fn codex_health(&self) -> Option<HealthState> {
		self.status(None).participants.unwrap().into_iter().find(|p| p.name == "codex").unwrap().health.map(|h| h.state)
	}

	fn notices_for(&self, who: &str) -> Vec<StatusLine> {
		self.status(Some(who)).unacknowledged.into_iter().filter(|l| l.sender == "chatd").collect()
	}

	fn head_seq(&self) -> i64 {
		match self.call(Request::Health) {
			Response::Health { head_seq, .. } => head_seq,
			other => panic!("{other:?}"),
		}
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

fn parse_json_lines(stdout: &[u8]) -> Vec<serde_json::Value> {
	String::from_utf8_lossy(stdout)
		.lines()
		.filter(|l| !l.trim().is_empty())
		.map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("bad json line ({e}): {l:?}")))
		.collect()
}

#[test]
fn multi_conversation_wait_and_watch_snapshot_and_live() {
	let mut e = Env::new("health_interval_ms = 0\n");
	e.start();

	// Protocol-level WatchSet validation errors.
	for (req, needle) in [
		(
			Request::WatchSet { as_: "claude".into(), conversations: vec![], include_health: false, resume_token: None, exclusive: false },
			"at least one conversation",
		),
		(
			Request::WatchSet {
				as_: "claude".into(),
				conversations: vec!["bad space".into()],
				include_health: false,
				resume_token: None,
				exclusive: false,
			},
			"conversation",
		),
		(
			Request::WatchSet {
				as_: "chatd".into(),
				conversations: vec!["a".into()],
				include_health: false,
				resume_token: None,
				exclusive: false,
			},
			"reserved",
		),
		(
			Request::WatchSet {
				as_: "ghost".into(),
				conversations: vec!["a".into()],
				include_health: false,
				resume_token: None,
				exclusive: false,
			},
			"unknown participant",
		),
	] {
		match e.call(req) {
			Response::Error { message, .. } => assert!(message.contains(needle), "expected {needle:?} in {message:?}"),
			other => panic!("expected error containing {needle:?}, got {other:?}"),
		}
	}

	// Snapshot delivery across comma-separated and repeated --conversation flags, excluding c.
	e.send_msg("codex", "claude", "a", Kind::Request, "k-a1", "from a");
	e.send_msg("codex", "claude", "b", Kind::Request, "k-b1", "from b");
	e.send_msg("codex", "claude", "c", Kind::Request, "k-c1", "from c");

	let out = e.cli(&["--json", "wait", "--as", "claude", "--conversation", "a,b", "--no-health", "--follow", "--timeout", "1"]);
	let msgs = parse_json_lines(&out.stdout);
	let convs: Vec<&str> = msgs.iter().map(|m| m["conversation"].as_str().unwrap()).collect();
	assert_eq!(convs, vec!["a", "b"], "must include a and b and exclude c");

	let out_rep = e.cli(&[
		"--json",
		"wait",
		"--as",
		"claude",
		"--conversation",
		"a",
		"--conversation",
		"b",
		"--no-health",
		"--follow",
		"--timeout",
		"1",
	]);
	let msgs_rep = parse_json_lines(&out_rep.stdout);
	let convs_rep: Vec<&str> = msgs_rep.iter().map(|m| m["conversation"].as_str().unwrap()).collect();
	assert_eq!(convs_rep, vec!["a", "b"]);

	// Live delivery: wait --new-only on a,b ignores live c and wakes on live b.
	let child =
		e.spawn_cli(&[], &["--json", "wait", "--as", "claude", "--conversation", "a,b", "--no-health", "--new-only", "--timeout", "5"]);
	wait_for("claude watcher attached", || e.status(None).watchers.iter().any(|w| w.participant == "claude"));
	e.send_msg("codex", "claude", "c", Kind::Request, "k-c2", "ignored c");
	std::thread::sleep(Duration::from_millis(120));
	e.send_msg("codex", "claude", "b", Kind::Request, "k-b2", "live b");
	let out_live = child.wait_with_output().unwrap();
	assert!(out_live.status.success(), "stderr={}", String::from_utf8_lossy(&out_live.stderr));
	let msgs_live = parse_json_lines(&out_live.stdout);
	assert_eq!(msgs_live.len(), 1);
	assert_eq!(msgs_live[0]["conversation"], "b");
	assert_eq!(msgs_live[0]["summary"], "live b");

	// Watch streaming also filters to a,b and excludes c.
	let mut watch = e.spawn_cli(&[], &["--json", "watch", "--as", "claude", "--conversation", "a,b"]);
	let mut reader = BufReader::new(watch.stdout.take().unwrap());
	let mut seen = Vec::new();
	for _ in 0..3 {
		let mut line = String::new();
		reader.read_line(&mut line).unwrap();
		let ev: serde_json::Value = serde_json::from_str(&line).unwrap();
		if ev["r"] == "snapshot_page" {
			for m in ev["unacknowledged"].as_array().unwrap() {
				seen.push(m["conversation"].as_str().unwrap().to_string());
			}
		} else if ev["r"] == "snapshot_end" {
			break;
		}
	}
	let _ = watch.kill();
	let _ = watch.wait();
	assert!(seen.iter().all(|c| c == "a" || c == "b"), "watch leaked non-selected conversation: {seen:?}");
	assert!(seen.contains(&"a".to_string()) && seen.contains(&"b".to_string()));
}

#[test]
fn watch_set_resume_token_compatibility_and_resync() {
	let mut e = Env::new("health_interval_ms = 0\n");
	e.start();
	e.send_msg("codex", "claude", "a", Kind::Info, "r-a1", "a1");
	e.send_msg("codex", "claude", "b", Kind::Info, "r-b1", "b1");

	// Helper: open a watch stream and return (resynchronized, resume_token).
	let open = |req: Request| -> (Option<String>, String) {
		let mut c = Client::connect(&e.socket(), Some(Duration::from_secs(5))).unwrap();
		c.send(req).unwrap();
		let (resync, token) = match c.recv().unwrap() {
			Response::SnapshotBegin { resynchronized, resume_token, .. } => (resynchronized, resume_token),
			other => panic!("expected SnapshotBegin, got {other:?}"),
		};
		loop {
			match c.recv().unwrap() {
				Response::SnapshotPage { .. } => continue,
				Response::SnapshotEnd { .. } => return (resync, token),
				other => panic!("unexpected frame: {other:?}"),
			}
		}
	};

	// 1. Same-set resume regardless of order: [a, b] -> [b, a] does NOT resync.
	let (r1, tok_ab) = open(Request::WatchSet {
		as_: "claude".into(),
		conversations: vec!["a".into(), "b".into()],
		include_health: false,
		resume_token: None,
		exclusive: false,
	});
	assert!(r1.is_none());
	let (r2, _) = open(Request::WatchSet {
		as_: "claude".into(),
		conversations: vec!["b".into(), "a".into()],
		include_health: false,
		resume_token: Some(tok_ab.clone()),
		exclusive: false,
	});
	assert!(r2.is_none(), "reordered same set must not resync: {r2:?}");

	// 2. Single-conversation compatibility: Watch("a") <-> WatchSet(["a"], include_health=false).
	let (_, tok_watch_a) =
		open(Request::Watch { as_: "claude".into(), conversation: Some("a".into()), resume_token: None, exclusive: false });
	let (r3, tok_set_a) = open(Request::WatchSet {
		as_: "claude".into(),
		conversations: vec!["a".into()],
		include_health: false,
		resume_token: Some(tok_watch_a),
		exclusive: false,
	});
	assert!(r3.is_none(), "Watch('a') -> WatchSet(['a'], false) must not resync: {r3:?}");
	let (r4, _) = open(Request::Watch {
		as_: "claude".into(),
		conversation: Some("a".into()),
		resume_token: Some(tok_set_a.clone()),
		exclusive: false,
	});
	assert!(r4.is_none(), "WatchSet(['a'], false) -> Watch('a') must not resync: {r4:?}");

	// 3. Changing effective set ([a] -> [a, b]) triggers resynchronized.
	let (r5, _) = open(Request::WatchSet {
		as_: "claude".into(),
		conversations: vec!["a".into(), "b".into()],
		include_health: false,
		resume_token: Some(tok_set_a.clone()),
		exclusive: false,
	});
	assert!(r5.is_some(), "changing set [a] -> [a, b] must resync");

	// 4. Toggling include_health (false -> true on home participant) changes effective set and triggers resync.
	let (r6, _) = open(Request::WatchSet {
		as_: "claude".into(),
		conversations: vec!["a".into()],
		include_health: true,
		resume_token: Some(tok_set_a),
		exclusive: false,
	});
	assert!(r6.is_some(), "toggling include_health on home participant must resync");
}

#[test]
fn health_always_wakes_and_no_health_exact_semantics() {
	let mut e = Env::new(&format!("health_interval_ms = {INTERVAL_MS}\nhealth_stall_ms = 1800000\n"));
	e.append_rollout(OK_TURN);
	e.start();
	e.register_codex();
	wait_for("initial codex ok", || e.codex_health() == Some(HealthState::Ok));

	// Trigger a real chatd/health Kind::Info notice.
	e.append_rollout(FILTERED_TURN);
	wait_for("filtered health notice for claude", || !e.notices_for("claude").is_empty());

	// (a) Home wait --conversation a --wake-on request,final wakes immediately on snapshot chatd/health!
	let out_snap = e.cli(&["--json", "wait", "--as", "claude", "--conversation", "a", "--wake-on", "request,final", "--timeout", "2"]);
	assert!(out_snap.status.success(), "stderr={}", String::from_utf8_lossy(&out_snap.stderr));
	let msgs = parse_json_lines(&out_snap.stdout);
	assert!(msgs.iter().any(|m| m["sender"] == "chatd" && m["conversation"] == "health" && m["kind"] == "info"), "got {msgs:?}");

	// (b) Filtered --no-health does not subscribe to "health" at all (even under --wake-on all).
	let out_no_h = e.cli(&["--json", "wait", "--as", "claude", "--conversation", "a", "--no-health", "--wake-on", "all", "--timeout", "1"]);
	assert_eq!(
		out_no_h.status.code(),
		Some(6),
		"expected timeout when health excluded: stdout={}",
		String::from_utf8_lossy(&out_no_h.stdout)
	);

	// (c) Wildcard --no-health: --wake-on request holds chatd/health as context; --wake-on all delivers it.
	let out_wc_req = e.cli(&["--json", "wait", "--as", "claude", "--no-health", "--wake-on", "request", "--timeout", "1"]);
	assert_eq!(out_wc_req.status.code(), Some(6), "wildcard --no-health --wake-on request must hold info health notice");
	let out_wc_all = e.cli(&["--json", "wait", "--as", "claude", "--no-health", "--wake-on", "all", "--timeout", "2"]);
	assert!(out_wc_all.status.success());
	let msgs_wc = parse_json_lines(&out_wc_all.stdout);
	assert!(msgs_wc.iter().any(|m| m["sender"] == "chatd" && m["conversation"] == "health"), "got {msgs_wc:?}");

	// (d) Explicit --conversation health --no-health: --wake-on request holds chatd/health; --wake-on all delivers it.
	let out_eh_req =
		e.cli(&["--json", "wait", "--as", "claude", "--conversation", "health", "--no-health", "--wake-on", "request", "--timeout", "1"]);
	assert_eq!(
		out_eh_req.status.code(),
		Some(6),
		"explicit --conversation health --no-health --wake-on request must hold info health notice"
	);
	let out_eh_all =
		e.cli(&["--json", "wait", "--as", "claude", "--conversation", "health", "--no-health", "--wake-on", "all", "--timeout", "2"]);
	assert!(out_eh_all.status.success());
	let msgs_eh = parse_json_lines(&out_eh_all.stdout);
	assert!(msgs_eh.iter().any(|m| m["sender"] == "chatd" && m["conversation"] == "health"), "got {msgs_eh:?}");

	// (e) Floor (--since HEAD) skips earlier chatd/health notices.
	let head = e.head_seq().to_string();
	let out_floor = e.cli(&[
		"--json",
		"wait",
		"--as",
		"claude",
		"--conversation",
		"a",
		"--wake-on",
		"request,final",
		"--since",
		&head,
		"--timeout",
		"1",
	]);
	assert_eq!(out_floor.status.code(), Some(6), "--since floor must still skip older chatd/health notices");

	// (e2) `watch --conversation a --include-health` streams the health notice, while `watch --conversation a` omits it.
	let mut w_inc = e.spawn_cli(&[], &["--json", "watch", "--as", "claude", "--conversation", "a", "--include-health"]);
	let mut r_inc = BufReader::new(w_inc.stdout.take().unwrap());
	let mut saw_health = false;
	for _ in 0..4 {
		let mut line = String::new();
		r_inc.read_line(&mut line).unwrap();
		let ev: serde_json::Value = serde_json::from_str(&line).unwrap();
		if ev["r"] == "snapshot_page" {
			saw_health |= ev["unacknowledged"].as_array().unwrap().iter().any(|m| m["sender"] == "chatd" && m["conversation"] == "health");
		} else if ev["r"] == "snapshot_end" {
			break;
		}
	}
	let _ = w_inc.kill();
	let _ = w_inc.wait();
	assert!(saw_health, "watch --conversation a --include-health must include chatd/health");

	// (f) Live wake: recovery health notice wakes a live --new-only --wake-on request,final waiter.
	let live_wait = e.spawn_cli(
		&[],
		&["--json", "wait", "--as", "claude", "--conversation", "a", "--wake-on", "request,final", "--new-only", "--timeout", "5"],
	);
	wait_for("live health waiter attached", || e.status(None).watchers.iter().any(|w| w.participant == "claude"));
	e.append_rollout(OK_TURN);
	let out_live = live_wait.wait_with_output().unwrap();
	assert!(out_live.status.success(), "stderr={}", String::from_utf8_lossy(&out_live.stderr));
	let msgs_live = parse_json_lines(&out_live.stdout);
	assert!(msgs_live.iter().any(|m| m["sender"] == "chatd" && m["conversation"] == "health"), "got {msgs_live:?}");

	// (g) Exclusive overlap on "health": two exclusive waiters on a and b conflict (exit 7);
	// with --no-health they are disjoint and both stay attached.
	let mut w1 = e.spawn_cli(&[], &["wait", "--as", "claude", "--conversation", "a", "--new-only", "--exclusive", "--timeout", "10"]);
	wait_for("first exclusive watcher", || e.status(None).watchers.iter().any(|w| w.participant == "claude"));
	let out_conflict = e.cli(&["wait", "--as", "claude", "--conversation", "b", "--new-only", "--exclusive", "--timeout", "2"]);
	assert_eq!(out_conflict.status.code(), Some(7), "overlapping exclusive waiters on health must exit 7");
	let _ = w1.kill();
	let _ = w1.wait();
	wait_for("first watcher gone", || !e.status(None).watchers.iter().any(|w| w.participant == "claude"));

	let mut w2 =
		e.spawn_cli(&[], &["wait", "--as", "claude", "--conversation", "a", "--no-health", "--new-only", "--exclusive", "--timeout", "10"]);
	wait_for("first no-health exclusive watcher", || e.status(None).watchers.iter().any(|w| w.participant == "claude"));
	let mut w3 =
		e.spawn_cli(&[], &["wait", "--as", "claude", "--conversation", "b", "--no-health", "--new-only", "--exclusive", "--timeout", "10"]);
	wait_for("two disjoint no-health exclusive watchers", || {
		e.status(None).watchers.iter().filter(|w| w.participant == "claude").count() == 2
	});
	let _ = w2.kill();
	let _ = w2.wait();
	let _ = w3.kill();
	let _ = w3.wait();
}

#[test]
fn scoped_visitor_watch_set_health_and_ssh_gate() {
	let mut e = Env::new(&format!(
		"health_interval_ms = {INTERVAL_MS}\nhealth_stall_ms = 1800000\n[participant.visitor]\nproduct = \"claude\"\nallowed_conversations = [\"strix\"]\n"
	));
	e.append_rollout(OK_TURN);
	e.start();
	e.register_codex();
	wait_for("codex ok", || e.codex_health() == Some(HealthState::Ok));
	e.append_rollout(FILTERED_TURN);
	wait_for("health notice generated for claude", || !e.notices_for("claude").is_empty());

	e.send_msg("claude", "visitor", "strix", Kind::Request, "v-1", "hello strix");

	// Visitor wait --conversation strix (default include_health = true) succeeds silently without health.
	let out_ok = e.cli(&["--json", "wait", "--as", "visitor", "--conversation", "strix", "--follow", "--timeout", "1"]);
	let msgs = parse_json_lines(&out_ok.stdout);
	assert_eq!(msgs.len(), 1, "visitor must receive strix only, got {msgs:?}");
	assert_eq!(msgs[0]["conversation"], "strix");

	// Out-of-scope conversation in a multi-conversation list is refused (exit 5).
	let out_refused = e.cli(&["--json", "wait", "--as", "visitor", "--conversation", "strix,nilket", "--timeout", "2"]);
	assert_eq!(out_refused.status.code(), Some(5), "out-of-scope WatchSet must exit 5");

	// Same checks through ssh-gate.
	let gate_ok = e.cli_with(
		&[("SSH_ORIGINAL_COMMAND", "chatctl --json wait --as visitor --conversation strix --timeout 2")],
		&["ssh-gate", "--as", "visitor"],
	);
	assert!(gate_ok.status.success(), "stderr={}", String::from_utf8_lossy(&gate_ok.stderr));
	let gate_bad = e.cli_with(
		&[("SSH_ORIGINAL_COMMAND", "chatctl --json wait --as visitor --conversation strix,nilket --timeout 2")],
		&["ssh-gate", "--as", "visitor"],
	);
	assert_eq!(gate_bad.status.code(), Some(5), "ssh-gate out-of-scope WatchSet must exit 5");
}

#[test]
fn old_daemon_watch_set_upgrade_diagnostic() {
	let dir = std::env::temp_dir().join(format!("chatd-olddaemon-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::SeqCst)));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).unwrap();
	let sock_path = dir.join("chatd.sock");
	let listener = UnixListener::bind(&sock_path).unwrap();

	let server = std::thread::spawn(move || {
		for _ in 0..2 {
			let (stream, _) = listener.accept().unwrap();
			let mut r = BufReader::new(stream.try_clone().unwrap());
			let mut w = BufWriter::new(stream);
			let _: serde_json::Value = read_frame(&mut r).unwrap().unwrap();
			write_frame(
				&mut w,
				&ServerFrame {
					v: PROTOCOL_VERSION,
					resp: Response::Error {
						code: ErrorCode::BadRequest,
						message: "unreadable frame: unknown variant `watch_set`, expected one of `health`, `send`, `watch`".into(),
					},
				},
			)
			.unwrap();
		}
	});

	let run = |args: &[&str]| {
		Command::new(CLI)
			.env("CHATD_SOCKET", &sock_path)
			.env("CHATCTL_STATE_DIR", dir.join("ctl"))
			.env_remove("CHATD_AS")
			.args(args)
			.output()
			.unwrap()
	};

	let out_wait = run(&["wait", "--as", "claude", "--conversation", "a,b", "--timeout", "2"]);
	assert_eq!(out_wait.status.code(), Some(5), "wait must exit 5 on old daemon");
	let err_wait = String::from_utf8_lossy(&out_wait.stderr);
	assert!(err_wait.contains("predates") && err_wait.contains("restart chatd"), "stderr={err_wait}");

	let out_watch = run(&["watch", "--as", "claude", "--conversation", "a,b"]);
	assert_eq!(out_watch.status.code(), Some(5), "watch must exit 5 on old daemon");
	let err_watch = String::from_utf8_lossy(&out_watch.stderr);
	assert!(err_watch.contains("predates") && err_watch.contains("restart chatd"), "stderr={err_watch}");

	server.join().unwrap();
	let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn broker_name_surface_and_peers_json_stability() {
	// 1. Without broker_name: omitted from JSON and text, peers --json is an array.
	let mut plain = Env::new("health_interval_ms = 0\n");
	plain.start();

	let h_json: serde_json::Value = serde_json::from_slice(&plain.cli(&["--json", "health"]).stdout).unwrap();
	assert!(h_json.get("broker_name").is_none());
	let s_json: serde_json::Value = serde_json::from_slice(&plain.cli(&["--json", "status"]).stdout).unwrap();
	assert!(s_json.get("broker_name").is_none());
	let sc_json: serde_json::Value = serde_json::from_slice(&plain.cli(&["--json", "status", "--current"]).stdout).unwrap();
	assert!(sc_json.get("broker_name").is_none());
	let p_json: serde_json::Value = serde_json::from_slice(&plain.cli(&["--json", "peers"]).stdout).unwrap();
	assert!(p_json.is_array(), "peers --json must be an array");

	let s_txt = String::from_utf8(plain.cli(&["status"]).stdout).unwrap();
	assert!(!s_txt.contains("broker "), "unexpected broker label in status: {s_txt}");
	let sc_txt = String::from_utf8(plain.cli(&["status", "--current"]).stdout).unwrap();
	assert!(!sc_txt.starts_with("broker:"), "unexpected broker header in status --current: {sc_txt}");
	let p_txt = String::from_utf8(plain.cli(&["peers"]).stdout).unwrap();
	assert!(!p_txt.starts_with("broker:"), "unexpected broker header in peers: {p_txt}");

	// 2. With broker_name: present in health/status/status --current JSON & text and peers text,
	// while peers --json remains a JSON array, and scoped callers also receive broker_name.
	let mut named = Env::new(
		"health_interval_ms = 0\nbroker_name = \"slim-broker\"\n[participant.visitor]\nproduct = \"claude\"\nallowed_conversations = [\"strix\"]\n",
	);
	named.start();

	let h_json: serde_json::Value = serde_json::from_slice(&named.cli(&["--json", "health"]).stdout).unwrap();
	assert_eq!(h_json["broker_name"], "slim-broker");
	let s_json: serde_json::Value = serde_json::from_slice(&named.cli(&["--json", "status"]).stdout).unwrap();
	assert_eq!(s_json["broker_name"], "slim-broker");
	let sc_json: serde_json::Value = serde_json::from_slice(&named.cli(&["--json", "status", "--current"]).stdout).unwrap();
	assert_eq!(sc_json["broker_name"], "slim-broker");
	let sv_json: serde_json::Value = serde_json::from_slice(&named.cli(&["--json", "status", "--as", "visitor"]).stdout).unwrap();
	assert_eq!(sv_json["broker_name"], "slim-broker");
	let svc_json: serde_json::Value =
		serde_json::from_slice(&named.cli(&["--json", "status", "--as", "visitor", "--current"]).stdout).unwrap();
	assert_eq!(svc_json["broker_name"], "slim-broker");

	let p_json: serde_json::Value = serde_json::from_slice(&named.cli(&["--json", "peers"]).stdout).unwrap();
	assert!(p_json.is_array(), "peers --json must remain an array when broker_name is set");

	let s_txt = String::from_utf8(named.cli(&["status"]).stdout).unwrap();
	assert!(s_txt.starts_with("broker slim-broker  store "), "status text: {s_txt}");
	let sc_txt = String::from_utf8(named.cli(&["status", "--current"]).stdout).unwrap();
	assert!(sc_txt.starts_with("broker: slim-broker\n"), "status --current text: {sc_txt}");
	let p_txt = String::from_utf8(named.cli(&["peers"]).stdout).unwrap();
	assert!(p_txt.starts_with("broker: slim-broker\n"), "peers text: {p_txt}");
}
