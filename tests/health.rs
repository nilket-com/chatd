//! Participant health against the real daemon and CLI: a fake Codex sessions directory, a short check
//! interval, and file times set by hand stand in for a clock. Each test has its own state, socket and
//! notify socket; journald is disabled.

use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixDatagram;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use chatd::client::Client;
use chatd::proto::{ErrorCode, HealthState, Kind, ParticipantView, Request, Response, SendReq, StatusLine};

const DAEMON: &str = env!("CARGO_BIN_EXE_chatd");
const CLI: &str = env!("CARGO_BIN_EXE_chatctl");
static NEXT: AtomicU64 = AtomicU64::new(0);
const SESSION: &str = "00000000-0000-4000-8000-0000000c0dex";
const INTERVAL_MS: u64 = 150;

const OK_TURN: &str = r#"{"timestamp":"2026-10-19T14:02:10.500Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t3","last_agent_message":"done","error":null}}"#;
const FILTERED_TURN: &str = r#"{"timestamp":"2026-10-19T13:16:36.687Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t2","last_agent_message":null,"error":{"message":"flagged","codex_error_info":"cyber_policy"}}}"#;

struct Env {
	dir: PathBuf,
	daemon: Option<Child>,
}

impl Env {
	fn new(stall_ms: u64) -> Env {
		Self::new_with_extra(stall_ms, "")
	}

	fn new_with_extra(stall_ms: u64, extra: &str) -> Env {
		let dir = std::env::temp_dir().join(format!("chatd-health-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::SeqCst)));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(dir.join("run")).unwrap();
		std::fs::create_dir_all(dir.join("sessions/2026/10/19")).unwrap();
		std::fs::write(
			dir.join("config.toml"),
			format!(
				"heartbeat_ms = 300\nadapter_timeout_ms = 1500\npush_min_interval_ms = 0\npush_inflight_ms = 0\nsend_rate_per_min = 0\nsend_rate_per_hour = 0\nhealth_interval_ms = {INTERVAL_MS}\nhealth_stall_ms = {stall_ms}\ncodex_sessions_dir = \"{}\"\n{extra}",
				dir.join("sessions").display()
			),
		)
		.unwrap();
		Env { dir, daemon: None }
	}

	fn rollout(&self) -> PathBuf {
		self.dir.join(format!("sessions/2026/10/19/rollout-2026-10-19T07-57-27-{SESSION}.jsonl"))
	}

	fn append(&self, line: &str) {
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
		let mut d = self.daemon.take().unwrap();
		unsafe { libc::kill(d.id() as i32, libc::SIGTERM) };
		d.wait().unwrap();
	}

	fn cli(&self, args: &[&str], stdin: &str) -> Output {
		let mut cmd = Command::new(CLI);
		self.envs(&mut cmd);
		cmd.args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
		let mut child = cmd.spawn().unwrap();
		child.stdin.take().unwrap().write_all(stdin.as_bytes()).unwrap();
		child.wait_with_output().unwrap()
	}

	fn call(&self, req: Request) -> Response {
		Client::connect(&self.dir.join("run").join("chatd.sock"), Some(Duration::from_secs(10))).unwrap().call(req).unwrap()
	}

	fn send(&self, from: &str, to: &str, key: &str) -> Response {
		self.call(Request::Send(SendReq {
			from: from.into(),
			to: Some(to.into()),
			conversation: Some("review".into()),
			kind: Kind::Request,
			reply_to: None,
			idempotency_key: key.into(),
			summary: None,
			body: "please review".into(),
		}))
	}

	/// Binds codex to SESSION with an adapter that accepts every submission.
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

	/// The daemon's notices in `who`'s inbox, oldest first.
	fn notices_for(&self, who: &str) -> Vec<StatusLine> {
		self.status(Some(who)).unacknowledged.into_iter().filter(|l| l.sender == "chatd").collect()
	}

	/// The daemon's notices in claude's inbox, oldest first.
	fn notices(&self) -> Vec<StatusLine> {
		self.notices_for("claude")
	}

	fn codex(&self) -> ParticipantView {
		self.status(None).participants.unwrap().into_iter().find(|p| p.name == "codex").unwrap()
	}

	fn codex_health(&self) -> Option<HealthState> {
		self.codex().health.map(|h| h.state)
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

/// Several check intervals: long enough for a repeat to have appeared if there were one.
fn several_checks() {
	std::thread::sleep(Duration::from_millis(INTERVAL_MS * 6));
}

fn set_mtime(path: &Path, ago: Duration) {
	let f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
	f.set_modified(SystemTime::now() - ago).unwrap();
}

#[test]
fn a_filtered_turn_is_reported_once_recovery_once_and_not_again_after_a_restart() {
	let mut e = Env::new(30 * 60_000);
	e.append(OK_TURN);
	e.start();
	e.register_codex();
	wait_for("the first check", || e.codex_health() == Some(HealthState::Ok));
	several_checks();
	assert!(e.notices().is_empty(), "a first OK is not news");

	e.append(FILTERED_TURN);
	wait_for("the FILTERED notice", || e.notices().len() == 1);
	let n = &e.notices()[0];
	assert_eq!(n.summary, "codex FILTERED (cyber_policy) since 2026-10-19T13:16:36Z");
	assert_eq!((n.kind, n.conversation.as_str(), n.recipient.as_str()), (Kind::Info, "health", "claude"));
	let Response::Message(m) = e.call(Request::Receive { as_: "claude".into(), id: n.id.clone() }) else { panic!() };
	assert!(m.body.unwrap().contains("content filter"));
	several_checks();
	assert_eq!(e.notices().len(), 1, "an unchanged state is not repeated");
	let h = e.codex().health.unwrap();
	assert_eq!((h.state, h.detail.as_deref()), (HealthState::Filtered, Some("cyber_policy")));

	// The send warning: delivered anyway, the sender is told.
	let Response::Stored(r) = e.send("claude", "codex", "k1") else { panic!() };
	let w = r.warning.expect("a warning for a filtered recipient");
	assert!(w.starts_with("delivered, but codex's last turn ended with cyber_policy"), "{w}");
	let out = e.cli(&["send", "--as", "claude", "--to", "codex", "--conversation", "review"], "second look\n");
	assert_eq!(out.status.code(), Some(0), "never blocks delivery");
	assert!(String::from_utf8_lossy(&out.stderr).contains("warning: delivered, but codex's last turn ended with cyber_policy"));
	let Response::Stored(r) = e.send("codex", "claude", "k2") else { panic!() };
	assert_eq!(r.warning, None, "a healthy (here: uninspected) recipient gets no warning");

	// peers and status show the column, in text and JSON.
	let peers = String::from_utf8_lossy(&e.cli(&["peers"], "").stdout).into_owned();
	assert!(peers.contains("HEALTH") && peers.contains("FILTERED (cyber_policy)"), "{peers}");
	let json: serde_json::Value = serde_json::from_slice(&e.cli(&["--json", "peers"], "").stdout).unwrap();
	let codex = json.as_array().unwrap().iter().find(|p| p["name"] == "codex").unwrap();
	assert_eq!((codex["health"]["state"].as_str(), codex["health"]["detail"].as_str()), (Some("filtered"), Some("cyber_policy")));
	let status = String::from_utf8_lossy(&e.cli(&["status"], "").stdout).into_owned();
	assert!(status.contains("health:") && status.contains("FILTERED (cyber_policy)"), "{status}");

	e.append(OK_TURN);
	wait_for("the recovery notice", || e.notices().len() == 2);
	assert_eq!(e.notices()[1].summary.split(" since ").next(), Some("codex OK"));
	assert!(e.notices()[1].summary.ends_with("(was FILTERED (cyber_policy))"), "{}", e.notices()[1].summary);
	several_checks();
	assert_eq!(e.notices().len(), 2, "recovery is reported once");

	e.term();
	e.start();
	wait_for("a check after the restart", || e.codex_health() == Some(HealthState::Ok));
	several_checks();
	assert_eq!(e.notices().len(), 2, "the last reported state survives a restart");
}

#[test]
fn a_silent_log_with_unanswered_requests_is_stalled() {
	let mut e = Env::new(700);
	e.append(OK_TURN);
	set_mtime(&e.rollout(), Duration::from_secs(3600));
	e.start();
	e.register_codex();
	wait_for("the first check", || e.codex_health() == Some(HealthState::Ok));
	several_checks();
	assert!(e.notices().is_empty(), "quiet with nothing to answer is fine");

	let Response::Stored(r) = e.send("claude", "codex", "k") else { panic!() };
	assert_eq!(r.warning, None, "only FILTERED and ERRORED warn");
	// Fresh request grace: an idle peer is not immediately declared STALLED right after a request arrives.
	std::thread::sleep(Duration::from_millis(INTERVAL_MS * 2));
	assert_eq!(e.codex_health(), Some(HealthState::Ok), "fresh request still in grace must not stall immediately");
	assert!(e.notices().is_empty());

	wait_for("the STALLED notice", || e.notices().len() == 1);
	assert!(e.notices()[0].summary.starts_with("codex STALLED since "), "{}", e.notices()[0].summary);
	let Response::Message(stalled_msg) = e.call(Request::Receive { as_: "claude".into(), id: e.notices()[0].id.clone() }) else { panic!() };
	let stalled_body = stalled_msg.body.unwrap();
	assert!(stalled_body.contains(&r.id), "home STALLED body names oldest open request: {stalled_body}");
	several_checks();
	assert_eq!(e.notices().len(), 1);

	e.append(OK_TURN);
	wait_for("the recovery notice", || e.notices().len() == 2);
	assert!(e.notices()[1].summary.ends_with("(was STALLED)"));
}

#[test]
fn a_session_without_a_log_is_unknown_and_the_system_sender_is_reserved() {
	let mut e = Env::new(30 * 60_000);
	e.start();
	assert_eq!(e.codex().health, None, "no endpoint, no session to inspect");
	e.register_codex();
	wait_for("the UNKNOWN notice", || e.notices().len() == 1);
	assert!(e.notices()[0].summary.starts_with("codex UNKNOWN since "));
	assert!(!e.status(None).participants.unwrap().iter().any(|p| p.name == "chatd"), "the system sender is not a peer");
	for (from, to) in [("chatd", "codex"), ("claude", "chatd")] {
		match e.send(from, to, "x") {
			Response::Error { code, message } => assert!(code == ErrorCode::BadRequest && message.contains("reserved"), "{message}"),
			other => panic!("{other:?}"),
		}
	}
}

#[test]
fn a_notice_to_a_push_participant_waits_for_its_next_wake() {
	let mut e = Env::new(30 * 60_000);
	let mut config = std::fs::read_to_string(e.dir.join("config.toml")).unwrap();
	config.insert_str(0, "participants = [\"claude\", \"codex\", \"codex2\"]\n");
	std::fs::write(e.dir.join("config.toml"), config).unwrap();
	e.append(OK_TURN);
	e.start();
	let log = e.dir.join("codex2-argv.log");
	let exe = e.dir.join("fake-codex2");
	std::fs::write(&exe, format!("#!/bin/sh\nprintf '%s\\n' \"$@\" >> {}\n", log.display())).unwrap();
	std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
	let r = e.call(Request::EndpointRegister { name: "codex2".into(), session: "s2".into(), exe: exe.to_string_lossy().into() });
	assert!(matches!(r, Response::Registered(_)), "{r:?}");
	e.register_codex();
	wait_for("the first check", || e.codex_health() == Some(HealthState::Ok));

	e.append(FILTERED_TURN);
	wait_for("the FILTERED notice to claude", || e.notices().len() == 1);
	let queued = || e.status(None).participants.unwrap().into_iter().find(|p| p.name == "codex2").unwrap().queued_for_wake;
	wait_for("the notice queued for codex2", || queued() == Some(1));
	several_checks();
	assert!(!log.exists(), "a health notice (kind info) does not wake a push participant by default");

	let Response::Stored(req) = e.send("claude", "codex2", "wake") else { panic!() };
	wait_for("the waking push", || std::fs::read_to_string(&log).is_ok_and(|t| t.contains("codex FILTERED (cyber_policy)")));
	let argv = std::fs::read_to_string(&log).unwrap();
	assert!(argv.contains(&format!("chatctl receive --as codex2 --id {}", req.id)));
	assert!(argv.contains("[chatd digest for codex2: 1 queued"), "{argv}");
	assert!(argv.contains(" chatd health info "), "{argv}");
	wait_for("the digest recorded", || queued() == Some(0));
}

#[test]
fn unregistering_stops_the_inspection_at_once() {
	let mut e = Env::new(30 * 60_000);
	e.append(OK_TURN);
	e.start();
	e.register_codex();
	wait_for("the first check", || e.codex_health() == Some(HealthState::Ok));
	assert!(matches!(e.call(Request::EndpointUnregister { name: "codex".into() }), Response::Unregistered { removed: Some(_), .. }));
	assert_eq!(e.codex().health, None, "health is cleared with the endpoint, not at the next check");
	e.append(FILTERED_TURN);
	several_checks();
	assert_eq!(e.codex().health, None, "the session log is no longer read");
	assert!(e.notices().is_empty(), "nothing is reported about an unregistered session");
	let peers = String::from_utf8_lossy(&e.cli(&["peers"], "").stdout).into_owned();
	let row = peers.lines().find(|l| l.starts_with("codex")).unwrap();
	assert!(row.contains("pull") && !row.contains("OK") && !row.contains("FILTERED"), "{peers}");
}

#[test]
fn re_registering_clears_the_old_session_health_and_warning_immediately() {
	let mut e = Env::new(30 * 60_000);
	e.append(FILTERED_TURN);
	e.start();
	e.register_codex();
	wait_for("old filtered session", || e.codex_health() == Some(HealthState::Filtered));
	let bad = e.call(Request::EndpointRegister { name: "codex".into(), session: "bad session".into(), exe: "/bin/true".into() });
	assert!(matches!(bad, Response::Error { .. }));
	assert_eq!(e.codex_health(), Some(HealthState::Filtered), "failed registration retains the current binding's health");
	let registered = e.call(Request::EndpointBind {
		name: "codex".into(),
		session: "fresh-session".into(),
		exe: "/bin/true".into(),
		mode: chatd::proto::BindMode::Replace,
	});
	assert!(matches!(registered, Response::Bound(_)));
	let health = e.codex().health;
	assert!(
		health.as_ref().is_none_or(|h| h.state == HealthState::Unknown && h.log.is_none()),
		"old log health must not survive: {health:?}"
	);
	let Response::Stored(receipt) = e.send("claude", "codex", "after-rebind") else { panic!() };
	assert_eq!(receipt.warning, None, "the old session's filter warning must not leak to the fresh binding");
}

#[test]
fn health_audience_default_excludes_scoped_visitors_opt_in_is_redacted_and_explicit_excludes_subject_or_empty() {
	// 1. Default audience: home claude gets full notice, visitor (["strix"]) gets 0, monitor (["strix","health"]) gets redacted.
	let extra = r#"
participants = ["claude", "codex", "visitor", "monitor"]
[participant.visitor]
product = "claude"
allowed_conversations = ["strix"]
[participant.monitor]
product = "claude"
allowed_conversations = ["strix", "health"]
"#;
	let mut e = Env::new_with_extra(30 * 60_000, extra);
	e.append(OK_TURN);
	e.start();
	e.register_codex();
	wait_for("first OK", || e.codex_health() == Some(HealthState::Ok));

	e.append(FILTERED_TURN);
	wait_for("claude FILTERED notice", || e.notices_for("claude").len() == 1);
	wait_for("monitor FILTERED notice", || e.notices_for("monitor").len() == 1);
	several_checks();
	assert!(e.notices_for("visitor").is_empty(), "scoped visitor without health gets no health notices");

	// Check monitor's redacted summary and body omit local log path and detail.
	let mon_n = &e.notices_for("monitor")[0];
	assert!(!mon_n.summary.contains("cyber_policy"), "redacted summary omits detail: {}", mon_n.summary);
	let Response::Message(mon_m) = e.call(Request::Receive { as_: "monitor".into(), id: mon_n.id.clone() }) else { panic!() };
	let mon_body = mon_m.body.unwrap();
	assert!(!mon_body.contains("log:") && !mon_body.contains("rollout-") && !mon_body.contains("open requests"), "{mon_body}");

	// Recovery notice for monitor also redacts previous detail.
	e.append(OK_TURN);
	wait_for("monitor recovery", || e.notices_for("monitor").len() == 2);
	let mon_rec = &e.notices_for("monitor")[1];
	assert!(mon_rec.summary.ends_with("(was FILTERED)"), "redacted recovery omits previous detail: {}", mon_rec.summary);
	assert!(!mon_rec.summary.contains("cyber_policy"), "{}", mon_rec.summary);

	// 2. Explicit health_audience containing the subject still excludes the subject.
	let extra_explicit = r#"
participants = ["claude", "codex", "other"]
health_audience = ["codex", "claude"]
"#;
	let mut e2 = Env::new_with_extra(30 * 60_000, extra_explicit);
	e2.append(OK_TURN);
	e2.start();
	e2.register_codex();
	wait_for("e2 first OK", || e2.codex_health() == Some(HealthState::Ok));
	e2.append(FILTERED_TURN);
	wait_for("e2 claude notice", || e2.notices_for("claude").len() == 1);
	several_checks();
	assert!(e2.notices_for("codex").is_empty(), "subject excluded even when listed in health_audience");
	assert!(e2.notices_for("other").is_empty(), "non-audience home participant excluded");

	// 3. Explicit health_audience = [] silences notices while keeping peers/status health active.
	let mut e3 = Env::new_with_extra(30 * 60_000, "health_audience = []\n");
	e3.append(OK_TURN);
	e3.start();
	e3.register_codex();
	wait_for("e3 first OK", || e3.codex_health() == Some(HealthState::Ok));
	e3.append(FILTERED_TURN);
	wait_for("e3 FILTERED observed", || e3.codex_health() == Some(HealthState::Filtered));
	several_checks();
	assert!(e3.notices_for("claude").is_empty(), "empty health_audience stores 0 notices");
}

#[test]
fn stall_excludes_annotated_requests_respects_grace_after_retiring_oldest_and_ages_out_honestly() {
	// 1. Two open requests: retire oldest while newer is still in grace -> clears to OK, then stalls when newer ages past stall_ms.
	let mut e = Env::new_with_extra(900, "health_stall_window_ms = 120000\n");
	e.append(OK_TURN);
	set_mtime(&e.rollout(), Duration::from_secs(3600));
	e.start();
	e.register_codex();
	wait_for("first OK", || e.codex_health() == Some(HealthState::Ok));

	// Annotated rehearsal & superseded requests never trigger STALLED.
	let Response::Stored(reh) = e.send("claude", "codex", "reh") else { panic!() };
	assert!(matches!(
		e.call(Request::ClassifyRehearsal { as_: "claude".into(), id: reh.id.clone(), reason: "probe".into() }),
		Response::Annotated { .. }
	));
	std::thread::sleep(Duration::from_millis(1200));
	several_checks();
	assert_eq!(e.codex_health(), Some(HealthState::Ok), "rehearsal request must not trigger STALLED");

	// Send r1 and let it pass stall_ms -> STALLED.
	let Response::Stored(r1) = e.send("claude", "codex", "r1") else { panic!() };
	wait_for("STALLED on r1", || e.codex_health() == Some(HealthState::Stalled));
	wait_for("first STALLED notice", || e.notices().len() == 1);

	// Send r2 (fresh, still inside its 900ms grace) and immediately retire r1 via single-ID retire.
	let Response::Stored(r2) = e.send("claude", "codex", "r2") else { panic!() };
	assert!(matches!(
		e.call(Request::Retire { as_: "claude".into(), id: r1.id.clone(), reason: "no reply needed".into() }),
		Response::Annotated { .. }
	));
	wait_for("cleared to OK while r2 is in grace", || e.codex_health() == Some(HealthState::Ok));
	wait_for("recovery notice after retiring r1", || e.notices().len() == 2);
	let Response::Message(rec_msg) = e.call(Request::Receive { as_: "claude".into(), id: e.notices()[1].id.clone() }) else { panic!() };
	assert!(
		rec_msg.body.unwrap().contains("does not prove the session resumed activity"),
		"clearing STALLED without a log write must not claim resumed activity"
	);

	// Once r2 ages past stall_ms without any log write, codex transitions back to STALLED naming r2.
	wait_for("STALLED on r2", || e.codex_health() == Some(HealthState::Stalled));
	wait_for("second STALLED notice", || e.notices().len() == 3);
	let Response::Message(r2_msg) = e.call(Request::Receive { as_: "claude".into(), id: e.notices()[2].id.clone() }) else { panic!() };
	assert!(r2_msg.body.unwrap().contains(&r2.id));

	// 2. Age-out past health_stall_window_ms without any log write clears STALLED back to OK honestly.
	let mut e2 = Env::new_with_extra(400, "health_stall_window_ms = 1300\n");
	e2.append(OK_TURN);
	set_mtime(&e2.rollout(), Duration::from_secs(3600));
	e2.start();
	e2.register_codex();
	wait_for("e2 first OK", || e2.codex_health() == Some(HealthState::Ok));

	let Response::Stored(_) = e2.send("claude", "codex", "ageout") else { panic!() };
	wait_for("e2 STALLED before window expires", || e2.codex_health() == Some(HealthState::Stalled));
	wait_for("e2 cleared to OK after window age-out", || e2.codex_health() == Some(HealthState::Ok));
	wait_for("e2 age-out recovery notice", || e2.notices().len() == 2);
	let Response::Message(age_rec) = e2.call(Request::Receive { as_: "claude".into(), id: e2.notices()[1].id.clone() }) else { panic!() };
	assert!(age_rec.body.unwrap().contains("does not prove the session resumed activity"));
}
