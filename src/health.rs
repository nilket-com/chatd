//! Participant health: the daemon periodically reads the tail of each inspected participant's session
//! log and derives a state (OK, FILTERED, ERRORED, STALLED, UNKNOWN). A state change is stored as a
//! durable info message from the reserved sender `chatd` to every other participant; an unchanged
//! state is never repeated, across restarts too (the last reported state is kept in the store).
//!
//! Only local files are read, and only their tails. A product is supported by an `Inspector`, which
//! finds a session's log and reads its last turn; `inspector_for` maps a product to one. Codex is the
//! only one so far. Claude Code keeps its logs at `~/.claude/projects/<project-dir>/<session-id>.jsonl`,
//! but a Claude participant pulls and registers no endpoint, so chatd has no session id to locate it
//! by; adding it needs that id (for example a `session` field under `[participant.*]`) and an
//! `Inspector` that recognizes the end of a Claude turn.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::journal;
use crate::proto::{HealthState, HealthView};
use crate::server::{Config, Shared};
use crate::store::{SYSTEM_SENDER, StallOpen, now_ms};

/// The error name that marks a turn blocked by the provider's content filter.
pub const FILTER_ERROR: &str = "cyber_policy";
/// Bytes read per step while scanning a log backward.
pub const TAIL_CHUNK: usize = 64 * 1024;
/// The most of a log's end that one check reads. A turn end further back is not looked for.
pub const TAIL_MAX: u64 = 8 * 1024 * 1024;
/// A longer line is skipped unread (turn-end lines are small; tool output lines can be huge).
const MAX_LINE: usize = 1024 * 1024;

/// How the newest turn in a log's tail ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LastTurn {
	/// No turn end within the scanned tail.
	NotSeen,
	Completed {
		at_ms: Option<i64>,
	},
	/// The turn ended with an error; `error` is its name (`cyber_policy`, ...).
	Failed {
		error: String,
		at_ms: Option<i64>,
	},
}

/// Reads one product's session logs.
pub trait Inspector: Send + Sync {
	/// The session's log, if it exists.
	fn locate(&self, session: &str) -> Option<PathBuf>;
	/// How the newest turn in the log ended. Reads only the tail.
	fn last_turn(&self, log: &Path) -> io::Result<LastTurn>;
	/// When the newest completed turn in the log started, if the tail shows one. Reads only the tail.
	fn completed_turn_start(&self, _log: &Path) -> io::Result<Option<i64>> {
		Ok(None)
	}
}

/// The inspector for a product, if there is one.
pub fn inspector_for(product: &str, config: &Config) -> Option<Box<dyn Inspector>> {
	match product {
		"codex" => Some(Box::new(CodexInspector { sessions: config.codex_sessions() })),
		_ => None,
	}
}

/// Codex rollout logs: `<sessions>/YYYY/MM/DD/rollout-<timestamp>-<session-id>.jsonl`, JSON lines. A
/// turn ends with an `event_msg` whose payload type is `task_complete`; a failed one carries
/// `payload.error.codex_error_info`.
pub struct CodexInspector {
	pub sessions: PathBuf,
}

fn subdirs(dir: &Path) -> Vec<PathBuf> {
	let Ok(rd) = std::fs::read_dir(dir) else { return Vec::new() };
	rd.filter_map(Result::ok).filter(|e| e.file_type().is_ok_and(|t| t.is_dir())).map(|e| e.path()).collect()
}

impl Inspector for CodexInspector {
	/// The most recently written file named for the session (a resumed session may have several).
	fn locate(&self, session: &str) -> Option<PathBuf> {
		let suffix = format!("-{session}.jsonl");
		let mut best: Option<(std::time::SystemTime, PathBuf)> = None;
		for year in subdirs(&self.sessions) {
			for month in subdirs(&year) {
				for day in subdirs(&month) {
					let Ok(rd) = std::fs::read_dir(&day) else { continue };
					for e in rd.filter_map(Result::ok) {
						let name = e.file_name();
						let name = name.to_string_lossy();
						if !(name.starts_with("rollout-") && name.ends_with(&suffix)) {
							continue;
						}
						let Ok(modified) = e.metadata().and_then(|m| m.modified()) else { continue };
						if best.as_ref().is_none_or(|(t, _)| modified > *t) {
							best = Some((modified, e.path()));
						}
					}
				}
			}
		}
		best.map(|(_, p)| p)
	}

	fn last_turn(&self, log: &Path) -> io::Result<LastTurn> {
		scan_last_turn(log, TAIL_CHUNK, TAIL_MAX)
	}

	fn completed_turn_start(&self, log: &Path) -> io::Result<Option<i64>> {
		scan_completed_turn_start(log, TAIL_CHUNK, TAIL_MAX)
	}
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
	hay.windows(needle.len()).any(|w| w == needle)
}

/// The turn end on one Codex log line, if it is one. A line that does not parse (a write in progress)
/// is not one.
pub fn codex_turn_end(line: &[u8]) -> Option<LastTurn> {
	if !contains(line, b"\"task_complete\"") {
		return None;
	}
	let v: Value = serde_json::from_slice(line).ok()?;
	let payload = v.get("payload")?;
	if payload.get("type")?.as_str()? != "task_complete" {
		return None;
	}
	let at_ms = v.get("timestamp").and_then(Value::as_str).and_then(parse_utc);
	match payload.get("error") {
		None | Some(Value::Null) => Some(LastTurn::Completed { at_ms }),
		Some(e) => {
			let error = match e.get("codex_error_info") {
				Some(Value::String(s)) => s.clone(),
				// An error variant with data serializes as {"name": {...}}.
				Some(Value::Object(m)) => m.keys().next().cloned().unwrap_or_else(|| "error".into()),
				_ => "error".into(),
			};
			Some(LastTurn::Failed { error, at_ms })
		}
	}
}

/// Scans `path` backward from its end, `chunk` bytes at a time and at most `max_scan` bytes in all,
/// for the newest Codex turn end. Memory stays bounded by `chunk` plus one line of at most MAX_LINE.
pub fn scan_last_turn(path: &Path, chunk: usize, max_scan: u64) -> io::Result<LastTurn> {
	let mut found = LastTurn::NotSeen;
	scan_lines_backward(path, chunk, max_scan, &mut |line| match codex_turn_end(line) {
		Some(t) => {
			found = t;
			true
		}
		None => false,
	})?;
	Ok(found)
}

/// The start of the newest COMPLETED Codex turn in the scanned tail: the `task_started` whose turn id
/// matches the newest `task_complete`. `None` when the tail holds no completed turn, or its start lies
/// beyond the scan. A turn that started and completed proves the session handled a turn since then;
/// a turn end alone does not, since it may belong to a turn that was already running.
pub fn scan_completed_turn_start(path: &Path, chunk: usize, max_scan: u64) -> io::Result<Option<i64>> {
	let mut turn: Option<String> = None;
	let mut start = None;
	scan_lines_backward(path, chunk, max_scan, &mut |line| {
		let Some(id) = &turn else {
			turn = codex_completed_turn_id(line);
			return false;
		};
		if let Some((started, at_ms)) = codex_turn_start(line)
			&& &started == id
		{
			start = at_ms;
			return true;
		}
		false
	})?;
	Ok(start)
}

/// The turn id of a `task_complete` line, if it is one.
fn codex_completed_turn_id(line: &[u8]) -> Option<String> {
	if !contains(line, b"\"task_complete\"") {
		return None;
	}
	let v: Value = serde_json::from_slice(line).ok()?;
	let payload = v.get("payload")?;
	if payload.get("type")?.as_str()? != "task_complete" {
		return None;
	}
	Some(payload.get("turn_id")?.as_str()?.to_owned())
}

/// The turn id and timestamp of a `task_started` line, if it is one.
fn codex_turn_start(line: &[u8]) -> Option<(String, Option<i64>)> {
	if !contains(line, b"\"task_started\"") {
		return None;
	}
	let v: Value = serde_json::from_slice(line).ok()?;
	let payload = v.get("payload")?;
	if payload.get("type")?.as_str()? != "task_started" {
		return None;
	}
	let id = payload.get("turn_attribution")?.get("turn_id")?.as_str()?.to_owned();
	Some((id, v.get("timestamp").and_then(Value::as_str).and_then(parse_utc)))
}

/// Visits `path`'s lines newest first, `chunk` bytes at a time and at most `max_scan` bytes in all, until
/// `visit` returns true. Lines longer than MAX_LINE are skipped unread, so memory stays bounded by
/// `chunk` plus one line.
fn scan_lines_backward(path: &Path, chunk: usize, max_scan: u64, visit: &mut dyn FnMut(&[u8]) -> bool) -> io::Result<()> {
	let mut f = File::open(path)?;
	let len = f.metadata()?.len();
	let floor = len.saturating_sub(max_scan);
	let mut pos = len;
	let mut buf = vec![0u8; chunk.max(1)];
	// The start of the file's region not yet split into lines is the END of a line whose beginning lies
	// further back; `pending` holds those bytes (they follow whatever the next chunk contributes).
	let mut pending: Vec<u8> = Vec::new();
	let mut oversized = false;
	let mut line = Vec::new();
	while pos > floor {
		let n = (buf.len() as u64).min(pos - floor) as usize;
		pos -= n as u64;
		f.seek(SeekFrom::Start(pos))?;
		f.read_exact(&mut buf[..n])?;
		let data = &buf[..n];
		let mut end = n;
		for i in (0..n).rev() {
			if data[i] != b'\n' {
				continue;
			}
			if !oversized {
				line.clear();
				line.extend_from_slice(&data[i + 1..end]);
				line.extend_from_slice(&pending);
				if visit(&line) {
					return Ok(());
				}
			}
			pending.clear();
			oversized = false;
			end = i;
		}
		if !oversized {
			if pending.len() + end > MAX_LINE {
				oversized = true;
				pending.clear();
			} else {
				let mut p = data[..end].to_vec();
				p.extend_from_slice(&pending);
				pending = p;
			}
		}
	}
	// The file's first line is whole only if the scan reached the start of the file.
	if pos == 0 && !oversized {
		visit(&pending);
	}
	Ok(())
}

/// What a check found for one session.
#[derive(Debug, Clone, PartialEq)]
pub enum Observation {
	/// No log for the session.
	Missing,
	/// The log exists but could not be read.
	Unreadable {
		log: PathBuf,
		error: String,
	},
	Found {
		log: PathBuf,
		modified_ms: i64,
		last_turn: LastTurn,
	},
}

pub fn observe(inspector: &dyn Inspector, session: &str) -> Observation {
	let Some(log) = inspector.locate(session) else { return Observation::Missing };
	let modified_ms = match std::fs::metadata(&log).and_then(|m| m.modified()) {
		Ok(t) => t.duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0),
		Err(e) => return Observation::Unreadable { log, error: e.to_string() },
	};
	match inspector.last_turn(&log) {
		Ok(last_turn) => Observation::Found { log, modified_ms, last_turn },
		Err(e) => Observation::Unreadable { log, error: e.to_string() },
	}
}

/// The health an observation means. `open` describes unannotated, in-scope unanswered requests
/// within the stall lookback window; `prev` keeps the `since` of an unchanged OK or UNKNOWN state.
pub fn classify(obs: &Observation, open: &StallOpen, now: i64, stall_ms: u64, prev: Option<&HealthView>) -> HealthView {
	let stall_i64 = i64::try_from(stall_ms).unwrap_or(i64::MAX);
	let (state, detail, since, log, modified) = match obs {
		Observation::Missing => (HealthState::Unknown, None, None, None, None),
		Observation::Unreadable { log, error } => (HealthState::Unknown, Some(format!("unreadable: {error}")), None, Some(log), None),
		Observation::Found { log, modified_ms, last_turn } => {
			let idle_elapsed = now.checked_sub(*modified_ms).is_some_and(|d| d >= stall_i64);
			let oldest_waited = open
				.oldest_created_at_ms
				.filter(|_| open.count > 0)
				.filter(|&created| now.checked_sub(created).is_some_and(|d| d >= stall_i64));
			let (state, detail, since) = match last_turn {
				LastTurn::Failed { error, at_ms } => {
					let state = if error == FILTER_ERROR { HealthState::Filtered } else { HealthState::Errored };
					(state, Some(error.clone()), Some(at_ms.unwrap_or(*modified_ms)))
				}
				_ if idle_elapsed && oldest_waited.is_some() => {
					let since = (*modified_ms).max(oldest_waited.unwrap());
					(HealthState::Stalled, None, Some(since))
				}
				_ => (HealthState::Ok, None, None),
			};
			(state, detail, since, Some(log), Some(*modified_ms))
		}
	};
	let since = since.unwrap_or_else(|| match prev {
		Some(p) if p.state == state && p.detail == detail => p.since_ms,
		_ => now,
	});
	HealthView {
		state,
		detail,
		since_ms: since,
		checked_at_ms: now,
		log: log.map(|p| p.to_string_lossy().into_owned()),
		log_modified_ms: modified,
	}
}

/// The state last reported for a participant, as kept in the store.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Record {
	pub state: HealthState,
	pub detail: Option<String>,
}

/// Whether moving from the last reported record to `now` is reported. Only a change is; the first
/// observation of a participant is reported only when it is not OK.
pub fn should_report(prev: Option<&Record>, now: &Record) -> bool {
	match prev {
		None => now.state != HealthState::Ok,
		Some(p) => p != now,
	}
}

/// The one-line summary of a reported change for unrestricted (home) recipients.
pub fn summary(name: &str, view: &HealthView, prev: Option<&Record>) -> String {
	let since = format_utc(view.since_ms);
	match (view.state, prev) {
		(HealthState::Ok, Some(p)) => {
			let was = Record { state: p.state, detail: p.detail.clone() };
			format!("{name} OK since {since} (was {})", label(&was))
		}
		_ => format!("{name} {} since {since}", view.label()),
	}
}

/// Redacted one-line summary for scoped recipients allowed `"health"`: uses state labels only,
/// never interpolating current or previous `detail` (which can carry local paths or error text).
pub fn scoped_summary(name: &str, view: &HealthView, prev: Option<&Record>) -> String {
	let since = format_utc(view.since_ms);
	match (view.state, prev) {
		(HealthState::Ok, Some(p)) => format!("{name} OK since {since} (was {})", p.state.label()),
		_ => format!("{name} {} since {since}", view.state.label()),
	}
}

fn label(r: &Record) -> String {
	match &r.detail {
		Some(d) => format!("{} ({d})", r.state.label()),
		None => r.state.label().to_string(),
	}
}

fn state_description(state: HealthState) -> &'static str {
	match state {
		HealthState::Filtered => {
			"Its last turn was blocked by the provider's content filter. It stays silent until a new turn succeeds; requests sent to it now will likely go unanswered."
		}
		HealthState::Errored => "Its last turn ended with an error. It may stay silent until a new turn starts.",
		HealthState::Stalled => {
			"Its session log has not been written for the stall threshold while active open requests addressed to it have waited past the threshold."
		}
		HealthState::Unknown => "Its session log was not found (or could not be read), so its health cannot be checked.",
		HealthState::Ok => {
			"Its session log shows no failed turn and no active open request meets the stall condition (clearing STALLED alone does not prove the session resumed activity)."
		}
	}
}

fn format_window(window_ms: u64) -> String {
	if window_ms == 0 {
		"unbounded".into()
	} else {
		let secs = window_ms / 1000;
		if secs.is_multiple_of(3600) { format!("{}h", secs / 3600) } else { format!("{secs}s") }
	}
}

fn format_age(ms: i64) -> String {
	let s = ms.max(0) / 1000;
	if s < 60 {
		format!("{s}s")
	} else if s < 3600 {
		format!("{}m{}s", s / 60, s % 60)
	} else {
		format!("{}h{}m", s / 3600, s % 3600 / 60)
	}
}

fn body(name: &str, view: &HealthView, prev: Option<&Record>, open: &StallOpen, config: &Config) -> String {
	let mut b = summary(name, view, prev);
	b.push_str("\n\n");
	b.push_str(state_description(view.state));
	b.push('\n');
	if let Some(log) = &view.log {
		b.push_str(&format!("log: {log}\n"));
	}
	if let Some(m) = view.log_modified_ms {
		b.push_str(&format!("last log write: {}\n", format_utc(m)));
	}
	b.push_str(&format!(
		"open requests addressed to {name} (window {}, unannotated): {}\n",
		format_window(config.health_stall_window_ms),
		open.count
	));
	if let (Some(id), Some(created)) = (&open.oldest_id, open.oldest_created_at_ms) {
		let age = view.checked_at_ms.saturating_sub(created);
		b.push_str(&format!("oldest open request: {id} ({} ago)\n", format_age(age)));
	}
	b.push_str(&format!(
		"checked every {}s; stall threshold {}s; lookback window {}. Reported once per change by chatd.\n",
		config.health_interval_ms / 1000,
		config.health_stall_ms / 1000,
		format_window(config.health_stall_window_ms)
	));
	b
}

/// Redacted health notice body for scoped recipients explicitly allowed `"health"`: omits local
/// log paths, foreign open-request counts, and request IDs.
fn scoped_body(name: &str, view: &HealthView, prev: Option<&Record>, config: &Config) -> String {
	let mut b = scoped_summary(name, view, prev);
	b.push_str("\n\n");
	b.push_str(state_description(view.state));
	b.push('\n');
	if let Some(m) = view.log_modified_ms {
		b.push_str(&format!("last log write: {}\n", format_utc(m)));
	}
	b.push_str(&format!(
		"checked every {}s; stall threshold {}s. Reported once per change by chatd.\n",
		config.health_interval_ms / 1000,
		config.health_stall_ms / 1000
	));
	b
}

/// The send warning for a recipient whose last observed health is FILTERED or ERRORED.
pub fn send_warning(name: &str, view: &HealthView) -> Option<String> {
	match view.state {
		HealthState::Filtered | HealthState::Errored => Some(format!(
			"delivered, but {name}'s last turn ended with {} ({} since {})",
			view.detail.as_deref().unwrap_or("an error"),
			view.state.label(),
			format_utc(view.since_ms)
		)),
		_ => None,
	}
}

/// One health check of every participant, at `now`.
pub fn check(shared: &Arc<Shared>, now: i64) {
	let read = shared.store.lock().map(|s| -> Result<_, crate::store::StoreError> {
		let config = shared.config();
		let names = config.participant_names();
		let endpoints = s.endpoints()?;
		let created_since_ms = if config.health_stall_window_ms > 0 {
			i64::try_from(config.health_stall_window_ms).ok().and_then(|w| now.checked_sub(w))
		} else {
			None
		};
		let mut open = BTreeMap::new();
		for n in &names {
			let allowed = config.allowed_conversations(n);
			open.insert(n.clone(), s.stall_open_requests(n, allowed.as_deref(), created_since_ms)?);
		}
		Ok((config, names, endpoints, open))
	});
	let (config, names, endpoints, open) = match read {
		Ok(Ok(x)) => x,
		Ok(Err(e)) => {
			journal::log(journal::PRIORITY_ERR, &format!("health check could not read the store: {e}"), &[]);
			return;
		}
		Err(_) => return,
	};
	for name in &names {
		let product = config.participant.get(name).and_then(|c| c.product.clone());
		// A registered endpoint is a Codex `queue` binding, so an endpoint without a product is Codex.
		let target = endpoints.iter().find(|e| &e.name == name).and_then(|ep| {
			let inspector = inspector_for(product.as_deref().unwrap_or("codex"), &config)?;
			Some((ep.session.clone(), inspector))
		});
		let Some((session, inspector)) = target else {
			if let Ok(mut h) = shared.health.lock() {
				h.remove(name);
			}
			continue;
		};
		// File reads happen with no lock held.
		let obs = observe(inspector.as_ref(), &session);
		let prev = shared.health.lock().ok().and_then(|h| h.get(name).cloned());
		let waiting = open.get(name).cloned().unwrap_or_default();
		let view = classify(&obs, &waiting, now, config.health_stall_ms, prev.as_ref());
		// The endpoint may have been unregistered or rebound while the log was read. Checked and recorded
		// under the store lock, which unregistering holds while it clears the entry, so a stale
		// observation is never put back.
		let current = {
			let Ok(store) = shared.store.lock() else { return };
			let bound = store.endpoints().is_ok_and(|eps| eps.iter().any(|e| &e.name == name && e.session == session));
			if let Ok(mut h) = shared.health.lock() {
				if bound {
					h.insert(name.clone(), view.clone());
				} else {
					h.remove(name);
				}
			}
			bound
		};
		if current {
			report(shared, name, &view, &waiting);
		}
	}
}

/// Stores the change (and its notices to eligible recipients) when the state differs from the
/// last reported one.
fn report(shared: &Arc<Shared>, name: &str, view: &HealthView, open: &StallOpen) {
	let now = Record { state: view.state, detail: view.detail.clone() };
	let Ok(mut store) = shared.store.lock() else { return };
	let prev = match store.health_record(name) {
		Ok(r) => r.and_then(|s| serde_json::from_str::<Record>(&s).ok()),
		Err(e) => {
			journal::log(journal::PRIORITY_ERR, &format!("health record for {name} unreadable: {e}"), &[]);
			return;
		}
	};
	if prev.as_ref() == Some(&now) {
		return;
	}
	let config = shared.config();
	let notices: Vec<(String, String, String)> = if should_report(prev.as_ref(), &now) {
		let full_sum = summary(name, view, prev.as_ref());
		let full_body = body(name, view, prev.as_ref(), open, &config);
		let red_sum = scoped_summary(name, view, prev.as_ref());
		let red_body = scoped_body(name, view, prev.as_ref(), &config);
		config
			.health_recipients(name)
			.into_iter()
			.map(|p| {
				if config.allowed_conversations(&p).is_none() {
					(p, full_sum.clone(), full_body.clone())
				} else {
					(p, red_sum.clone(), red_body.clone())
				}
			})
			.collect()
	} else {
		Vec::new()
	};
	let journal_summary = if should_report(prev.as_ref(), &now) { Some(summary(name, view, prev.as_ref())) } else { None };
	let record = serde_json::to_string(&now).unwrap_or_default();
	match store.health_transition(name, &record, &notices) {
		Ok(receipts) => {
			let head = store.head_seq().ok();
			drop(store);
			if let Some(h) = head {
				shared.hub.committed(h);
			}
			if let Some(summary) = journal_summary {
				let prio = if view.state == HealthState::Ok { journal::PRIORITY_NOTICE } else { journal::PRIORITY_WARNING };
				journal::log(prio, &format!("health: {summary}"), &[("SENDER", SYSTEM_SENDER), ("EVENT", "health")]);
				for (r, (to, _, _)) in receipts.iter().zip(&notices) {
					journal::log(
						journal::PRIORITY_INFO,
						&format!("stored info {} {SYSTEM_SENDER}->{to}", r.id),
						&[("SENDER", SYSTEM_SENDER), ("RECIPIENT", to), ("MESSAGE_ID", &r.id), ("EVENT", "stored")],
					);
				}
			}
		}
		Err(e) => journal::log(journal::PRIORITY_ERR, &format!("could not record {name}'s health: {e}"), &[]),
	}
}

/// The health thread: one check at start, then one per interval, until shutdown.
pub fn run(shared: Arc<Shared>) {
	let interval = Duration::from_millis(shared.config().health_interval_ms);
	loop {
		if shared.shutdown.load(Ordering::SeqCst) {
			return;
		}
		check(&shared, now_ms());
		let until = Instant::now() + interval;
		while Instant::now() < until {
			if shared.shutdown.load(Ordering::SeqCst) {
				return;
			}
			std::thread::sleep(until.saturating_duration_since(Instant::now()).min(Duration::from_millis(200)));
		}
	}
}

/// Days since 1970-01-01 of a proleptic Gregorian date.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
	let y = if m <= 2 { y - 1 } else { y };
	let era = if y >= 0 { y } else { y - 399 } / 400;
	let yoe = y - era * 400;
	let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
	let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
	era * 146_097 + doe - 719_468
}

/// `2026-10-19T13:16:36Z` for a Unix time in milliseconds.
pub fn format_utc(ms: i64) -> String {
	let secs = ms.div_euclid(1000);
	let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
	let z = days + 719_468;
	let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
	let doe = z - era * 146_097;
	let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
	let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
	let mp = (5 * doy + 2) / 153;
	let d = doy - (153 * mp + 2) / 5 + 1;
	let m = if mp < 10 { mp + 3 } else { mp - 9 };
	let y = yoe + era * 400 + i64::from(m <= 2);
	format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z", rem / 3600, rem % 3600 / 60, rem % 60)
}

/// Milliseconds for an RFC 3339 UTC time such as `2026-10-19T13:16:36.687Z` (`Z` or `+00:00` only).
pub fn parse_utc(s: &str) -> Option<i64> {
	let s = s.strip_suffix('Z').or_else(|| s.strip_suffix("+00:00"))?;
	let (date, time) = s.split_once('T')?;
	let mut d = date.splitn(3, '-').map(|p| p.parse::<i64>().ok());
	let (y, mo, da) = (d.next()??, d.next()??, d.next()??);
	let (hms, frac) = time.split_once('.').unwrap_or((time, ""));
	let mut t = hms.splitn(3, ':').map(|p| p.parse::<i64>().ok());
	let (h, mi, se) = (t.next()??, t.next()??, t.next()??);
	if !(1..=12).contains(&mo) || !(1..=31).contains(&da) || h > 23 || mi > 59 || se > 60 {
		return None;
	}
	let ms = if frac.is_empty() {
		0
	} else {
		let digits: String = frac.chars().take(3).collect();
		if !digits.chars().all(|c| c.is_ascii_digit()) {
			return None;
		}
		format!("{digits:0<3}").parse::<i64>().ok()?
	};
	Some(((days_from_civil(y, mo, da) * 86_400 + h * 3600 + mi * 60 + se) * 1000) + ms)
}

#[cfg(test)]
mod tests {
	use super::*;

	const STARTED_A: &str = r#"{"timestamp":"2026-10-30T22:25:48.474Z","type":"event_msg","payload":{"type":"task_started","turn_attribution":{"turn_id":"A","turn_trigger":"user","parent_turn_id":null}}}"#;
	const DONE_A: &str = r#"{"timestamp":"2026-10-30T22:33:11.220Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"A","last_agent_message":"ok","error":null}}"#;
	const STARTED_B: &str = r#"{"timestamp":"2026-10-30T22:39:41.902Z","type":"event_msg","payload":{"type":"task_started","turn_attribution":{"turn_id":"B","turn_trigger":"user","parent_turn_id":null}}}"#;
	const DONE_B: &str = r#"{"timestamp":"2026-10-30T22:45:00.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"B","last_agent_message":"ok","error":null}}"#;
	const NOISE: &str = r#"{"timestamp":"2026-10-30T22:40:00.000Z","type":"response_item","payload":{"type":"message","text":"task_complete task_started"}}"#;

	fn log_of(lines: &[&str]) -> PathBuf {
		let dir = std::env::temp_dir().join(format!("chatd-turn-start-{}-{}", std::process::id(), lines.len()));
		std::fs::create_dir_all(&dir).unwrap();
		let path = dir.join(format!("{}.jsonl", lines.iter().map(|l| l.len()).sum::<usize>()));
		std::fs::write(&path, lines.iter().map(|l| format!("{l}\n")).collect::<String>()).unwrap();
		path
	}

	#[test]
	fn completed_turn_start_is_the_start_of_the_newest_completed_turn_only() {
		let at = |s: &str| parse_utc(s);
		// The newest completed turn is B, and its own start is returned (small chunks cross line edges).
		for chunk in [7, 64, 4096] {
			let log = log_of(&[STARTED_A, DONE_A, STARTED_B, NOISE, DONE_B]);
			assert_eq!(scan_completed_turn_start(&log, chunk, 1 << 20).unwrap(), at("2026-10-30T22:39:41.902Z"));
		}
		// A turn that started but has not completed proves nothing about itself: the newest COMPLETED
		// turn is still A.
		let log = log_of(&[STARTED_A, DONE_A, STARTED_B, NOISE]);
		assert_eq!(scan_completed_turn_start(&log, 64, 1 << 20).unwrap(), at("2026-10-30T22:25:48.474Z"));
		// A completion whose start is outside the scanned tail, or absent, gives no start.
		let log = log_of(&[DONE_A]);
		assert_eq!(scan_completed_turn_start(&log, 64, 1 << 20).unwrap(), None);
		let log = log_of(&[STARTED_A, DONE_A]);
		assert_eq!(scan_completed_turn_start(&log, 64, DONE_A.len() as u64 + 1).unwrap(), None);
		// No completion at all, and mentions inside other lines, give none.
		let log = log_of(&[STARTED_A, NOISE]);
		assert_eq!(scan_completed_turn_start(&log, 64, 1 << 20).unwrap(), None);
		// A start whose turn id differs from the completion's is not taken as its start.
		let log = log_of(&[STARTED_B, DONE_A]);
		assert_eq!(scan_completed_turn_start(&log, 64, 1 << 20).unwrap(), None);
	}

	fn fixture(name: &str) -> PathBuf {
		Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/codex").join(name)
	}

	fn at(s: &str) -> Option<i64> {
		parse_utc(s)
	}

	#[test]
	fn a_turn_blocked_by_the_filter_is_found_in_the_tail() {
		let t = scan_last_turn(&fixture("cyber_policy.jsonl"), TAIL_CHUNK, TAIL_MAX).unwrap();
		assert_eq!(t, LastTurn::Failed { error: "cyber_policy".into(), at_ms: at("2026-10-19T13:16:36.687Z") });
	}

	#[test]
	fn a_normal_completion_after_a_failed_turn_wins() {
		let t = scan_last_turn(&fixture("normal.jsonl"), TAIL_CHUNK, TAIL_MAX).unwrap();
		assert_eq!(t, LastTurn::Completed { at_ms: at("2026-10-19T14:02:10.500Z") });
	}

	#[test]
	fn a_truncated_last_line_is_skipped_for_the_last_whole_turn_end() {
		let t = scan_last_turn(&fixture("truncated.jsonl"), TAIL_CHUNK, TAIL_MAX).unwrap();
		assert_eq!(t, LastTurn::Failed { error: "cyber_policy".into(), at_ms: at("2026-10-19T13:05:38.659Z") });
	}

	#[test]
	fn another_error_is_named_and_an_object_error_by_its_variant() {
		let t = scan_last_turn(&fixture("errored.jsonl"), TAIL_CHUNK, TAIL_MAX).unwrap();
		assert_eq!(t, LastTurn::Failed { error: "context_window_exceeded".into(), at_ms: at("2026-10-19T15:00:00Z") });
		let line = br#"{"timestamp":"2026-10-19T15:00:00Z","type":"event_msg","payload":{"type":"task_complete","error":{"codex_error_info":{"http_connection_failed":{"status":502}}}}}"#;
		assert_eq!(
			codex_turn_end(line),
			Some(LastTurn::Failed { error: "http_connection_failed".into(), at_ms: at("2026-10-19T15:00:00Z") })
		);
	}

	#[test]
	fn a_missing_file_is_an_error_and_a_missing_session_is_not_located() {
		let e = scan_last_turn(&fixture("does-not-exist.jsonl"), TAIL_CHUNK, TAIL_MAX).unwrap_err();
		assert_eq!(e.kind(), io::ErrorKind::NotFound);
		let codex = CodexInspector { sessions: fixture("no-such-sessions-dir") };
		assert_eq!(codex.locate("01a1543d-04ce-7070-a653-6d2fa85feaa9"), None);
		assert_eq!(observe(&codex, "x"), Observation::Missing);
		let open = StallOpen { count: 3, oldest_created_at_ms: Some(0), oldest_id: Some("r1".into()) };
		let h = classify(&Observation::Missing, &open, 1000, 10, None);
		assert_eq!((h.state, h.since_ms), (HealthState::Unknown, 1000));
	}

	#[test]
	fn every_chunk_size_and_a_short_window_give_the_same_answer() {
		for name in ["cyber_policy.jsonl", "normal.jsonl", "truncated.jsonl", "errored.jsonl"] {
			let whole = scan_last_turn(&fixture(name), TAIL_CHUNK, TAIL_MAX).unwrap();
			for chunk in [1, 2, 7, 64, 100, 333, 4096] {
				assert_eq!(scan_last_turn(&fixture(name), chunk, TAIL_MAX).unwrap(), whole, "{name} chunk {chunk}");
			}
		}
		// A window that ends before any turn end sees none.
		assert_eq!(scan_last_turn(&fixture("cyber_policy.jsonl"), 64, 40).unwrap(), LastTurn::NotSeen);
	}

	#[test]
	fn a_huge_line_is_skipped_without_being_held() {
		let dir = std::env::temp_dir().join(format!("chatd-health-{}-{}", std::process::id(), uuid::Uuid::new_v4()));
		std::fs::create_dir_all(&dir).unwrap();
		let p = dir.join("big.jsonl");
		let mut text = std::fs::read_to_string(fixture("cyber_policy.jsonl")).unwrap();
		text.push_str(&format!("{{\"type\":\"response_item\",\"payload\":{{\"output\":\"{}\"}}}}\n", "x".repeat(MAX_LINE + 10)));
		std::fs::write(&p, text).unwrap();
		let t = scan_last_turn(&p, 4096, TAIL_MAX).unwrap();
		assert!(matches!(t, LastTurn::Failed { ref error, .. } if error == "cyber_policy"), "{t:?}");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn the_session_log_is_located_by_its_id() {
		let dir = std::env::temp_dir().join(format!("chatd-health-{}-{}", std::process::id(), uuid::Uuid::new_v4()));
		let day = dir.join("2026/10/19");
		std::fs::create_dir_all(&day).unwrap();
		let s = "01a1543d-04ce-7070-a653-6d2fa85feaa9";
		std::fs::write(day.join(format!("rollout-2026-10-19T07-57-27-{s}.jsonl")), "").unwrap();
		std::fs::write(day.join("rollout-2026-10-19T07-57-27-other.jsonl"), "").unwrap();
		let codex = CodexInspector { sessions: dir.clone() };
		assert_eq!(codex.locate(s), Some(day.join(format!("rollout-2026-10-19T07-57-27-{s}.jsonl"))));
		assert_eq!(codex.locate("04ce-7070"), None, "only the whole id at the end of the name matches");
		let _ = std::fs::remove_dir_all(dir);
	}

	fn found(modified_ms: i64, last_turn: LastTurn) -> Observation {
		Observation::Found { log: "/l".into(), modified_ms, last_turn }
	}

	#[test]
	fn states_are_derived_in_order_filter_error_stall_ok() {
		let minute = 60_000;
		let now = 100 * minute;
		let empty = StallOpen::default();
		let old_open = StallOpen { count: 1, oldest_created_at_ms: Some(now - 40 * minute), oldest_id: Some("req-old".into()) };
		let fresh_open = StallOpen { count: 1, oldest_created_at_ms: Some(now - 5 * minute), oldest_id: Some("req-fresh".into()) };
		let filtered = found(now, LastTurn::Failed { error: "cyber_policy".into(), at_ms: Some(5) });
		let h = classify(&filtered, &empty, now, 30 * minute as u64, None);
		assert_eq!((h.state, h.detail.as_deref(), h.since_ms), (HealthState::Filtered, Some("cyber_policy"), 5));
		let errored = found(0, LastTurn::Failed { error: "other".into(), at_ms: None });
		assert_eq!(classify(&errored, &old_open, now, 1, None).state, HealthState::Errored, "an error wins over a stall");
		let quiet = found(now - 31 * minute, LastTurn::Completed { at_ms: None });
		let stalled = classify(&quiet, &old_open, now, 30 * minute as u64, None);
		assert_eq!((stalled.state, stalled.since_ms), (HealthState::Stalled, now - 31 * minute));
		let very_quiet = found(now - 90 * minute, LastTurn::Completed { at_ms: None });
		let stalled_since_req = classify(&very_quiet, &old_open, now, 30 * minute as u64, None);
		assert_eq!(
			(stalled_since_req.state, stalled_since_req.since_ms),
			(HealthState::Stalled, now - 40 * minute),
			"since_ms is max(modified_ms, oldest_created_at_ms)"
		);
		assert_eq!(
			classify(&very_quiet, &fresh_open, now, 30 * minute as u64, None).state,
			HealthState::Ok,
			"a fresh request still in grace does not stall an idle peer"
		);
		assert_eq!(classify(&quiet, &empty, now, 30 * minute as u64, None).state, HealthState::Ok, "quiet with nothing to answer is fine");
		let recent = found(now - 29 * minute, LastTurn::NotSeen);
		let ok = classify(&recent, &old_open, now, 30 * minute as u64, None);
		assert_eq!((ok.state, ok.since_ms), (HealthState::Ok, now));
		let later = classify(&recent, &old_open, now + 5, 30 * minute as u64, Some(&ok));
		assert_eq!(later.since_ms, now, "an unchanged state keeps its start");
	}

	#[test]
	fn only_changes_are_reported_and_a_first_ok_is_silent() {
		let r = |state, detail: Option<&str>| Record { state, detail: detail.map(str::to_string) };
		assert!(!should_report(None, &r(HealthState::Ok, None)));
		assert!(should_report(None, &r(HealthState::Filtered, Some("cyber_policy"))));
		assert!(should_report(None, &r(HealthState::Unknown, None)));
		let f = r(HealthState::Filtered, Some("cyber_policy"));
		assert!(!should_report(Some(&f), &f.clone()));
		assert!(should_report(Some(&f), &r(HealthState::Errored, Some("other"))));
		assert!(should_report(Some(&f), &r(HealthState::Ok, None)), "recovery is reported");
	}

	#[test]
	fn scoped_summary_and_body_omit_paths_details_and_foreign_request_ids() {
		let cfg = Config::default();
		let open = StallOpen { count: 2, oldest_created_at_ms: Some(1_000), oldest_id: Some("01a2-secret-req-id".into()) };
		let unreadable = HealthView {
			state: HealthState::Unknown,
			detail: Some("unreadable: /home/user/.codex/sessions/secret.jsonl".into()),
			since_ms: 5_000,
			checked_at_ms: 10_000,
			log: Some("/home/user/.codex/sessions/secret.jsonl".into()),
			log_modified_ms: Some(4_000),
		};
		let prev_unreadable = Record { state: HealthState::Unknown, detail: unreadable.detail.clone() };
		let ok = HealthView {
			state: HealthState::Ok,
			detail: None,
			since_ms: 20_000,
			checked_at_ms: 20_000,
			log: Some("/home/user/.codex/sessions/secret.jsonl".into()),
			log_modified_ms: Some(4_000),
		};
		let rs = scoped_summary("codex", &unreadable, None);
		assert_eq!(rs, "codex UNKNOWN since 1970-01-01T00:00:05Z");
		assert!(!rs.contains("secret.jsonl") && !rs.contains("unreadable"));
		let rec = scoped_summary("codex", &ok, Some(&prev_unreadable));
		assert_eq!(rec, "codex OK since 1970-01-01T00:00:20Z (was UNKNOWN)");
		assert!(!rec.contains("secret.jsonl") && !rec.contains("unreadable"));
		let rb = scoped_body("codex", &unreadable, None, &cfg);
		assert!(!rb.contains("secret.jsonl") && !rb.contains("01a2-secret-req-id") && !rb.contains("open requests"));

		let stalled = HealthView {
			state: HealthState::Stalled,
			detail: None,
			since_ms: 5_000,
			checked_at_ms: 10_000,
			log: Some("/home/user/.codex/sessions/secret.jsonl".into()),
			log_modified_ms: Some(4_000),
		};
		let hb = body("codex", &stalled, None, &open, &cfg);
		assert!(hb.contains("log: /home/user/.codex/sessions/secret.jsonl"), "{hb}");
		assert!(hb.contains("open requests addressed to codex (window 24h, unannotated): 2"), "{hb}");
		assert!(hb.contains("oldest open request: 01a2-secret-req-id"), "{hb}");
		let sb = scoped_body("codex", &stalled, None, &cfg);
		assert!(
			!sb.contains("secret.jsonl")
				&& !sb.contains("01a2-secret-req-id")
				&& !sb.contains("open requests addressed to codex")
				&& !sb.contains("oldest open request"),
			"{sb}"
		);
		let ok_body = body("codex", &ok, Some(&Record { state: HealthState::Stalled, detail: None }), &StallOpen::default(), &cfg);
		assert!(ok_body.contains("does not prove the session resumed activity"), "{ok_body}");
	}

	#[test]
	fn utc_round_trips() {
		assert_eq!(format_utc(0), "1970-01-01T00:00:00Z");
		let ms = parse_utc("2026-10-19T13:16:36.687Z").unwrap();
		assert_eq!(ms, 1_792_415_796_687);
		assert_eq!(format_utc(ms), "2026-10-19T13:16:36Z");
		assert_eq!(parse_utc("2024-02-29T23:59:59+00:00").map(format_utc).as_deref(), Some("2024-02-29T23:59:59Z"));
		assert_eq!(parse_utc("2026-10-19T13:16:36.5Z"), Some(parse_utc("2026-10-19T13:16:36Z").unwrap() + 500));
		for bad in ["", "2026-10-19", "2026-13-01T00:00:00Z", "2026-10-19T13:16:36+02:00", "2026-10-19T13:16:36.x1Z"] {
			assert_eq!(parse_utc(bad), None, "{bad}");
		}
	}
}
