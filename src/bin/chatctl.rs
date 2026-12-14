//! chatctl: the chatd command-line client.

use std::collections::{BTreeSet, HashSet, VecDeque};
use std::io::{self, BufRead, IsTerminal, Read, Write};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, ExitCode, Stdio};
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};

use chatd::client::{Client, ClientError};
use chatd::proto::{BindMode, BulkAction, BulkSpec, ErrorCode, EventView, HealthState, Kind, MessageView, Request, Response, SendReq};
use chatd::store::{HEALTH_CONVERSATION, SYSTEM_SENDER, now_ms};
use chatd::{gate, journal, paths, pending, text};

const EXIT_UNAVAILABLE: u8 = 3;
const EXIT_NOT_FOUND: u8 = 4;
const EXIT_REFUSED: u8 = 5;
const EXIT_TIMEOUT: u8 = 6;
const EXIT_WATCHED: u8 = 7;
const EXIT_RATE_LIMITED: u8 = 8;

#[derive(Parser)]
#[command(name = "chatctl", version, about = "Durable local messages between coding agents")]
struct Cli {
	/// Machine-readable JSON output.
	#[arg(long, global = true)]
	json: bool,
	#[command(subcommand)]
	cmd: Cmd,
}

#[derive(Subcommand)]
enum ConfigCmd {
	Preview,
	Apply {
		#[arg(long)]
		revision: String,
	},
}

#[derive(Subcommand)]
enum Cmd {
	/// Preview or apply add-only changes from the daemon configuration file.
	Config {
		#[command(subcommand)]
		cmd: ConfigCmd,
	},
	/// Store a request or information message.
	Send {
		#[arg(long = "as", alias = "from", env = "CHATD_AS")]
		who: String,
		#[arg(long)]
		to: String,
		#[arg(long)]
		conversation: String,
		#[arg(long, default_value = "request", value_parser = ["request", "info"])]
		kind: String,
		/// Optional. Omit it and chatctl stores a generated key before sending and reuses it when the
		/// same command is re-run, until a receipt is seen. Give one to manage retries yourself.
		#[arg(long)]
		idempotency_key: Option<String>,
		#[arg(long)]
		summary: Option<String>,
		/// Read the body from this file (default: stdin).
		#[arg(long)]
		body_file: Option<PathBuf>,
	},
	/// Store a progress or final reply to a request (goes to the request's sender).
	Reply {
		#[arg(long = "as", env = "CHATD_AS")]
		who: String,
		#[arg(long)]
		to_message: String,
		/// A final reply answers the request; without it the reply is progress.
		#[arg(long)]
		r#final: bool,
		/// Optional; see `send`.
		#[arg(long)]
		idempotency_key: Option<String>,
		#[arg(long)]
		summary: Option<String>,
		#[arg(long)]
		body_file: Option<PathBuf>,
	},
	/// Print a message in full. Does not acknowledge it.
	Receive {
		#[arg(long = "as", env = "CHATD_AS")]
		who: String,
		#[arg(long)]
		id: String,
	},
	/// Print a message in full, then acknowledge it (receive + ack). The body is written and
	/// flushed first, so a failed write never marks an unseen message received.
	Take {
		#[arg(long = "as", env = "CHATD_AS")]
		who: String,
		#[arg(long)]
		id: String,
	},
	/// Acknowledge receipt (not an answer).
	Ack {
		#[arg(long = "as", env = "CHATD_AS")]
		who: String,
		#[arg(required_unless_present = "before_seq", conflicts_with_all = ["before_seq", "from", "conversation", "kind", "revision"])]
		ids: Vec<String>,
		#[arg(long)]
		before_seq: Option<i64>,
		#[arg(long = "from", requires = "before_seq")]
		from: Option<String>,
		#[arg(long, requires = "before_seq")]
		conversation: Option<String>,
		#[arg(long, requires = "before_seq", value_parser = ["request", "info", "progress", "final"])]
		kind: Option<String>,
		#[arg(long, requires = "before_seq")]
		revision: Option<String>,
	},
	/// Retire one sender-owned unanswered request (`--id`), or preview/apply bulk retirement (`--before-seq`).
	Retire {
		#[arg(long = "as", env = "CHATD_AS")]
		who: String,
		/// Single request ID to retire immediately (mutually exclusive with bulk `--before-seq`).
		#[arg(long, required_unless_present = "before_seq", conflicts_with_all = ["before_seq", "to", "conversation", "revision"])]
		id: Option<String>,
		#[arg(long, required_unless_present = "id")]
		before_seq: Option<i64>,
		#[arg(long, requires = "before_seq")]
		to: Option<String>,
		#[arg(long, requires = "before_seq")]
		conversation: Option<String>,
		#[arg(long)]
		reason: String,
		#[arg(long, requires = "before_seq")]
		revision: Option<String>,
	},
	/// Wait for a message; use --full --take --wake-on request,final for a context batch.
	Wait {
		/// Comma-separated kinds that trigger output (request, info, progress, final, or all).
		/// Other kinds stay unread until shown as bounded context after a selected message.
		#[arg(long, value_parser = parse_wake_kinds)]
		wake_on: Option<WakeKinds>,
		#[arg(long = "as", env = "CHATD_AS")]
		who: String,
		/// Conversation(s) to watch (comma-separated and/or repeated). Unless `--no-health` is
		/// passed, eligible participants also receive daemon `health` notices.
		#[arg(long)]
		conversation: Vec<String>,
		/// Disable implicit `health` addition on conversation-filtered watches and disable the
		/// special `chatd`/`health` wake bypass of `--wake-on`.
		#[arg(long)]
		no_health: bool,
		/// Seconds; exit status 6 on expiry. Default 1800, or unbounded with --follow (0 also means
		/// unbounded with --follow).
		#[arg(long)]
		timeout: Option<u64>,
		/// Print every unacknowledged and new message (once per id per connection) until the timeout.
		#[arg(long)]
		follow: bool,
		/// Refuse to start (exit 7) if another watcher of this participant overlaps this one.
		#[arg(long)]
		exclusive: bool,
		/// Print one compact JSON line per message with its body (id, seq, from, conversation, kind,
		/// reply_to, summary, truncated, body_bytes, body) instead of a notification line, so no
		/// follow-up `receive` is needed. The whole line is kept within --max-line bytes: a longer body is
		/// cut and `truncated` is set (it comes before the body, so a consumer that cuts the tail still
		/// sees it); fetch the rest with `chatctl take --as X --id ID`.
		#[arg(long)]
		full: bool,
		/// With --full: acknowledge each message only after its line has been written and flushed, and
		/// only when it was shown whole (a truncated message stays unacknowledged for an explicit `take`).
		/// Without it nothing is acknowledged and a reconnect replays unacknowledged messages.
		#[arg(long, requires = "full")]
		take: bool,
		/// Ignore unacknowledged messages with seq <= SEQ (matches `log --since` strictly-greater
		/// semantics). Skipped messages are never printed, held as context, or acknowledged.
		#[arg(long, value_parser = clap::value_parser!(i64).range(0..), conflicts_with = "new_only")]
		since: Option<i64>,
		/// Skip the initial unacknowledged backlog and wait only for messages stored after the
		/// first snapshot boundary. On reconnect, the initial boundary is preserved so messages
		/// stored during a disconnect are still delivered.
		#[arg(long, conflicts_with = "since")]
		new_only: bool,
		/// With --full: the longest line to print, in bytes. Claude Code's Monitor shows 500 characters per
		/// event and cuts the rest, hence the default.
		#[arg(long, requires = "full", default_value_t = 480, value_parser = clap::value_parser!(u32).range(300..=65536))]
		max_line: u32,
	},
	/// Stream this participant's events as JSON lines (server-pushed; resumable).
	Watch {
		#[arg(long = "as", env = "CHATD_AS")]
		who: String,
		/// Conversation(s) to watch (comma-separated and/or repeated).
		#[arg(long)]
		conversation: Vec<String>,
		/// Also include daemon `health` notices in a conversation-filtered watch (if allowed).
		#[arg(long, requires = "conversation")]
		include_health: bool,
		#[arg(long)]
		resume_token: Option<String>,
		#[arg(long, default_value_t = 1800)]
		timeout: u64,
		/// Refuse to start (exit 7) if another watcher of this participant overlaps this one.
		#[arg(long)]
		exclusive: bool,
	},
	/// Explicitly retire a request in favor of a newer request in the same conversation.
	Supersede {
		#[arg(long = "as")]
		who: String,
		#[arg(long)]
		id: String,
		#[arg(long)]
		by: String,
		#[arg(long)]
		reason: String,
	},
	/// Explicitly classify a sender-owned request as a rehearsal (retains history).
	Rehearsal {
		#[arg(long = "as")]
		who: String,
		#[arg(long)]
		id: String,
		#[arg(long)]
		reason: String,
	},
	/// Unacknowledged messages, unanswered requests, submissions, endpoints and watchers.
	Status {
		/// Concise active request view; never hides unfinished work just because it is old.
		#[arg(long)]
		current: bool,
		/// Include final, superseded and explicitly classified rehearsal requests (with --current).
		#[arg(long, requires = "current")]
		history: bool,
		/// Continue current work with its opaque snapshot/activity cursor.
		#[arg(long, requires = "current")]
		after: Option<String>,
		#[arg(long = "as")]
		who: Option<String>,
		#[arg(long)]
		conversation: Option<String>,
		/// Items per list (at most 200); totals and continuation cursors are always shown.
		#[arg(long, default_value_t = 50)]
		limit: u32,
		#[arg(long)]
		unacknowledged_after: Option<i64>,
		#[arg(long)]
		unanswered_after: Option<i64>,
	},
	/// The directory: each participant's product and tier, how it is reached, and whether a delivery path is in place.
	Peers {
		#[arg(long = "as")]
		who: Option<String>,
	},
	/// The durable event log.
	Log {
		#[arg(long = "as")]
		who: Option<String>,
		#[arg(long)]
		conversation: Option<String>,
		#[arg(long)]
		since: Option<i64>,
		#[arg(long, default_value_t = 100)]
		limit: u32,
	},
	/// Find a receipt by sender and idempotency key (after a lost receipt).
	Lookup {
		#[arg(long)]
		sender: String,
		#[arg(long)]
		idempotency_key: String,
	},
	/// Print a fresh random idempotency key (local; contacts nothing).
	NewKey,
	/// Delivery endpoints.
	Endpoint {
		#[command(subcommand)]
		cmd: EndpointCmd,
	},
	/// Explicitly allow new submission attempts for a message (past uncertain or fenced attempts).
	Redeliver { id: String },
	/// Consistent online backup of the store to a new file.
	Backup { path: PathBuf },
	/// Import the old Markdown bridge files as inert history.
	ImportLegacy {
		#[arg(long)]
		dry_run: bool,
		#[arg(required = true)]
		paths: Vec<PathBuf>,
	},
	/// Daemon health.
	Health,
	/// Forced-command gate for SSH visitor keys (`authorized_keys` `command="chatctl ssh-gate --as <P>"`).
	SshGate {
		#[arg(long = "as")]
		who: String,
	},
	/// The daemon's journal, one colour per sender (claude orange, codex electric blue).
	Journal {
		#[arg(short, long)]
		follow: bool,
		#[arg(short = 'n', long, default_value_t = 50)]
		lines: u32,
		#[arg(long)]
		no_color: bool,
		/// Read `journalctl -o json` lines from stdin instead of running journalctl.
		#[arg(long)]
		stdin: bool,
		/// The systemd user unit to read.
		#[arg(long, default_value = "chatd.service")]
		unit: String,
	},
}

#[derive(Subcommand)]
enum EndpointCmd {
	/// Bind a participant to its queue adapter: `<exe> queue --thread <session> --message <line>`.
	Register {
		#[arg(long = "as")]
		who: String,
		#[arg(long)]
		session: String,
		#[arg(long)]
		exe: PathBuf,
		/// Authorize replacing a different binding without a generation precondition.
		#[arg(long, conflicts_with = "replace_generation")]
		replace: bool,
		/// Replace only if the current binding still has this positive generation.
		#[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
		replace_generation: Option<i64>,
	},
	/// Remove a participant's endpoint: pushes stop and it pulls (wait, receive, take). Unacknowledged
	/// messages stay in its inbox. Succeeds when there is no endpoint.
	Unregister {
		#[arg(long = "as")]
		who: String,
	},
}

fn body(file: &Option<PathBuf>) -> Result<String, String> {
	match file {
		Some(p) => std::fs::read_to_string(p).map_err(|e| format!("{}: {e}", p.display())),
		None => {
			let mut s = String::new();
			io::stdin().read_to_string(&mut s).map_err(|e| format!("stdin: {e}"))?;
			Ok(s)
		}
	}
}

fn connect(timeout: Option<Duration>) -> Result<Client, ExitCode> {
	Client::connect(&paths::socket_path(), timeout).map_err(|e| {
		eprintln!("chatctl: {e}");
		ExitCode::from(EXIT_UNAVAILABLE)
	})
}

fn call(req: Request) -> Result<Response, ExitCode> {
	let mut c = connect(Some(Duration::from_secs(60)))?;
	let guarded_registration = matches!(req, Request::EndpointBind { .. });
	let scoped_log = matches!(req, Request::LogScoped { .. });
	let single_retire = matches!(req, Request::Retire { .. });
	match c.call(req) {
		Ok(Response::Error { code, message }) => {
			if guarded_registration
				&& code == ErrorCode::BadRequest
				&& message.starts_with("unreadable frame: unknown variant `endpoint_bind`, expected ")
			{
				eprintln!("chatctl: chatd predates guarded registration; restart chatd on the new binary");
				return Err(ExitCode::from(EXIT_REFUSED));
			}
			if scoped_log
				&& code == ErrorCode::BadRequest
				&& message.starts_with("unreadable frame: unknown variant `log_scoped`, expected ")
			{
				eprintln!("chatctl: chatd predates scoped log reads; restart chatd on the new binary");
				return Err(ExitCode::from(EXIT_REFUSED));
			}
			if single_retire
				&& code == ErrorCode::BadRequest
				&& message.starts_with("unreadable frame: unknown variant `retire`, expected ")
			{
				eprintln!("chatctl: chatd predates single-request retirement; restart chatd on the new binary");
				return Err(ExitCode::from(EXIT_REFUSED));
			}
			eprintln!("chatctl: {code:?}: {message}");
			Err(ExitCode::from(match code {
				ErrorCode::NotFound => EXIT_NOT_FOUND,
				ErrorCode::Unavailable => EXIT_UNAVAILABLE,
				ErrorCode::RateLimited => EXIT_RATE_LIMITED,
				_ => EXIT_REFUSED,
			}))
		}
		Ok(r) => Ok(r),
		Err(e @ ClientError::Unavailable(_)) => {
			eprintln!("chatctl: {e}");
			Err(ExitCode::from(EXIT_UNAVAILABLE))
		}
		Err(e) => {
			eprintln!("chatctl: {e} (the result is unknown; retry with the same idempotency key)");
			Err(ExitCode::from(EXIT_UNAVAILABLE))
		}
	}
}

/// An explicit key is used as given. Otherwise a key is stored (or reused) under the request's
/// identity before anything is sent; the returned record is cleared once a receipt is seen.
fn resolve_key(explicit: Option<String>, f: &pending::Fields) -> Result<(String, Option<(PathBuf, String)>), ExitCode> {
	if let Some(k) = explicit {
		return Ok((k, None));
	}
	let dir = paths::pending_dir();
	let id = pending::identity(f);
	match pending::key_for(&dir, &id) {
		Ok((key, reused)) => {
			if reused {
				eprintln!("chatctl: reusing the pending key for this identical request (a previous attempt may have been sent)");
			}
			Ok((key, Some((dir, id))))
		}
		Err(e) => {
			eprintln!("chatctl: cannot store a pending key ({e}); nothing was sent. Pass --idempotency-key to manage it yourself");
			Err(ExitCode::from(EXIT_REFUSED))
		}
	}
}

/// The receipt line (or JSON), written and flushed with failures reported, so a pending key is only
/// cleared after the caller really has the receipt.
fn print_receipt(r: &chatd::proto::Receipt, json: bool) -> io::Result<()> {
	let mut out = if json {
		serde_json::to_string_pretty(r).unwrap_or_default()
	} else {
		format!("{} (seq {}, key {}{})", r.id, r.seq, r.idempotency_key, if r.duplicate { ", already stored" } else { "" })
	};
	out.push('\n');
	let mut stdout = io::stdout().lock();
	stdout.write_all(out.as_bytes())?;
	stdout.flush()?;
	if !json && let Some(delivery) = &r.delivery {
		eprintln!("chatctl: delivery: {}", delivery.text);
	}
	if let Some(w) = &r.warning {
		eprintln!("chatctl: warning: {w}");
	}
	Ok(())
}

/// `FILTERED (cyber_policy)` with how long it has lasted, or `-` when the participant is not inspected.
fn health_cell(p: &chatd::proto::ParticipantView) -> String {
	match &p.health {
		Some(h) if h.state == HealthState::Ok => "OK".into(),
		Some(h) => format!("{} {}", h.label(), age(now_ms() - h.since_ms)),
		None => "-".into(),
	}
}

/// Print the receipt, and only then forget the pending key. If the receipt cannot be written the
/// message may be stored: keep the key, so the identical command retried stores it once.
fn deliver_receipt(r: &chatd::proto::Receipt, json: bool, pending: Option<(PathBuf, String)>) -> Result<(), ExitCode> {
	match print_receipt(r, json) {
		Ok(()) => {
			settle(pending);
			Ok(())
		}
		Err(e) => {
			eprintln!(
				"chatctl: could not write the receipt ({e}); the message may be stored as {} (key {}); re-run the same command to confirm",
				r.id, r.idempotency_key
			);
			Err(ExitCode::FAILURE)
		}
	}
}

fn settle(pending: Option<(PathBuf, String)>) {
	if let Some((dir, id)) = pending {
		pending::clear(&dir, &id);
	}
}

fn print_json<T: serde::Serialize>(v: &T) {
	println!("{}", serde_json::to_string_pretty(v).unwrap_or_default());
}

fn print_message(m: &MessageView, json: bool) -> io::Result<()> {
	let mut out = String::new();
	if json {
		out.push_str(&serde_json::to_string_pretty(m).unwrap_or_default());
		out.push('\n');
	} else {
		out.push_str(&format!("id:           {}\n", m.id));
		out.push_str(&format!("from -> to:   {} -> {}\n", m.sender, m.recipient));
		out.push_str(&format!("conversation: {}  kind: {}  seq: {}\n", m.conversation, m.kind.as_str(), m.seq));
		if let Some(r) = &m.reply_to {
			out.push_str(&format!("reply to:     {r}\n"));
		}
		out.push_str(&format!("received:     {}\n", if m.received_at_ms.is_some() { "acknowledged" } else { "not acknowledged" }));
		if let Some(a) = &m.answered_by {
			out.push_str(&format!("answered by:  {a}\n"));
		}
		out.push_str(&format!("summary:      {}\n---\n", m.summary));
		out.push_str(m.body.as_deref().unwrap_or_default());
		out.push('\n');
	}
	let mut stdout = io::stdout().lock();
	stdout.write_all(out.as_bytes())?;
	stdout.flush()
}

fn age(ms: i64) -> String {
	let s = ms / 1000;
	if s < 120 {
		format!("{s}s")
	} else if s < 7200 {
		format!("{}m", s / 60)
	} else {
		format!("{}h", s / 3600)
	}
}

fn view_from_event(ev: &EventView, me: &str) -> Option<MessageView> {
	if ev.kind != "message_stored" {
		return None;
	}
	let d = &ev.detail;
	Some(MessageView {
		id: ev.message_id.clone()?,
		seq: ev.seq,
		conversation: ev.conversation.clone().unwrap_or_default(),
		sender: d.get("sender")?.as_str()?.to_string(),
		recipient: me.to_string(),
		kind: Kind::parse(d.get("kind")?.as_str()?)?,
		reply_to: d.get("reply_to").and_then(|v| v.as_str()).map(str::to_string),
		summary: d.get("summary").and_then(|v| v.as_str()).unwrap_or("").to_string(),
		created_at_ms: ev.at_ms,
		idempotency_key: String::new(),
		body: None,
		received_at_ms: None,
		answered_by: None,
	})
}

fn emit(line: &str) {
	let mut out = io::stdout().lock();
	let _ = writeln!(out, "{line}");
	let _ = out.flush();
}

/// How `wait` reports a message: notification line, compact MessageView JSON line, or full body JSON line.
#[derive(Clone, Copy)]
enum Announce {
	Line,
	Json,
	Full { take: bool, max_line: usize },
}

/// The longest prefix of `s` that is at most `max` bytes and ends on a character boundary.
fn cut(s: &str, max: usize) -> &str {
	let mut end = max.min(s.len());
	while !s.is_char_boundary(end) {
		end -= 1;
	}
	&s[..end]
}

/// Field order matters: a consumer that cuts a line cuts its tail, so everything that says how to read
/// the message comes before the body.
#[derive(serde::Serialize)]
struct FullLine<'a> {
	id: &'a str,
	seq: i64,
	from: &'a str,
	conversation: &'a str,
	kind: &'a str,
	#[serde(skip_serializing_if = "Option::is_none")]
	reply_to: Option<&'a str>,
	summary: &'a str,
	truncated: bool,
	#[serde(skip_serializing_if = "Option::is_none")]
	error: Option<&'a str>,
	body_bytes: Option<usize>,
	/// None when the body could not be fetched (see `error`).
	body: Option<&'a str>,
}

/// The line for `m` within `max_line` bytes, and whether the BODY was cut to fit. The summary (up to 160
/// characters, by default a prefix of the body) is shown to at most 100 characters and is not part of
/// that: `truncated` says whether the message itself was seen whole, and decides whether `--take` may ack. The body shrinks until
/// the whole serialized line (escaping included) fits; if even an empty body does not fit, the line is
/// returned as is with `truncated` set.
fn fit(m: &MessageView, error: Option<&str>, body: Option<&str>, max_line: usize) -> (String, bool) {
	let summary = cut(&m.summary, 100);
	let make = |text: Option<&str>, truncated: bool| {
		let line = FullLine {
			id: &m.id,
			seq: m.seq,
			from: &m.sender,
			conversation: &m.conversation,
			kind: m.kind.as_str(),
			reply_to: m.reply_to.as_deref(),
			summary,
			truncated,
			error,
			body_bytes: body.map(str::len),
			body: text,
		};
		serde_json::to_string(&line).unwrap_or_default()
	};
	let Some(b) = body else { return (make(None, false), false) };
	let whole = make(Some(b), false);
	if whole.len() <= max_line {
		return (whole, false);
	}
	let mut keep = cut(b, max_line).to_string();
	loop {
		let line = make(Some(&keep), true);
		if line.len() <= max_line || keep.is_empty() {
			return (line, true);
		}
		// Escaping can grow one character up to six bytes, so shed a sixth of the excess at least.
		let shed = (line.len() - max_line).div_ceil(6).max(1);
		keep = cut(&keep, keep.len().saturating_sub(shed)).to_string();
	}
}

/// A message's body, fetched over its own short connection (the watch connection is a stream).
fn fetch(who: &str, id: &str) -> Result<MessageView, String> {
	let mut c = Client::connect(&paths::socket_path(), Some(Duration::from_secs(30))).map_err(|e| e.to_string())?;
	match c.call(Request::Receive { as_: who.to_string(), id: id.to_string() }) {
		Ok(Response::Message(m)) => Ok(m),
		Ok(Response::Error { code, message }) => Err(format!("{code:?}: {message}")),
		Ok(_) => Err("unexpected response".into()),
		Err(e) => Err(e.to_string()),
	}
}

/// Report one message. Returns an exit code only when the output itself is broken: then nothing more
/// is printed or acknowledged. In `--take` mode the acknowledgement follows a successful flush and
/// only when the body was fetched and shown whole: a message that was cut, or whose body could not be
/// fetched, stays unacknowledged. An acknowledgement whose result is unknown (the response may have been
/// lost after the commit) is reported and the message may replay: delivery is at-least-once.
fn announce(who: &str, m: &MessageView, mode: Announce) -> Option<ExitCode> {
	let Announce::Full { take, max_line } = mode else {
		let line = match mode {
			Announce::Line => text::notification(m, who, now_ms()),
			Announce::Json => serde_json::to_string(m).unwrap_or_default(),
			Announce::Full { .. } => unreachable!(),
		};
		let mut out = io::stdout().lock();
		return match writeln!(out, "{line}").and_then(|()| out.flush()) {
			Ok(()) => None,
			Err(e) => {
				eprintln!("chatctl: could not write the message ({e}); not acknowledged");
				Some(ExitCode::FAILURE)
			}
		};
	};
	let fetched = fetch(who, &m.id);
	let (body, error) = match &fetched {
		Ok(full) => (full.body.as_deref(), None),
		Err(e) => (None, Some(e.as_str())),
	};
	let (mut out, truncated) = fit(m, error, body, max_line);
	out.push('\n');
	let written = {
		let mut stdout = io::stdout().lock();
		stdout.write_all(out.as_bytes()).and_then(|()| stdout.flush())
	};
	if let Err(e) = written {
		eprintln!("chatctl: could not write the message ({e}); not acknowledged");
		return Some(ExitCode::FAILURE);
	}
	if take
		&& fetched.is_ok()
		&& !truncated
		&& let Err(e) = call_quiet(Request::Ack { as_: who.to_string(), ids: vec![m.id.clone()] })
	{
		eprintln!("chatctl: could not confirm the acknowledgement of {} ({e}); it may replay, check `chatctl status`", m.id);
	}
	None
}

fn call_quiet(req: Request) -> Result<(), String> {
	let mut c = Client::connect(&paths::socket_path(), Some(Duration::from_secs(30))).map_err(|e| e.to_string())?;
	match c.call(req) {
		Ok(Response::Error { code, message }) => Err(format!("{code:?}: {message}")),
		Ok(_) => Ok(()),
		Err(e) => Err(e.to_string()),
	}
}

/// Seconds a `wait` lasts; `None` is no deadline. Follow mode with no timeout (or 0) is unbounded.
fn wait_seconds(timeout: Option<u64>, follow: bool) -> Option<u64> {
	const DEFAULT: u64 = 1800;
	match timeout {
		None if follow => None,
		Some(0) if follow => None,
		None => Some(DEFAULT),
		Some(n) => Some(n),
	}
}

/// What a watch learned about other watchers of the same participant. Warns once per process; with
/// `--exclusive`, a daemon that did not report the count predates the option and cannot be trusted
/// to have enforced it, so the watch is refused rather than silently unprotected.
fn check_watchers(who: &str, others: Option<u32>, exclusive: bool, warned: &mut bool) -> Option<ExitCode> {
	match others {
		None if exclusive => {
			eprintln!(
				"chatctl: this chatd predates --exclusive and did not enforce it; restart chatd to pick up the new binary. Refusing to run unprotected"
			);
			Some(ExitCode::from(EXIT_REFUSED))
		}
		Some(n) if n > 0 && !*warned => {
			*warned = true;
			eprintln!(
				"chatctl: warning: {n} other watcher(s) for {who} overlap this one; every watcher prints each notification (use --exclusive to refuse duplicates)"
			);
			None
		}
		_ => None,
	}
}

/// Time left before `deadline`; an absent deadline never runs out (a slice longer than any wait step).
fn left(deadline: Option<Instant>) -> Duration {
	deadline.map_or(Duration::from_secs(u32::MAX as u64), |d| d.saturating_duration_since(Instant::now()))
}

/// A CLI policy only: the daemon continues streaming the complete inbox.
#[derive(Clone, Debug)]
struct WakeKinds(Vec<Kind>);

fn parse_wake_kinds(value: &str) -> Result<WakeKinds, String> {
	let mut kinds = Vec::new();
	for token in value.split(',') {
		if token == "all" {
			kinds.extend(Kind::ALL);
		} else {
			kinds.push(
				Kind::parse(token).ok_or_else(|| format!("invalid wake kind {token:?}; use request, info, progress, final, or all"))?,
			);
		}
	}
	kinds.sort_by_key(|k| Kind::ALL.iter().position(|v| v == k).unwrap());
	kinds.dedup();
	Ok(WakeKinds(kinds))
}

const HELD_CONTEXT_CAP: usize = 20;

#[derive(Default)]
struct HeldContext {
	messages: VecDeque<MessageView>,
	overflow: bool,
}

impl HeldContext {
	fn hold(&mut self, message: MessageView) {
		if self.messages.len() < HELD_CONTEXT_CAP {
			self.messages.push_back(message);
		} else {
			self.overflow = true;
		}
	}

	fn batch(&mut self, selected: MessageView) -> Vec<MessageView> {
		let boundary = selected.seq;
		let mut batch = vec![selected];
		while self.messages.front().is_some_and(|m| m.seq < boundary) {
			batch.push(self.messages.pop_front().unwrap());
		}
		batch
	}
}

/// Check between announcements; an already-started fetch/write/ack retains its existing semantics.
fn announce_before_deadline(
	batch: &[MessageView],
	mut expired: impl FnMut() -> bool,
	mut output: impl FnMut(&MessageView) -> Option<ExitCode>,
) -> Option<ExitCode> {
	for message in batch {
		if expired() {
			eprintln!("chatctl: timeout");
			return Some(ExitCode::from(EXIT_TIMEOUT));
		}
		if let Some(code) = output(message) {
			return Some(code);
		}
	}
	None
}

fn announce_context(
	who: &str,
	selected: MessageView,
	held: &mut HeldContext,
	mode: Announce,
	deadline: Option<Instant>,
) -> Option<ExitCode> {
	if held.overflow {
		eprintln!("chatctl: more held messages may remain: chatctl status --as {who}");
	}
	announce_before_deadline(&held.batch(selected), || left(deadline).is_zero(), |m| announce(who, m, mode))
}

/// True when a message at `seq` is below the active sequence floor (or `--new-only` has not yet
/// observed the initial `SnapshotBegin.head_seq`).
fn skipped_by_floor(seq: i64, floor: Option<i64>, new_only: bool) -> bool {
	match floor {
		Some(f) => seq <= f,
		None => new_only,
	}
}

/// Splits comma-separated and/or repeated `--conversation` arguments into a normalized unique list,
/// rejecting empty segments.
fn parse_conversations(raw: &[String]) -> Result<Vec<String>, String> {
	let mut set = BTreeSet::new();
	for item in raw {
		for part in item.split(',') {
			if part.is_empty() {
				return Err(format!("invalid --conversation value {item:?}: empty conversation name"));
			}
			set.insert(part.to_owned());
		}
	}
	Ok(set.into_iter().collect())
}

fn build_watch_request(
	who: &str,
	conversations: &[String],
	include_health: bool,
	resume_token: Option<String>,
	exclusive: bool,
) -> (Request, bool) {
	if conversations.is_empty() {
		(Request::Watch { as_: who.to_string(), conversation: None, resume_token, exclusive }, false)
	} else if conversations.len() == 1 && !include_health {
		(Request::Watch { as_: who.to_string(), conversation: Some(conversations[0].clone()), resume_token, exclusive }, false)
	} else {
		(Request::WatchSet { as_: who.to_string(), conversations: conversations.to_vec(), include_health, resume_token, exclusive }, true)
	}
}

fn is_unknown_watch_set(code: ErrorCode, message: &str) -> bool {
	code == ErrorCode::BadRequest && message.starts_with("unreadable frame: unknown variant `watch_set`, expected ")
}

/// Shared wake-selection predicate across snapshot pages and live events (applied after sequence
/// floor filtering and deduplication). Unless `--no-health` is set, daemon notices from `chatd` in
/// conversation `health` always select immediately even when `--wake-on` excludes `info`.
fn is_selected(m: &MessageView, wake_on: Option<&WakeKinds>, no_health: bool) -> bool {
	if !no_health && m.sender == SYSTEM_SENDER && m.conversation == HEALTH_CONVERSATION {
		return true;
	}
	wake_on.is_none_or(|kinds| kinds.0.contains(&m.kind))
}

/// Reconnect within the absolute deadline; only --full --take acknowledges complete output.
#[allow(clippy::too_many_arguments)]
fn wait(
	who: &str,
	conversations: &[String],
	no_health: bool,
	timeout: Option<u64>,
	follow: bool,
	exclusive: bool,
	mode: Announce,
	wake_on: Option<WakeKinds>,
	since: Option<i64>,
	new_only: bool,
) -> ExitCode {
	let filtered = wake_on.filter(|k| k.0.len() != Kind::ALL.len());
	let mut warned = false;
	let deadline = wait_seconds(timeout, follow).map(|n| Instant::now() + Duration::from_secs(n));
	let mut connected_once = false;
	let mut floor = since;
	loop {
		let remaining = left(deadline);
		if remaining.is_zero() {
			break;
		}
		let mut c = match Client::connect(&paths::socket_path(), Some(remaining.min(Duration::from_secs(35)))) {
			Ok(c) => c,
			Err(ClientError::Unavailable(e)) if connected_once || follow => {
				eprintln!("chatctl: chatd unreachable ({e}); retrying");
				std::thread::sleep(Duration::from_secs(1).min(remaining));
				continue;
			}
			Err(e) => {
				eprintln!("chatctl: {e}");
				return ExitCode::from(EXIT_UNAVAILABLE);
			}
		};
		let (req, used_watch_set) = build_watch_request(who, conversations, !no_health, None, exclusive);
		if let Err(e) = c.send(req) {
			eprintln!("chatctl: {e}");
			std::thread::sleep(Duration::from_secs(1).min(remaining));
			continue;
		}
		let mut emitted: HashSet<String> = HashSet::new();
		let mut held = HeldContext::default();
		let mut selected_snapshot = Vec::new();
		loop {
			let remaining = left(deadline);
			if remaining.is_zero() {
				break;
			}
			let _ = c.set_read_timeout(Some(remaining.min(Duration::from_secs(35))));
			match c.recv() {
				Ok(Response::SnapshotBegin { head_seq, resynchronized, other_watchers, .. }) => {
					if let Some(code) = check_watchers(who, other_watchers, exclusive, &mut warned) {
						return code;
					}
					connected_once = true;
					if new_only && floor.is_none() {
						floor = Some(head_seq);
					}
					if let Some(r) = resynchronized {
						eprintln!(
							"chatctl: resynchronized: {r}; the inbox below is authoritative; refetch `chatctl status` for submissions and unanswered requests"
						);
					}
				}
				Ok(Response::SnapshotPage { unacknowledged }) => {
					for m in unacknowledged {
						if skipped_by_floor(m.seq, floor, new_only) || !emitted.insert(m.id.clone()) {
							continue;
						}
						if let Some(kinds) = &filtered {
							if is_selected(&m, Some(kinds), no_health) {
								if follow || selected_snapshot.is_empty() {
									selected_snapshot.push(m);
								}
							} else {
								held.hold(m);
							}
						} else {
							if let Some(code) = announce_before_deadline(&[m], || left(deadline).is_zero(), |m| announce(who, m, mode)) {
								return code;
							}
							if !follow {
								return ExitCode::SUCCESS;
							}
						}
					}
				}
				Ok(Response::SnapshotEnd { .. }) => {
					for m in selected_snapshot.drain(..) {
						if let Some(code) = announce_context(who, m, &mut held, mode, deadline) {
							return code;
						}
						if !follow {
							return ExitCode::SUCCESS;
						}
					}
				}
				Ok(Response::Event { event, .. }) => {
					if let Some(m) = view_from_event(&event, who)
						&& !skipped_by_floor(m.seq, floor, new_only)
						&& emitted.insert(m.id.clone())
					{
						if !is_selected(&m, filtered.as_ref(), no_health) {
							held.hold(m);
							continue;
						}
						if let Some(code) = announce_context(who, m, &mut held, mode, deadline) {
							return code;
						}
						if !follow {
							return ExitCode::SUCCESS;
						}
					}
				}
				Ok(Response::Heartbeat { .. }) => {}
				Ok(Response::Error { code, message }) => {
					if used_watch_set && is_unknown_watch_set(code, &message) {
						eprintln!(
							"chatctl: chatd predates multi-conversation/health-inclusive watch; restart chatd on the new binary, or pass --no-health for a single-conversation legacy wait"
						);
						return ExitCode::from(EXIT_REFUSED);
					}
					eprintln!("chatctl: {code:?}: {message}");
					return ExitCode::from(match code {
						ErrorCode::UnknownParticipant | ErrorCode::BadRequest => EXIT_REFUSED,
						ErrorCode::Conflict if exclusive => EXIT_WATCHED,
						_ => EXIT_UNAVAILABLE,
					});
				}
				Ok(_) => {}
				Err(ClientError::Io(e)) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {
					if left(deadline).is_zero() {
						break;
					}
					eprintln!("chatctl: no heartbeat from chatd; reconnecting");
					break;
				}
				Err(e) => {
					eprintln!("chatctl: watch interrupted ({e}); reconnecting");
					std::thread::sleep(Duration::from_millis(500));
					break;
				}
			}
		}
	}
	eprintln!("chatctl: timeout");
	ExitCode::from(EXIT_TIMEOUT)
}

fn watch(who: &str, conversations: &[String], include_health: bool, token: Option<String>, timeout: u64, exclusive: bool) -> ExitCode {
	let mut warned = false;
	let deadline = Instant::now() + Duration::from_secs(timeout);
	let mut c = match connect(Some(Duration::from_secs(35))) {
		Ok(c) => c,
		Err(code) => return code,
	};
	let (req, used_watch_set) = build_watch_request(who, conversations, include_health, token, exclusive);
	if let Err(e) = c.send(req) {
		eprintln!("chatctl: {e}");
		return ExitCode::from(EXIT_UNAVAILABLE);
	}
	loop {
		let remaining = deadline.saturating_duration_since(Instant::now());
		if remaining.is_zero() {
			return ExitCode::from(EXIT_TIMEOUT);
		}
		let _ = c.set_read_timeout(Some(remaining.min(Duration::from_secs(35))));
		match c.recv() {
			Ok(Response::Error { code, message }) => {
				if used_watch_set && is_unknown_watch_set(code, &message) {
					eprintln!("chatctl: chatd predates multi-conversation/health-inclusive watch; restart chatd on the new binary");
					return ExitCode::from(EXIT_REFUSED);
				}
				eprintln!("chatctl: {code:?}: {message}");
				return ExitCode::from(if code == ErrorCode::Conflict && exclusive { EXIT_WATCHED } else { EXIT_REFUSED });
			}
			Ok(r) => {
				if let Response::SnapshotBegin { other_watchers, .. } = &r
					&& let Some(code) = check_watchers(who, *other_watchers, exclusive, &mut warned)
				{
					return code;
				}
				emit(&serde_json::to_string(&r).unwrap_or_default());
			}
			Err(ClientError::Io(e)) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {
				if deadline.saturating_duration_since(Instant::now()).is_zero() {
					return ExitCode::from(EXIT_TIMEOUT);
				}
				eprintln!("chatctl: no heartbeat; resume with the last resume_token");
				return ExitCode::from(EXIT_UNAVAILABLE);
			}
			Err(e) => {
				eprintln!("chatctl: {e}; resume with the last resume_token");
				return ExitCode::from(EXIT_UNAVAILABLE);
			}
		}
	}
}

fn journal_view(follow: bool, lines: u32, no_color: bool, from_stdin: bool, unit: &str) -> ExitCode {
	let color = !no_color && io::stdout().is_terminal();
	emit(journal::HEADER);
	let render = |line: &str| {
		if let Some(s) = journal::colorize(line, color) {
			emit(&s);
		}
	};
	if from_stdin {
		for line in io::stdin().lock().lines().map_while(Result::ok) {
			render(&line);
		}
		return ExitCode::SUCCESS;
	}
	let mut cmd = Command::new("journalctl");
	cmd.args(["--user", "--unit", unit, "--output", "json", "--lines", &lines.to_string()]);
	if follow {
		cmd.arg("--follow");
	} else {
		cmd.arg("--no-pager");
	}
	let mut child = match cmd.stdout(Stdio::piped()).spawn() {
		Ok(c) => c,
		Err(e) => {
			eprintln!("chatctl: journalctl: {e}");
			return ExitCode::from(EXIT_UNAVAILABLE);
		}
	};
	if let Some(out) = child.stdout.take() {
		for line in io::BufReader::new(out).lines().map_while(Result::ok) {
			render(&line);
		}
	}
	let _ = child.wait();
	ExitCode::SUCCESS
}

fn run(cli: Cli) -> Result<(), ExitCode> {
	let json = cli.json;
	match cli.cmd {
		Cmd::Config { cmd } => {
			let req = match cmd {
				ConfigCmd::Preview => Request::ConfigPreview,
				ConfigCmd::Apply { revision } => Request::ConfigApply { revision },
			};
			let response = call(req)?;
			if json {
				print_json(&response);
			} else if let Response::ConfigRefresh { base_revision, candidate_revision, effective_revision, added, applied, no_op } =
				response
			{
				println!(
					"base revision: {base_revision}\ncandidate revision: {candidate_revision}\neffective revision: {effective_revision}"
				);
				if no_op {
					println!("no change: nothing to add");
				} else {
					println!("{}: {}", if applied { "added" } else { "would add" }, added.join(", "));
				}
			} else {
				return Err(ExitCode::FAILURE);
			}
		}

		Cmd::Send { who, to, conversation, kind, idempotency_key, summary, body_file } => {
			let body = body(&body_file).map_err(|e| {
				eprintln!("chatctl: {e}");
				ExitCode::from(EXIT_REFUSED)
			})?;
			let (idempotency_key, pending) = resolve_key(
				idempotency_key,
				&pending::Fields {
					from: &who,
					to: Some(&to),
					conversation: Some(&conversation),
					kind: &kind,
					reply_to: None,
					summary: summary.as_deref(),
					body: &body,
				},
			)?;
			let req = SendReq {
				from: who,
				to: Some(to),
				conversation: Some(conversation),
				kind: Kind::parse(&kind).unwrap(),
				reply_to: None,
				idempotency_key,
				summary,
				body,
			};
			let Response::Stored(r) = call(Request::Send(req))? else { return Err(ExitCode::FAILURE) };
			deliver_receipt(&r, json, pending)?;
		}
		Cmd::Reply { who, to_message, r#final, idempotency_key, summary, body_file } => {
			let body = body(&body_file).map_err(|e| {
				eprintln!("chatctl: {e}");
				ExitCode::from(EXIT_REFUSED)
			})?;
			let kind = if r#final { Kind::Final } else { Kind::Progress };
			let (idempotency_key, pending) = resolve_key(
				idempotency_key,
				&pending::Fields {
					from: &who,
					to: None,
					conversation: None,
					kind: kind.as_str(),
					reply_to: Some(&to_message),
					summary: summary.as_deref(),
					body: &body,
				},
			)?;
			let req = SendReq { from: who, to: None, conversation: None, kind, reply_to: Some(to_message), idempotency_key, summary, body };
			let Response::Stored(r) = call(Request::Send(req))? else { return Err(ExitCode::FAILURE) };
			deliver_receipt(&r, json, pending)?;
		}
		Cmd::Receive { who, id } => {
			let Response::Message(m) = call(Request::Receive { as_: who, id })? else { return Err(ExitCode::FAILURE) };
			print_message(&m, json).map_err(|e| {
				eprintln!("chatctl: {e}");
				ExitCode::FAILURE
			})?;
		}
		Cmd::Take { who, id } => {
			let Response::Message(m) = call(Request::Receive { as_: who.clone(), id: id.clone() })? else { return Err(ExitCode::FAILURE) };
			// Never acknowledge what was not written out: a stdout failure leaves the message unacknowledged.
			print_message(&m, json).map_err(|e| {
				eprintln!("chatctl: could not write the message ({e}); not acknowledged");
				ExitCode::FAILURE
			})?;
			let Response::Acked { acknowledged, already } = call(Request::Ack { as_: who, ids: vec![id] })? else {
				return Err(ExitCode::FAILURE);
			};
			eprintln!("chatctl: acknowledged {} (already {})", acknowledged.len(), already.len());
		}
		Cmd::Retire { who, id, before_seq, to, conversation, reason, revision } => {
			if let Some(id) = id {
				let r = call(Request::Retire { as_: who, id, reason })?;
				if json {
					print_json(&r);
				} else {
					println!("request retired (history retained)");
				}
				return Ok(());
			}
			let before_seq = before_seq.expect("clap requires --id or --before-seq");
			return bulk_command(
				BulkSpec { actor: who, before_seq, peer: to, conversation, action: BulkAction::Retire { reason } },
				revision,
				json,
			);
		}
		Cmd::Ack { who, ids, before_seq, from, conversation, kind, revision } => {
			if let Some(before_seq) = before_seq {
				return bulk_command(
					BulkSpec {
						actor: who,
						before_seq,
						peer: from,
						conversation,
						action: BulkAction::Ack { kind: kind.as_deref().and_then(Kind::parse) },
					},
					revision,
					json,
				);
			}
			let r = call(Request::Ack { as_: who, ids })?;
			if json {
				print_json(&r)
			} else if let Response::Acked { acknowledged, already } = r {
				println!("acknowledged {} (already {})", acknowledged.len(), already.len());
			}
		}
		Cmd::Wait { who, conversation, no_health, timeout, follow, exclusive, full, take, since, new_only, max_line, wake_on } => {
			let conversations = parse_conversations(&conversation).map_err(|e| {
				eprintln!("chatctl: {e}");
				ExitCode::from(EXIT_REFUSED)
			})?;
			let mode = if full {
				Announce::Full { take, max_line: max_line as usize }
			} else if json {
				Announce::Json
			} else {
				Announce::Line
			};
			return match wait(&who, &conversations, no_health, timeout, follow, exclusive, mode, wake_on, since, new_only) {
				c if c == ExitCode::SUCCESS => Ok(()),
				c => Err(c),
			};
		}
		Cmd::Watch { who, conversation, include_health, resume_token, timeout, exclusive } => {
			let conversations = parse_conversations(&conversation).map_err(|e| {
				eprintln!("chatctl: {e}");
				ExitCode::from(EXIT_REFUSED)
			})?;
			return Err(watch(&who, &conversations, include_health, resume_token, timeout, exclusive));
		}
		Cmd::Supersede { who, id, by, reason } => {
			let r = call(Request::Supersede { as_: who, id, by, reason })?;
			if json {
				print_json(&r);
			} else {
				println!("request superseded (history retained)");
			}
		}
		Cmd::Rehearsal { who, id, reason } => {
			let r = call(Request::ClassifyRehearsal { as_: who, id, reason })?;
			if json {
				print_json(&r);
			} else {
				println!("request classified as rehearsal (history retained)");
			}
		}
		Cmd::Status { current, history, after, who, conversation, limit, unacknowledged_after, unanswered_after } => {
			if current {
				let Response::Current(s) = call(Request::Current { as_: who, conversation, limit, after, history })? else {
					return Err(ExitCode::FAILURE);
				};
				if json {
					print_json(&s);
					return Ok(());
				}
				if let Some(broker) = &s.broker_name {
					println!("broker: {broker}");
				}
				println!("endpoints / threads:");
				for e in &s.endpoints {
					println!("  {} session {} generation {}", e.name, e.session, e.generation);
				}
				println!("requests ({} shown of {}):", s.rows.len(), s.total);
				for state in [
					"uncertain-submission",
					"failed-delivery",
					"submission-in-flight",
					"unreceived",
					"received-pending",
					"final",
					"superseded",
					"rehearsal",
					"retired",
				] {
					for r in s.rows.iter().filter(|r| {
						let group = if matches!(r.state.as_str(), "final" | "superseded" | "rehearsal" | "retired") || r.message.received {
							r.state.as_str()
						} else {
							match r.delivery_state.as_deref() {
								Some("uncertain") => "uncertain-submission",
								Some("failed") => "failed-delivery",
								Some("started") => "submission-in-flight",
								_ => r.state.as_str(),
							}
						};
						group == state
					}) {
						let m = &r.message;
						println!("  [{}] {} {}->{} {}: {}", state, m.id, m.sender, m.recipient, m.conversation, m.summary);
						if let Some(submission) = &m.submission {
							println!("    submission: {submission}");
						}
						if let Some(p) = &r.latest_progress {
							println!("    progress {}: {}", p.id, p.summary);
						}
						if let Some(by) = &r.superseded_by {
							println!("    replaced by {by}: {}", text::sanitize_line(r.annotation_reason.as_deref().unwrap_or(""), 1024));
						}
						if r.state == "retired" {
							println!("    retired: {}", text::sanitize_line(r.annotation_reason.as_deref().unwrap_or(""), 1024));
						}
						if let Some(reason) = &r.rehearsal_reason {
							println!("    rehearsal: {}", text::sanitize_line(reason, 1024));
						}
					}
				}
				if let Some(after) = s.next_after {
					println!("more: repeat filters with --after {after}");
				}
				println!("full history: chatctl status --current --history (repeat filters)");
				return Ok(());
			}

			let Response::Status(s) = call(Request::Status { as_: who, conversation, limit, unacknowledged_after, unanswered_after })?
			else {
				return Err(ExitCode::FAILURE);
			};
			if json {
				print_json(&s);
				return Ok(());
			}
			if let Some(broker) = &s.broker_name {
				println!("broker {broker}  store {}  head {}", s.store_id, s.head_seq);
			} else {
				println!("store {}  head {}", s.store_id, s.head_seq);
			}
			println!("unacknowledged ({} shown of {}):", s.unacknowledged.len(), s.unacknowledged_total);
			for l in &s.unacknowledged {
				println!(
					"  {} {}->{} {} {} {}  {}{}",
					l.id,
					l.sender,
					l.recipient,
					l.conversation,
					l.kind.as_str(),
					age(l.age_ms),
					l.summary,
					l.submission.as_ref().map(|x| format!("  [submission: {x}]")).unwrap_or_default()
				);
			}
			if let Some(n) = s.next_unacknowledged_after {
				println!("  … more: chatctl status --unacknowledged-after {n}");
			}
			println!("no final reply recorded in chatd ({} shown of {}):", s.unanswered.len(), s.unanswered_total);
			for l in &s.unanswered {
				println!(
					"  {} {}->{} {} {}  received: {}  {}",
					l.id,
					l.sender,
					l.recipient,
					l.conversation,
					age(l.age_ms),
					if l.received { "yes" } else { "no" },
					l.summary
				);
			}
			if let Some(n) = s.next_unanswered_after {
				println!("  … more: chatctl status --unanswered-after {n}");
			}
			println!(
				"submissions needing attention ({} shown of {}):",
				s.uncertain_or_failed_submissions.len(),
				s.uncertain_or_failed_total
			);
			println!("  omitted {} acknowledged or retired candidates", s.attention_omitted_total);
			for a in &s.uncertain_or_failed_submissions {
				println!(
					"  attempt {} {} -> {} gen {} {}{}",
					a.attempt,
					a.message_id,
					a.endpoint,
					a.generation,
					a.state,
					a.error.as_ref().map(|e| format!(": {e}")).unwrap_or_default()
				);
			}
			println!("endpoints:");
			for e in &s.endpoints {
				println!("  {} session {} gen {} exe {}", e.name, e.session, e.generation, e.exe);
			}
			println!("watchers ({}):", s.watchers.len());
			for w in &s.watchers {
				println!(
					"  {} conversation {} since {} last event {}",
					w.participant,
					w.conversation.as_deref().unwrap_or("*"),
					age(now_ms() - w.connected_at_ms),
					w.last_event_seq
				);
			}
			if let Some(participants) = &s.participants {
				println!("health:");
				for p in participants {
					println!(
						"  {:<12} {}{}",
						p.name,
						health_cell(p),
						p.health.as_ref().map(|h| format!("  (checked {} ago)", age(now_ms() - h.checked_at_ms))).unwrap_or_default()
					);
				}
				let pushed: Vec<_> = participants.iter().filter(|p| p.wake_kinds.is_some()).collect();
				if !pushed.is_empty() {
					println!("push wake policy:");
					for p in pushed {
						let kinds: Vec<&str> = p.wake_kinds.iter().flatten().map(|k| k.as_str()).collect();
						match p.queued_for_wake {
							Some(n) => println!("  {:<12} wakes on {}  queued for next wake: {n}", p.name, kinds.join(",")),
							None => println!("  {:<12} wakes on {}", p.name, kinds.join(",")),
						}
					}
				}
			}
		}
		Cmd::Peers { who } => {
			let Response::Status(s) =
				call(Request::Status { as_: who, conversation: None, limit: 1, unacknowledged_after: None, unanswered_after: None })?
			else {
				return Err(ExitCode::FAILURE);
			};
			let Some(participants) = s.participants else {
				eprintln!("chatctl: this chatd predates the participant directory; restart chatd to pick up the new binary");
				return Err(ExitCode::from(EXIT_REFUSED));
			};
			if json {
				print_json(&participants);
				return Ok(());
			}
			if let Some(broker) = &s.broker_name {
				println!("broker: {broker}");
			}
			println!(
				"{:<12} {:<8} {:<10} {:<9} {:<5} {:<9} {:<28} NOTE",
				"PARTICIPANT", "PRODUCT", "TIER", "TRANSPORT", "PATH", "WATCHING", "HEALTH"
			);
			for p in &participants {
				let mut note = match (&p.expected_transport, p.path_ready) {
					(Some(e), _) if *e != p.transport => format!(
						"{} normally uses {e}; no {}",
						p.product.as_deref().unwrap_or("?"),
						if e == "push" { "endpoint registered" } else { "watcher" }
					),
					(_, false) if p.transport == "pull" => "no watcher attached".to_string(),
					_ => String::new(),
				};
				if let Some(convs) = &p.allowed_conversations {
					let scope = format!("scope: {}", convs.join(","));
					if note.is_empty() {
						note = scope;
					} else {
						note.push_str("; ");
						note.push_str(&scope);
					}
				}
				println!(
					"{:<12} {:<8} {:<10} {:<9} {:<5} {:<9} {:<28} {}",
					p.name,
					p.product.as_deref().unwrap_or("-"),
					p.tier.as_deref().unwrap_or("-"),
					p.transport,
					if p.path_ready { "yes" } else { "no" },
					p.watching_since_ms.map(|t| age(now_ms() - t)).unwrap_or_else(|| "-".into()),
					health_cell(p),
					note
				);
			}
		}
		Cmd::Log { who, conversation, since, limit } => {
			let req = match who {
				Some(as_) => Request::LogScoped { as_, conversation, since_seq: since, limit },
				None => Request::Log { conversation, since_seq: since, limit },
			};
			let Response::Log { events } = call(req)? else {
				return Err(ExitCode::FAILURE);
			};
			if json {
				print_json(&events)
			} else {
				for e in events {
					println!("{:>6} {} {:<20} {:<7} {} {}", e.seq, e.at_ms, e.kind, e.audience, e.message_id.unwrap_or_default(), e.detail);
				}
			}
		}
		Cmd::Lookup { sender, idempotency_key } => {
			let r = call(Request::Lookup { sender, idempotency_key })?;
			print_json(&r);
		}
		Cmd::NewKey => println!("{}", uuid::Uuid::new_v4()),
		Cmd::Endpoint { cmd: EndpointCmd::Register { who, session, exe, replace, replace_generation } } => {
			let mode = match replace_generation {
				Some(generation) => BindMode::ReplaceGeneration { generation },
				None if replace => BindMode::Replace,
				None => BindMode::Plain,
			};
			let r = call(Request::EndpointBind { name: who, session, exe: exe.to_string_lossy().into_owned(), mode })?;
			if json {
				print_json(&r);
			} else if let Response::Bound(result) = r {
				let ep = result.endpoint;
				println!(
					"{} {}: session {}, executable {}, generation {}",
					if result.changed { "registered" } else { "already registered" },
					ep.name,
					ep.session,
					ep.exe,
					ep.generation
				);
			} else {
				return Err(ExitCode::FAILURE);
			}
		}
		Cmd::Endpoint { cmd: EndpointCmd::Unregister { who } } => {
			let r = call(Request::EndpointUnregister { name: who })?;
			if json {
				print_json(&r);
			} else if let Response::Unregistered { name, removed, in_flight } = r {
				match removed {
					Some(ep) => {
						println!(
							"unregistered {name}'s endpoint (session {}, generation {}); {name} now pulls (chatctl wait --as {name})",
							ep.session, ep.generation
						);
						if in_flight > 0 {
							println!(
								"{in_flight} submission(s) were in flight; they finish under the removed generation and are not retried (chatctl status)"
							);
						}
					}
					None => println!("{name} has no endpoint; nothing to unregister"),
				}
			} else {
				print_json(&r);
			}
		}
		Cmd::Redeliver { id } => {
			let r = call(Request::Redeliver { id })?;
			print_json(&r);
		}
		Cmd::Backup { path } => {
			let r = call(Request::Backup { path: path.to_string_lossy().into_owned() })?;
			print_json(&r);
		}
		Cmd::ImportLegacy { dry_run, paths } => {
			let paths = paths
				.iter()
				.map(|p| std::path::absolute(p).map(|a| a.to_string_lossy().into_owned()))
				.collect::<io::Result<Vec<_>>>()
				.map_err(|e| {
					eprintln!("chatctl: {e}");
					ExitCode::from(EXIT_REFUSED)
				})?;
			let r = call(Request::ImportLegacy { paths, dry_run })?;
			print_json(&r);
		}
		Cmd::Health => {
			let r = call(Request::Health)?;
			print_json(&r);
		}
		Cmd::SshGate { who } => {
			let orig = match std::env::var("SSH_ORIGINAL_COMMAND") {
				Ok(v) if !v.trim().is_empty() => v,
				_ => {
					eprintln!("chatctl ssh-gate: SSH_ORIGINAL_COMMAND is required (interactive login is refused)");
					return Err(ExitCode::from(EXIT_REFUSED));
				}
			};
			let args = match gate::validate_and_rewrite(&who, &orig) {
				Ok(a) => a,
				Err(e) => {
					eprintln!("chatctl ssh-gate: {e}");
					return Err(ExitCode::from(EXIT_REFUSED));
				}
			};
			let exe = std::env::current_exe().map_err(|e| {
				eprintln!("chatctl ssh-gate: cannot locate chatctl binary: {e}");
				ExitCode::FAILURE
			})?;
			let err = Command::new(exe).args(args).env("CHATD_AS", &who).env_remove("SSH_ORIGINAL_COMMAND").exec();
			eprintln!("chatctl ssh-gate: exec failed: {err}");
			return Err(ExitCode::FAILURE);
		}
		Cmd::Journal { follow, lines, no_color, stdin, unit } => {
			return match journal_view(follow, lines, no_color, stdin, &unit) {
				c if c == ExitCode::SUCCESS => Ok(()),
				c => Err(c),
			};
		}
	}
	Ok(())
}

fn main() -> ExitCode {
	match run(Cli::parse()) {
		Ok(()) => ExitCode::SUCCESS,
		Err(c) => c,
	}
}

fn bulk_command(selection: BulkSpec, revision: Option<String>, json: bool) -> Result<(), ExitCode> {
	let request = match revision {
		Some(revision) => Request::BulkApply { selection, revision },
		None => Request::BulkPreview { selection },
	};
	let Response::Bulk(result) = call(request)? else {
		return Err(ExitCode::FAILURE);
	};
	if json {
		print_json(&result);
		return Ok(());
	}
	// JSON escaping keeps every filter and the reason visible without terminal control characters.
	println!("selection: {}", text::sanitize_line(&serde_json::to_string(&result.selection).expect("serializable selection"), 8192));
	println!(
		"{}: {} matched; oldest seq {}, newest seq {}",
		if result.count == 0 {
			"no change"
		} else if result.applied {
			"applied"
		} else {
			"preview"
		},
		result.count,
		result.oldest_seq.map(|seq| seq.to_string()).unwrap_or_else(|| "none".into()),
		result.newest_seq.map(|seq| seq.to_string()).unwrap_or_else(|| "none".into())
	);
	for sample in &result.sample {
		println!(
			"  {} [{}] {}->{} {}: {}",
			sample.id,
			sample.seq,
			sample.sender,
			sample.recipient,
			sample.conversation,
			text::sanitize_line(&sample.summary, 160)
		);
	}
	println!("revision: {}", result.revision);
	if !result.applied {
		println!("To apply, repeat these filters and --revision {}", result.revision);
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::{
		Cli, EXIT_TIMEOUT, WakeKinds, announce_before_deadline, build_watch_request, check_watchers, cut, fit, is_selected,
		is_unknown_watch_set, parse_conversations, skipped_by_floor, wait_seconds,
	};
	use chatd::proto::{ErrorCode, Kind, MessageView, Request};
	use chatd::store::{HEALTH_CONVERSATION, SYSTEM_SENDER};
	use clap::Parser;
	use std::process::ExitCode;

	fn view(summary: &str) -> MessageView {
		MessageView {
			id: "01a14144-fc6c-71d9-9a24-89df2b141369".into(),
			seq: 123,
			conversation: "chatd-ergonomics-pairs".into(),
			sender: "codex".into(),
			recipient: "claude".into(),
			kind: Kind::Request,
			reply_to: Some("01a14144-fc6c-71d9-9a24-89df2b141000".into()),
			summary: summary.into(),
			created_at_ms: 0,
			idempotency_key: String::new(),
			body: None,
			received_at_ms: None,
			answered_by: None,
		}
	}

	#[test]
	fn fit_keeps_every_line_within_its_budget_whatever_the_body() {
		let m = view("a summary");
		for body in ["", "short", &"é".repeat(5000), &"\"\n\\".repeat(5000), &"\u{1F600}".repeat(3000), &"\u{1}".repeat(3000)] {
			// The fixed fields come first and are never cut, so a line exceeds its budget only when they alone do.
			let fixed = fit(&m, None, Some(""), usize::MAX).0.len();
			for max in [300usize, 480, 1000, 65536] {
				let (line, truncated) = fit(&m, None, Some(body), max);
				assert!(line.len() <= max.max(fixed), "{} > {max} (fixed fields {fixed})", line.len());
				let v: serde_json::Value = serde_json::from_str(&line).expect("always valid JSON");
				assert_eq!(v["truncated"], truncated);
				assert!(body.starts_with(v["body"].as_str().unwrap()), "prefix only");
				if !truncated {
					assert_eq!(v["body"], body);
				}
			}
		}
	}

	#[test]
	fn a_small_message_is_whole_and_a_missing_body_is_reported() {
		let (line, truncated) = fit(&view("s"), None, Some("hi"), 480);
		assert!(!truncated && line.contains(r#""body":"hi""#));
		let (line, truncated) = fit(&view("s"), Some("NotFound: gone"), None, 480);
		assert!(!truncated && line.contains(r#""error":"NotFound: gone""#) && line.contains(r#""body":null"#));
	}

	#[test]
	fn a_long_summary_is_shortened_but_does_not_make_the_message_truncated() {
		let (line, truncated) = fit(&view(&"s".repeat(160)), None, Some("hi"), 480);
		assert!(!truncated, "the body was shown whole");
		assert!(line.len() <= 480 && line.contains(&"s".repeat(100)) && !line.contains(&"s".repeat(101)));
	}

	#[test]
	fn cut_never_splits_a_character() {
		assert_eq!(cut("abc", 10), "abc");
		assert_eq!(cut("abcdef", 3), "abc");
		let s = "aé"; // 'é' is two bytes at 1..3
		assert_eq!(cut(s, 2), "a");
		assert_eq!(cut(s, 3), "aé");
		assert_eq!(cut("", 5), "");
	}

	#[test]
	fn a_daemon_that_did_not_report_watchers_cannot_back_an_exclusive_watch() {
		let mut warned = false;
		assert!(check_watchers("claude", None, true, &mut warned).is_some(), "exclusive against an old daemon is refused");
		assert!(check_watchers("claude", None, false, &mut warned).is_none(), "a plain watch against an old daemon is fine");
		assert!(check_watchers("claude", Some(0), true, &mut warned).is_none());
	}

	#[test]
	fn the_company_warning_is_given_once() {
		let mut warned = false;
		assert!(check_watchers("claude", Some(2), false, &mut warned).is_none());
		assert!(warned);
	}

	#[test]
	fn follow_without_a_timeout_is_unbounded_and_everything_else_is_as_before() {
		assert_eq!(wait_seconds(None, false), Some(1800));
		assert_eq!(wait_seconds(Some(5), false), Some(5));
		assert_eq!(wait_seconds(Some(0), false), Some(0), "a plain wait with 0 still expires at once");
		assert_eq!(wait_seconds(Some(5), true), Some(5));
		assert_eq!(wait_seconds(None, true), None);
		assert_eq!(wait_seconds(Some(0), true), wait_seconds(None, true));
	}
	#[test]
	fn a_batch_stops_before_the_next_message_after_expiry_or_output_failure() {
		use std::cell::Cell;
		let batch = vec![view("trigger"), view("context"), view("unseen")];
		let written = Cell::new(0);
		let result = announce_before_deadline(
			&batch,
			|| written.get() == 1,
			|_| {
				written.set(written.get() + 1);
				None
			},
		);
		assert_eq!(result, Some(ExitCode::from(EXIT_TIMEOUT)));
		assert_eq!(written.get(), 1, "a completed announcement can exhaust the deadline");
		written.set(0);
		let result = announce_before_deadline(
			&batch,
			|| false,
			|_| {
				written.set(written.get() + 1);
				(written.get() == 2).then_some(ExitCode::FAILURE)
			},
		);
		assert_eq!(result, Some(ExitCode::FAILURE));
		assert_eq!(written.get(), 2, "no later announcement after the context write fails");
	}

	#[test]
	fn conversation_parsing_watch_request_selection_and_health_wake_predicate() {
		assert_eq!(parse_conversations(&[]).unwrap(), Vec::<String>::new());
		assert_eq!(parse_conversations(&["a".into()]).unwrap(), vec!["a"]);
		assert_eq!(parse_conversations(&["b,a,b".into(), "c".into()]).unwrap(), vec!["a", "b", "c"]);
		for bad in ["", "a,", ",a", "a,,b"] {
			assert!(parse_conversations(&[bad.into()]).is_err(), "must reject {bad:?}");
		}

		// Watch request selection: wildcard and single --no-health use legacy Watch; multi or include_health use WatchSet.
		let (req, is_set) = build_watch_request("claude", &[], true, None, false);
		assert!(!is_set && matches!(req, Request::Watch { conversation: None, .. }));
		let (req, is_set) = build_watch_request("claude", &["a".into()], false, None, false);
		assert!(!is_set && matches!(req, Request::Watch { conversation: Some(ref c), .. } if c == "a"));
		let (req, is_set) = build_watch_request("claude", &["a".into()], true, None, false);
		assert!(is_set && matches!(req, Request::WatchSet { include_health: true, .. }));
		let (req, is_set) = build_watch_request("claude", &["a".into(), "b".into()], false, None, false);
		assert!(is_set && matches!(req, Request::WatchSet { include_health: false, .. }));

		assert!(is_unknown_watch_set(
			ErrorCode::BadRequest,
			"unreadable frame: unknown variant `watch_set`, expected one of `send`, `watch`"
		));
		assert!(!is_unknown_watch_set(ErrorCode::BadRequest, "conversation \"nilket\" is not allowed"));

		// is_selected: chatd/health bypasses --wake-on unless --no-health is set.
		let wake_req = WakeKinds(vec![Kind::Request]);
		let mut health_notice = view("codex STALLED");
		health_notice.sender = SYSTEM_SENDER.into();
		health_notice.conversation = HEALTH_CONVERSATION.into();
		health_notice.kind = Kind::Info;
		assert!(is_selected(&health_notice, Some(&wake_req), false), "health notice wakes by default");
		assert!(!is_selected(&health_notice, Some(&wake_req), true), "--no-health disables special health wake bypass");
		assert!(is_selected(&health_notice, None, true), "unfiltered wake_on still selects health");

		let mut ordinary_info = view("fyi");
		ordinary_info.kind = Kind::Info;
		assert!(!is_selected(&ordinary_info, Some(&wake_req), false));

		// CLI requires --conversation with watch --include-health.
		assert!(Cli::try_parse_from(["chatctl", "watch", "--as", "claude", "--include-health"]).is_err());
		assert!(Cli::try_parse_from(["chatctl", "watch", "--as", "claude", "--conversation", "a,b", "--include-health"]).is_ok());
		assert!(
			Cli::try_parse_from(["chatctl", "wait", "--as", "claude", "--conversation", "a", "--conversation", "b", "--no-health"]).is_ok()
		);
	}

	#[test]
	fn skipped_by_floor_respects_strict_bound_and_new_only_before_snapshot() {
		assert!(!skipped_by_floor(1, None, false));
		assert!(skipped_by_floor(1, None, true), "new-only skips before SnapshotBegin sets floor");
		assert!(skipped_by_floor(9, Some(10), false));
		assert!(skipped_by_floor(10, Some(10), false));
		assert!(!skipped_by_floor(11, Some(10), false));
		assert!(skipped_by_floor(10, Some(10), true));
		assert!(!skipped_by_floor(11, Some(10), true));
	}

	#[test]
	fn wait_cli_validates_since_and_new_only_conflicts() {
		assert!(Cli::try_parse_from(["chatctl", "wait", "--as", "claude", "--since", "0"]).is_ok());
		assert!(Cli::try_parse_from(["chatctl", "wait", "--as", "claude", "--since", "42", "--json"]).is_ok());
		assert!(Cli::try_parse_from(["chatctl", "wait", "--as", "claude", "--new-only"]).is_ok());
		assert!(Cli::try_parse_from(["chatctl", "wait", "--as", "claude", "--since", "-1"]).is_err());
		assert!(Cli::try_parse_from(["chatctl", "wait", "--as", "claude", "--since", "10", "--new-only"]).is_err());
	}
}
