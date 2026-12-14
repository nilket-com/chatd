//! The durable store: SQLite in WAL mode with `synchronous=FULL`. Every mutation and the event that
//! announces it commit in one transaction; a receipt is returned only after that commit.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params, params_from_iter, types::Value};
use serde_json::json;

use crate::proto::{
	AttemptView, BindMode, BindResult, CurrentLine, CurrentView, DeliveryEvidence, DigestEvidence, EndpointView, ErrorCode, EventView,
	Kind, MAX_BODY, MAX_CONVERSATION_LEN, MAX_KEY_LEN, MAX_LOG_PAGE, MAX_PAGE, MessageView, PushHold, Receipt, RedeliveryEvidence,
	RetirementEvidence, SendReq, StatusLine, StatusView,
};
use crate::text;

pub const SCHEMA_VERSION: i64 = 3;
mod bulk;
/// Failed submissions per message (since its last explicit redelivery) before giving up.
pub const MAX_FAILED_ATTEMPTS: i64 = 3;
/// Default backoff after the n-th failed submission (1-based), in milliseconds.
pub const RETRY_BACKOFF_MS: [u64; 3] = [5_000, 30_000, 120_000];
/// The reserved sender of the daemon's own notices (participant health). It is recorded as a
/// participant so its messages satisfy the schema, but it is never configured, listed or usable by a
/// client: no one sends as it, to it, or registers it.
pub const SYSTEM_SENDER: &str = "chatd";
/// The conversation the daemon's health notices are stored in.
pub const HEALTH_CONVERSATION: &str = "health";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreError {
	pub code: ErrorCode,
	pub message: String,
}

impl StoreError {
	pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
		StoreError { code, message: message.into() }
	}
}

impl std::fmt::Display for StoreError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{:?}: {}", self.code, self.message)
	}
}

impl std::error::Error for StoreError {}

impl From<rusqlite::Error> for StoreError {
	fn from(e: rusqlite::Error) -> Self {
		StoreError::new(ErrorCode::Storage, e.to_string())
	}
}

pub type Result<T> = std::result::Result<T, StoreError>;

pub fn now_ms() -> i64 {
	SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

const SCHEMA: &str = "
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
CREATE TABLE participants (name TEXT PRIMARY KEY) STRICT;
CREATE TABLE events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ms INTEGER NOT NULL,
    kind TEXT NOT NULL,
    audience TEXT NOT NULL,
    message_id TEXT,
    conversation TEXT,
    detail TEXT NOT NULL
) STRICT;
CREATE INDEX events_audience ON events (audience, seq);
CREATE TABLE messages (
    id TEXT PRIMARY KEY,
    seq INTEGER NOT NULL UNIQUE REFERENCES events (seq),
    conversation TEXT NOT NULL,
    sender TEXT NOT NULL REFERENCES participants (name),
    recipient TEXT NOT NULL REFERENCES participants (name),
    kind TEXT NOT NULL CHECK (kind IN ('request', 'info', 'progress', 'final')),
    reply_to TEXT REFERENCES messages (id),
    summary TEXT NOT NULL,
    body TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    UNIQUE (sender, idempotency_key)
) STRICT;
CREATE INDEX messages_recipient ON messages (recipient, seq);
CREATE INDEX messages_reply_to ON messages (reply_to);
CREATE TABLE acks (
    reader TEXT NOT NULL,
    message_id TEXT NOT NULL REFERENCES messages (id),
    at_ms INTEGER NOT NULL,
    PRIMARY KEY (reader, message_id)
) STRICT;
CREATE TABLE endpoints (
    name TEXT PRIMARY KEY REFERENCES participants (name),
    session TEXT NOT NULL,
    exe TEXT NOT NULL,
    generation INTEGER NOT NULL,
    registered_at_ms INTEGER NOT NULL
) STRICT;
CREATE TABLE attempts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL REFERENCES messages (id),
    endpoint TEXT NOT NULL,
    generation INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('started', 'submitted', 'failed', 'uncertain')),
    started_at_ms INTEGER NOT NULL,
    finished_at_ms INTEGER,
    exit_code INTEGER,
    error TEXT,
    next_retry_at_ms INTEGER
) STRICT;
CREATE INDEX attempts_message ON attempts (message_id, id);
CREATE TABLE redeliveries (
    message_id TEXT PRIMARY KEY REFERENCES messages (id),
    after_attempt INTEGER NOT NULL,
    at_ms INTEGER NOT NULL
) STRICT;
CREATE TABLE legacy_sources (
    sha256 TEXT PRIMARY KEY,
    path TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    imported_at_ms INTEGER NOT NULL
) STRICT;
CREATE TABLE legacy_blocks (
    source_sha256 TEXT NOT NULL REFERENCES legacy_sources (sha256),
    start_offset INTEGER NOT NULL,
    end_offset INTEGER NOT NULL,
    header TEXT NOT NULL,
    sender TEXT,
    malformed INTEGER NOT NULL,
    raw TEXT NOT NULL,
    PRIMARY KEY (source_sha256, start_offset)
) STRICT;
";

/// Messages that a waking push carried in its digest (see `Store::queued_for_wake`). A row is written
/// only when that push was submitted; it is never an acknowledgement.
const DIGESTS: &str = "
CREATE TABLE IF NOT EXISTS digests (
    message_id TEXT PRIMARY KEY REFERENCES messages (id),
    attempt INTEGER NOT NULL REFERENCES attempts (id),
    at_ms INTEGER NOT NULL
) STRICT;
";

pub struct Store {
	conn: Connection,
}

pub struct Delivery {
	pub message: MessageView,
	pub endpoint: EndpointView,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StallOpen {
	pub count: i64,
	pub oldest_created_at_ms: Option<i64>,
	pub oldest_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnnotationKind<'a> {
	Superseded(&'a str),
	Rehearsal,
	Retired,
}

/// Builds an optional SQL `AND <col> IS NOT NULL AND <col> IN (?k, ...)` clause together with
/// bound text parameters. `None` imposes no restriction; `Some(&[])` matches nothing.
pub(crate) fn conv_in_sql(col: &str, allowed: Option<&[String]>, first_idx: usize) -> (String, Vec<Value>) {
	let Some(list) = allowed else {
		return (String::new(), Vec::new());
	};
	if list.is_empty() {
		return (" AND 1=0".into(), Vec::new());
	}
	let placeholders: Vec<String> = (0..list.len()).map(|i| format!("?{}", first_idx + i)).collect();
	let sql = format!(" AND {col} IS NOT NULL AND {col} IN ({})", placeholders.join(", "));
	let vals = list.iter().cloned().map(Value::Text).collect();
	(sql, vals)
}

fn opt_text(s: Option<&str>) -> Value {
	match s {
		Some(v) => Value::Text(v.to_owned()),
		None => Value::Null,
	}
}

fn kind_of(s: &str) -> Result<Kind> {
	Kind::parse(s).ok_or_else(|| StoreError::new(ErrorCode::Storage, format!("stored kind {s:?} is not valid")))
}

pub(crate) fn valid_name(s: &str) -> bool {
	!s.is_empty()
		&& s.len() <= 32
		&& s.bytes().enumerate().all(|(i, b)| b.is_ascii_lowercase() || (i > 0 && (b.is_ascii_digit() || b == b'-')))
}

pub(crate) fn valid_token(s: &str, max: usize) -> bool {
	!s.is_empty() && s.len() <= max && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
}

fn valid_id(s: &str) -> bool {
	uuid::Uuid::parse_str(s).is_ok()
}

impl Store {
	/// Opens (creating if absent) and configures a connection. Does not migrate.
	pub fn open(path: &Path) -> Result<Store> {
		let conn = Connection::open(path)?;
		conn.busy_timeout(std::time::Duration::from_secs(10))?;
		let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
		if !mode.eq_ignore_ascii_case("wal") {
			return Err(StoreError::new(ErrorCode::Storage, format!("journal_mode is {mode}, not wal")));
		}
		conn.execute_batch("PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;")?;
		Ok(Store { conn })
	}

	/// Creates the schema on a new store, refuses an unknown (newer) schema, and records the
	/// participants from the configuration (participants are only ever added).
	pub fn migrate(&mut self, participants: &[String]) -> Result<()> {
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		let has_meta: bool =
			tx.query_row("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='meta'", [], |r| r.get::<_, i64>(0))? > 0;
		if !has_meta {
			tx.execute_batch(SCHEMA)?;
			tx.execute("INSERT INTO meta (key, value) VALUES ('schema_version', ?1)", [SCHEMA_VERSION.to_string()])?;
			tx.execute("INSERT INTO meta (key, value) VALUES ('store_id', ?1)", [uuid::Uuid::new_v4().to_string()])?;
			tx.execute("INSERT INTO meta (key, value) VALUES ('generation', '1')", [])?;
		}
		let version: i64 = tx
			.query_row("SELECT value FROM meta WHERE key='schema_version'", [], |r| r.get::<_, String>(0))?
			.parse()
			.map_err(|_| StoreError::new(ErrorCode::Storage, "schema_version is not an integer"))?;
		if version != 1 && version != 2 && version != SCHEMA_VERSION {
			return Err(StoreError::new(
				ErrorCode::Storage,
				format!("schema version {version} is not supported (this build: {SCHEMA_VERSION}); the database is left untouched"),
			));
		}
		// Digests were an additive schema-1 extension. Schema 2 adds retirement semantics;
		// schema-1 daemons must refuse it rather than silently deliver retired work.
		// Schema 3 distinguishes explicit retirement from rehearsal; older binaries refuse it.
		tx.execute_batch(DIGESTS)?;
		tx.execute_batch(
			"CREATE TABLE IF NOT EXISTS work_annotations (
            message_id TEXT PRIMARY KEY REFERENCES messages(id),
            by_request TEXT REFERENCES messages(id),
            rehearsal INTEGER NOT NULL CHECK(rehearsal IN (0,1)),
            actor TEXT NOT NULL REFERENCES participants(name), reason TEXT NOT NULL, at_ms INTEGER NOT NULL
        ) STRICT;",
		)?;
		let has_retired: bool =
			tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_annotations') WHERE name='retired')", [], |r| r.get(0))?;
		if !has_retired {
			tx.execute_batch("ALTER TABLE work_annotations ADD COLUMN retired INTEGER NOT NULL DEFAULT 0 CHECK(retired IN (0,1));")?;
		}
		tx.execute("UPDATE meta SET value=?1 WHERE key='schema_version'", [SCHEMA_VERSION.to_string()])?;
		for p in participants {
			if !valid_name(p) {
				return Err(StoreError::new(ErrorCode::BadRequest, format!("participant name {p:?} is not valid")));
			}
			tx.execute("INSERT OR IGNORE INTO participants (name) VALUES (?1)", [p])?;
		}
		tx.execute("INSERT OR IGNORE INTO participants (name) VALUES (?1)", [SYSTEM_SENDER])?;
		tx.commit()?;
		Ok(())
	}

	/// A durable write that proves the store is writable (part of readiness).
	pub fn write_check(&mut self) -> Result<()> {
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		tx.execute(
			"INSERT INTO meta (key, value) VALUES ('last_start_ms', ?1) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
			[now_ms().to_string()],
		)?;
		tx.commit()?;
		Ok(())
	}

	pub fn store_id(&self) -> Result<String> {
		Ok(self.conn.query_row("SELECT value FROM meta WHERE key='store_id'", [], |r| r.get(0))?)
	}

	pub fn generation(&self) -> Result<i64> {
		let g: String = self.conn.query_row("SELECT value FROM meta WHERE key='generation'", [], |r| r.get(0))?;
		g.parse().map_err(|_| StoreError::new(ErrorCode::Storage, "generation is not an integer"))
	}

	pub fn head_seq(&self) -> Result<i64> {
		Ok(self.conn.query_row("SELECT coalesce(max(seq), 0) FROM events", [], |r| r.get(0))?)
	}

	fn require_participant(&self, name: &str) -> Result<()> {
		let n: i64 = self.conn.query_row("SELECT count(*) FROM participants WHERE name = ?1", [name], |r| r.get(0))?;
		if n == 0 {
			return Err(StoreError::new(ErrorCode::UnknownParticipant, format!("unknown participant {name:?}")));
		}
		Ok(())
	}

	fn message_row(&self, id: &str) -> Result<Option<MessageView>> {
		self.conn
			.query_row(
				"SELECT m.id, m.seq, m.conversation, m.sender, m.recipient, m.kind, m.reply_to, m.summary, m.created_at_ms,
                        m.idempotency_key, m.body,
                        (SELECT at_ms FROM acks a WHERE a.reader = m.recipient AND a.message_id = m.id),
                        (SELECT r.id FROM messages r WHERE r.reply_to = m.id AND r.kind = 'final' ORDER BY r.seq LIMIT 1)
                 FROM messages m WHERE m.id = ?1",
				[id],
				|r| {
					Ok((
						r.get::<_, String>(0)?,
						r.get::<_, i64>(1)?,
						r.get::<_, String>(2)?,
						r.get::<_, String>(3)?,
						r.get::<_, String>(4)?,
						r.get::<_, String>(5)?,
						r.get::<_, Option<String>>(6)?,
						r.get::<_, String>(7)?,
						r.get::<_, i64>(8)?,
						r.get::<_, String>(9)?,
						r.get::<_, String>(10)?,
						r.get::<_, Option<i64>>(11)?,
						r.get::<_, Option<String>>(12)?,
					))
				},
			)
			.optional()?
			.map(|t| -> Result<MessageView> {
				Ok(MessageView {
					id: t.0,
					seq: t.1,
					conversation: t.2,
					sender: t.3,
					recipient: t.4,
					kind: kind_of(&t.5)?,
					reply_to: t.6,
					summary: t.7,
					created_at_ms: t.8,
					idempotency_key: t.9,
					body: Some(t.10),
					received_at_ms: t.11,
					answered_by: t.12,
				})
			})
			.transpose()
	}

	fn view_without_body(&self, id: &str) -> Result<MessageView> {
		let mut m = self.message_row(id)?.ok_or_else(|| StoreError::new(ErrorCode::NotFound, format!("no message {id}")))?;
		m.body = None;
		Ok(m)
	}

	fn receipt_for(&self, sender: &str, key: &str) -> Result<Option<(Receipt, MessageView)>> {
		let id: Option<String> = self
			.conn
			.query_row("SELECT id FROM messages WHERE sender = ?1 AND idempotency_key = ?2", [sender, key], |r| r.get(0))
			.optional()?;
		match id {
			None => Ok(None),
			Some(id) => {
				let m = self.message_row(&id)?.ok_or_else(|| StoreError::new(ErrorCode::Storage, "message vanished"))?;
				Ok(Some((
					Receipt {
						id: m.id.clone(),
						seq: m.seq,
						idempotency_key: key.to_string(),
						duplicate: true,
						warning: None,
						delivery: None,
					},
					m,
				)))
			}
		}
	}

	/// Stores a message (or reply). Identical retries with the same sender/key return the original
	/// receipt; the same key with different content refuses.
	pub fn send(&mut self, req: &SendReq) -> Result<Receipt> {
		self.send_with_gate(req, |_| Ok(()))
	}

	/// Like `send`, running `gate(&req.from)` after validation and idempotency checks and before
	/// opening the write transaction. Validation failures, duplicates and key conflicts bypass `gate`,
	/// and a refusal from `gate` leaves no message or idempotency record in the store.
	pub fn send_with_gate<F>(&mut self, req: &SendReq, gate: F) -> Result<Receipt>
	where
		F: FnOnce(&str) -> Result<()>,
	{
		self.send_with_policy(req, |_, _, _| Ok(()), gate)
	}

	/// Like `send_with_gate`, additionally running `check_scope(from, recipient, conversation)` right
	/// after resolving `(recipient, conversation)` and before idempotency lookup, `gate`, or write.
	pub fn send_with_policy<S, G>(&mut self, req: &SendReq, check_scope: S, gate: G) -> Result<Receipt>
	where
		S: FnOnce(&str, &str, &str) -> Result<()>,
		G: FnOnce(&str) -> Result<()>,
	{
		self.require_participant(&req.from)?;
		if !valid_token(&req.idempotency_key, MAX_KEY_LEN) {
			return Err(StoreError::new(ErrorCode::BadRequest, "idempotency key must be 1-128 of [A-Za-z0-9-_.:]"));
		}
		if req.body.len() > MAX_BODY {
			return Err(StoreError::new(ErrorCode::TooLarge, format!("body is {} bytes; the limit is {MAX_BODY}", req.body.len())));
		}
		let summary = text::summary_of(req.summary.as_deref(), &req.body);

		// Resolve recipient and conversation.
		let (recipient, conversation) = if req.kind.is_reply() {
			let target = req
				.reply_to
				.as_deref()
				.ok_or_else(|| StoreError::new(ErrorCode::InvalidReply, "a progress or final reply needs --reply-to"))?;
			if !valid_id(target) {
				return Err(StoreError::new(ErrorCode::InvalidReply, "reply_to is not a message id"));
			}
			let orig = self
				.message_row(target)?
				.ok_or_else(|| StoreError::new(ErrorCode::InvalidReply, format!("reply_to {target} does not exist")))?;
			if orig.kind != Kind::Request {
				return Err(StoreError::new(
					ErrorCode::InvalidReply,
					format!("reply_to {target} is a {}, not a request", orig.kind.as_str()),
				));
			}
			if orig.recipient != req.from {
				return Err(StoreError::new(
					ErrorCode::InvalidReply,
					format!("only {} (the request's recipient) can reply to it", orig.recipient),
				));
			}
			if let Some(to) = &req.to
				&& *to != orig.sender
			{
				return Err(StoreError::new(ErrorCode::InvalidReply, format!("a reply goes to the request's sender {}", orig.sender)));
			}
			if let Some(c) = &req.conversation
				&& *c != orig.conversation
			{
				return Err(StoreError::new(ErrorCode::InvalidReply, format!("the request is in conversation {}", orig.conversation)));
			}
			(orig.sender, orig.conversation)
		} else {
			if req.reply_to.is_some() {
				return Err(StoreError::new(ErrorCode::BadRequest, "only progress and final replies take reply_to"));
			}
			let to = req.to.clone().ok_or_else(|| StoreError::new(ErrorCode::BadRequest, "a request or info message needs --to"))?;
			let conv = req
				.conversation
				.clone()
				.ok_or_else(|| StoreError::new(ErrorCode::BadRequest, "a request or info message needs --conversation"))?;
			(to, conv)
		};
		self.require_participant(&recipient)?;
		if recipient == req.from {
			return Err(StoreError::new(ErrorCode::BadRequest, "sender and recipient are the same"));
		}
		if !valid_token(&conversation, MAX_CONVERSATION_LEN) {
			return Err(StoreError::new(ErrorCode::BadRequest, "conversation must be 1-64 of [A-Za-z0-9-_.:]"));
		}

		check_scope(&req.from, &recipient, &conversation)?;

		if let Some((receipt, m)) = self.receipt_for(&req.from, &req.idempotency_key)? {
			let same = m.recipient == recipient
				&& m.conversation == conversation
				&& m.kind == req.kind
				&& m.reply_to == req.reply_to
				&& m.summary == summary
				&& m.body.as_deref() == Some(req.body.as_str());
			return if same {
				Ok(receipt)
			} else {
				Err(StoreError::new(
					ErrorCode::Conflict,
					format!("idempotency key {} already names message {} with different content", req.idempotency_key, m.id),
				))
			};
		}

		gate(&req.from)?;

		let id = uuid::Uuid::now_v7().to_string();
		let now = now_ms();
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		let seq = insert_message(
			&tx,
			&NewMessage {
				id: &id,
				from: &req.from,
				recipient: &recipient,
				conversation: &conversation,
				kind: req.kind,
				reply_to: req.reply_to.as_deref(),
				summary: &summary,
				body: &req.body,
				idempotency_key: &req.idempotency_key,
			},
			now,
		)?;
		if let Some(target) = &req.reply_to {
			// A reply acknowledges receipt of the request it answers (idempotent).
			let fresh =
				tx.execute("INSERT OR IGNORE INTO acks (reader, message_id, at_ms) VALUES (?1, ?2, ?3)", params![req.from, target, now])?;
			if fresh == 1 {
				tx.execute(
					"INSERT INTO events (at_ms, kind, audience, message_id, conversation, detail) VALUES (?1, 'received', ?2, ?3, ?4, ?5)",
					params![now, recipient, target, conversation, json!({"by": req.from, "via": "reply"}).to_string()],
				)?;
			}
			if req.kind == Kind::Final {
				tx.execute(
					"INSERT INTO events (at_ms, kind, audience, message_id, conversation, detail) VALUES (?1, 'answered', ?2, ?3, ?4, ?5)",
					params![now, recipient, target, conversation, json!({"by": req.from, "reply": id}).to_string()],
				)?;
			}
		}
		tx.commit()?;
		Ok(Receipt { id, seq, idempotency_key: req.idempotency_key.clone(), duplicate: false, warning: None, delivery: None })
	}

	pub fn lookup(&self, sender: &str, key: &str) -> Result<Receipt> {
		self.receipt_for(sender, key)?
			.map(|(r, _)| r)
			.ok_or_else(|| StoreError::new(ErrorCode::NotFound, format!("no message from {sender} with key {key}")))
	}

	/// Non-system accepted sends strictly after `since_ms`, oldest first, for startup rate-limiter seeding.
	pub fn recent_sender_timestamps(&self, since_ms: i64) -> Result<Vec<(String, i64)>> {
		let mut stmt = self.conn.prepare(
			"SELECT sender, created_at_ms FROM messages WHERE sender <> ?1 AND created_at_ms > ?2 ORDER BY created_at_ms ASC, seq ASC",
		)?;
		let rows = stmt
			.query_map(params![SYSTEM_SENDER, since_ms], |r| Ok((r.get(0)?, r.get(1)?)))?
			.collect::<std::result::Result<Vec<_>, _>>()?;
		Ok(rows)
	}

	/// The full message. Inspection never acknowledges.
	pub fn receive(&self, reader: &str, id: &str) -> Result<MessageView> {
		self.require_participant(reader)?;
		if !valid_id(id) {
			return Err(StoreError::new(ErrorCode::BadRequest, "not a message id"));
		}
		let m = self.message_row(id)?.ok_or_else(|| StoreError::new(ErrorCode::NotFound, format!("no message {id}")))?;
		if m.recipient != reader && m.sender != reader {
			return Err(StoreError::new(ErrorCode::NotFound, format!("no message {id} for {reader}")));
		}
		Ok(m)
	}

	/// Acknowledges receipt by the recipient. Idempotent; never marks a request answered.
	pub fn ack(&mut self, reader: &str, ids: &[String]) -> Result<(Vec<String>, Vec<String>)> {
		self.ack_scoped(reader, ids, None)
	}

	/// Like `ack`, additionally verifying every message's conversation is in `allowed` before commit.
	pub fn ack_scoped(&mut self, reader: &str, ids: &[String], allowed: Option<&[String]>) -> Result<(Vec<String>, Vec<String>)> {
		self.require_participant(reader)?;
		let now = now_ms();
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		let (mut acked, mut already) = (Vec::new(), Vec::new());
		for id in ids {
			let row: Option<(String, String, String)> = tx
				.query_row("SELECT recipient, sender, conversation FROM messages WHERE id = ?1", [id], |r| {
					Ok((r.get(0)?, r.get(1)?, r.get(2)?))
				})
				.optional()?;
			let Some((recipient, sender, conversation)) = row else {
				return Err(StoreError::new(ErrorCode::NotFound, format!("no message {id}")));
			};
			if recipient != reader {
				return Err(StoreError::new(ErrorCode::BadRequest, format!("message {id} is addressed to {recipient}, not {reader}")));
			}
			if let Some(list) = allowed
				&& !list.iter().any(|c| c == &conversation)
			{
				return Err(StoreError::new(
					ErrorCode::BadRequest,
					format!("conversation {conversation:?} is not allowed for participant {reader:?}"),
				));
			}
			let fresh =
				tx.execute("INSERT OR IGNORE INTO acks (reader, message_id, at_ms) VALUES (?1, ?2, ?3)", params![reader, id, now])?;
			if fresh == 1 {
				tx.execute(
					"INSERT INTO events (at_ms, kind, audience, message_id, conversation, detail) VALUES (?1, 'received', ?2, ?3, ?4, ?5)",
					params![now, sender, id, conversation, json!({"by": reader, "via": "ack"}).to_string()],
				)?;
				acked.push(id.clone());
			} else {
				already.push(id.clone());
			}
		}
		tx.commit()?;
		Ok((acked, already))
	}

	/// One page of the messages addressed to `reader` without an acknowledgement, oldest first,
	/// after `after_seq`. Holes are kept: an acknowledged later message never hides an
	/// unacknowledged earlier one. Callers page with the last returned `seq`.
	pub fn unacknowledged_page(&self, reader: &str, conversation: Option<&str>, after_seq: i64, limit: u32) -> Result<Vec<MessageView>> {
		self.unacknowledged_page_scoped(reader, conversation, None, after_seq, limit)
	}

	pub fn unacknowledged_page_scoped(
		&self,
		reader: &str,
		conversation: Option<&str>,
		allowed: Option<&[String]>,
		after_seq: i64,
		limit: u32,
	) -> Result<Vec<MessageView>> {
		let (scope_sql, mut scope_vals) = conv_in_sql("m.conversation", allowed, 5);
		let mut vals = vec![
			Value::Text(reader.to_owned()),
			opt_text(conversation),
			Value::Integer(after_seq),
			Value::Integer(limit.min(MAX_PAGE) as i64),
		];
		vals.append(&mut scope_vals);
		let mut stmt = self.conn.prepare(&format!(
			"SELECT m.id FROM messages m
             WHERE m.recipient = ?1 AND (?2 IS NULL OR m.conversation = ?2) AND m.seq > ?3{scope_sql}
               AND NOT EXISTS (SELECT 1 FROM work_annotations w WHERE w.message_id=m.id)
               AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.reader = m.recipient AND a.message_id = m.id)
             ORDER BY m.seq LIMIT ?4"
		))?;
		let ids: Vec<String> = stmt.query_map(params_from_iter(vals), |r| r.get(0))?.collect::<std::result::Result<_, _>>()?;
		ids.iter().map(|id| self.view_without_body(id)).collect()
	}

	pub fn unacknowledged_count(&self, reader: &str, conversation: Option<&str>) -> Result<i64> {
		self.unacknowledged_count_scoped(reader, conversation, None)
	}

	pub fn unacknowledged_count_scoped(&self, reader: &str, conversation: Option<&str>, allowed: Option<&[String]>) -> Result<i64> {
		let (scope_sql, mut scope_vals) = conv_in_sql("m.conversation", allowed, 3);
		let mut vals = vec![Value::Text(reader.to_owned()), opt_text(conversation)];
		vals.append(&mut scope_vals);
		Ok(self.conn.query_row(
			&format!(
				"SELECT count(*) FROM messages m
                 WHERE m.recipient = ?1 AND (?2 IS NULL OR m.conversation = ?2){scope_sql}
                   AND NOT EXISTS (SELECT 1 FROM work_annotations w WHERE w.message_id=m.id)
                   AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.reader = m.recipient AND a.message_id = m.id)"
			),
			params_from_iter(vals),
			|r| r.get(0),
		)?)
	}

	/// Events for `audience` after `after_seq` (optionally one conversation), ascending, bounded.
	pub fn events_after(&self, audience: &str, conversation: Option<&str>, after_seq: i64, limit: u32) -> Result<Vec<EventView>> {
		self.events_after_scoped(audience, conversation, None, after_seq, limit)
	}

	pub fn events_after_scoped(
		&self,
		audience: &str,
		conversation: Option<&str>,
		allowed: Option<&[String]>,
		after_seq: i64,
		limit: u32,
	) -> Result<Vec<EventView>> {
		let (scope_sql, mut scope_vals) = conv_in_sql("conversation", allowed, 5);
		let mut vals =
			vec![Value::Text(audience.to_owned()), Value::Integer(after_seq), opt_text(conversation), Value::Integer(limit as i64)];
		vals.append(&mut scope_vals);
		let mut stmt = self.conn.prepare(&format!(
			"SELECT seq, at_ms, kind, audience, message_id, conversation, detail FROM events
             WHERE audience = ?1 AND seq > ?2 AND (?3 IS NULL OR conversation IS NULL OR conversation = ?3){scope_sql}
               AND (kind <> 'message_stored' OR NOT EXISTS (SELECT 1 FROM work_annotations w WHERE w.message_id=events.message_id))
             ORDER BY seq LIMIT ?4"
		))?;
		let rows = stmt.query_map(params_from_iter(vals), event_row)?;
		Ok(rows.collect::<std::result::Result<_, _>>()?)
	}

	pub fn log(&self, conversation: Option<&str>, since_seq: Option<i64>, limit: u32) -> Result<Vec<EventView>> {
		self.log_scoped(conversation, None, since_seq, limit)
	}

	pub fn log_scoped(
		&self,
		conversation: Option<&str>,
		allowed: Option<&[String]>,
		since_seq: Option<i64>,
		limit: u32,
	) -> Result<Vec<EventView>> {
		let (scope_sql, mut scope_vals) = conv_in_sql("conversation", allowed, 4);
		let mut vals = vec![Value::Integer(since_seq.unwrap_or(0)), opt_text(conversation), Value::Integer(limit.min(MAX_LOG_PAGE) as i64)];
		vals.append(&mut scope_vals);
		let mut stmt = self.conn.prepare(&format!(
			"SELECT seq, at_ms, kind, audience, message_id, conversation, detail FROM events
             WHERE seq > ?1 AND (?2 IS NULL OR conversation = ?2){scope_sql} ORDER BY seq LIMIT ?3"
		))?;
		let rows = stmt.query_map(params_from_iter(vals), event_row)?;
		Ok(rows.collect::<std::result::Result<_, _>>()?)
	}

	fn status_line(&self, m: &MessageView, now: i64) -> Result<StatusLine> {
		let submission: Option<String> = self
            .conn
            .query_row(
                "SELECT state || ' (attempt ' || id || ', generation ' || generation || ')' FROM attempts WHERE message_id = ?1 ORDER BY id DESC LIMIT 1",
                [&m.id],
                |r| r.get(0),
            )
            .optional()?;
		Ok(StatusLine {
			id: m.id.clone(),
			conversation: m.conversation.clone(),
			sender: m.sender.clone(),
			recipient: m.recipient.clone(),
			kind: m.kind,
			summary: m.summary.clone(),
			age_ms: now - m.created_at_ms,
			received: m.received_at_ms.is_some(),
			answered_by: m.answered_by.clone(),
			submission,
		})
	}

	/// Bounded status: each list is one page of at most `limit` (<= MAX_PAGE) items, with totals and
	/// continuation cursors, so history size never makes status unusable.
	pub fn status(
		&self,
		who: Option<&str>,
		conversation: Option<&str>,
		limit: u32,
		unacknowledged_after: Option<i64>,
		unanswered_after: Option<i64>,
	) -> Result<StatusView> {
		self.status_scoped(who, conversation, None, limit, unacknowledged_after, unanswered_after)
	}

	pub fn status_scoped(
		&self,
		who: Option<&str>,
		conversation: Option<&str>,
		allowed: Option<&[String]>,
		limit: u32,
		unacknowledged_after: Option<i64>,
		unanswered_after: Option<i64>,
	) -> Result<StatusView> {
		if let Some(w) = who {
			self.require_participant(w)?;
		}
		let limit = limit.clamp(1, MAX_PAGE) as i64;
		let now = now_ms();
		let (scope_count_sql, scope_count_vals) = conv_in_sql("m.conversation", allowed, 3);
		let (scope_page_sql, scope_page_vals) = conv_in_sql("m.conversation", allowed, 5);
		const UNACK: &str = "FROM messages m
             WHERE (?1 IS NULL OR m.recipient = ?1) AND (?2 IS NULL OR m.conversation = ?2)
               AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.reader = m.recipient AND a.message_id = m.id)";
		const UNANS: &str = "FROM messages m
             WHERE m.kind = 'request' AND (?1 IS NULL OR m.sender = ?1 OR m.recipient = ?1) AND (?2 IS NULL OR m.conversation = ?2)
               AND NOT EXISTS (SELECT 1 FROM messages r WHERE r.reply_to = m.id AND r.kind = 'final')";
		let page = |filter: &str, after: Option<i64>| -> Result<(Vec<StatusLine>, i64, Option<i64>)> {
			let mut cvals = vec![opt_text(who), opt_text(conversation)];
			cvals.extend(scope_count_vals.iter().cloned());
			let total: i64 =
				self.conn.query_row(&format!("SELECT count(*) {filter}{scope_count_sql}"), params_from_iter(cvals), |r| r.get(0))?;
			let mut pvals = vec![opt_text(who), opt_text(conversation), Value::Integer(after.unwrap_or(0)), Value::Integer(limit + 1)];
			pvals.extend(scope_page_vals.iter().cloned());
			let mut stmt =
				self.conn.prepare(&format!("SELECT m.id, m.seq {filter}{scope_page_sql} AND m.seq > ?3 ORDER BY m.seq LIMIT ?4"))?;
			let rows: Vec<(String, i64)> =
				stmt.query_map(params_from_iter(pvals), |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<std::result::Result<_, _>>()?;
			let more = rows.len() as i64 > limit;
			let mut lines = Vec::new();
			let mut last = None;
			for (id, seq) in rows.into_iter().take(limit as usize) {
				lines.push(self.status_line(&self.view_without_body(&id)?, now)?);
				last = Some(seq);
			}
			Ok((lines, total, if more { last } else { None }))
		};
		let (unack, unack_total, next_unack) = page(UNACK, unacknowledged_after)?;
		let (unanswered, unans_total, next_unans) = page(UNANS, unanswered_after)?;
		const ATTEMPTS: &str = "FROM attempts a JOIN messages m ON m.id = a.message_id
             WHERE a.id = (SELECT max(id) FROM attempts b WHERE b.message_id = a.message_id)
               AND a.state IN ('failed', 'uncertain', 'started')
               AND (?1 IS NULL OR m.sender = ?1 OR m.recipient = ?1) AND (?2 IS NULL OR m.conversation = ?2)";
		let mut avals = vec![opt_text(who), opt_text(conversation)];
		avals.extend(scope_count_vals.iter().cloned());
		let all_candidates: i64 =
			self.conn.query_row(&format!("SELECT count(*) {ATTEMPTS}{scope_count_sql}"), params_from_iter(avals.clone()), |r| r.get(0))?;
		let actionable = format!(
			"{ATTEMPTS}{scope_count_sql} AND NOT EXISTS(SELECT 1 FROM acks k WHERE k.message_id=m.id AND k.reader=m.recipient) AND NOT EXISTS(SELECT 1 FROM work_annotations w WHERE w.message_id=m.id)"
		);
		let attempts_total: i64 = self.conn.query_row(&format!("SELECT count(*) {actionable}"), params_from_iter(avals), |r| r.get(0))?;
		let (scope_att_sql, scope_att_vals) = conv_in_sql("m.conversation", allowed, 4);
		let actionable_page = format!(
			"{ATTEMPTS}{scope_att_sql} AND NOT EXISTS(SELECT 1 FROM acks k WHERE k.message_id=m.id AND k.reader=m.recipient) AND NOT EXISTS(SELECT 1 FROM work_annotations w WHERE w.message_id=m.id)"
		);
		let mut apvals = vec![opt_text(who), opt_text(conversation), Value::Integer(limit)];
		apvals.extend(scope_att_vals);
		let mut stmt = self.conn.prepare(&format!(
			"SELECT a.id, a.message_id, a.endpoint, a.generation, a.state, a.started_at_ms, a.finished_at_ms, a.exit_code, a.error {actionable_page} ORDER BY a.id LIMIT ?3"
		))?;
		let attempts = stmt.query_map(params_from_iter(apvals), attempt_row)?.collect::<std::result::Result<_, _>>()?;
		Ok(StatusView {
			broker_name: None,
			participants: None,
			store_id: self.store_id()?,
			head_seq: self.head_seq()?,
			unacknowledged: unack,
			unacknowledged_total: unack_total,
			next_unacknowledged_after: next_unack,
			unanswered,
			unanswered_total: unans_total,
			next_unanswered_after: next_unans,
			uncertain_or_failed_submissions: attempts,
			uncertain_or_failed_total: attempts_total,
			attention_omitted_total: all_candidates - attempts_total,
			endpoints: self.endpoints()?,
			watchers: Vec::new(),
		})
	}

	/// Explicit annotations never acknowledge messages or synthesize replies.
	pub fn annotate_work(&mut self, actor: &str, id: &str, by: Option<&str>, reason: &str) -> Result<()> {
		let kind = match by {
			Some(b) => AnnotationKind::Superseded(b),
			None => AnnotationKind::Rehearsal,
		};
		self.annotate_work_kind(actor, id, kind, reason, None)
	}

	/// Single-request explicit retirement (reuses Schema 3 `work_annotations.retired`).
	pub fn retire_work(&mut self, actor: &str, id: &str, reason: &str, allowed: Option<&[String]>) -> Result<()> {
		self.annotate_work_kind(actor, id, AnnotationKind::Retired, reason, allowed)
	}

	pub fn annotate_work_kind(
		&mut self,
		actor: &str,
		id: &str,
		kind: AnnotationKind<'_>,
		reason: &str,
		allowed: Option<&[String]>,
	) -> Result<()> {
		self.require_participant(actor)?;
		if reason.trim().is_empty() || reason.len() > 1024 {
			return Err(StoreError::new(ErrorCode::BadRequest, "reason must contain 1-1024 bytes"));
		}
		let old = self.view_without_body(id)?;
		if old.sender != actor || old.kind != Kind::Request {
			return Err(StoreError::new(ErrorCode::BadRequest, "only the request sender may annotate it"));
		}
		if let Some(list) = allowed
			&& !list.iter().any(|c| c == &old.conversation)
		{
			return Err(StoreError::new(
				ErrorCode::BadRequest,
				format!("conversation {:?} is not allowed for participant {actor:?}", old.conversation),
			));
		}
		let by = match kind {
			AnnotationKind::Superseded(b) => Some(b),
			AnnotationKind::Rehearsal | AnnotationKind::Retired => None,
		};
		if let Some(by) = by {
			let new = self.view_without_body(by)?;
			if new.kind != Kind::Request
				|| new.sender != actor
				|| new.recipient != old.recipient
				|| new.conversation != old.conversation
				|| new.seq <= old.seq
			{
				return Err(StoreError::new(
					ErrorCode::BadRequest,
					"replacement must be a newer request with the same participants and conversation",
				));
			}
		}
		let want_rehearsal = matches!(kind, AnnotationKind::Rehearsal);
		let want_retired = matches!(kind, AnnotationKind::Retired);
		let now = now_ms();
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		// One immutable annotation; conflicting rewrites are refused rather than silently changing history.
		let previous: Option<(Option<String>, bool, String, String, bool)> = tx
			.query_row("SELECT by_request,rehearsal,actor,reason,retired FROM work_annotations WHERE message_id=?1", [id], |r| {
				Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
			})
			.optional()?;
		if let Some(previous) = previous {
			if previous == (by.map(str::to_owned), want_rehearsal, actor.to_owned(), reason.to_owned(), want_retired) {
				return Ok(());
			}
			return Err(StoreError::new(ErrorCode::Conflict, "request already has a different annotation"));
		}
		if want_retired {
			let has_final: bool =
				tx.query_row("SELECT EXISTS(SELECT 1 FROM messages WHERE reply_to=?1 AND kind='final')", [id], |r| r.get(0))?;
			if has_final {
				return Err(StoreError::new(ErrorCode::Conflict, "request already has a final reply"));
			}
		}
		tx.execute(
			"INSERT INTO work_annotations (message_id,by_request,rehearsal,actor,reason,at_ms,retired) VALUES (?1,?2,?3,?4,?5,?6,?7)",
			params![id, by, i64::from(want_rehearsal), actor, reason, now, i64::from(want_retired)],
		)?;
		let event_kind = match kind {
			AnnotationKind::Superseded(_) => "superseded",
			AnnotationKind::Rehearsal => "rehearsal",
			AnnotationKind::Retired => "retired",
		};
		let detail = match kind {
			AnnotationKind::Retired => json!({"actor":actor,"reason":reason}).to_string(),
			AnnotationKind::Superseded(_) | AnnotationKind::Rehearsal => json!({"by":by,"actor":actor,"reason":reason}).to_string(),
		};
		for audience in BTreeSet::from([old.sender.as_str(), old.recipient.as_str()]) {
			tx.execute(
				"INSERT INTO events (at_ms,kind,audience,message_id,conversation,detail) VALUES (?1,?2,?3,?4,?5,?6)",
				params![now, event_kind, audience, id, old.conversation, detail],
			)?;
		}
		tx.commit()?;
		Ok(())
	}

	pub fn current(
		&self,
		who: Option<&str>,
		conversation: Option<&str>,
		limit: u32,
		after: Option<String>,
		history: bool,
	) -> Result<CurrentView> {
		self.current_scoped(who, conversation, None, limit, after, history)
	}

	pub fn current_scoped(
		&self,
		who: Option<&str>,
		conversation: Option<&str>,
		allowed: Option<&[String]>,
		limit: u32,
		after: Option<String>,
		history: bool,
	) -> Result<CurrentView> {
		if let Some(who) = who {
			self.require_participant(who)?;
		}
		// Pin ordering to the first page's head so later progress cannot move an
		// unseen pending request across a continuation cursor.
		let (snapshot, before) = match after {
			None => (self.head_seq()?, i64::MAX),
			Some(cursor) => {
				let parsed = cursor.split_once(':').and_then(|(s, b)| Some((s.parse::<i64>().ok()?, b.parse::<i64>().ok()?)));
				match parsed {
					Some((s, b)) if s >= 0 && b > 0 && b <= s => (s, b),
					_ => return Err(StoreError::new(ErrorCode::BadRequest, "invalid current-work cursor; repeat the original filters")),
				}
			}
		};
		let (scope_count_sql, scope_count_vals) = conv_in_sql("m.conversation", allowed, 5);
		let filter_base = "FROM messages m LEFT JOIN work_annotations w ON w.message_id=m.id
            WHERE m.kind='request' AND m.seq <= ?4 AND (?1 IS NULL OR m.sender=?1 OR m.recipient=?1)
            AND (?2 IS NULL OR m.conversation=?2)
            AND (?3 OR (w.message_id IS NULL AND NOT EXISTS(SELECT 1 FROM messages r WHERE r.reply_to=m.id AND r.kind='final')))";
		let mut cvals = vec![opt_text(who), opt_text(conversation), Value::Integer(i64::from(history)), Value::Integer(snapshot)];
		cvals.extend(scope_count_vals);
		let total =
			self.conn.query_row(&format!("SELECT count(*) {filter_base}{scope_count_sql}"), params_from_iter(cvals), |r| r.get(0))?;
		let limit = limit.clamp(1, MAX_PAGE) as usize;
		let (scope_page_sql, scope_page_vals) = conv_in_sql("m.conversation", allowed, 7);
		let mut pvals = vec![
			opt_text(who),
			opt_text(conversation),
			Value::Integer(i64::from(history)),
			Value::Integer(snapshot),
			Value::Integer(before),
			Value::Integer(limit as i64 + 1),
		];
		pvals.extend(scope_page_vals);
		let mut stmt = self.conn.prepare(&format!(
			"SELECT * FROM (SELECT m.id,m.seq,w.by_request,w.reason,w.rehearsal,
             max(m.seq,coalesce((SELECT max(p.seq) FROM messages p WHERE p.reply_to=m.id AND p.kind='progress' AND p.seq<=?4),m.seq)) AS activity_seq, w.retired
             {filter_base}{scope_page_sql}) WHERE activity_seq < ?5 ORDER BY activity_seq DESC LIMIT ?6"
		))?;
		let records = stmt
			.query_map(params_from_iter(pvals), |r| {
				Ok((
					r.get::<_, String>(0)?,
					r.get::<_, i64>(1)?,
					r.get::<_, Option<String>>(2)?,
					r.get::<_, Option<String>>(3)?,
					r.get::<_, Option<bool>>(4)?,
					r.get::<_, i64>(5)?,
					r.get::<_, Option<bool>>(6)?,
				))
			})?
			.collect::<std::result::Result<Vec<_>, _>>()?;
		let more = records.len() > limit;
		let mut rows = Vec::new();
		for (id, seq, superseded_by, reason, rehearsal, activity_seq, retired) in records.into_iter().take(limit) {
			let message = self.status_line(&self.view_without_body(&id)?, now_ms())?;
			let progress: Option<String> = self
				.conn
				.query_row(
					"SELECT id FROM messages WHERE reply_to=?1 AND kind='progress' AND seq<=?2 ORDER BY seq DESC LIMIT 1",
					params![id, snapshot],
					|r| r.get(0),
				)
				.optional()?;
			let latest_progress = progress.map(|id| self.status_line(&self.view_without_body(&id)?, now_ms())).transpose()?;
			let state = if retired == Some(true) {
				"retired"
			} else if superseded_by.is_some() {
				"superseded"
			} else if rehearsal == Some(true) {
				"rehearsal"
			} else if message.answered_by.is_some() {
				"final"
			} else if message.received {
				"received-pending"
			} else {
				"unreceived"
			}
			.to_owned();
			let delivery_state = self
				.conn
				.query_row("SELECT state FROM attempts WHERE message_id=?1 ORDER BY id DESC LIMIT 1", [&id], |r| r.get(0))
				.optional()?;
			rows.push(CurrentLine {
				delivery_state,
				annotation_reason: reason.clone(),
				seq,
				activity_seq,
				message,
				state,
				superseded_by,
				rehearsal_reason: if rehearsal == Some(true) { reason } else { None },
				latest_progress,
			});
		}
		let next_after = if more { rows.last().map(|r| format!("{snapshot}:{}", r.activity_seq)) } else { None };
		Ok(CurrentView { broker_name: None, endpoints: self.endpoints()?, rows, total, next_after, snapshot_seq: snapshot })
	}

	pub fn endpoints(&self) -> Result<Vec<EndpointView>> {
		let mut stmt = self.conn.prepare("SELECT name, session, exe, generation, registered_at_ms FROM endpoints ORDER BY name")?;
		let rows = stmt.query_map([], |r| {
			Ok(EndpointView { name: r.get(0)?, session: r.get(1)?, exe: r.get(2)?, generation: r.get(3)?, registered_at_ms: r.get(4)? })
		})?;
		Ok(rows.collect::<std::result::Result<_, _>>()?)
	}

	/// Legacy callers get the safe default too; intentional replacements use endpoint_bind.
	pub fn endpoint_register(&mut self, name: &str, session: &str, exe: &str) -> Result<EndpointView> {
		Ok(self.endpoint_bind(name, session, exe, BindMode::Plain)?.endpoint)
	}

	/// Compare the generation before the identical-binding fast path, atomically with replacement.
	pub fn endpoint_bind(&mut self, name: &str, session: &str, exe: &str, mode: BindMode) -> Result<BindResult> {
		if matches!(mode, BindMode::ReplaceGeneration { generation } if generation <= 0) {
			return Err(StoreError::new(ErrorCode::BadRequest, "expected generation must be positive"));
		}
		self.require_participant(name)?;
		if !valid_token(session, 128) {
			return Err(StoreError::new(ErrorCode::BadRequest, "session must be 1-128 of [A-Za-z0-9-_.:]"));
		}
		if !exe.starts_with('/') {
			return Err(StoreError::new(ErrorCode::BadRequest, "the adapter executable must be an absolute path"));
		}
		let now = now_ms();
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		let current: Option<EndpointView> = tx
			.query_row("SELECT name,session,exe,generation,registered_at_ms FROM endpoints WHERE name=?1", [name], |r| {
				Ok(EndpointView { name: r.get(0)?, session: r.get(1)?, exe: r.get(2)?, generation: r.get(3)?, registered_at_ms: r.get(4)? })
			})
			.optional()?;
		let conflict = || {
			let detail = match &current {
				Some(ep) => format!(
					"current session {:?}, executable {:?}, generation {}, registered at {} ms; inspect chatctl peers; upgrade old chatctl and use endpoint register --as {name} --replace-generation {} (or --replace for unconditional replacement)",
					ep.session, ep.exe, ep.generation, ep.registered_at_ms, ep.generation
				),
				None => "current binding is missing; inspect chatctl peers; use plain register to create a binding".into(),
			};
			StoreError::new(ErrorCode::Conflict, format!("endpoint {name:?}: {detail}"))
		};
		if let BindMode::ReplaceGeneration { generation } = mode
			&& current.as_ref().is_none_or(|ep| ep.generation != generation)
		{
			return Err(conflict());
		}
		if let Some(ep) = &current {
			if ep.session == session && ep.exe == exe {
				return Ok(BindResult { endpoint: ep.clone(), changed: false });
			}
			if mode == BindMode::Plain {
				return Err(conflict());
			}
		}
		let generation: i64 =
			tx.query_row("SELECT coalesce(max(generation), 0) + 1 FROM endpoints WHERE name = ?1", [name], |r| r.get(0))?;
		// Generations only grow, even across a deleted row: the attempts made under it and the generation
		// recorded when it was unregistered both raise the floor.
		let floor: i64 = tx.query_row("SELECT coalesce(max(generation), 0) + 1 FROM attempts WHERE endpoint = ?1", [name], |r| r.get(0))?;
		let retired: i64 = tx
			.query_row("SELECT value FROM meta WHERE key = ?1", [retired_generation_key(name)], |r| r.get::<_, String>(0))
			.optional()?
			.map(|v| v.parse().map_err(|_| StoreError::new(ErrorCode::Storage, format!("retired generation of {name} is not an integer"))))
			.transpose()?
			.unwrap_or(0);
		let generation = generation.max(floor).max(retired + 1);
		tx.execute(
            "INSERT INTO endpoints (name, session, exe, generation, registered_at_ms) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (name) DO UPDATE SET session = excluded.session, exe = excluded.exe, generation = excluded.generation, registered_at_ms = excluded.registered_at_ms",
            params![name, session, exe, generation, now],
        )?;
		tx.execute(
			"INSERT INTO events (at_ms, kind, audience, message_id, conversation, detail) VALUES (?1, 'endpoint_registered', ?2, NULL, NULL, ?3)",
			params![now, name, json!({"session": session, "exe": exe, "generation": generation}).to_string()],
		)?;
		tx.commit()?;
		Ok(BindResult {
			endpoint: EndpointView { name: name.into(), session: session.into(), exe: exe.into(), generation, registered_at_ms: now },
			changed: true,
		})
	}

	/// Removes a participant's endpoint, making it a pull participant. Returns the removed binding and
	/// how many of its submissions are still in flight, or `None` when it had no endpoint (nothing is
	/// written). Messages are untouched: everything unacknowledged stays in the inbox for `wait`,
	/// `receive` and `take`. The removed generation is kept, so a later registration gets a higher
	/// one; an attempt still running under it is fenced like one after a rebind (`begin_attempt`
	/// refuses queued selections, and its result is recorded with `stale_generation` and never retried
	/// automatically).
	pub fn endpoint_unregister(&mut self, name: &str) -> Result<Option<(EndpointView, i64)>> {
		self.require_participant(name)?;
		let now = now_ms();
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		let current: Option<EndpointView> = tx
			.query_row("SELECT name, session, exe, generation, registered_at_ms FROM endpoints WHERE name = ?1", [name], |r| {
				Ok(EndpointView { name: r.get(0)?, session: r.get(1)?, exe: r.get(2)?, generation: r.get(3)?, registered_at_ms: r.get(4)? })
			})
			.optional()?;
		let Some(ep) = current else {
			return Ok(None);
		};
		let in_flight: i64 = tx.query_row(
			"SELECT count(*) FROM attempts WHERE endpoint = ?1 AND generation = ?2 AND state = 'started'",
			params![name, ep.generation],
			|r| r.get(0),
		)?;
		tx.execute("DELETE FROM endpoints WHERE name = ?1", [name])?;
		tx.execute(
			"INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
			params![retired_generation_key(name), ep.generation.to_string()],
		)?;
		tx.execute(
			"INSERT INTO events (at_ms, kind, audience, message_id, conversation, detail) VALUES (?1, 'endpoint_unregistered', ?2, NULL, NULL, ?3)",
			params![
				now,
				name,
				json!({"session": ep.session, "exe": ep.exe, "generation": ep.generation, "in_flight": in_flight}).to_string()
			],
		)?;
		tx.commit()?;
		Ok(Some((ep, in_flight)))
	}

	/// Explicit operator redelivery: later attempts start a fresh retry budget under the current
	/// binding. This is the only way past an uncertain or fenced attempt.
	pub fn redeliver(&mut self, id: &str) -> Result<()> {
		let now = now_ms();
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		let exists: i64 = tx.query_row("SELECT count(*) FROM messages WHERE id = ?1", [id], |r| r.get(0))?;
		if exists == 0 {
			return Err(StoreError::new(ErrorCode::NotFound, format!("no message {id}")));
		}
		let retired: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM work_annotations WHERE message_id=?1)", [id], |r| r.get(0))?;
		if retired {
			return Err(StoreError::new(ErrorCode::Conflict, "annotated request is retired; create a new request instead"));
		}
		let running: i64 = tx.query_row("SELECT count(*) FROM attempts WHERE message_id = ?1 AND state = 'started'", [id], |r| r.get(0))?;
		if running > 0 {
			return Err(StoreError::new(ErrorCode::Busy, "an attempt for this message is in flight"));
		}
		let last: i64 = tx.query_row("SELECT coalesce(max(id), 0) FROM attempts WHERE message_id = ?1", [id], |r| r.get(0))?;
		tx.execute(
			"INSERT INTO redeliveries (message_id, after_attempt, at_ms) VALUES (?1, ?2, ?3)
             ON CONFLICT (message_id) DO UPDATE SET after_attempt = excluded.after_attempt, at_ms = excluded.at_ms",
			params![id, last, now],
		)?;
		tx.commit()?;
		Ok(())
	}

	/// Messages due a submission attempt now, per the declared policy:
	/// - addressed to a participant with a registered endpoint, and not yet acknowledged;
	/// - of a kind in `waking(participant)`, or explicitly redelivered (other kinds wait for the digest
	///   of the next waking push, see `queued_for_wake`);
	/// - considering only attempts after the last explicit redelivery: none yet; or the latest
	///   failed under the CURRENT generation, fewer than MAX_FAILED_ATTEMPTS failures, and its
	///   backoff elapsed. A submitted, started or uncertain latest attempt, or a failure under an
	///   older generation, is never retried automatically.
	pub fn due_deliveries(&self, now: i64, waking: &dyn Fn(&str) -> Vec<Kind>) -> Result<Vec<Delivery>> {
		self.due_deliveries_scoped(now, waking, &|_| None)
	}

	pub fn due_deliveries_scoped(
		&self,
		now: i64,
		waking: &dyn Fn(&str) -> Vec<Kind>,
		allowed: &dyn Fn(&str) -> Option<Vec<String>>,
	) -> Result<Vec<Delivery>> {
		let mut out = Vec::new();
		for ep in self.endpoints()? {
			let kinds = waking(&ep.name);
			let scope = allowed(&ep.name);
			let (scope_sql, mut scope_vals) = conv_in_sql("m.conversation", scope.as_deref(), 2);
			let mut vals = vec![Value::Text(ep.name.clone())];
			vals.append(&mut scope_vals);
			let mut stmt = self.conn.prepare(&format!(
				"SELECT m.id, m.kind, EXISTS (SELECT 1 FROM redeliveries r WHERE r.message_id = m.id) FROM messages m
                 WHERE m.recipient = ?1{scope_sql}
                   AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.reader = m.recipient AND a.message_id = m.id)
                 ORDER BY m.seq"
			))?;
			let rows: Vec<(String, String, bool)> = stmt
				.query_map(params_from_iter(vals), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
				.collect::<std::result::Result<_, _>>()?;
			for (id, kind, redelivered) in rows {
				if !redelivered && !kinds.contains(&kind_of(&kind)?) {
					continue;
				}
				if is_due(&self.conn, &id, &ep, now)? {
					out.push(Delivery { message: self.view_without_body(&id)?, endpoint: ep.clone() });
				}
			}
		}
		Ok(out)
	}

	/// Whether a push may go to `ep` now: in this binding's generation, the latest push did not start
	/// within `min_interval_ms` or its message is acknowledged, and no submitted, started or uncertain
	/// push of a still-unacknowledged message started within `inflight_ms`. An old session's attempts
	/// cannot throttle a new binding.
	/// `handled_since` is when the recipient's newest completed turn STARTED, if its session log shows
	/// one: a push started before then was taken up by a turn that has finished, so it no longer holds
	/// either the minimum interval or the in-flight window even if that turn did not acknowledge it.
	pub fn push_allowed(
		&self,
		ep: &EndpointView,
		now: i64,
		min_interval_ms: i64,
		inflight_ms: i64,
		handled_since: Option<i64>,
	) -> Result<bool> {
		Ok(self.push_hold(ep, now, min_interval_ms, inflight_ms, handled_since)?.is_none())
	}

	/// The adapter and receipts share precisely the same precedence and generation fencing.
	/// A receipt passes no completed-turn evidence and labels that limitation explicitly.
	pub fn push_hold(
		&self,
		ep: &EndpointView,
		now: i64,
		min_interval_ms: i64,
		inflight_ms: i64,
		handled_since: Option<i64>,
	) -> Result<Option<PushHold>> {
		// The interval spaces pushes to a recipient that has not taken up the last one; once that
		// message is acknowledged or taken up by a completed turn, it holds nothing.
		let last: Option<(i64, String, i64, bool)> = self
			.conn
			.query_row(
				"SELECT t.id,t.message_id,t.started_at_ms,
                    EXISTS (SELECT 1 FROM acks a WHERE a.reader=m.recipient AND a.message_id=m.id)
             FROM attempts t JOIN messages m ON m.id=t.message_id
             WHERE t.endpoint=?1 AND t.generation=?2 AND t.state <> 'failed'
             ORDER BY t.started_at_ms DESC,t.id DESC LIMIT 1",
				params![ep.name, ep.generation],
				|r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
			)
			.optional()?;
		if let Some((attempt, message_id, started_at_ms, false)) = last
			&& min_interval_ms > 0
			&& now - started_at_ms < min_interval_ms
			&& handled_since.is_none_or(|since| started_at_ms >= since)
		{
			return Ok(Some(PushHold::MinimumInterval {
				attempt,
				message_id,
				started_at_ms,
				until_ms: started_at_ms.saturating_add(min_interval_ms),
			}));
		}
		let inflight: Option<(i64, String, String, i64)> = self
			.conn
			.query_row(
				"SELECT t.id,t.message_id,t.state,t.started_at_ms FROM attempts t JOIN messages m ON m.id=t.message_id
             WHERE t.endpoint=?1 AND t.generation=?2 AND t.state IN ('started','submitted','uncertain')
               AND t.started_at_ms > ?3 AND t.started_at_ms >= ?4
               AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.reader=m.recipient AND a.message_id=m.id)
             ORDER BY t.started_at_ms DESC,t.id DESC LIMIT 1",
				params![ep.name, ep.generation, now - inflight_ms, handled_since.unwrap_or(i64::MIN)],
				|r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
			)
			.optional()?;
		Ok(inflight.map(|(attempt, message_id, state, started_at_ms)| PushHold::InFlight {
			attempt,
			message_id,
			state,
			started_at_ms,
			until_ms: started_at_ms.saturating_add(inflight_ms),
		}))
	}

	/// Bounded historical evidence for a receipt; never changes delivery eligibility.
	pub fn delivery_evidence(&self, m: &MessageView) -> Result<DeliveryEvidence> {
		let attempts_total = self.conn.query_row("SELECT count(*) FROM attempts WHERE message_id=?1", [&m.id], |r| r.get(0))?;
		let mut stmt = self.conn.prepare(
			"SELECT id,message_id,endpoint,generation,state,started_at_ms,finished_at_ms,exit_code,error
             FROM attempts WHERE message_id=?1 ORDER BY id DESC LIMIT 20",
		)?;
		let attempts = stmt.query_map([&m.id], attempt_row)?.collect::<std::result::Result<_, _>>()?;
		let digest = self
			.conn
			.query_row(
				"SELECT d.attempt,t.generation,t.message_id,d.at_ms FROM digests d JOIN attempts t ON t.id=d.attempt WHERE d.message_id=?1",
				[&m.id],
				|r| Ok(DigestEvidence { attempt: r.get(0)?, generation: r.get(1)?, with_message_id: r.get(2)?, at_ms: r.get(3)? }),
			)
			.optional()?;
		let retirement = self
			.conn
			.query_row("SELECT by_request,rehearsal,retired FROM work_annotations WHERE message_id=?1", [&m.id], |r| {
				Ok(RetirementEvidence { superseded_by: r.get(0)?, rehearsal: r.get(1)?, retired: r.get(2)? })
			})
			.optional()?;
		let redelivery = self
			.conn
			.query_row("SELECT after_attempt,at_ms FROM redeliveries WHERE message_id=?1", [&m.id], |r| {
				Ok(RedeliveryEvidence { after_attempt: r.get(0)?, at_ms: r.get(1)? })
			})
			.optional()?;
		Ok(DeliveryEvidence {
			attempts,
			attempts_total,
			acknowledged_at_ms: m.received_at_ms,
			final_reply_id: m.answered_by.clone(),
			digest,
			retirement,
			redelivery,
		})
	}

	/// Persists an attempt BEFORE the adapter runs. The selection is re-validated inside the same
	/// write transaction: if the message was acknowledged, redelivered or already attempted, or the
	/// endpoint was rebound (generation, session or executable changed) since `due_deliveries`,
	/// nothing is recorded and `None` is returned.
	pub fn begin_attempt(&mut self, d: &Delivery) -> Result<Option<i64>> {
		self.begin_attempt_scoped(d, None)
	}

	pub fn begin_attempt_scoped(&mut self, d: &Delivery, allowed: Option<&[String]>) -> Result<Option<i64>> {
		if let Some(list) = allowed
			&& !list.iter().any(|c| c == &d.message.conversation)
		{
			return Ok(None);
		}
		let now = now_ms();
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		let current: Option<EndpointView> = tx
			.query_row("SELECT name, session, exe, generation, registered_at_ms FROM endpoints WHERE name = ?1", [&d.endpoint.name], |r| {
				Ok(EndpointView { name: r.get(0)?, session: r.get(1)?, exe: r.get(2)?, generation: r.get(3)?, registered_at_ms: r.get(4)? })
			})
			.optional()?;
		let unchanged = current
			.as_ref()
			.is_some_and(|c| c.generation == d.endpoint.generation && c.session == d.endpoint.session && c.exe == d.endpoint.exe);
		let acked: i64 = tx.query_row(
			"SELECT count(*) FROM acks WHERE reader = ?1 AND message_id = ?2",
			params![d.message.recipient, d.message.id],
			|r| r.get(0),
		)?;
		if !unchanged || acked > 0 || d.message.recipient != d.endpoint.name || !is_due(&tx, &d.message.id, &d.endpoint, now)? {
			return Ok(None);
		}
		tx.execute(
			"INSERT INTO attempts (message_id, endpoint, generation, state, started_at_ms) VALUES (?1, ?2, ?3, 'started', ?4)",
			params![d.message.id, d.endpoint.name, d.endpoint.generation, now],
		)?;
		let attempt = tx.last_insert_rowid();
		tx.execute(
			"INSERT INTO events (at_ms, kind, audience, message_id, conversation, detail) VALUES (?1, 'submission', ?2, ?3, ?4, ?5)",
			params![
				now,
				d.message.sender,
				d.message.id,
				d.message.conversation,
				json!({"attempt": attempt, "endpoint": d.endpoint.name, "generation": d.endpoint.generation, "state": "started"})
					.to_string()
			],
		)?;
		tx.commit()?;
		Ok(Some(attempt))
	}

	/// Unacknowledged messages to `recipient` whose kind is not in `waking`, that no push has carried
	/// (no digest row, and no attempt of their own other than failed ones), except `exclude`: oldest
	/// first, at most `limit` (<= MAX_PAGE), with the total.
	pub fn queued_for_wake(&self, recipient: &str, waking: &[Kind], exclude: Option<&str>, limit: u32) -> Result<(Vec<MessageView>, i64)> {
		self.queued_for_wake_scoped(recipient, waking, exclude, limit, None)
	}

	pub fn queued_for_wake_scoped(
		&self,
		recipient: &str,
		waking: &[Kind],
		exclude: Option<&str>,
		limit: u32,
		allowed: Option<&[String]>,
	) -> Result<(Vec<MessageView>, i64)> {
		const QUEUED: &str = "FROM messages m
             WHERE m.recipient = ?1 AND (?2 IS NULL OR m.id <> ?2)
               AND ((m.kind = 'request' AND ?3) OR (m.kind = 'info' AND ?4) OR (m.kind = 'progress' AND ?5) OR (m.kind = 'final' AND ?6))
               AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.reader = m.recipient AND a.message_id = m.id)
               AND NOT EXISTS (SELECT 1 FROM work_annotations w WHERE w.message_id=m.id)
               AND NOT EXISTS (SELECT 1 FROM digests d WHERE d.message_id = m.id)
               AND NOT EXISTS (SELECT 1 FROM attempts t WHERE t.message_id = m.id AND t.state <> 'failed')";
		let queued = |k: Kind| !waking.contains(&k);
		let (q, i, p, f) = (queued(Kind::Request), queued(Kind::Info), queued(Kind::Progress), queued(Kind::Final));
		let (scope_count_sql, scope_count_vals) = conv_in_sql("m.conversation", allowed, 7);
		let mut cvals = vec![
			Value::Text(recipient.to_owned()),
			opt_text(exclude),
			Value::Integer(i64::from(q)),
			Value::Integer(i64::from(i)),
			Value::Integer(i64::from(p)),
			Value::Integer(i64::from(f)),
		];
		cvals.extend(scope_count_vals);
		let total: i64 =
			self.conn.query_row(&format!("SELECT count(*) {QUEUED}{scope_count_sql}"), params_from_iter(cvals), |r| r.get(0))?;
		let (scope_page_sql, scope_page_vals) = conv_in_sql("m.conversation", allowed, 8);
		let mut pvals = vec![
			Value::Text(recipient.to_owned()),
			opt_text(exclude),
			Value::Integer(i64::from(q)),
			Value::Integer(i64::from(i)),
			Value::Integer(i64::from(p)),
			Value::Integer(i64::from(f)),
			Value::Integer(limit.min(MAX_PAGE) as i64),
		];
		pvals.extend(scope_page_vals);
		let mut stmt = self.conn.prepare(&format!("SELECT m.id {QUEUED}{scope_page_sql} ORDER BY m.seq LIMIT ?7"))?;
		let ids: Vec<String> = stmt.query_map(params_from_iter(pvals), |r| r.get(0))?.collect::<std::result::Result<_, _>>()?;
		let items = ids.iter().map(|id| self.view_without_body(id)).collect::<Result<_>>()?;
		Ok((items, total))
	}

	/// Records an attempt's result: `submitted` (the adapter returned success; not receipt),
	/// `failed` (a confirmed failure; retried per policy) or `uncertain` (timeout or crash). When it was
	/// submitted, the messages its digest carried (`digested`) are recorded as delivered by digest; they
	/// stay unacknowledged.
	pub fn finish_attempt(
		&mut self,
		attempt: i64,
		state: &str,
		exit_code: Option<i32>,
		error: Option<&str>,
		backoff_ms: &[u64],
		digested: &[String],
	) -> Result<()> {
		if !["submitted", "failed", "uncertain"].contains(&state) {
			return Err(StoreError::new(ErrorCode::BadRequest, format!("attempt state {state:?}")));
		}
		let now = now_ms();
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		let (message_id, endpoint, generation): (String, String, i64) =
			tx.query_row("SELECT message_id, endpoint, generation FROM attempts WHERE id = ?1 AND state = 'started'", [attempt], |r| {
				Ok((r.get(0)?, r.get(1)?, r.get(2)?))
			})?;
		let next = if state == "failed" {
			let after: i64 = tx
				.query_row("SELECT after_attempt FROM redeliveries WHERE message_id = ?1", [&message_id], |r| r.get(0))
				.optional()?
				.unwrap_or(0);
			let failures: i64 = tx.query_row(
				"SELECT count(*) FROM attempts WHERE message_id = ?1 AND id > ?2 AND state = 'failed'",
				params![message_id, after],
				|r| r.get(0),
			)?;
			let step = backoff_ms.get((failures as usize).min(backoff_ms.len().saturating_sub(1))).copied().unwrap_or(0);
			Some(now + step as i64)
		} else {
			None
		};
		let error = error.map(|e| text::sanitize_line(e, 400));
		tx.execute(
			"UPDATE attempts SET state = ?1, finished_at_ms = ?2, exit_code = ?3, error = ?4, next_retry_at_ms = ?5 WHERE id = ?6",
			params![state, now, exit_code, error, next, attempt],
		)?;
		let (sender, conversation): (String, String) =
			tx.query_row("SELECT sender, conversation FROM messages WHERE id = ?1", [&message_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
		let current: Option<i64> =
			tx.query_row("SELECT generation FROM endpoints WHERE name = ?1", [&endpoint], |r| r.get(0)).optional()?;
		tx.execute(
			"INSERT INTO events (at_ms, kind, audience, message_id, conversation, detail) VALUES (?1, 'submission', ?2, ?3, ?4, ?5)",
			params![
				now,
				sender,
				message_id,
				conversation,
				json!({"attempt": attempt, "endpoint": endpoint, "generation": generation, "state": state, "exit_code": exit_code,
                           "stale_generation": current != Some(generation)})
				.to_string()
			],
		)?;
		if state == "submitted" {
			for id in digested {
				let row: Option<(String, String)> = tx
					.query_row("SELECT sender, conversation FROM messages WHERE id = ?1", [id], |r| Ok((r.get(0)?, r.get(1)?)))
					.optional()?;
				let Some((sender, conversation)) = row else { continue };
				let fresh = tx
					.execute("INSERT OR IGNORE INTO digests (message_id, attempt, at_ms) VALUES (?1, ?2, ?3)", params![id, attempt, now])?;
				if fresh == 1 {
					tx.execute(
						"INSERT INTO events (at_ms, kind, audience, message_id, conversation, detail) VALUES (?1, 'digested', ?2, ?3, ?4, ?5)",
						params![
							now,
							sender,
							id,
							conversation,
							json!({"attempt": attempt, "endpoint": endpoint, "with": message_id}).to_string()
						],
					)?;
				}
			}
		}
		tx.commit()?;
		Ok(())
	}

	/// At startup: attempts left `started` by a crash have an unknown external result.
	pub fn mark_interrupted_attempts(&mut self) -> Result<u64> {
		let ids: Vec<i64> = {
			let mut stmt = self.conn.prepare("SELECT id FROM attempts WHERE state = 'started' ORDER BY id")?;
			stmt.query_map([], |r| r.get(0))?.collect::<std::result::Result<_, _>>()?
		};
		for id in &ids {
			self.finish_attempt(*id, "uncertain", None, Some("the daemon stopped while this submission was in flight"), &[], &[])?;
		}
		Ok(ids.len() as u64)
	}

	pub fn attempts_for(&self, message_id: &str) -> Result<Vec<AttemptView>> {
		let mut stmt = self.conn.prepare(
            "SELECT id, message_id, endpoint, generation, state, started_at_ms, finished_at_ms, exit_code, error FROM attempts WHERE message_id = ?1 ORDER BY id",
        )?;
		Ok(stmt.query_map([message_id], attempt_row)?.collect::<std::result::Result<_, _>>()?)
	}

	/// An SQLite-consistent online copy (the backup API), never a raw file copy of a live WAL store.
	pub fn backup_to(&self, path: &Path) -> Result<i64> {
		if path.exists() {
			return Err(StoreError::new(ErrorCode::Conflict, format!("{} already exists", path.display())));
		}
		let head = self.head_seq()?;
		let mut dst = Connection::open(path)?;
		{
			let backup = rusqlite::backup::Backup::new(&self.conn, &mut dst)?;
			backup.run_to_completion(256, std::time::Duration::from_millis(5), None)?;
		}
		Ok(head)
	}

	pub fn conn(&mut self) -> &mut Connection {
		&mut self.conn
	}

	/// Requests addressed to `recipient` without a stored final reply.
	pub fn unanswered_to(&self, recipient: &str) -> Result<i64> {
		Ok(self.conn.query_row(
			"SELECT count(*) FROM messages m WHERE m.kind = 'request' AND m.recipient = ?1
               AND NOT EXISTS (SELECT 1 FROM messages r WHERE r.reply_to = m.id AND r.kind = 'final')",
			[recipient],
			|r| r.get(0),
		)?)
	}

	/// Open (unanswered, unannotated, in-scope) requests addressed to `recipient` created at or after
	/// `created_since_ms` (when `Some`), returning the count plus the oldest request's creation time
	/// and ID for stall detection.
	pub fn stall_open_requests(&self, recipient: &str, allowed: Option<&[String]>, created_since_ms: Option<i64>) -> Result<StallOpen> {
		let (scope_sql, mut scope_vals) = conv_in_sql("m.conversation", allowed, 3);
		let mut vals = vec![
			Value::Text(recipient.to_owned()),
			match created_since_ms {
				Some(t) => Value::Integer(t),
				None => Value::Null,
			},
		];
		vals.append(&mut scope_vals);
		let base = format!(
			"FROM messages m WHERE m.kind = 'request' AND m.recipient = ?1
               AND (?2 IS NULL OR m.created_at_ms >= ?2){scope_sql}
               AND NOT EXISTS (SELECT 1 FROM messages r WHERE r.reply_to = m.id AND r.kind = 'final')
               AND NOT EXISTS (SELECT 1 FROM work_annotations w WHERE w.message_id = m.id)"
		);
		let count: i64 = self.conn.query_row(&format!("SELECT count(*) {base}"), params_from_iter(vals.clone()), |r| r.get(0))?;
		if count == 0 {
			return Ok(StallOpen::default());
		}
		let oldest: Option<(String, i64)> = self
			.conn
			.query_row(
				&format!("SELECT m.id, m.created_at_ms {base} ORDER BY m.created_at_ms ASC, m.seq ASC LIMIT 1"),
				params_from_iter(vals),
				|r| Ok((r.get(0)?, r.get(1)?)),
			)
			.optional()?;
		Ok(StallOpen { count, oldest_created_at_ms: oldest.as_ref().map(|(_, ts)| *ts), oldest_id: oldest.map(|(id, _)| id) })
	}

	/// The last health state reported for `subject` (an opaque record written by `health_transition`).
	pub fn health_record(&self, subject: &str) -> Result<Option<String>> {
		Ok(self.conn.query_row("SELECT value FROM meta WHERE key = ?1", [format!("health.{subject}")], |r| r.get(0)).optional()?)
	}

	/// Records `subject`'s new health and stores one info message from SYSTEM_SENDER per notice
	/// (recipient, summary, body), all in one transaction: a crash never leaves a notice without its
	/// record (which would repeat it after a restart) or a record without its notices.
	pub fn health_transition(&mut self, subject: &str, record: &str, notices: &[(String, String, String)]) -> Result<Vec<Receipt>> {
		let now = now_ms();
		let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
		tx.execute(
			"INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
			params![format!("health.{subject}"), record],
		)?;
		let mut receipts = Vec::new();
		for (recipient, summary, body) in notices {
			let id = uuid::Uuid::now_v7().to_string();
			let key = format!("health-{}", uuid::Uuid::new_v4());
			let summary = text::summary_of(Some(summary), body);
			let seq = insert_message(
				&tx,
				&NewMessage {
					id: &id,
					from: SYSTEM_SENDER,
					recipient,
					conversation: HEALTH_CONVERSATION,
					kind: Kind::Info,
					reply_to: None,
					summary: &summary,
					body,
					idempotency_key: &key,
				},
				now,
			)?;
			receipts.push(Receipt { id, seq, idempotency_key: key, duplicate: false, warning: None, delivery: None });
		}
		tx.commit()?;
		Ok(receipts)
	}

	pub fn add_participants(&mut self, names: &[String]) -> Result<()> {
		for name in names {
			if !valid_name(name) {
				return Err(StoreError::new(ErrorCode::BadRequest, format!("participant name {name:?} is not valid")));
			}
		}
		let tx = self.conn.transaction()?;
		for name in names {
			tx.execute("INSERT INTO participants(name) VALUES (?1)", [name])?;
		}
		tx.commit()?;
		Ok(())
	}

	pub fn participants(&self) -> Result<BTreeSet<String>> {
		let mut stmt = self.conn.prepare("SELECT name FROM participants")?;
		Ok(stmt.query_map([], |r| r.get(0))?.collect::<std::result::Result<_, _>>()?)
	}
}

/// The meta key holding the generation of `name`'s last unregistered endpoint.
fn retired_generation_key(name: &str) -> String {
	format!("endpoint_generation.{name}")
}

struct NewMessage<'a> {
	id: &'a str,
	from: &'a str,
	recipient: &'a str,
	conversation: &'a str,
	kind: Kind,
	reply_to: Option<&'a str>,
	summary: &'a str,
	body: &'a str,
	idempotency_key: &'a str,
}

/// Inserts a validated message and the event that announces it, inside the caller's transaction.
/// Returns its sequence number.
fn insert_message(tx: &rusqlite::Transaction<'_>, m: &NewMessage<'_>, now: i64) -> Result<i64> {
	tx.execute(
		"INSERT INTO events (at_ms, kind, audience, message_id, conversation, detail) VALUES (?1, 'message_stored', ?2, ?3, ?4, ?5)",
		params![
			now,
			m.recipient,
			m.id,
			m.conversation,
			json!({"sender": m.from, "kind": m.kind.as_str(), "summary": m.summary, "reply_to": m.reply_to}).to_string()
		],
	)?;
	let seq = tx.last_insert_rowid();
	tx.execute(
		"INSERT INTO messages (id, seq, conversation, sender, recipient, kind, reply_to, summary, body, idempotency_key, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
		params![m.id, seq, m.conversation, m.from, m.recipient, m.kind.as_str(), m.reply_to, m.summary, m.body, m.idempotency_key, now],
	)?;
	Ok(seq)
}

/// The retry policy for one message and endpoint (see `Store::due_deliveries`).
fn is_due(conn: &Connection, id: &str, ep: &EndpointView, now: i64) -> Result<bool> {
	let retired: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM work_annotations WHERE message_id=?1)", [id], |r| r.get(0))?;
	if retired {
		return Ok(false);
	}
	let redelivery: Option<i64> =
		conn.query_row("SELECT after_attempt FROM redeliveries WHERE message_id = ?1", [id], |r| r.get(0)).optional()?;
	// A push's digest delivered it, so it is not pushed again on its own unless explicitly redelivered.
	if redelivery.is_none() {
		let digested: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM digests WHERE message_id = ?1)", [id], |r| r.get(0))?;
		if digested {
			return Ok(false);
		}
	}
	let after = redelivery.unwrap_or(0);
	let latest: Option<(String, i64, Option<i64>)> = conn
		.query_row(
			"SELECT state, generation, next_retry_at_ms FROM attempts WHERE message_id = ?1 AND id > ?2 ORDER BY id DESC LIMIT 1",
			params![id, after],
			|r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
		)
		.optional()?;
	Ok(match latest {
		None => true,
		Some((state, generation, next)) if state == "failed" && generation == ep.generation => {
			let failures: i64 = conn.query_row(
				"SELECT count(*) FROM attempts WHERE message_id = ?1 AND id > ?2 AND state = 'failed'",
				params![id, after],
				|r| r.get(0),
			)?;
			failures < MAX_FAILED_ATTEMPTS && next.is_none_or(|n| now >= n)
		}
		Some(_) => false,
	})
}

fn event_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<EventView> {
	let detail: String = r.get(6)?;
	Ok(EventView {
		seq: r.get(0)?,
		at_ms: r.get(1)?,
		kind: r.get(2)?,
		audience: r.get(3)?,
		message_id: r.get(4)?,
		conversation: r.get(5)?,
		detail: serde_json::from_str(&detail).unwrap_or(serde_json::Value::String(detail)),
	})
}

fn attempt_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<AttemptView> {
	Ok(AttemptView {
		attempt: r.get(0)?,
		message_id: r.get(1)?,
		endpoint: r.get(2)?,
		generation: r.get(3)?,
		state: r.get(4)?,
		started_at_ms: r.get(5)?,
		finished_at_ms: r.get(6)?,
		exit_code: r.get(7)?,
		error: r.get(8)?,
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	fn store() -> (Store, std::path::PathBuf) {
		let dir = std::env::temp_dir().join(format!("chatd-store-{}-{}", std::process::id(), uuid::Uuid::new_v4()));
		std::fs::create_dir_all(&dir).unwrap();
		let mut s = Store::open(&dir.join("chat.db")).unwrap();
		s.migrate(&["claude".into(), "codex".into()]).unwrap();
		(s, dir)
	}

	fn send(s: &mut Store, key: &str) -> String {
		s.send(&SendReq {
			from: "claude".into(),
			to: Some("codex".into()),
			conversation: Some("c".into()),
			kind: Kind::Request,
			reply_to: None,
			idempotency_key: key.into(),
			summary: None,
			body: "b".into(),
		})
		.unwrap()
		.id
	}

	#[test]
	fn a_selection_acknowledged_before_its_attempt_is_not_attempted() {
		let (mut s, dir) = store();
		s.endpoint_bind("codex", "old", "/bin/true", BindMode::Replace).unwrap();
		let id = send(&mut s, "k");
		let due = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap();
		assert_eq!(due.len(), 1);
		s.ack("codex", std::slice::from_ref(&id)).unwrap();
		assert_eq!(s.begin_attempt(&due[0]).unwrap(), None);
		assert!(s.attempts_for(&id).unwrap().is_empty());
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn a_selection_rebound_before_its_attempt_is_not_sent_to_the_old_session() {
		let (mut s, dir) = store();
		s.endpoint_bind("codex", "old", "/bin/true", BindMode::Replace).unwrap();
		let id = send(&mut s, "k");
		let due = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap();
		s.endpoint_bind("codex", "new", "/bin/true", BindMode::Replace).unwrap();
		assert_eq!(s.begin_attempt(&due[0]).unwrap(), None, "the old binding's selection is fenced");
		let fresh = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap();
		assert_eq!(fresh[0].endpoint.session, "new");
		assert!(s.begin_attempt(&fresh[0]).unwrap().is_some());
		assert_eq!(s.attempts_for(&id).unwrap()[0].generation, 2);
		let _ = std::fs::remove_dir_all(dir);
	}

	/// Codex's reproduction: two queued requests, the first attempt running, then a rebind and/or
	/// an acknowledgement before the second selection is claimed.
	fn queued_pair(rebind: bool, ack: bool) {
		let (mut s, dir) = store();
		let first = send(&mut s, "k1");
		let second = send(&mut s, "k2");
		s.endpoint_bind("codex", "old-session", "/bin/true", BindMode::Replace).unwrap();
		let due = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap();
		assert_eq!(due.len(), 2);
		assert!(s.begin_attempt(&due[0]).unwrap().is_some(), "the first old-session attempt is genuinely in flight");
		if rebind {
			s.endpoint_bind("codex", "new-session", "/bin/true", BindMode::Replace).unwrap();
		}
		if ack {
			s.ack("codex", std::slice::from_ref(&second)).unwrap();
		}
		assert_eq!(s.begin_attempt(&due[1]).unwrap(), None, "the stale selection must not spawn (rebind {rebind}, ack {ack})");
		assert!(s.attempts_for(&second).unwrap().is_empty());
		let first_attempts = s.attempts_for(&first).unwrap();
		assert_eq!((first_attempts.len(), first_attempts[0].generation, first_attempts[0].state.as_str()), (1, 1, "started"));
		let fresh = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap();
		if ack {
			assert!(fresh.iter().all(|d| d.message.id != second));
		} else {
			let d = fresh.iter().find(|d| d.message.id == second).unwrap();
			assert_eq!(d.endpoint.session, "new-session");
		}
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn a_queued_selection_is_fenced_by_a_rebind() {
		queued_pair(true, false);
	}

	#[test]
	fn a_queued_selection_is_dropped_by_an_acknowledgement() {
		queued_pair(false, true);
	}

	#[test]
	fn a_queued_selection_is_dropped_by_both() {
		queued_pair(true, true);
	}

	#[test]
	fn a_selection_is_attempted_at_most_once() {
		let (mut s, dir) = store();
		s.endpoint_bind("codex", "old", "/bin/true", BindMode::Replace).unwrap();
		let id = send(&mut s, "k");
		let due = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap();
		assert!(s.begin_attempt(&due[0]).unwrap().is_some());
		assert_eq!(s.begin_attempt(&due[0]).unwrap(), None);
		assert_eq!(s.attempts_for(&id).unwrap().len(), 1);
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn unregister_fences_a_queued_selection_and_generations_stay_monotonic() {
		let (mut s, dir) = store();
		assert_eq!(s.endpoint_bind("codex", "a", "/bin/true", BindMode::Replace).unwrap().endpoint.generation, 1);
		let id = send(&mut s, "k");
		let due = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap();
		let (removed, in_flight) = s.endpoint_unregister("codex").unwrap().unwrap();
		assert_eq!((removed.generation, in_flight), (1, 0));
		assert_eq!(s.begin_attempt(&due[0]).unwrap(), None, "a selection made before unregister is not attempted");
		assert!(s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap().is_empty());
		assert!(s.endpoint_unregister("codex").unwrap().is_none(), "idempotent");
		assert_eq!(s.endpoint_unregister("nobody").unwrap_err().code, ErrorCode::UnknownParticipant);
		assert_eq!(s.unacknowledged_page("codex", None, 0, 10).unwrap()[0].id, id, "the message stays for pull");
		assert_eq!(s.endpoint_bind("codex", "b", "/bin/true", BindMode::Replace).unwrap().endpoint.generation, 2);
		s.endpoint_unregister("codex").unwrap();
		assert_eq!(s.endpoint_bind("codex", "c", "/bin/true", BindMode::Replace).unwrap().endpoint.generation, 3);
		let _ = std::fs::remove_dir_all(dir);
	}
	#[test]
	fn a_turn_that_started_after_a_push_and_completed_releases_its_in_flight_hold() {
		let (mut s, dir) = store();
		let ep = s.endpoint_bind("codex", "session", "/bin/true", BindMode::Replace).unwrap().endpoint;
		let id = send(&mut s, "pushed-but-never-acknowledged");
		let selected = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap().remove(0);
		let attempt = s.begin_attempt(&selected).unwrap().unwrap();
		s.finish_attempt(attempt, "submitted", Some(0), None, &[], &[]).unwrap();
		let pushed_at = s.attempts_for(&id).unwrap()[0].started_at_ms;
		let now = now_ms();
		// Unacknowledged: held for the whole in-flight window without turn evidence.
		assert!(!s.push_allowed(&ep, now, 0, 3_600_000, None).unwrap());
		// A completed turn that started BEFORE (or exactly at) the push may be the turn that was already
		// running when the push was queued: it releases nothing.
		assert!(!s.push_allowed(&ep, now, 0, 3_600_000, Some(pushed_at - 1)).unwrap());
		assert!(!s.push_allowed(&ep, now, 0, 3_600_000, Some(pushed_at)).unwrap());
		// A completed turn that started after the push took it up: the hold is released.
		assert!(s.push_allowed(&ep, now, 0, 3_600_000, Some(pushed_at + 1)).unwrap());
		// Completed-turn evidence releases the minimum interval too, while an equal start does not.
		assert!(!s.push_allowed(&ep, now, 300_000, 3_600_000, Some(pushed_at)).unwrap());
		assert!(s.push_allowed(&ep, now, 300_000, 3_600_000, Some(pushed_at + 1)).unwrap());
		// Nothing is acknowledged or replayed by the release: the message stays unread and attempted once.
		assert!(s.unacknowledged_page("codex", None, 0, 10).unwrap().iter().any(|m| m.id == id));
		assert_eq!(s.attempts_for(&id).unwrap().len(), 1);
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn rebind_resets_both_throttle_windows_without_receiving_or_replaying_old_messages() {
		for state in ["started", "submitted", "uncertain"] {
			let (mut s, dir) = store();
			let old = s.endpoint_bind("codex", "old", "/bin/true", BindMode::Replace).unwrap().endpoint;
			let id = send(&mut s, "old-message");
			let selected = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap().remove(0);
			let attempt = s.begin_attempt(&selected).unwrap().unwrap();
			if state != "started" {
				s.finish_attempt(attempt, state, (state == "submitted").then_some(0), None, &[], &[]).unwrap();
			}
			let now = now_ms();
			assert!(!s.push_allowed(&old, now, 300_000, 0, None).unwrap(), "minimum interval: {state}");
			assert!(!s.push_allowed(&old, now, 0, 3_600_000, None).unwrap(), "in-flight window: {state}");
			let fresh = s.endpoint_bind("codex", "new", "/bin/true", BindMode::Replace).unwrap().endpoint;
			assert!(s.push_allowed(&fresh, now_ms(), 300_000, 3_600_000, None).unwrap(), "fresh generation: {state}");
			if state == "started" {
				s.finish_attempt(attempt, "submitted", Some(0), None, &[], &[]).unwrap();
				assert!(s.push_allowed(&fresh, now_ms(), 300_000, 3_600_000, None).unwrap(), "late old completion");
			}
			assert!(s.unacknowledged_page("codex", None, 0, 10).unwrap().iter().any(|m| m.id == id));
			assert!(s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap().is_empty(), "old attempt stays fenced");
			let new_id = send(&mut s, "fresh-message");
			let selected = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap().remove(0);
			assert_eq!(selected.message.id, new_id);
			let new_attempt = s.begin_attempt(&selected).unwrap().unwrap();
			s.finish_attempt(new_attempt, "submitted", Some(0), None, &[], &[]).unwrap();
			let now = now_ms();
			assert!(!s.push_allowed(&fresh, now, 300_000, 0, None).unwrap(), "new minimum interval still applies");
			assert!(!s.push_allowed(&fresh, now, 0, 3_600_000, None).unwrap(), "new in-flight window still applies");
			s.ack("codex", &[new_id]).unwrap();
			assert!(s.push_allowed(&fresh, now, 0, 3_600_000, None).unwrap(), "new ack releases its in-flight hold");
			assert!(s.push_allowed(&fresh, now, 300_000, 0, None).unwrap(), "and its minimum interval");
			assert_eq!(s.attempts_for(&id).unwrap().len(), 1);
			let _ = std::fs::remove_dir_all(dir);
		}
	}

	/// Pushes `key` as the endpoint's next attempt and returns its message id and attempt start.
	fn push(s: &mut Store, key: &str, state: &str) -> (String, i64) {
		let id = send(s, key);
		let selected = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap().into_iter().find(|d| d.message.id == id).unwrap();
		let attempt = s.begin_attempt(&selected).unwrap().unwrap();
		if state != "started" {
			s.finish_attempt(attempt, state, (state == "submitted").then_some(0), None, &[], &[]).unwrap();
		}
		let started = s.attempts_for(&id).unwrap()[0].started_at_ms;
		(id, started)
	}

	#[test]
	fn the_minimum_interval_holds_only_while_the_latest_pushed_message_is_unacknowledged() {
		for state in ["started", "submitted", "uncertain"] {
			let (mut s, dir) = store();
			let ep = s.endpoint_bind("codex", "session", "/bin/true", BindMode::Replace).unwrap().endpoint;
			let (first, started) = push(&mut s, "first", state);
			let now = now_ms();
			let hold = s.push_hold(&ep, now, 300_000, 0, None).unwrap();
			assert!(matches!(&hold, Some(PushHold::MinimumInterval { message_id, .. }) if *message_id == first), "{state}: {hold:?}");
			assert!(
				matches!(s.push_hold(&ep, now, 300_000, 3_600_000, None).unwrap(), Some(PushHold::MinimumInterval { .. })),
				"{state}: the interval keeps precedence over the in-flight window"
			);
			assert!(
				!s.push_allowed(&ep, now, 300_000, 0, Some(started)).unwrap(),
				"{state}: a turn that started at the push does not release the interval"
			);
			assert!(
				!s.push_allowed(&ep, now, 300_000, 0, Some(started - 1)).unwrap(),
				"{state}: an earlier turn does not release the interval"
			);
			assert!(
				s.push_allowed(&ep, now, 300_000, 0, Some(started + 1)).unwrap(),
				"{state}: completed-turn evidence after the push releases the interval"
			);
			assert!(s.push_allowed(&ep, now, 0, 0, None).unwrap(), "{state}: a zero minimum interval imposes no hold");
			assert!(s.push_allowed(&ep, started + 300_000, 300_000, 0, None).unwrap(), "{state}: the interval elapses");
			s.ack("codex", std::slice::from_ref(&first)).unwrap();
			assert_eq!(s.push_hold(&ep, now, 300_000, 3_600_000, None).unwrap(), None, "{state}: the ack releases both rules");
			let next = send(&mut s, "next");
			let due = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap();
			assert_eq!(due.iter().map(|d| d.message.id.as_str()).collect::<Vec<_>>(), [next.as_str()]);
			assert!(s.push_allowed(&ep, now_ms(), 300_000, 3_600_000, None).unwrap(), "{state}: the next message is eligible at once");
			let _ = std::fs::remove_dir_all(dir);
		}
	}

	#[test]
	fn only_the_latest_push_decides_the_minimum_interval() {
		let (mut s, dir) = store();
		let ep = s.endpoint_bind("codex", "session", "/bin/true", BindMode::Replace).unwrap().endpoint;
		let (first, _) = push(&mut s, "first", "submitted");
		s.ack("codex", std::slice::from_ref(&first)).unwrap();
		let (second, _) = push(&mut s, "second", "submitted");
		let hold = s.push_hold(&ep, now_ms(), 300_000, 0, None).unwrap();
		assert!(matches!(&hold, Some(PushHold::MinimumInterval { message_id, .. }) if *message_id == second), "{hold:?}");
		s.ack("codex", std::slice::from_ref(&second)).unwrap();
		assert_eq!(s.push_hold(&ep, now_ms(), 300_000, 0, None).unwrap(), None);
		// A failed latest push is skipped as before: the previous (acknowledged) push decides.
		push(&mut s, "third", "failed");
		assert_eq!(s.push_hold(&ep, now_ms(), 300_000, 0, None).unwrap(), None);
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn an_unacknowledged_push_under_an_old_generation_does_not_hold_the_interval_of_a_new_one() {
		let (mut s, dir) = store();
		let old = s.endpoint_bind("codex", "old", "/bin/true", BindMode::Replace).unwrap().endpoint;
		let (stale, _) = push(&mut s, "stale", "submitted");
		assert!(!s.push_allowed(&old, now_ms(), 300_000, 0, None).unwrap());
		let fresh = s.endpoint_bind("codex", "new", "/bin/true", BindMode::Replace).unwrap().endpoint;
		assert!(s.push_allowed(&fresh, now_ms(), 300_000, 0, None).unwrap(), "the old push is fenced");
		let (current, _) = push(&mut s, "current", "submitted");
		let hold = s.push_hold(&fresh, now_ms(), 300_000, 0, None).unwrap();
		assert!(matches!(&hold, Some(PushHold::MinimumInterval { message_id, .. }) if *message_id == current), "{hold:?}");
		s.ack("codex", std::slice::from_ref(&current)).unwrap();
		assert!(s.push_allowed(&fresh, now_ms(), 300_000, 0, None).unwrap(), "the new binding's ack releases it");
		assert!(s.unacknowledged_page("codex", None, 0, 10).unwrap().iter().any(|m| m.id == stale), "the old message stays unread");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn send_with_gate_runs_only_for_valid_new_sends_and_leaves_no_row_on_refusal() {
		let (mut s, dir) = store();
		let mut called = 0usize;
		let mut req = SendReq {
			from: "nobody".into(),
			to: Some("codex".into()),
			conversation: Some("c".into()),
			kind: Kind::Request,
			reply_to: None,
			idempotency_key: "k1".into(),
			summary: None,
			body: "hello".into(),
		};
		// Validation error does not invoke gate.
		assert_eq!(
			s.send_with_gate(&req, |_| {
				called += 1;
				Ok(())
			})
			.unwrap_err()
			.code,
			ErrorCode::UnknownParticipant
		);
		assert_eq!(called, 0);

		// Refused gate writes no row and consumes no idempotency key.
		req.from = "claude".into();
		let head_before = s.head_seq().unwrap();
		let err = s
			.send_with_gate(&req, |_| {
				called += 1;
				Err(StoreError::new(ErrorCode::RateLimited, "rate limited"))
			})
			.unwrap_err();
		assert_eq!(err.code, ErrorCode::RateLimited);
		assert_eq!(called, 1);
		assert_eq!(s.head_seq().unwrap(), head_before);
		assert_eq!(s.lookup("claude", "k1").unwrap_err().code, ErrorCode::NotFound);

		// Retrying with the exact same key succeeds once the gate allows it.
		let stored = s
			.send_with_gate(&req, |_| {
				called += 1;
				Ok(())
			})
			.unwrap();
		assert!(!stored.duplicate);
		assert_eq!(called, 2);

		// Identical duplicate does not invoke gate.
		let dup = s
			.send_with_gate(&req, |_| {
				called += 1;
				Ok(())
			})
			.unwrap();
		assert!(dup.duplicate);
		assert_eq!(dup.id, stored.id);
		assert_eq!(called, 2);

		// Conflicting key does not invoke gate.
		req.body = "different".into();
		assert_eq!(
			s.send_with_gate(&req, |_| {
				called += 1;
				Ok(())
			})
			.unwrap_err()
			.code,
			ErrorCode::Conflict
		);
		assert_eq!(called, 2);

		// recent_sender_timestamps returns non-system sends strictly after since_ms in chronological order.
		s.health_transition("codex", "ok", &[("codex".into(), "notice".into(), "body".into())]).unwrap();
		let recent = s.recent_sender_timestamps(0).unwrap();
		assert_eq!(recent.len(), 1);
		assert_eq!(recent[0].0, "claude");
		assert!(s.recent_sender_timestamps(recent[0].1).unwrap().is_empty());
		let _ = std::fs::remove_dir_all(dir);
	}
}
