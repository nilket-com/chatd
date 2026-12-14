//! The daemon: one writer connection behind a mutex, a thread per client connection, server-pushed
//! watches, and the delivery adapter. External processes never run while the store lock is held.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{self, BufReader, BufWriter};
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::proto::{
	BindMode, BindResult, ClientFrame, DeliveryObservation, DeliveryPolicy, EndpointView, ErrorCode, EventView, HealthView, Kind, MAX_PAGE,
	PROTOCOL_VERSION, ParticipantView, PushHold, Request, Response, ServerFrame, WatcherView, read_frame, write_frame,
};
use crate::ratelimit::{RateLimitHit, RateLimiter, SendLimits, retry_duration};
use crate::store::{AnnotationKind, HEALTH_CONVERSATION, SYSTEM_SENDER, Store, StoreError, now_ms};
use crate::{adapter, health, hub::Hub, journal, legacy, notify};

pub const MAX_CONNECTIONS: usize = 64;
pub const WATCH_BATCH: u32 = 256;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
	#[serde(default = "default_participants")]
	pub participants: Vec<String>,
	/// Optional settings per participant: `[participant.c1]` with `product`, `tier` and `wake_kinds`. A
	/// name that appears only here is a participant too. Nothing here changes routing; `wake_kinds`
	/// decides which messages wake a push participant.
	#[serde(default)]
	pub participant: BTreeMap<String, ParticipantConf>,
	/// Watch heartbeat interval.
	#[serde(default = "default_heartbeat_ms")]
	pub heartbeat_ms: u64,
	/// A watcher whose socket accepts no bytes for this long is disconnected (it resumes by token).
	#[serde(default = "default_write_deadline_ms")]
	pub write_deadline_ms: u64,
	/// Bound on one adapter run; on expiry the child is killed and the attempt is `uncertain`.
	#[serde(default = "default_adapter_timeout_ms")]
	pub adapter_timeout_ms: u64,
	/// Backoff after the 1st, 2nd, ... failed submission of one message.
	#[serde(default = "default_retry_backoff_ms")]
	pub retry_backoff_ms: Vec<u64>,
	/// Minimum time between two pushes to one endpoint while the message of the latest push is
	/// unacknowledged and not taken up by a completed turn, so back-to-back messages coalesce into one
	/// push digest. An acknowledgement or completed turn ends it.
	#[serde(default = "default_push_min_interval_ms")]
	pub push_min_interval_ms: u64,
	/// Per-sender burst/minute token-bucket limit on `Request::Send`; 0 disables the minute bucket.
	#[serde(default = "default_send_rate_per_min")]
	pub send_rate_per_min: u32,
	/// Per-sender hourly token-bucket limit on `Request::Send`; 0 disables the hour bucket.
	#[serde(default = "default_send_rate_per_hour")]
	pub send_rate_per_hour: u32,
	/// While a submitted push is unacknowledged, no further push goes to that endpoint for this long,
	/// so a busy agent's queue never fills with one prompt per message. After it, one more push may go
	/// without an acknowledgement, so a lost ack cannot silence the endpoint forever.
	#[serde(default = "default_push_inflight_ms")]
	pub push_inflight_ms: u64,
	/// When true, a push's digest also carries waking messages that are due, so they need no push of
	/// their own. False restores one push per waking message.
	#[serde(default = "default_push_coalesce")]
	pub push_coalesce: bool,
	/// How often each inspected participant's session log is checked (`health.rs`); 0 turns the check off.
	#[serde(default = "default_health_interval_ms")]
	pub health_interval_ms: u64,
	/// A participant whose log has not been written for this long while active open requests
	/// addressed to it have waited at least this long is STALLED.
	#[serde(default = "default_health_stall_ms")]
	pub health_stall_ms: u64,
	/// Lookback window for open requests counted toward STALLED detection (default 24 hours; 0
	/// disables the upper age bound).
	#[serde(default = "default_health_stall_window_ms")]
	pub health_stall_window_ms: u64,
	/// Optional explicit recipients of daemon health notices (`conversation = "health"`). Absent
	/// means every participant allowed in `"health"` (all unrestricted home participants plus any
	/// scoped participant explicitly listing `"health"`), excluding the subject itself.
	#[serde(default)]
	pub health_audience: Option<Vec<String>>,
	/// Optional short display label identifying this broker across hosts (e.g. `"slim"`). Display
	/// metadata only; never changes participant routing names.
	#[serde(default)]
	pub broker_name: Option<String>,
	/// Where Codex keeps its session logs; default `$CODEX_HOME/sessions`, else `~/.codex/sessions`.
	#[serde(default)]
	pub codex_sessions_dir: Option<PathBuf>,
}

fn default_participants() -> Vec<String> {
	vec!["claude".into(), "codex".into()]
}
fn default_heartbeat_ms() -> u64 {
	10_000
}
fn default_write_deadline_ms() -> u64 {
	10_000
}
fn default_adapter_timeout_ms() -> u64 {
	60_000
}
fn default_retry_backoff_ms() -> Vec<u64> {
	crate::store::RETRY_BACKOFF_MS.to_vec()
}
fn default_push_min_interval_ms() -> u64 {
	10_000
}
fn default_send_rate_per_min() -> u32 {
	8
}
fn default_send_rate_per_hour() -> u32 {
	32
}
fn default_push_inflight_ms() -> u64 {
	60 * 60_000
}
fn default_push_coalesce() -> bool {
	true
}
fn default_health_interval_ms() -> u64 {
	5 * 60_000
}
fn default_health_stall_ms() -> u64 {
	30 * 60_000
}
fn default_health_stall_window_ms() -> u64 {
	24 * 60 * 60_000
}

impl Default for Config {
	fn default() -> Self {
		Config {
			participants: default_participants(),
			participant: BTreeMap::new(),
			heartbeat_ms: default_heartbeat_ms(),
			write_deadline_ms: default_write_deadline_ms(),
			adapter_timeout_ms: default_adapter_timeout_ms(),
			retry_backoff_ms: default_retry_backoff_ms(),
			push_min_interval_ms: default_push_min_interval_ms(),
			send_rate_per_min: default_send_rate_per_min(),
			send_rate_per_hour: default_send_rate_per_hour(),
			push_inflight_ms: default_push_inflight_ms(),
			push_coalesce: default_push_coalesce(),
			health_interval_ms: default_health_interval_ms(),
			health_stall_ms: default_health_stall_ms(),
			health_stall_window_ms: default_health_stall_window_ms(),
			health_audience: None,
			broker_name: None,
			codex_sessions_dir: None,
		}
	}
}

impl Config {
	pub fn load(path: &Path) -> Result<Config, String> {
		match std::fs::read_to_string(path) {
			Ok(s) => {
				let config: Config = toml::from_str(&s).map_err(|e| format!("{}: {e}", path.display()))?;
				config.validate().map_err(|e| format!("{}: {e}", path.display()))?;
				Ok(config)
			}
			Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Config::default()),
			Err(e) => Err(format!("{}: {e}", path.display())),
		}
	}
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ParticipantConf {
	/// The agent's product, a short lowercase token (`claude`, `codex`, ...). It decides how the agent
	/// is expected to be woken, nothing else.
	pub product: Option<String>,
	/// The model tier, a short lowercase token. Metadata only; never used for routing.
	pub tier: Option<String>,
	/// The message kinds that are pushed to the participant while it has an endpoint (`request`, `info`,
	/// `progress`, `final`, or `all`). Every other message is stored and stays unacknowledged, and the next
	/// waking push carries it in a digest. Default `["request"]`. A pull participant sees every message.
	pub wake_kinds: Option<Vec<String>>,
	/// Optional per-participant override for `send_rate_per_min` (0 disables the minute bucket).
	pub send_rate_per_min: Option<u32>,
	/// Optional per-participant override for `send_rate_per_hour` (0 disables the hour bucket).
	pub send_rate_per_hour: Option<u32>,
	/// Optional conversation allowlist. Absent means unrestricted (home participant); present must
	/// be non-empty and restricts all operations by/to this participant to the listed conversations.
	pub allowed_conversations: Option<Vec<String>>,
}

/// The `wake_kinds` token that stands for every kind.
pub const WAKE_ALL: &str = "all";
/// What a push participant is woken for when `wake_kinds` is not set.
pub const DEFAULT_WAKE_KINDS: [Kind; 1] = [Kind::Request];

/// A short lowercase token: letters, digits, `-` and `_`, starting with a letter or digit, at most 32.
fn valid_token(s: &str) -> bool {
	let mut chars = s.chars();
	chars.next().is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
		&& s.len() <= 32
		&& s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

impl Config {
	/// The participant list plus any name that only appears under `[participant.*]`, in that order.
	pub fn participant_names(&self) -> Vec<String> {
		let mut names: Vec<String> = Vec::new();
		for n in self.participants.iter().chain(self.participant.keys()) {
			if !names.contains(n) {
				names.push(n.clone());
			}
		}
		names
	}

	/// The Codex sessions directory (see `codex_sessions_dir`).
	pub fn codex_sessions(&self) -> PathBuf {
		if let Some(d) = &self.codex_sessions_dir {
			return d.clone();
		}
		match std::env::var_os("CODEX_HOME") {
			Some(h) if !h.is_empty() => PathBuf::from(h).join("sessions"),
			_ => PathBuf::from(std::env::var_os("HOME").unwrap_or_else(|| "/".into())).join(".codex").join("sessions"),
		}
	}

	/// The kinds that wake `name` when it is pushed to (see `ParticipantConf::wake_kinds`).
	pub fn wake_kinds(&self, name: &str) -> Vec<Kind> {
		let Some(tokens) = self.participant.get(name).and_then(|c| c.wake_kinds.as_ref()) else {
			return DEFAULT_WAKE_KINDS.to_vec();
		};
		if tokens.iter().any(|t| t == WAKE_ALL) {
			return Kind::ALL.to_vec();
		}
		Kind::ALL.into_iter().filter(|k| tokens.iter().any(|t| t == k.as_str())).collect()
	}

	/// Per-sender dual token-bucket limits for `name`, inheriting global defaults when unset.
	pub fn send_limits(&self, name: &str) -> SendLimits {
		let conf = self.participant.get(name);
		SendLimits {
			per_min: conf.and_then(|c| c.send_rate_per_min).unwrap_or(self.send_rate_per_min),
			per_hour: conf.and_then(|c| c.send_rate_per_hour).unwrap_or(self.send_rate_per_hour),
		}
	}

	pub fn knows(&self, who: &str) -> bool {
		self.participants.iter().any(|p| p == who) || self.participant.contains_key(who)
	}

	/// Normalized (sorted, deduplicated) conversation allowlist for `name`, or `None` if unrestricted.
	pub fn allowed_conversations(&self, name: &str) -> Option<Vec<String>> {
		let list = self.participant.get(name).and_then(|c| c.allowed_conversations.as_ref())?;
		let set: BTreeSet<String> = list.iter().cloned().collect();
		Some(set.into_iter().collect())
	}

	/// True when `name` is permitted to participate in `conversation`.
	pub fn allows_conversation(&self, name: &str, conversation: &str) -> bool {
		match self.participant.get(name).and_then(|c| c.allowed_conversations.as_ref()) {
			None => true,
			Some(list) => list.iter().any(|c| c == conversation),
		}
	}

	/// Recipients of daemon health notices about `subject` (always excluding `subject`).
	pub fn health_recipients(&self, subject: &str) -> Vec<String> {
		let mut out = Vec::new();
		let candidates: Vec<String> = match &self.health_audience {
			Some(list) => list.clone(),
			None => self.participant_names(),
		};
		for p in candidates {
			if p == subject || !self.allows_conversation(&p, HEALTH_CONVERSATION) || out.contains(&p) {
				continue;
			}
			out.push(p);
		}
		out
	}

	fn validate(&self) -> Result<(), String> {
		for name in self.participant_names() {
			if !crate::store::valid_name(&name) {
				return Err(format!("participant name {name:?} is not valid"));
			}
		}
		if self.participant_names().iter().any(|n| n == SYSTEM_SENDER) {
			return Err(format!("{SYSTEM_SENDER:?} is reserved for the daemon's own notices and cannot be a participant"));
		}
		for (name, conf) in &self.participant {
			for (field, value) in [("product", &conf.product), ("tier", &conf.tier)] {
				if let Some(v) = value
					&& !valid_token(v)
				{
					return Err(format!(
						"participant.{name}.{field} = {v:?} must be a short lowercase token (a-z, 0-9, '-' and '_', at most 32)"
					));
				}
			}
			if let Some(tokens) = &conf.wake_kinds {
				if tokens.is_empty() {
					return Err(format!(
						"participant.{name}.wake_kinds is empty: nothing would ever wake it; use [\"request\"] (the default) or [\"all\"]"
					));
				}
				if let Some(bad) = tokens.iter().find(|t| *t != WAKE_ALL && Kind::parse(t).is_none()) {
					return Err(format!(
						"participant.{name}.wake_kinds: {bad:?} is not a message kind (request, info, progress, final, or all)"
					));
				}
			}
			if let Some(convs) = &conf.allowed_conversations {
				if convs.is_empty() {
					return Err(format!(
						"participant.{name}.allowed_conversations is empty: omit it for unrestricted access or list at least one conversation"
					));
				}
				if let Some(bad) = convs.iter().find(|c| !crate::store::valid_token(c, crate::proto::MAX_CONVERSATION_LEN)) {
					return Err(format!(
						"participant.{name}.allowed_conversations: {bad:?} must be 1-{} of [A-Za-z0-9-_.:]",
						crate::proto::MAX_CONVERSATION_LEN
					));
				}
			}
		}
		if let Some(aud) = &self.health_audience {
			for p in aud {
				if p == SYSTEM_SENDER {
					return Err(format!("health_audience: {SYSTEM_SENDER:?} is reserved and cannot be a recipient"));
				}
				if !self.knows(p) {
					return Err(format!("health_audience: unknown participant {p:?}"));
				}
				if !self.allows_conversation(p, HEALTH_CONVERSATION) {
					return Err(format!("health_audience: participant {p:?} is not allowed in conversation {HEALTH_CONVERSATION:?}"));
				}
			}
		}
		if let Some(name) = &self.broker_name
			&& !valid_token(name)
		{
			return Err(format!("broker_name = {name:?} must be a short lowercase token (a-z, 0-9, '-' and '_', at most 32)"));
		}
		if self.health_stall_window_ms > 0 {
			let min_window = if self.health_interval_ms > 0 {
				self.health_stall_ms.checked_add(self.health_interval_ms)
			} else {
				Some(self.health_stall_ms)
			};
			if min_window.is_none_or(|min| self.health_stall_window_ms < min) {
				return Err(format!(
					"health_stall_window_ms ({}) must be 0 (unbounded) or at least health_stall_ms ({}) + health_interval_ms ({})",
					self.health_stall_window_ms, self.health_stall_ms, self.health_interval_ms
				));
			}
		}
		Ok(())
	}
}

/// The directory: every participant, how it is configured, and whether a delivery path is in place now.
pub fn directory(
	config: &Config,
	endpoints: &[EndpointView],
	watchers: &[WatcherView],
	health: &BTreeMap<String, HealthView>,
) -> Vec<ParticipantView> {
	config
		.participant_names()
		.into_iter()
		.map(|name| {
			let conf = config.participant.get(&name).cloned().unwrap_or_default();
			let endpoint = endpoints.iter().find(|e| e.name == name);
			let mine: Vec<&WatcherView> = watchers.iter().filter(|w| w.participant == name).collect();
			let transport = if endpoint.is_some() { "push" } else { "pull" };
			let wake_kinds = endpoint.map(|_| config.wake_kinds(&name));
			let expected = match conf.product.as_deref() {
				Some("codex") => Some("push".to_string()),
				Some("claude") => Some("pull".to_string()),
				_ => None,
			};
			ParticipantView {
				path_ready: endpoint.is_some() || !mine.is_empty(),
				watchers: mine.len() as u32,
				watching_since_ms: mine.iter().map(|w| w.connected_at_ms).min(),
				session: endpoint.map(|e| e.session.clone()),
				health: health.get(&name).cloned(),
				wake_kinds,
				queued_for_wake: None,
				allowed_conversations: config.allowed_conversations(&name),
				transport: transport.to_string(),
				expected_transport: expected,
				product: conf.product,
				tier: conf.tier,
				name,
			}
		})
		.collect()
}

/// Live watcher entry tracking both the wire view and the exact effective conversation set
/// (`None` means all conversations) so overlap, pull-delivery matching, and scoped status
/// visibility always use real set intersection.
#[derive(Debug, Clone)]
pub struct ActiveWatcher {
	pub view: WatcherView,
	pub scope: Option<BTreeSet<String>>,
}

pub struct Shared {
	pub store: Mutex<Store>,
	pub db_path: PathBuf,
	pub hub: Hub,
	config: Mutex<Arc<Config>>,
	config_path: PathBuf,
	pub shutdown: AtomicBool,
	pub connections: AtomicUsize,
	pub watchers: Mutex<HashMap<u64, ActiveWatcher>>,
	pub next_watcher: AtomicU64,
	/// The last health observation per inspected participant (`health.rs`).
	pub health: Mutex<BTreeMap<String, HealthView>>,
	/// Per-sender send rate limiter; acquired only after `store` (lock order `store -> rate_limiter`).
	pub rate_limiter: Mutex<RateLimiter>,
	/// The running adapter child's pid, so shutdown can stop it.
	pub adapter_child: Mutex<Option<u32>>,
	/// Held (flock) for the daemon's lifetime.
	pub state_lock: std::fs::File,
}

impl Shared {
	/// Clone only: never carry the configuration guard into a store acquisition.
	/// Operations combining policy with database state call this while holding `store`.
	/// Snapshot-only readers may call it alone; external work uses the detached Arc.
	pub fn config(&self) -> Arc<Config> {
		self.config.lock().expect("config lock poisoned").clone()
	}

	pub fn committed(&self) {
		if let Ok(store) = self.store.lock()
			&& let Ok(h) = store.head_seq()
		{
			self.hub.committed(h);
		}
	}
}

fn err(e: StoreError) -> Response {
	Response::Error { code: e.code, message: e.message }
}

fn peer_uid(stream: &UnixStream) -> io::Result<u32> {
	let mut cred = libc::ucred { pid: 0, uid: 0, gid: 0 };
	let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
	// SAFETY: valid fd, correctly sized out-parameter.
	let rc = unsafe {
		libc::getsockopt(stream.as_raw_fd(), libc::SOL_SOCKET, libc::SO_PEERCRED, (&mut cred as *mut libc::ucred).cast(), &mut len)
	};
	if rc != 0 {
		return Err(io::Error::last_os_error());
	}
	Ok(cred.uid)
}

/// Opens, migrates and write-checks the store, binds the socket, and returns the listener. Any
/// failure here happens before readiness is advertised.
/// Takes the state directory's lifetime exclusive lock (flock), or refuses.
fn lock_state(state_dir: &Path) -> Result<std::fs::File, String> {
	std::fs::create_dir_all(state_dir).map_err(|e| format!("{}: {e}", state_dir.display()))?;
	std::fs::set_permissions(state_dir, std::fs::Permissions::from_mode(0o700)).map_err(|e| format!("{}: {e}", state_dir.display()))?;
	let lock_path = state_dir.join("chatd.lock");
	let lock = std::fs::OpenOptions::new()
		.create(true)
		.truncate(false)
		.write(true)
		.open(&lock_path)
		.map_err(|e| format!("{}: {e}", lock_path.display()))?;
	// SAFETY: flock(2) on an fd we own; the lock lives as long as the returned File.
	if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
		return Err(format!("{} is held by another daemon ({})", lock_path.display(), io::Error::last_os_error()));
	}
	Ok(lock)
}

/// Offline restore (see `restore.rs` for the failure-atomic protocol). Refuses while a daemon holds
/// the store or answers on the socket. Returns (new store id, kept dir).
pub fn restore(state_dir: &Path, socket: &Path, backup: &Path) -> Result<(String, PathBuf), String> {
	let _lock = lock_state(state_dir)?;
	if socket.exists() && UnixStream::connect(socket).is_ok() {
		return Err(format!("{} is served by a daemon; stop it first", socket.display()));
	}
	crate::restore::restore(state_dir, backup)
}

/// Nothing in the store is touched until this process holds the state directory's exclusive lock
/// and no live daemon answers on the socket: a refused second daemon changes nothing.
pub fn prepare(config: Config, state_dir: &Path, socket: &Path, config_path: &Path) -> Result<(Arc<Shared>, UnixListener), String> {
	let lock = lock_state(state_dir)?;
	if let Some(dir) = socket.parent() {
		std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
		std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).map_err(|e| format!("{}: {e}", dir.display()))?;
	}
	if socket.exists() && UnixStream::connect(socket).is_ok() {
		return Err(format!("{} is served by another daemon", socket.display()));
	}
	// An interrupted restore is finished (or an unpublished candidate discarded) before the store
	// is opened.
	if let Some(id) = crate::restore::recover(state_dir)? {
		journal::log(journal::PRIORITY_WARNING, &format!("completed an interrupted restore; store id {id}"), &[]);
	}
	let db_path = state_dir.join("chat.db");
	let mut store = Store::open(&db_path).map_err(|e| e.to_string())?;
	store.migrate(&config.participant_names()).map_err(|e| e.to_string())?;
	store.write_check().map_err(|e| e.to_string())?;
	let interrupted = store.mark_interrupted_attempts().map_err(|e| e.to_string())?;
	if interrupted > 0 {
		journal::log(
			journal::PRIORITY_WARNING,
			&format!("{interrupted} submission(s) were in flight at the last stop; marked uncertain"),
			&[],
		);
	}
	let head = store.head_seq().map_err(|e| e.to_string())?;
	let seed_wall = now_ms();
	let recent = store.recent_sender_timestamps(seed_wall.saturating_sub(3_600_000)).map_err(|e| e.to_string())?;
	let mut rate_limiter = RateLimiter::new();
	rate_limiter.seed_from_history(&recent, seed_wall, |name| config.send_limits(name), Instant::now());
	if socket.exists() {
		// Checked above: no live daemon answers, so this is a stale socket file from a crash.
		std::fs::remove_file(socket).map_err(|e| format!("{}: {e}", socket.display()))?;
	}
	let listener = UnixListener::bind(socket).map_err(|e| format!("{}: {e}", socket.display()))?;
	std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600)).map_err(|e| format!("{}: {e}", socket.display()))?;
	let shared = Arc::new(Shared {
		store: Mutex::new(store),
		db_path,
		hub: Hub::new(head),
		config: Mutex::new(Arc::new(config)),
		config_path: std::path::absolute(config_path).map_err(|e| e.to_string())?,
		shutdown: AtomicBool::new(false),
		connections: AtomicUsize::new(0),
		watchers: Mutex::new(HashMap::new()),
		next_watcher: AtomicU64::new(1),
		health: Mutex::new(BTreeMap::new()),
		rate_limiter: Mutex::new(rate_limiter),
		adapter_child: Mutex::new(None),
		state_lock: lock,
	});
	Ok((shared, listener))
}

/// Serves until shutdown. Readiness is sent once the accept loop and adapter are running.
pub fn serve(shared: Arc<Shared>, listener: UnixListener) -> io::Result<()> {
	{
		let s = shared.clone();
		std::thread::Builder::new().name("adapter".into()).spawn(move || adapter::run(s))?;
	}
	if shared.config().health_interval_ms > 0 {
		let s = shared.clone();
		std::thread::Builder::new().name("health".into()).spawn(move || health::run(s))?;
	}
	let my_uid = unsafe { libc::getuid() };
	let accept_shared = shared.clone();
	let acceptor = std::thread::Builder::new().name("accept".into()).spawn(move || {
		for conn in listener.incoming() {
			if accept_shared.shutdown.load(Ordering::SeqCst) {
				break;
			}
			let Ok(stream) = conn else { continue };
			match peer_uid(&stream) {
				Ok(uid) if uid == my_uid => {}
				_ => {
					journal::log(journal::PRIORITY_WARNING, "refused a connection from another uid", &[]);
					continue;
				}
			}
			if accept_shared.connections.fetch_add(1, Ordering::SeqCst) >= MAX_CONNECTIONS {
				accept_shared.connections.fetch_sub(1, Ordering::SeqCst);
				let mut w = BufWriter::new(&stream);
				let _ = write_frame(
					&mut w,
					&ServerFrame {
						v: PROTOCOL_VERSION,
						resp: Response::Error { code: ErrorCode::Busy, message: "too many connections".into() },
					},
				);
				continue;
			}
			let s = accept_shared.clone();
			let _ = std::thread::Builder::new().name("client".into()).spawn(move || {
				let _ = handle(&s, stream);
				s.connections.fetch_sub(1, Ordering::SeqCst);
			});
		}
	})?;
	let ready = notify::notify("READY=1\nSTATUS=serving");
	if let Err(e) = ready {
		journal::log(journal::PRIORITY_ERR, &format!("readiness notification failed: {e}"), &[]);
		return Err(e);
	}
	journal::log(journal::PRIORITY_NOTICE, "chatd ready", &[]);
	let _ = acceptor.join();
	Ok(())
}

fn send<W: io::Write>(w: &mut W, resp: Response) -> io::Result<()> {
	write_frame(w, &ServerFrame { v: PROTOCOL_VERSION, resp })
}

fn handle(shared: &Arc<Shared>, stream: UnixStream) -> io::Result<()> {
	stream.set_read_timeout(Some(Duration::from_secs(120)))?;
	stream.set_write_timeout(Some(Duration::from_millis(shared.config().write_deadline_ms)))?;
	let mut reader = BufReader::new(stream.try_clone()?);
	let mut writer = BufWriter::new(stream.try_clone()?);
	loop {
		let frame: ClientFrame = match read_frame(&mut reader) {
			Ok(Some(f)) => f,
			Ok(None) => return Ok(()),
			Err(e) => {
				let _ = send(&mut writer, Response::Error { code: ErrorCode::BadRequest, message: format!("unreadable frame: {e}") });
				return Ok(());
			}
		};
		if frame.v != PROTOCOL_VERSION {
			send(
				&mut writer,
				Response::Error {
					code: ErrorCode::VersionMismatch,
					message: format!("daemon speaks protocol {PROTOCOL_VERSION}, client sent {}", frame.v),
				},
			)?;
			return Ok(());
		}
		if let Request::Watch { as_, conversation, resume_token, exclusive } = frame.req {
			return watch(shared, &stream, &mut writer, &as_, conversation.as_deref(), resume_token.as_deref(), exclusive);
		}
		if let Request::WatchSet { as_, conversations, include_health, resume_token, exclusive } = frame.req {
			return watch_set(shared, &stream, &mut writer, &as_, &conversations, include_health, resume_token.as_deref(), exclusive);
		}
		let resp = dispatch(shared, frame.req);
		send(&mut writer, resp)?;
	}
}

/// The name a client used that is reserved for the daemon, if any.
fn reserved_name(req: &Request) -> Option<&str> {
	let names: Vec<&str> = match req {
		Request::BulkPreview { selection } | Request::BulkApply { selection, .. } => vec![selection.actor.as_str()],
		Request::Send(r) => [Some(r.from.as_str()), r.to.as_deref()].into_iter().flatten().collect(),
		Request::Receive { as_, .. }
		| Request::Ack { as_, .. }
		| Request::Supersede { as_, .. }
		| Request::ClassifyRehearsal { as_, .. }
		| Request::Retire { as_, .. }
		| Request::LogScoped { as_, .. } => vec![as_.as_str()],
		Request::EndpointRegister { name, .. } | Request::EndpointBind { name, .. } | Request::EndpointUnregister { name } => {
			vec![name.as_str()]
		}
		_ => Vec::new(),
	};
	names.into_iter().find(|n| *n == SYSTEM_SENDER)
}

/// Compact relative time for human receipts; structured timestamps remain milliseconds.
fn receipt_duration(milliseconds: i64) -> String {
	let seconds = milliseconds.max(0) / 1000;
	match seconds {
		0 => "<1s".into(),
		1..60 => format!("{seconds}s"),
		60..3600 => format!("{}m{}s", seconds / 60, seconds % 60),
		3600..86400 => format!("{}h{}m", seconds / 3600, seconds % 3600 / 60),
		_ => format!("{}d{}h", seconds / 86400, seconds % 86400 / 3600),
	}
}

fn receipt_delivery(shared: &Shared, store: &Store, sender: &str, id: &str, duplicate: bool) -> DeliveryObservation {
	let observed_at_ms = now_ms();
	let observe = || -> Result<DeliveryObservation, String> {
		let m = store.receive(sender, id).map_err(|e| e.to_string())?;
		let evidence = store.delivery_evidence(&m).map_err(|e| e.to_string())?;
		let endpoint = store.endpoints().map_err(|e| e.to_string())?.into_iter().find(|e| e.name == m.recipient);
		let policy = if let Some(ep) = endpoint {
			let wake_kinds = shared.config().wake_kinds(&ep.name);
			DeliveryPolicy::Push {
				recipient: m.recipient.clone(),
				generation: ep.generation,
				is_wake_kind: wake_kinds.contains(&m.kind),
				wake_kinds,
				throttle_candidate: store
					.push_hold(
						&ep,
						observed_at_ms,
						shared.config().push_min_interval_ms as i64,
						shared.config().push_inflight_ms as i64,
						None,
					)
					.map_err(|e| e.to_string())?,
				completion_checked: false,
			}
		} else {
			let watchers = shared.watchers.lock().map_err(|_| "watcher registry unavailable".to_string())?;
			let matching_watcher = watchers
				.values()
				.any(|w| w.view.participant == m.recipient && w.scope.as_ref().is_none_or(|s| s.contains(&m.conversation)));
			DeliveryPolicy::Pull { recipient: m.recipient.clone(), matching_watcher }
		};
		let mut facts = Vec::new();
		if let Some(retired) = &evidence.retirement {
			facts.push(if retired.retired {
				"retired request".into()
			} else if retired.rehearsal {
				"retired rehearsal request".into()
			} else {
				format!("retired request, superseded by {}", retired.superseded_by.as_deref().unwrap_or("unknown"))
			});
			facts.push("no automatic push or digest; redelivery refused".into());
		}
		if let Some(reply) = &evidence.final_reply_id {
			facts.push(format!("answered by {reply}"));
		}
		if let Some(at) = evidence.acknowledged_at_ms {
			facts.push(format!("acknowledged {} ago", receipt_duration(observed_at_ms.saturating_sub(at))));
		}
		if let Some(digest) = &evidence.digest {
			facts.push(format!("carried in digest with {} (attempt {})", digest.with_message_id, digest.attempt));
		}
		if let Some(attempt) = evidence.attempts.first() {
			facts.push(format!("latest recorded attempt {}: {} (generation {})", attempt.attempt, attempt.state, attempt.generation));
		}
		if let Some(redelivery) = &evidence.redelivery {
			facts.push(format!("explicit redelivery recorded after attempt {}; retry eligibility not assessed", redelivery.after_attempt));
		}
		let no_delivery_evidence = evidence.attempts.is_empty()
			&& evidence.digest.is_none()
			&& evidence.acknowledged_at_ms.is_none()
			&& evidence.final_reply_id.is_none();
		if duplicate && no_delivery_evidence {
			facts.push("already stored; no submission or receipt evidence recorded".into());
		}
		match &policy {
			DeliveryPolicy::Push { recipient, wake_kinds, is_wake_kind, throttle_candidate, .. } => {
				let kinds = wake_kinds.iter().map(|k| k.as_str()).collect::<Vec<_>>().join(",");
				let fresh = !duplicate && no_delivery_evidence && evidence.retirement.is_none();
				if !*is_wake_kind {
					facts.push(format!("{recipient} wakes on {kinds}: {} does not wake it by kind", m.kind.as_str()));
					if fresh {
						facts.push(format!(
							"queued for a future waking push digest; not pushed on its own (operator override: chatctl redeliver {id}, subject to push spacing)"
						));
					}
				} else if evidence.retirement.is_some() {
					facts.push(format!("current kind policy: {recipient} wakes on {kinds}"));
				} else {
					let target = if fresh { format!("push to {recipient}") } else { format!("current endpoint {recipient}") };
					match throttle_candidate {
                        Some(PushHold::MinimumInterval { attempt, message_id, started_at_ms, until_ms }) => facts.push(format!(
                            "{target} held by the minimum interval for about {} more (attempt {attempt} started {} ago); {message_id} still unacknowledged, ack releases it; may already be released by a completed turn",
                            receipt_duration(until_ms.saturating_sub(observed_at_ms)),
                            receipt_duration(observed_at_ms.saturating_sub(*started_at_ms)))),
                        Some(PushHold::InFlight { attempt, message_id, state, started_at_ms, until_ms }) => facts.push(format!(
                            "{target} possibly held: {message_id} (attempt {attempt}, {state}) started {} ago, still unacknowledged; window ends in {}; ack can release it; may already be released by a completed turn",
                            receipt_duration(observed_at_ms.saturating_sub(*started_at_ms)),
                            receipt_duration(until_ms.saturating_sub(observed_at_ms)))),
                        None if fresh => facts.push(format!("push to {recipient} eligible by kind")),
                        None => {}
                    }
					if fresh {
						facts.push("submission not confirmed".into());
					}
					if !fresh || throttle_candidate.is_some() {
						facts.push(format!("current kind policy: {recipient} wakes on {kinds}"));
					}
				}
			}
			DeliveryPolicy::Pull { matching_watcher, .. } => facts
				.push(format!("pull inbox; {} for this conversation", if *matching_watcher { "watcher attached" } else { "no watcher" })),
			DeliveryPolicy::Unavailable => unreachable!(),
		}
		Ok(DeliveryObservation { observed_at_ms, policy, evidence: Some(evidence), text: facts.join("; ") })
	};
	observe().unwrap_or_else(|error| {
		journal::log(journal::PRIORITY_WARNING, &format!("delivery observation unavailable for {id}: {error}"), &[("MESSAGE_ID", id)]);
		DeliveryObservation {
			observed_at_ms,
			policy: DeliveryPolicy::Unavailable,
			evidence: None,
			text: "stored; delivery observation unavailable".into(),
		}
	})
}

fn endpoint_bound(shared: &Shared, result: &BindResult, wrote: &mut bool) {
	if !result.changed {
		return;
	}
	*wrote = true;
	let ep = &result.endpoint;
	// Called under the store lock, as health inspection updates are: old health cannot reappear.
	if let Ok(mut health) = shared.health.lock() {
		health.remove(&ep.name);
	}
	journal::log(
		journal::PRIORITY_NOTICE,
		&format!("endpoint {} bound, generation {}", ep.name, ep.generation),
		&[("SENDER", &ep.name), ("EVENT", "endpoint")],
	);
}

fn check_conversation_scope(config: &Config, who: &str, conversation: &str) -> Result<(), StoreError> {
	if config.allows_conversation(who, conversation) {
		Ok(())
	} else {
		Err(StoreError::new(ErrorCode::BadRequest, format!("conversation {conversation:?} is not allowed for participant {who:?}")))
	}
}

fn dispatch(shared: &Arc<Shared>, req: Request) -> Response {
	match &req {
		Request::ConfigPreview => return refresh_config(shared, None),
		Request::ConfigApply { revision } => return refresh_config(shared, Some(revision)),
		_ => {}
	}
	if let Some(name) = reserved_name(&req) {
		return Response::Error {
			code: ErrorCode::BadRequest,
			message: format!("{name:?} is reserved for the daemon's own notices; it cannot send, receive or be addressed"),
		};
	}
	let mut store = match shared.store.lock() {
		Ok(s) => s,
		Err(_) => return Response::Error { code: ErrorCode::Storage, message: "store lock poisoned".into() },
	};
	let config = shared.config();
	let mut wrote = false;
	let resp = match req {
		Request::BulkPreview { selection } => {
			let allowed = config.allowed_conversations(&selection.actor);
			store.bulk_scoped(&selection, None, allowed.as_deref()).map(Response::Bulk).unwrap_or_else(err)
		}
		Request::BulkApply { selection, revision } => {
			let allowed = config.allowed_conversations(&selection.actor);
			match store.bulk_scoped(&selection, Some(&revision), allowed.as_deref()) {
				Ok(result) => {
					wrote = result.count > 0;
					Response::Bulk(result)
				}
				Err(e) => err(e),
			}
		}
		Request::Health => match (store.store_id(), store.head_seq()) {
			(Ok(id), Ok(head)) => Response::Health {
				store_id: id,
				head_seq: head,
				schema_version: crate::store::SCHEMA_VERSION,
				pid: std::process::id(),
				broker_name: config.broker_name.clone(),
			},
			(Err(e), _) | (_, Err(e)) => err(e),
		},
		Request::Send(req) => {
			let limits = config.send_limits(&req.from);
			let now = Instant::now();
			let mut rate_hit: Option<RateLimitHit> = None;
			match store.send_with_policy(
				&req,
				|from, recipient, conversation| {
					check_conversation_scope(&config, from, conversation)?;
					check_conversation_scope(&config, recipient, conversation)
				},
				|sender| {
					let mut rl =
						shared.rate_limiter.lock().map_err(|_| StoreError::new(ErrorCode::Storage, "rate limiter lock poisoned"))?;
					if let Err(hit) = rl.check(sender, limits, now) {
						let msg = format!(
							"rate limit exceeded for {sender} ({} bucket exhausted; retry in {}; {} ms)",
							hit.limit,
							retry_duration(hit.retry_after_ms),
							hit.retry_after_ms,
						);
						rate_hit = Some(hit);
						return Err(StoreError::new(ErrorCode::RateLimited, msg));
					}
					Ok(())
				},
			) {
				Ok(mut r) => {
					wrote = !r.duplicate;
					if !r.duplicate
						&& let Ok(mut rl) = shared.rate_limiter.lock()
					{
						let suppressed = rl.record(&req.from, limits, now);
						if suppressed > 0 {
							let count = suppressed.to_string();
							journal::log(
								journal::PRIORITY_NOTICE,
								&format!("{} resumed after {suppressed} suppressed rate-limit rejection(s)", req.from),
								&[("SENDER", &req.from), ("EVENT", "rate_limited"), ("SUPPRESSED", &count)],
							);
						}
					}
					let to = store.receive(&req.from, &r.id).map(|m| m.recipient).unwrap_or_default();
					// Never refuses: a recipient whose last turn failed is still sent to, and the sender is told.
					r.warning = shared.health.lock().ok().and_then(|h| h.get(&to).and_then(|v| health::send_warning(&to, v)));
					// Advisory enrichment must never turn a durable send into an error or skip its hub wake.
					r.delivery = Some(receipt_delivery(shared, &store, &req.from, &r.id, r.duplicate));
					if !r.duplicate {
						journal::log(
							journal::PRIORITY_INFO,
							&format!("stored {} {} {}->{}", req.kind.as_str(), r.id, req.from, to),
							&[("SENDER", &req.from), ("RECIPIENT", &to), ("MESSAGE_ID", &r.id), ("EVENT", "stored")],
						);
					}
					Response::Stored(r)
				}
				Err(e) => {
					if let Some(hit) = rate_hit
						&& hit.log_first
					{
						journal::log(journal::PRIORITY_WARNING, &e.message, &[("SENDER", &req.from), ("EVENT", "rate_limited")]);
					}
					err(e)
				}
			}
		}
		Request::Receive { as_, id } => match store.receive(&as_, &id) {
			Ok(m) => match check_conversation_scope(&config, &as_, &m.conversation) {
				Ok(()) => Response::Message(m),
				Err(e) => err(e),
			},
			Err(e) => err(e),
		},
		Request::Ack { as_, ids } => {
			let allowed = config.allowed_conversations(&as_);
			match store.ack_scoped(&as_, &ids, allowed.as_deref()) {
				Ok((acknowledged, already)) => {
					wrote = !acknowledged.is_empty();
					for id in &acknowledged {
						let from = store.receive(&as_, id).map(|m| m.sender).unwrap_or_else(|_| "-".into());
						journal::log(
							journal::PRIORITY_INFO,
							&format!("received {id} by {as_}"),
							&[("SENDER", &as_), ("FROM", &from), ("RECIPIENT", &as_), ("MESSAGE_ID", id), ("EVENT", "received")],
						);
					}
					Response::Acked { acknowledged, already }
				}
				Err(e) => err(e),
			}
		}
		Request::Current { as_, conversation, limit, after, history } => {
			let caller_scope = as_.as_deref().and_then(|w| config.allowed_conversations(w));
			if let (Some(who), Some(conv)) = (as_.as_deref(), conversation.as_deref())
				&& let Err(e) = check_conversation_scope(&config, who, conv)
			{
				err(e)
			} else {
				store
					.current_scoped(as_.as_deref(), conversation.as_deref(), caller_scope.as_deref(), limit, after, history)
					.map(|mut v| {
						v.broker_name = config.broker_name.clone();
						if caller_scope.is_some() {
							v.endpoints.clear();
						}
						Response::Current(v)
					})
					.unwrap_or_else(err)
			}
		}
		Request::Supersede { as_, id, by, reason } => {
			let allowed = config.allowed_conversations(&as_);
			match store.annotate_work_kind(&as_, &id, AnnotationKind::Superseded(&by), &reason, allowed.as_deref()) {
				Ok(()) => {
					wrote = true;
					Response::Annotated { id }
				}
				Err(e) => err(e),
			}
		}
		Request::ClassifyRehearsal { as_, id, reason } => {
			let allowed = config.allowed_conversations(&as_);
			match store.annotate_work_kind(&as_, &id, AnnotationKind::Rehearsal, &reason, allowed.as_deref()) {
				Ok(()) => {
					wrote = true;
					Response::Annotated { id }
				}
				Err(e) => err(e),
			}
		}
		Request::Retire { as_, id, reason } => {
			let allowed = config.allowed_conversations(&as_);
			match store.retire_work(&as_, &id, &reason, allowed.as_deref()) {
				Ok(()) => {
					wrote = true;
					Response::Annotated { id }
				}
				Err(e) => err(e),
			}
		}
		Request::Lookup { sender, idempotency_key } => match store.lookup(&sender, &idempotency_key) {
			Ok(r) => {
				if config.allowed_conversations(&sender).is_some() {
					match store.receive(&sender, &r.id).and_then(|m| check_conversation_scope(&config, &sender, &m.conversation)) {
						Ok(()) => Response::Found(r),
						Err(e) => err(e),
					}
				} else {
					Response::Found(r)
				}
			}
			Err(e) => err(e),
		},
		Request::Status { as_, conversation, limit, unacknowledged_after, unanswered_after } => {
			let caller_scope = as_.as_deref().and_then(|w| config.allowed_conversations(w));
			if let (Some(who), Some(conv)) = (as_.as_deref(), conversation.as_deref())
				&& let Err(e) = check_conversation_scope(&config, who, conv)
			{
				err(e)
			} else {
				match store.status_scoped(
					as_.as_deref(),
					conversation.as_deref(),
					caller_scope.as_deref(),
					limit,
					unacknowledged_after,
					unanswered_after,
				) {
					Ok(mut s) => {
						let active: Vec<ActiveWatcher> = shared.watchers.lock().map(|w| w.values().cloned().collect()).unwrap_or_default();
						if let Some(allowed) = &caller_scope {
							let caller = as_.as_deref().unwrap_or("");
							let allowed_set: BTreeSet<String> = allowed.iter().cloned().collect();
							let visible_watchers: Vec<WatcherView> = active
								.into_iter()
								.filter(|w| w.view.participant == caller || w.scope.as_ref().is_none_or(|ws| !ws.is_disjoint(&allowed_set)))
								.map(|w| w.view)
								.collect();
							let raw_endpoints = std::mem::take(&mut s.endpoints);
							let mut rows = directory(&config, &raw_endpoints, &visible_watchers, &BTreeMap::new());
							for row in rows.iter_mut() {
								row.session = None;
								row.health = None;
								row.queued_for_wake = None;
							}
							s.watchers = visible_watchers;
							s.participants = Some(rows);
						} else {
							s.watchers = active.into_iter().map(|w| w.view).collect();
							let health = shared.health.lock().map(|h| h.clone()).unwrap_or_default();
							let mut rows = directory(&config, &s.endpoints, &s.watchers, &health);
							for row in rows.iter_mut() {
								if let Some(kinds) = &row.wake_kinds {
									let row_scope = config.allowed_conversations(&row.name);
									row.queued_for_wake = store
										.queued_for_wake_scoped(&row.name, kinds, None, 0, row_scope.as_deref())
										.ok()
										.map(|(_, total)| total);
								}
							}
							s.participants = Some(rows);
						}
						s.broker_name = config.broker_name.clone();
						Response::Status(s)
					}
					Err(e) => err(e),
				}
			}
		}
		Request::Log { conversation, since_seq, limit } => {
			store.log(conversation.as_deref(), since_seq, limit).map(|events| Response::Log { events }).unwrap_or_else(err)
		}
		Request::LogScoped { as_, conversation, since_seq, limit } => {
			if !config.knows(&as_) {
				Response::Error { code: ErrorCode::UnknownParticipant, message: format!("unknown participant {as_:?}") }
			} else if let Some(conv) = conversation.as_deref()
				&& let Err(e) = check_conversation_scope(&config, &as_, conv)
			{
				err(e)
			} else {
				let allowed = config.allowed_conversations(&as_);
				store
					.log_scoped(conversation.as_deref(), allowed.as_deref(), since_seq, limit)
					.map(|events| Response::Log { events })
					.unwrap_or_else(err)
			}
		}
		Request::EndpointRegister { name, session, exe } => match store.endpoint_bind(&name, &session, &exe, BindMode::Plain) {
			Ok(result) => {
				endpoint_bound(shared, &result, &mut wrote);
				Response::Registered(result.endpoint)
			}
			Err(e) => err(e),
		},
		Request::EndpointBind { name, session, exe, mode } => match store.endpoint_bind(&name, &session, &exe, mode) {
			Ok(result) => {
				endpoint_bound(shared, &result, &mut wrote);
				Response::Bound(result)
			}
			Err(e) => err(e),
		},
		Request::EndpointUnregister { name } => match store.endpoint_unregister(&name) {
			Ok(Some((removed, in_flight))) => {
				wrote = true;
				// Under the store lock, as the health check's own update is: a check that read the old
				// binding cannot put its observation back afterwards (see `health::check`).
				if let Ok(mut h) = shared.health.lock() {
					h.remove(&name);
				}
				journal::log(
					journal::PRIORITY_NOTICE,
					&format!(
						"endpoint {name} unregistered, generation {}{}",
						removed.generation,
						if in_flight > 0 { format!(" ({in_flight} submission(s) still in flight)") } else { String::new() }
					),
					&[("SENDER", &name), ("EVENT", "endpoint")],
				);
				Response::Unregistered { name, removed: Some(removed), in_flight }
			}
			Ok(None) => Response::Unregistered { name, removed: None, in_flight: 0 },
			Err(e) => err(e),
		},
		Request::Redeliver { id } => match store.redeliver(&id) {
			Ok(()) => {
				wrote = true;
				journal::log(
					journal::PRIORITY_NOTICE,
					&format!("redelivery requested for {id}"),
					&[("MESSAGE_ID", &id), ("EVENT", "redeliver")],
				);
				Response::Redelivery { message_id: id }
			}
			Err(e) => err(e),
		},
		Request::Backup { path } => {
			let p = PathBuf::from(&path);
			if !p.is_absolute() {
				Response::Error { code: ErrorCode::BadRequest, message: "backup path must be absolute".into() }
			} else {
				store.backup_to(&p).map(|head_seq| Response::BackedUp { path, head_seq }).unwrap_or_else(err)
			}
		}
		Request::ImportLegacy { paths, dry_run } => legacy::import(&mut store, &paths, dry_run).map(Response::Legacy).unwrap_or_else(err),
		Request::ConfigPreview | Request::ConfigApply { .. } => unreachable!(),
		Request::Watch { .. } | Request::WatchSet { .. } => {
			Response::Error { code: ErrorCode::BadRequest, message: "watch is handled by the connection".into() }
		}
	};
	let head = if wrote { store.head_seq().ok() } else { None };
	drop(store);
	if let Some(h) = head {
		shared.hub.committed(h);
	}
	resp
}

pub fn filter_hash(participant: &str, conversation: Option<&str>) -> String {
	let h = Sha256::digest(format!("{participant}\0{}", conversation.unwrap_or("*")).as_bytes());
	format!("{h:x}")[..16].to_string()
}

pub fn filter_hash_scoped(participant: &str, scope: Option<&BTreeSet<String>>) -> String {
	match scope {
		None => filter_hash(participant, None),
		Some(set) if set.len() == 1 => filter_hash(participant, set.iter().next().map(String::as_str)),
		Some(set) => {
			let joined = set.iter().cloned().collect::<Vec<_>>().join("\0");
			let h = Sha256::digest(format!("{participant}\0set:{joined}").as_bytes());
			format!("{h:x}")[..16].to_string()
		}
	}
}

pub fn resume_token(store_id: &str, generation: i64, filter: &str, seq: i64) -> String {
	format!("ac1.{store_id}.{generation}.{filter}.{seq}")
}

/// Ok(seq) for a token that names this store, generation and filter, and a position not beyond
/// the head; otherwise the reason a resynchronization is required.
pub fn check_token(token: &str, store_id: &str, generation: i64, filter: &str, head: i64) -> Result<i64, String> {
	let parts: Vec<&str> = token.split('.').collect();
	if parts.len() != 5 || parts[0] != "ac1" {
		return Err("malformed resume token".into());
	}
	if parts[1] != store_id {
		return Err("the token names another store (restored or replaced)".into());
	}
	if parts[2] != generation.to_string() {
		return Err("the token names another store generation".into());
	}
	if parts[3] != filter {
		return Err("the token was issued for another participant or conversation filter".into());
	}
	let seq: i64 = parts[4].parse().map_err(|_| "malformed resume position".to_string())?;
	if seq < 0 || seq > head {
		return Err(format!("the token's position {seq} is beyond the store head {head}"));
	}
	Ok(seq)
}

fn watch<W: io::Write>(
	shared: &Arc<Shared>,
	stream: &UnixStream,
	w: &mut W,
	who: &str,
	conversation: Option<&str>,
	token: Option<&str>,
	exclusive: bool,
) -> io::Result<()> {
	let (known, allowed) = {
		let _store = shared.store.lock().expect("store lock poisoned");
		let cfg = shared.config();
		(cfg.knows(who), cfg.allowed_conversations(who))
	};
	if !known {
		return send(w, Response::Error { code: ErrorCode::UnknownParticipant, message: format!("unknown participant {who:?}") });
	}
	if let (Some(list), Some(conv)) = (&allowed, conversation)
		&& !list.iter().any(|c| c == conv)
	{
		return send(
			w,
			Response::Error {
				code: ErrorCode::BadRequest,
				message: format!("conversation {conv:?} is not allowed for participant {who:?}"),
			},
		);
	}
	let effective_scope: Option<BTreeSet<String>> = match (conversation, &allowed) {
		(Some(c), _) => Some(BTreeSet::from([c.to_owned()])),
		(None, Some(list)) => Some(list.iter().cloned().collect()),
		(None, None) => None,
	};
	watch_with_scope(shared, stream, w, who, conversation, allowed.as_deref(), effective_scope, token, exclusive)
}

#[allow(clippy::too_many_arguments)]
fn watch_set<W: io::Write>(
	shared: &Arc<Shared>,
	stream: &UnixStream,
	w: &mut W,
	who: &str,
	conversations: &[String],
	include_health: bool,
	token: Option<&str>,
	exclusive: bool,
) -> io::Result<()> {
	if who == SYSTEM_SENDER {
		return send(
			w,
			Response::Error {
				code: ErrorCode::BadRequest,
				message: format!("{who:?} is reserved for the daemon's own notices; it cannot send, receive or be addressed"),
			},
		);
	}
	if conversations.is_empty() {
		return send(w, Response::Error { code: ErrorCode::BadRequest, message: "watch_set requires at least one conversation".into() });
	}
	for conv in conversations {
		if !crate::store::valid_token(conv, crate::proto::MAX_CONVERSATION_LEN) {
			return send(
				w,
				Response::Error {
					code: ErrorCode::BadRequest,
					message: format!("conversation {conv:?} must be 1-{} of [A-Za-z0-9-_.:]", crate::proto::MAX_CONVERSATION_LEN),
				},
			);
		}
	}
	let (known, allowed, allows_health) = {
		let _store = shared.store.lock().expect("store lock poisoned");
		let cfg = shared.config();
		(cfg.knows(who), cfg.allowed_conversations(who), cfg.allows_conversation(who, HEALTH_CONVERSATION))
	};
	if !known {
		return send(w, Response::Error { code: ErrorCode::UnknownParticipant, message: format!("unknown participant {who:?}") });
	}
	if let Some(list) = &allowed {
		for conv in conversations {
			if !list.iter().any(|c| c == conv) {
				return send(
					w,
					Response::Error {
						code: ErrorCode::BadRequest,
						message: format!("conversation {conv:?} is not allowed for participant {who:?}"),
					},
				);
			}
		}
	}
	let mut effective: BTreeSet<String> = conversations.iter().cloned().collect();
	if include_health && allows_health {
		effective.insert(HEALTH_CONVERSATION.to_owned());
	}
	let effective_list: Vec<String> = effective.iter().cloned().collect();
	watch_with_scope(shared, stream, w, who, None, Some(&effective_list), Some(effective), token, exclusive)
}

#[allow(clippy::too_many_arguments)]
fn watch_with_scope<W: io::Write>(
	shared: &Arc<Shared>,
	stream: &UnixStream,
	w: &mut W,
	who: &str,
	conversation: Option<&str>,
	sql_scope: Option<&[String]>,
	effective_scope: Option<BTreeSet<String>>,
	token: Option<&str>,
	exclusive: bool,
) -> io::Result<()> {
	// Each watcher reads through its own connection; the writer is never held while waiting.
	let mut reader = match Store::open(&shared.db_path) {
		Ok(s) => s,
		Err(e) => return send(w, err(e)),
	};
	let display_conv: Option<String> = effective_scope.as_ref().map(|s| s.iter().cloned().collect::<Vec<_>>().join(","));
	let filter = filter_hash_scoped(who, effective_scope.as_ref());
	// The snapshot is one read transaction, held while its pages are sent: every page is
	// consistent at `head`, and commits made meanwhile arrive as events after it. Memory stays
	// bounded: pages are read and sent one at a time.
	let snapshot = (|| -> Result<_, StoreError> {
		reader.conn().execute_batch("BEGIN")?;
		let store_id = reader.store_id()?;
		let generation = reader.generation()?;
		let head = reader.head_seq()?;
		let total = reader.unacknowledged_count_scoped(who, conversation, sql_scope)?;
		Ok((store_id, generation, head, total))
	})();
	let (store_id, generation, head, unacknowledged_total) = match snapshot {
		Ok(s) => s,
		Err(e) => {
			let _ = reader.conn().execute_batch("ROLLBACK");
			return send(w, err(e));
		}
	};
	let (mut last, resynchronized) = match token {
		None => (head, None),
		Some(t) => match check_token(t, &store_id, generation, &filter, head) {
			Ok(seq) => (seq, None),
			Err(reason) => (head, Some(reason)),
		},
	};
	let id = shared.next_watcher.fetch_add(1, Ordering::SeqCst);
	let view = WatcherView { participant: who.to_string(), conversation: display_conv, connected_at_ms: now_ms(), last_event_seq: last };
	// Count, refuse and register under one lock: exclusivity cannot race.
	let others = {
		let mut registry = shared.watchers.lock().unwrap();
		let n =
			registry.values().filter(|o| o.view.participant == who && filters_overlap(o.scope.as_ref(), effective_scope.as_ref())).count()
				as u32;
		if exclusive && n > 0 {
			drop(registry);
			let _ = reader.conn().execute_batch("ROLLBACK");
			journal::log(
				journal::PRIORITY_INFO,
				&format!("exclusive watch by {who} refused: {n} already attached"),
				&[("SENDER", who), ("EVENT", "watch_refused")],
			);
			return send(
				w,
				Response::Error {
					code: ErrorCode::Conflict,
					message: format!("{who} already has {n} overlapping watcher(s); an exclusive watch was refused"),
				},
			);
		}
		registry.insert(id, ActiveWatcher { view, scope: effective_scope });
		n
	};
	journal::log(journal::PRIORITY_INFO, &format!("watch opened by {who}"), &[("SENDER", who), ("EVENT", "watch_open")]);
	// The client sends nothing after Watch: a read returning means it closed (or broke). Noticing
	// it here keeps `status` accurate instead of waiting for the next failed heartbeat write.
	let peer_closed = Arc::new(AtomicBool::new(false));
	let peer_reader = match stream.try_clone() {
		Ok(mut r) => {
			let (flag, s) = (peer_closed.clone(), shared.clone());
			std::thread::Builder::new()
				.name("watch-peer".into())
				.spawn(move || {
					let _ = r.set_read_timeout(None);
					let mut b = [0u8; 64];
					// Returns on EOF, on any byte, or when the watch shuts the socket down.
					let _ = io::Read::read(&mut r, &mut b);
					flag.store(true, Ordering::SeqCst);
					s.hub.wake_all();
				})
				.ok()
		}
		Err(_) => None,
	};
	let result = (|| -> io::Result<()> {
		send(
			w,
			Response::SnapshotBegin {
				head_seq: head,
				resume_token: resume_token(&store_id, generation, &filter, last),
				unacknowledged_total,
				resynchronized,
				other_watchers: Some(others),
			},
		)?;
		let (mut after, mut pages) = (0i64, 0u64);
		loop {
			let page = match reader.unacknowledged_page_scoped(who, conversation, sql_scope, after, MAX_PAGE) {
				Ok(p) => p,
				Err(e) => return send(w, err(e)),
			};
			let n = page.len();
			if let Some(m) = page.last() {
				after = m.seq;
			}
			if n > 0 || pages == 0 {
				send(w, Response::SnapshotPage { unacknowledged: page })?;
				pages += 1;
			}
			if n < MAX_PAGE as usize {
				break;
			}
		}
		if let Err(e) = reader.conn().execute_batch("COMMIT") {
			return send(w, err(e.into()));
		}
		send(w, Response::SnapshotEnd { head_seq: head, pages })?;
		let heartbeat = Duration::from_millis(shared.config().heartbeat_ms);
		let mut seen_global = head;
		loop {
			if shared.shutdown.load(Ordering::SeqCst) {
				return Ok(());
			}
			let global = shared.hub.head().max(seen_global);
			loop {
				let batch: Vec<EventView> = match reader.events_after_scoped(who, conversation, sql_scope, last, WATCH_BATCH) {
					Ok(b) => b,
					Err(e) => return send(w, err(e)),
				};
				let n = batch.len();
				for ev in batch {
					last = ev.seq;
					let token = resume_token(&store_id, generation, &filter, last);
					send(w, Response::Event { event: ev, resume_token: token })?;
				}
				if let Some(v) = shared.watchers.lock().unwrap().get_mut(&id) {
					v.view.last_event_seq = last;
				}
				if n < WATCH_BATCH as usize {
					break;
				}
			}
			seen_global = global;
			let now_head = shared.hub.wait_beyond(seen_global, heartbeat);
			if now_head <= seen_global {
				send(w, Response::Heartbeat { head_seq: now_head, at_ms: now_ms() })?;
			}
			if peer_closed.load(Ordering::SeqCst) {
				return Ok(());
			}
		}
	})();
	shared.watchers.lock().unwrap().remove(&id);
	if !reader.conn().is_autocommit() {
		let _ = reader.conn().execute_batch("ROLLBACK");
	}
	// However the watch ended: shut the socket down (unblocking the peer reader and telling the
	// client), then join the reader so no thread or socket clone outlives the watch.
	let _ = stream.shutdown(std::net::Shutdown::Both);
	if let Some(h) = peer_reader {
		let _ = h.join();
	}
	let why = match &result {
		Ok(()) => "closed".to_string(),
		Err(e) if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut => {
			"write deadline exceeded (slow watcher); it resumes by token".into()
		}
		Err(e) => format!("ended: {e}"),
	};
	journal::log(journal::PRIORITY_INFO, &format!("watch by {who} {why}"), &[("SENDER", who), ("EVENT", "watch_close")]);
	Ok(())
}

/// Two watch scopes overlap when either sees every conversation or their conversation sets intersect.
fn filters_overlap(a: Option<&BTreeSet<String>>, b: Option<&BTreeSet<String>>) -> bool {
	match (a, b) {
		(Some(x), Some(y)) => !x.is_disjoint(y),
		_ => true,
	}
}

#[cfg(test)]
mod overlap_tests {
	use super::filters_overlap;
	use std::collections::BTreeSet;

	fn set(items: &[&str]) -> BTreeSet<String> {
		items.iter().map(|s| (*s).to_owned()).collect()
	}

	#[test]
	fn a_wildcard_overlaps_everything_and_named_filters_only_themselves() {
		let a = set(&["a"]);
		let b = set(&["b"]);
		let ab = set(&["a", "b"]);
		let bc = set(&["b", "c"]);
		let cd = set(&["c", "d"]);
		assert!(filters_overlap(None, None));
		assert!(filters_overlap(None, Some(&a)));
		assert!(filters_overlap(Some(&a), None));
		assert!(filters_overlap(Some(&a), Some(&a)));
		assert!(!filters_overlap(Some(&a), Some(&b)));
		assert!(filters_overlap(Some(&ab), Some(&bc)));
		assert!(filters_overlap(Some(&ab), Some(&b)));
		assert!(!filters_overlap(Some(&ab), Some(&cd)));
	}
}

#[cfg(test)]
mod directory_tests {
	use super::*;

	fn config(toml_text: &str) -> Config {
		let c: Config = toml::from_str(toml_text).unwrap();
		c.validate().unwrap();
		c
	}

	fn endpoint(name: &str) -> EndpointView {
		EndpointView { name: name.into(), session: format!("s-{name}"), exe: "/x".into(), generation: 1, registered_at_ms: 0 }
	}

	fn watcher(who: &str, at: i64) -> WatcherView {
		WatcherView { participant: who.into(), conversation: None, connected_at_ms: at, last_event_seq: 0 }
	}

	#[test]
	fn a_name_only_under_participant_is_a_participant_and_the_list_keeps_its_order() {
		let c = config("participants = [\"b\", \"a\"]\n[participant.z]\nproduct = \"codex\"\n[participant.a]\ntier = \"luna\"\n");
		assert_eq!(c.participant_names(), vec!["b", "a", "z"]);
		assert!(c.knows("z") && c.knows("a") && !c.knows("q"));
	}

	#[test]
	fn a_status_without_a_directory_is_an_older_daemon_not_an_empty_one() {
		let old = serde_json::json!({
			"store_id": "s", "head_seq": 0, "unacknowledged": [], "unacknowledged_total": 0, "next_unacknowledged_after": null,
			"unanswered": [], "unanswered_total": 0, "next_unanswered_after": null, "uncertain_or_failed_submissions": [],
			"uncertain_or_failed_total": 0, "endpoints": [], "watchers": []
		});
		let status: crate::proto::StatusView = serde_json::from_value(old).unwrap();
		assert!(status.participants.is_none());
		let mut current = serde_json::to_value(&status).unwrap();
		current["participants"] = serde_json::json!([]);
		let status: crate::proto::StatusView = serde_json::from_value(current).unwrap();
		assert_eq!(status.participants, Some(vec![]), "an empty directory is still a directory");
	}

	#[test]
	fn the_system_sender_cannot_be_configured() {
		for text in ["participants = [\"claude\", \"chatd\"]\n", "[participant.chatd]\nproduct = \"codex\"\n"] {
			let c: Config = toml::from_str(text).unwrap();
			assert!(c.validate().unwrap_err().contains("reserved"), "{text}");
		}
		let c = config("health_interval_ms = 0\nhealth_stall_ms = 5\ncodex_sessions_dir = \"/x/sessions\"\n");
		assert_eq!((c.health_interval_ms, c.health_stall_ms, c.codex_sessions()), (0, 5, PathBuf::from("/x/sessions")));
		let d = Config::default();
		assert_eq!((d.health_interval_ms, d.health_stall_ms), (300_000, 1_800_000));
		assert_eq!((d.push_min_interval_ms, d.send_rate_per_min, d.send_rate_per_hour), (10_000, 8, 32));
	}

	#[test]
	fn a_duplicate_in_the_list_does_not_make_two_rows() {
		let c = config("participants = [\"a\", \"b\", \"a\"]\n[participant.b]\nproduct = \"claude\"\n");
		assert_eq!(c.participant_names(), vec!["a", "b"]);
		assert_eq!(directory(&c, &[], &[], &BTreeMap::new()).len(), 2);
	}

	#[test]
	fn tokens_are_short_lowercase_words() {
		for ok in ["claude", "codex", "luna", "gpt-6_luna", "a", "0x"] {
			assert!(valid_token(ok), "{ok}");
		}
		for bad in ["", "Claude", "-lead", "has space", "ü", &"x".repeat(33)] {
			assert!(!valid_token(bad), "{bad:?}");
		}
		let bad: Config = toml::from_str("[participant.c1]\nproduct = \"Claude\"\n").unwrap();
		assert!(bad.validate().unwrap_err().contains("participant.c1.product"));
		assert!(toml::from_str::<Config>("[participant.c1]\nmodel = \"x\"\n").is_err(), "unknown fields are refused");
	}

	#[test]
	fn wake_kinds_default_to_requests_accept_kinds_or_all_and_refuse_anything_else() {
		let c = config(
			"[participant.x1]\nproduct = \"codex\"\n[participant.x2]\nwake_kinds = [\"final\", \"request\"]\n[participant.x3]\nwake_kinds = [\"all\"]\n",
		);
		assert_eq!(c.wake_kinds("x1"), vec![Kind::Request], "the default");
		assert_eq!(c.wake_kinds("claude"), vec![Kind::Request], "a name with no table gets the default too");
		assert_eq!(c.wake_kinds("x2"), vec![Kind::Request, Kind::Final]);
		assert_eq!(c.wake_kinds("x3"), Kind::ALL.to_vec());
		let same = config("[participant.x]\nwake_kinds = [\"request\", \"info\", \"progress\", \"final\"]\n");
		assert_eq!(same.wake_kinds("x"), Kind::ALL.to_vec(), "listing every kind is the same as all");
		for (text, needle) in [
			("[participant.x]\nwake_kinds = [\"request\", \"reply\"]\n", "participant.x.wake_kinds: \"reply\" is not a message kind"),
			("[participant.x]\nwake_kinds = [\"Request\"]\n", "\"Request\" is not a message kind"),
			("[participant.x]\nwake_kinds = []\n", "participant.x.wake_kinds is empty"),
		] {
			let bad: Config = toml::from_str(text).unwrap();
			let e = bad.validate().unwrap_err();
			assert!(e.contains(needle), "{e}");
		}
		assert!(toml::from_str::<Config>("[participant.x]\nwake_kinds = \"all\"\n").is_err(), "a list, not a string");
		let rows = directory(&c, &[endpoint("x2")], &[], &BTreeMap::new());
		let by = |n: &str| rows.iter().find(|r| r.name == n).unwrap();
		assert_eq!(by("x2").wake_kinds, Some(vec![Kind::Request, Kind::Final]));
		assert_eq!(by("x1").wake_kinds, None, "only a push participant has a wake policy");
	}

	#[test]
	fn push_has_a_path_with_an_endpoint_and_pull_with_a_watcher() {
		let c = config(
			"participants = [\"c1\", \"x1\", \"x2\", \"c2\"]\n[participant.c1]\nproduct = \"claude\"\ntier = \"luna\"\n[participant.x1]\nproduct = \"codex\"\n[participant.x2]\nproduct = \"codex\"\n",
		);
		let rows = directory(&c, &[endpoint("x1")], &[watcher("c1", 50), watcher("c1", 10)], &BTreeMap::new());
		let by = |n: &str| rows.iter().find(|r| r.name == n).unwrap();
		let (c1, x1, x2, c2) = (by("c1"), by("x1"), by("x2"), by("c2"));
		assert!(c1.path_ready && c1.transport == "pull" && c1.watchers == 2 && c1.watching_since_ms == Some(10));
		assert_eq!(
			(c1.product.as_deref(), c1.tier.as_deref(), c1.expected_transport.as_deref()),
			(Some("claude"), Some("luna"), Some("pull"))
		);
		assert!(x1.path_ready && x1.transport == "push" && x1.session.as_deref() == Some("s-x1"));
		assert!(
			!x2.path_ready && x2.transport == "pull" && x2.expected_transport.as_deref() == Some("push"),
			"a codex with no endpoint has no path"
		);
		assert!(!c2.path_ready && c2.product.is_none() && c2.expected_transport.is_none());
	}
}

#[cfg(test)]
mod receipt_delivery_tests {
	use super::*;
	use crate::proto::{Receipt, SendReq};

	struct Fixture {
		shared: Arc<Shared>,
		dir: PathBuf,
	}
	impl Fixture {
		fn new(extra: &str) -> Self {
			let dir = std::env::temp_dir().join(format!("chatd-receipt-{}", uuid::Uuid::new_v4()));
			std::fs::create_dir_all(&dir).unwrap();
			let config =
				toml::from_str(&format!("health_interval_ms=0\npush_min_interval_ms=1000\npush_inflight_ms=60000\n{extra}")).unwrap();
			let (shared, listener) = prepare(config, &dir.join("state"), &dir.join("socket"), &dir.join("config.toml")).unwrap();
			drop(listener); // Exercise dispatch deterministically; no adapter or live socket is used.
			Self { shared, dir }
		}
		fn send(&self, key: &str, kind: Kind, reply: Option<&str>) -> Receipt {
			let req = SendReq {
				from: if reply.is_some() { "codex" } else { "claude" }.into(),
				to: if reply.is_some() { None } else { Some("codex".into()) },
				conversation: if reply.is_some() { None } else { Some("c".into()) },
				kind,
				reply_to: reply.map(str::to_owned),
				idempotency_key: key.into(),
				summary: None,
				body: "body".into(),
			};
			match dispatch(&self.shared, Request::Send(req)) {
				Response::Stored(r) => r,
				other => panic!("{other:?}"),
			}
		}
		fn endpoint(&self) -> EndpointView {
			{
				let mut store = self.shared.store.lock().unwrap();
				let session = format!("test-session-{}", store.endpoints().unwrap().first().map_or(0, |e| e.generation));
				store.endpoint_bind("codex", &session, "/bin/true", BindMode::Replace).unwrap().endpoint
			}
		}
		fn start_attempt(&self, id: &str) -> i64 {
			let mut s = self.shared.store.lock().unwrap();
			let due = s.due_deliveries(now_ms(), &|_| Kind::ALL.to_vec()).unwrap().into_iter().find(|d| d.message.id == id).unwrap();
			s.begin_attempt(&due).unwrap().unwrap()
		}
	}
	impl Drop for Fixture {
		fn drop(&mut self) {
			let _ = std::fs::remove_dir_all(&self.dir);
		}
	}

	fn observation(r: Receipt) -> DeliveryObservation {
		r.delivery.expect("enriched receipt")
	}

	#[test]
	fn receipts_report_current_kind_policy_and_matching_pull_watchers() {
		let f = Fixture::new("");
		for (conversation, matching) in [(Some("other"), false), (Some("c"), true), (None, true)] {
			f.shared.watchers.lock().unwrap().insert(
				1,
				ActiveWatcher {
					view: WatcherView {
						participant: "codex".into(),
						conversation: conversation.map(str::to_owned),
						connected_at_ms: 0,
						last_event_seq: 0,
					},
					scope: conversation.map(|c| BTreeSet::from([c.to_owned()])),
				},
			);
			let d = observation(f.send("pull", Kind::Request, None));
			assert!(matches!(d.policy, DeliveryPolicy::Pull { matching_watcher, .. } if matching_watcher == matching));
		}
		f.endpoint();
		for kind in Kind::ALL {
			if kind.is_reply() {
				continue;
			}
			let d = observation(f.send(kind.as_str(), kind, None));
			assert!(
				matches!(d.policy, DeliveryPolicy::Push { is_wake_kind, completion_checked:false, .. } if is_wake_kind == (kind == Kind::Request))
			);
		}
		let f = Fixture::new("[participant.codex]\nwake_kinds=[\"info\",\"final\"]\n");
		f.endpoint();
		assert!(matches!(observation(f.send("info", Kind::Info, None)).policy, DeliveryPolicy::Push { is_wake_kind: true, .. }));
		assert!(matches!(observation(f.send("request", Kind::Request, None)).policy, DeliveryPolicy::Push { is_wake_kind: false, .. }));
	}

	#[test]
	fn duplicate_receipts_preserve_attempt_history_and_never_claim_new_submission() {
		for state in ["started", "submitted", "failed", "uncertain"] {
			let f = Fixture::new("");
			f.endpoint();
			let original = f.send("message", Kind::Request, None);
			let empty = observation(f.send("message", Kind::Request, None));
			assert!(empty.text.contains("already stored; no submission or receipt evidence recorded"));
			let attempt = f.start_attempt(&original.id);
			if state != "started" {
				f.shared.store.lock().unwrap().finish_attempt(attempt, state, Some(0), None, &[10000], &[]).unwrap();
			}
			let r = f.send("message", Kind::Request, None);
			assert!(r.duplicate);
			assert_eq!(r.id, original.id);
			let d = observation(r);
			assert!(!d.text.contains("submission not confirmed"));
			let evidence = d.evidence.unwrap();
			assert_eq!(evidence.attempts_total, 1);
			assert_eq!(evidence.attempts[0].state, state);
			assert_eq!(evidence.attempts[0].attempt, attempt);
			if state != "started" {
				f.shared.store.lock().unwrap().redeliver(&original.id).unwrap();
				let d = observation(f.send("message", Kind::Request, None));
				assert_eq!(d.evidence.unwrap().redelivery.unwrap().after_attempt, attempt);
				assert!(!d.text.contains("submission not confirmed"));
			}
			f.shared.store.lock().unwrap().ack("codex", std::slice::from_ref(&original.id)).unwrap();
			assert!(observation(f.send("message", Kind::Request, None)).evidence.unwrap().acknowledged_at_ms.is_some());
		}
	}

	#[test]
	fn digest_answer_and_retirement_evidence_are_independent_of_reply_policy() {
		let f = Fixture::new("");
		f.endpoint();
		let info = f.send("info", Kind::Info, None);
		let parent = f.send("parent", Kind::Request, None);
		let attempt = f.start_attempt(&parent.id);
		f.shared.store.lock().unwrap().finish_attempt(attempt, "submitted", Some(0), None, &[], std::slice::from_ref(&info.id)).unwrap();
		let d = observation(f.send("info", Kind::Info, None));
		assert_eq!(d.evidence.unwrap().digest.unwrap().with_message_id, parent.id);
		assert!(d.text.contains("carried in digest"));
		f.shared.store.lock().unwrap().redeliver(&info.id).unwrap();
		let d = observation(f.send("info", Kind::Info, None));
		let evidence = d.evidence.unwrap();
		assert!(evidence.digest.is_some() && evidence.redelivery.is_some());
		let replacement = f.send("replacement", Kind::Request, None);
		f.shared.store.lock().unwrap().annotate_work("claude", &parent.id, Some(&replacement.id), "replacement").unwrap();
		let d = observation(f.send("parent", Kind::Request, None));
		assert_eq!(d.evidence.unwrap().retirement.unwrap().superseded_by, Some(replacement.id));
		assert!(d.text.contains("redelivery refused"));
		let reply = f.send("reply", Kind::Final, Some(&parent.id));
		assert!(reply.delivery.unwrap().evidence.unwrap().retirement.is_none());
		assert_eq!(observation(f.send("parent", Kind::Request, None)).evidence.unwrap().final_reply_id, Some(reply.id));
		let rehearsal = f.send("rehearsal", Kind::Request, None);
		f.shared.store.lock().unwrap().annotate_work("claude", &rehearsal.id, None, "probe").unwrap();
		assert!(observation(f.send("rehearsal", Kind::Request, None)).evidence.unwrap().retirement.unwrap().rehearsal);
	}

	#[test]
	fn receipt_candidates_share_adapter_precedence_but_disclose_unchecked_completion() {
		let f = Fixture::new("");
		let ep = f.endpoint();
		let first = f.send("first", Kind::Request, None);
		let first_text = &first.delivery.as_ref().unwrap().text;
		assert!(first_text.starts_with("push to codex eligible by kind; submission not confirmed"));
		assert!(!first_text.contains("completed turn"));
		let attempt = f.start_attempt(&first.id);
		let d = observation(f.send("next", Kind::Request, None));
		assert!(d.text.starts_with("push to codex held by the minimum interval"));
		assert!(d.text.contains("may already be released by a completed turn"));
		assert!(!d.text.contains(" ms"));
		let DeliveryPolicy::Push { throttle_candidate, completion_checked, .. } = d.policy else { panic!() };
		assert!(!completion_checked);
		assert!(matches!(throttle_candidate, Some(PushHold::MinimumInterval { .. })));
		{
			let s = f.shared.store.lock().unwrap();
			assert_eq!(throttle_candidate, s.push_hold(&ep, d.observed_at_ms, 1000, 60000, None).unwrap());
			assert!(!s.push_allowed(&ep, d.observed_at_ms, 1000, 60000, None).unwrap());
		}
		let started = now_ms() - 2000;
		f.shared
			.store
			.lock()
			.unwrap()
			.conn()
			.execute("UPDATE attempts SET started_at_ms=?1 WHERE id=?2", rusqlite::params![started, attempt])
			.unwrap();
		let d = observation(f.send("next2", Kind::Request, None));
		assert!(d.text.contains("may already be released by a completed turn"));
		let DeliveryPolicy::Push { throttle_candidate, .. } = d.policy else { panic!() };
		assert!(matches!(throttle_candidate, Some(PushHold::InFlight { attempt:a, .. }) if a==attempt));
		{
			let s = f.shared.store.lock().unwrap();
			assert_eq!(throttle_candidate, s.push_hold(&ep, d.observed_at_ms, 1000, 60000, None).unwrap());
			assert!(!s.push_allowed(&ep, d.observed_at_ms, 1000, 60000, None).unwrap());
			assert!(
				s.push_allowed(&ep, d.observed_at_ms, 1000, 60000, Some(started + 1)).unwrap(),
				"completed-turn evidence releases the adapter"
			);
		}
		f.endpoint();
		assert!(matches!(
			observation(f.send("new-binding", Kind::Request, None)).policy,
			DeliveryPolicy::Push { throttle_candidate: None, generation: 2, .. }
		));
	}

	#[test]
	fn receipt_minimum_interval_names_the_unacknowledged_push_and_an_ack_clears_it() {
		let f = Fixture::new("");
		let ep = f.endpoint();
		let first = f.send("first", Kind::Request, None);
		f.start_attempt(&first.id);
		let d = observation(f.send("held", Kind::Request, None));
		assert!(d.text.starts_with("push to codex held by the minimum interval"), "{}", d.text);
		assert!(
			d.text.contains(&format!("{} still unacknowledged, ack releases it; may already be released by a completed turn", first.id)),
			"{}",
			d.text
		);
		let DeliveryPolicy::Push { throttle_candidate, .. } = d.policy else { panic!() };
		assert!(matches!(&throttle_candidate, Some(PushHold::MinimumInterval { message_id, .. }) if *message_id == first.id));
		assert_eq!(throttle_candidate, f.shared.store.lock().unwrap().push_hold(&ep, d.observed_at_ms, 1000, 60000, None).unwrap());
		f.shared.store.lock().unwrap().ack("codex", std::slice::from_ref(&first.id)).unwrap();
		let d = observation(f.send("after-ack", Kind::Request, None));
		assert!(d.text.starts_with("push to codex eligible by kind; submission not confirmed"), "{}", d.text);
		assert!(!d.text.contains("minimum interval"));
		let DeliveryPolicy::Push { throttle_candidate, .. } = d.policy else { panic!() };
		assert_eq!(throttle_candidate, None);
		let s = f.shared.store.lock().unwrap();
		assert_eq!(s.push_hold(&ep, d.observed_at_ms, 1000, 60000, None).unwrap(), None);
		assert!(s.push_allowed(&ep, d.observed_at_ms, 1000, 60000, None).unwrap());
	}

	#[test]
	fn enrichment_query_or_registry_failure_preserves_receipt_and_hub_wake() {
		for query_failure in [true, false] {
			let f = Fixture::new("");
			if query_failure {
				f.shared.store.lock().unwrap().conn().execute_batch("DROP TABLE digests").unwrap();
			} else {
				let _ = std::panic::catch_unwind(|| {
					let _guard = f.shared.watchers.lock().unwrap();
					panic!("poison only this fixture's watcher registry");
				});
			}
			let before = f.shared.hub.head();
			let r = f.send("stored", Kind::Info, None);
			assert!(!r.duplicate);
			assert!(matches!(r.delivery.unwrap().policy, DeliveryPolicy::Unavailable));
			assert!(f.shared.hub.head() > before);
			let retry = f.send("stored", Kind::Info, None);
			assert!(retry.duplicate);
			assert_eq!(retry.id, r.id);
			assert_eq!(f.shared.store.lock().unwrap().lookup("claude", "stored").unwrap().id, r.id);
		}
	}
	#[test]
	fn receipt_attempt_history_is_bounded_and_reports_omitted_older_attempts() {
		let f = Fixture::new("");
		f.endpoint();
		let message = f.send("history", Kind::Request, None);
		let mut ids = Vec::new();
		for _ in 0..23 {
			let attempt = f.start_attempt(&message.id);
			ids.push(attempt);
			let mut store = f.shared.store.lock().unwrap();
			store.finish_attempt(attempt, "submitted", Some(0), None, &[], &[]).unwrap();
			store.redeliver(&message.id).unwrap();
		}
		let evidence = observation(f.send("history", Kind::Request, None)).evidence.unwrap();
		assert_eq!(evidence.attempts_total, 23);
		assert_eq!(evidence.attempts.iter().map(|a| a.attempt).collect::<Vec<_>>(), ids.into_iter().rev().take(20).collect::<Vec<_>>());
		assert_eq!(f.shared.store.lock().unwrap().attempts_for(&message.id).unwrap().len(), 23, "history is not deleted");
	}
	#[test]
	fn human_receipt_times_are_compact_relative_durations() {
		for (milliseconds, expected) in [
			(0, "<1s"),
			(999, "<1s"),
			(2000, "2s"),
			(298000, "4m58s"),
			(3420000, "57m0s"),
			(3660000, "1h1m"),
			(90000000, "1d1h"),
			(-1000, "<1s"),
		] {
			assert_eq!(receipt_duration(milliseconds), expected);
		}
	}
	#[test]
	fn guarded_noops_and_refusals_preserve_health_events_and_throttle_state() {
		let f = Fixture::new("");
		let bind = |session: &str, exe: &str, mode| {
			dispatch(&f.shared, Request::EndpointBind { name: "codex".into(), session: session.into(), exe: exe.into(), mode })
		};
		let Response::Bound(initial) = bind("original", "/bin/true", BindMode::Plain) else { panic!() };
		assert!(initial.changed);
		let request = f.send("work", Kind::Request, None);
		f.start_attempt(&request.id);
		f.shared.committed(); // Match the adapter's publication after recording its attempt.
		let health = HealthView {
			state: crate::proto::HealthState::Filtered,
			detail: Some("test".into()),
			since_ms: 1,
			checked_at_ms: 2,
			log: None,
			log_modified_ms: None,
		};
		f.shared.health.lock().unwrap().insert("codex".into(), health.clone());
		let head = f.shared.hub.head();
		let at = now_ms();
		let hold = f.shared.store.lock().unwrap().push_hold(&initial.endpoint, at, 1000, 60000, None).unwrap();
		for mode in [BindMode::Plain, BindMode::Replace, BindMode::ReplaceGeneration { generation: initial.endpoint.generation }] {
			let Response::Bound(result) = bind("original", "/bin/true", mode) else { panic!() };
			assert!(!result.changed);
			assert_eq!(result.endpoint, initial.endpoint);
		}
		for (session, exe, mode) in [
			("other", "/bin/true", BindMode::Plain),
			("original", "/bin/false", BindMode::Plain),
			("original", "/bin/true", BindMode::ReplaceGeneration { generation: 2 }),
		] {
			let Response::Error { code: ErrorCode::Conflict, message } = bind(session, exe, mode) else { panic!() };
			assert!(message.contains("original") && message.contains("/bin/true") && message.contains("--replace-generation 1"));
		}
		assert!(matches!(
			dispatch(&f.shared, Request::EndpointRegister { name: "codex".into(), session: "other".into(), exe: "/bin/true".into() }),
			Response::Error { code: ErrorCode::Conflict, .. }
		));
		assert!(
			matches!(
				dispatch(
					&f.shared,
					Request::EndpointRegister { name: "codex".into(), session: "original".into(), exe: "/bin/true".into() }
				),
				Response::Registered(_)
			),
			"legacy response shape stays unchanged"
		);
		assert_eq!(f.shared.hub.head(), head);
		assert_eq!(f.shared.store.lock().unwrap().head_seq().unwrap(), head);
		assert_eq!(f.shared.health.lock().unwrap().get("codex"), Some(&health));
		assert_eq!(f.shared.store.lock().unwrap().push_hold(&initial.endpoint, at, 1000, 60000, None).unwrap(), hold);
		let Response::Bound(replacement) = bind("replacement", "/bin/true", BindMode::ReplaceGeneration { generation: 1 }) else {
			panic!()
		};
		assert!(replacement.changed);
		assert_eq!(replacement.endpoint.generation, 2);
		assert!(f.shared.health.lock().unwrap().get("codex").is_none());
		assert!(f.shared.hub.head() > head);
	}

	#[test]
	fn guarded_missing_binding_and_generation_validation_are_explicit() {
		for mode in [BindMode::Plain, BindMode::Replace] {
			let f = Fixture::new("");
			let bind = |generation| {
				dispatch(
					&f.shared,
					Request::EndpointBind {
						name: "codex".into(),
						session: "s".into(),
						exe: "/bin/true".into(),
						mode: BindMode::ReplaceGeneration { generation },
					},
				)
			};
			for generation in [-1, 0] {
				assert!(matches!(bind(generation), Response::Error { code: ErrorCode::BadRequest, .. }));
			}
			assert!(matches!(bind(1), Response::Error { code:ErrorCode::Conflict, message } if message.contains("missing")));
			let Response::Bound(first) =
				dispatch(&f.shared, Request::EndpointBind { name: "codex".into(), session: "s".into(), exe: "/bin/true".into(), mode })
			else {
				panic!()
			};
			assert!(first.changed);
			dispatch(&f.shared, Request::EndpointUnregister { name: "codex".into() });
			assert!(matches!(bind(1), Response::Error { code:ErrorCode::Conflict, message } if message.contains("missing")));
			let Response::Bound(next) = dispatch(
				&f.shared,
				Request::EndpointBind { name: "codex".into(), session: "s".into(), exe: "/bin/true".into(), mode: BindMode::Plain },
			) else {
				panic!()
			};
			assert!(next.endpoint.generation > first.endpoint.generation);
		}
	}
}

// Normalize defaults and participant spellings before comparing policy or hashing its revision.
fn normalized(config: &Config) -> serde_json::Value {
	let mut value = serde_json::to_value(config).expect("configuration is serializable");
	let mut participants = serde_json::Map::new();
	for name in config.participant_names() {
		let conf = config.participant.get(&name).cloned().unwrap_or_default();
		let limits = config.send_limits(&name);
		participants.insert(
			name.clone(),
			serde_json::json!({
				"product": conf.product, "tier": conf.tier,
				"wake_kinds": config.wake_kinds(&name),
				"send_rate_per_min": limits.per_min,
				"send_rate_per_hour": limits.per_hour,
				"allowed_conversations": config.allowed_conversations(&name),
			}),
		);
	}
	value.as_object_mut().unwrap().remove("participants");
	value["participant"] = participants.into();
	value["health_audience"] = match &config.health_audience {
		None => serde_json::Value::Null,
		Some(list) => {
			let set: BTreeSet<String> = list.iter().cloned().collect();
			serde_json::json!(set.into_iter().collect::<Vec<_>>())
		}
	};
	// An explicit default session directory and the resolved default are equivalent.
	value["codex_sessions_dir"] = serde_json::json!(config.codex_sessions());
	value
}

fn config_revision(config: &Config) -> String {
	format!("{:x}", Sha256::digest(serde_json::to_vec(&normalized(config)).expect("configuration is serializable")))
}

fn config_delta(current: &Config, candidate: &Config, retained: &std::collections::BTreeSet<String>) -> Result<Vec<String>, String> {
	let old = normalized(current);
	let new = normalized(candidate);
	let mut refused = Vec::new();
	for (key, value) in old.as_object().unwrap() {
		if key != "participant" && new[key] != *value {
			refused.push(format!("non-reloadable setting {key}"));
		}
	}
	let old_names = old["participant"].as_object().unwrap();
	let new_names = new["participant"].as_object().unwrap();
	for (name, conf) in old_names {
		match new_names.get(name) {
			None => refused.push(format!("removed participant {name}")),
			Some(next) if next != conf => refused.push(format!("changed participant {name}")),
			_ => {}
		}
	}
	let mut added = Vec::new();
	for name in new_names.keys().filter(|n| !old_names.contains_key(*n)) {
		if retained.contains(name) {
			refused.push(format!("retained participant {name}: needs restart or separately reviewed reactivation"));
		} else {
			added.push(name.clone());
		}
	}
	if refused.is_empty() { Ok(added) } else { Err(refused.join("; ")) }
}

fn refresh_config(shared: &Arc<Shared>, revision: Option<&str>) -> Response {
	let failure = |code, message| Response::Error { code, message };
	// Exactly one file read, before acquiring either publication lock.
	let bytes = match std::fs::read(&shared.config_path) {
		Ok(bytes) => bytes,
		Err(e) => return failure(ErrorCode::BadRequest, format!("{}: {e}", shared.config_path.display())),
	};
	let candidate_revision = format!("{:x}", Sha256::digest(&bytes));
	if revision.is_some_and(|r| r != candidate_revision) {
		return failure(ErrorCode::Conflict, "candidate revision changed; preview the current file".into());
	}
	let candidate: Config =
		match std::str::from_utf8(&bytes).map_err(|e| e.to_string()).and_then(|s| toml::from_str(s).map_err(|e| e.to_string())) {
			Ok(config) => config,
			Err(e) => return failure(ErrorCode::BadRequest, format!("invalid configuration: {e}")),
		};
	if let Err(e) = candidate.validate() {
		return failure(ErrorCode::BadRequest, e);
	}
	apply_config(shared, candidate, candidate_revision, revision.is_some())
}

fn apply_config(shared: &Arc<Shared>, candidate: Config, candidate_revision: String, applied: bool) -> Response {
	let failure = |code, message| Response::Error { code, message };
	let candidate = Arc::new(candidate);
	let mut store = match shared.store.lock() {
		Ok(store) => store,
		Err(_) => return failure(ErrorCode::Storage, "store lock poisoned".into()),
	};
	// Acquire the publication guard before commit, and revalidate against the current snapshot.
	let mut effective = match shared.config.lock() {
		Ok(config) => config,
		Err(_) => return failure(ErrorCode::Storage, "config lock poisoned".into()),
	};
	let retained = match store.participants() {
		Ok(names) => names,
		Err(e) => return err(e),
	};
	let added = match config_delta(&effective, &candidate, &retained) {
		Ok(added) => added,
		Err(e) => return failure(ErrorCode::BadRequest, e),
	};
	let no_op = added.is_empty();
	let base_revision = config_revision(&effective);
	let effective_revision = if applied && !no_op { config_revision(&candidate) } else { base_revision.clone() };
	let response = Response::ConfigRefresh { base_revision, candidate_revision, effective_revision, added: added.clone(), applied, no_op };
	if applied
		&& !no_op
		&& let Err(e) = publish_config(&mut store, &mut effective, candidate, &added, || {})
	{
		return err(e);
	}
	response
}

// The callback is a deterministic test boundary; production supplies an empty closure.
fn publish_config(
	store: &mut Store,
	effective: &mut Arc<Config>,
	candidate: Arc<Config>,
	added: &[String],
	after_commit: impl FnOnce(),
) -> Result<(), StoreError> {
	store.add_participants(added)?;
	after_commit();
	*effective = candidate;
	Ok(())
}

#[cfg(test)]
mod refresh_tests {
	use super::*;
	struct Fixture {
		shared: Arc<Shared>,
		dir: PathBuf,
	}
	impl Fixture {
		fn new() -> Self {
			let dir = std::env::temp_dir().join(format!("chatd-config-{}", uuid::Uuid::new_v4()));
			std::fs::create_dir_all(&dir).unwrap();
			let (shared, listener) = prepare(Config::default(), &dir.join("state"), &dir.join("socket"), &dir.join("config")).unwrap();
			drop(listener);
			Self { shared, dir }
		}
		fn candidate(&self, text: &str) -> String {
			std::fs::write(self.dir.join("config"), text).unwrap();
			format!("{:x}", Sha256::digest(text.as_bytes()))
		}
	}
	impl Drop for Fixture {
		fn drop(&mut self) {
			let _ = std::fs::remove_dir_all(&self.dir);
		}
	}
	fn parse(s: &str) -> Config {
		toml::from_str(s).unwrap()
	}
	fn refused(r: Response, words: &[&str]) {
		let Response::Error { message, .. } = r else { panic!("expected refusal: {r:?}") };
		for word in words {
			assert!(message.contains(word), "{word}: {message}");
		}
	}
	#[test]
	fn normalized_definitions_and_named_refusals() {
		let a = parse("participants=['a','b']\n[participant.b]\nwake_kinds=['all']");
		let b = parse(
			"participants=['b']\n[participant.a]\nwake_kinds=['request','request']\n[participant.b]\nwake_kinds=['final','request','progress','info']",
		);
		assert_eq!(config_revision(&a), config_revision(&b));
		assert!(config_delta(&a, &b, &Default::default()).unwrap().is_empty());
		let c = parse("participants=['b']\nheartbeat_ms=8\nwrite_deadline_ms=9\n[participant.b]\nproduct='codex'");
		let error = config_delta(&a, &c, &Default::default()).unwrap_err();
		for word in ["removed participant a", "changed participant b", "heartbeat_ms", "write_deadline_ms"] {
			assert!(error.contains(word), "{error}");
		}
	}
	#[test]
	fn revisions_noops_and_file_errors() {
		let f = Fixture::new();
		refused(refresh_config(&f.shared, None), &["config"]);
		let first = f.candidate("[participant.new]\nproduct='codex'");
		let Response::ConfigRefresh { base_revision, added, applied, .. } = refresh_config(&f.shared, None) else { panic!() };
		assert_eq!(added, ["new"]);
		assert!(!applied);
		let second = f.candidate("[participant.new]\nproduct='codex'\n# new bytes\n");
		assert!(matches!(refresh_config(&f.shared, Some(&first)), Response::Error { code: ErrorCode::Conflict, .. }));
		let Response::ConfigRefresh { effective_revision, no_op, .. } = refresh_config(&f.shared, Some(&second)) else { panic!() };
		assert!(!no_op);
		assert_ne!(base_revision, effective_revision);
		for text in ["[participant.new]\nproduct='codex'", "# formatting\n[participant.new]\nproduct='codex'\n"] {
			let revision = f.candidate(text);
			let Response::ConfigRefresh { effective_revision: next, no_op, added, .. } = refresh_config(&f.shared, Some(&revision)) else {
				panic!()
			};
			assert!(no_op && added.is_empty());
			assert_eq!(next, effective_revision);
		}
		for text in ["[participant.bad_name]", "[participant.new]\nwake_kinds=['unknown']", "[participant.new]\nproduct='INVALID'"] {
			let revision = f.candidate(text);
			assert!(matches!(refresh_config(&f.shared, Some(&revision)), Response::Error { code: ErrorCode::BadRequest, .. }));
		}
		let invalid = f.candidate("unknown_option=1");
		refused(refresh_config(&f.shared, Some(&invalid)), &["unknown_option"]);
		std::fs::remove_file(f.dir.join("config")).unwrap();
		std::fs::create_dir(f.dir.join("config")).unwrap();
		refused(refresh_config(&f.shared, None), &["config"]); // unreadable as a file even under root
		assert!(f.shared.config().knows("new"));
	}
	#[test]
	fn database_failure_rolls_back_all_additions() {
		let f = Fixture::new();
		f.shared
			.store
			.lock()
			.unwrap()
			.conn()
			.execute_batch(
				"CREATE TRIGGER fail_new BEFORE INSERT ON participants WHEN NEW.name='z' BEGIN SELECT RAISE(ABORT,'injected'); END;",
			)
			.unwrap();
		let revision = f.candidate("[participant.a]\n[participant.z]\n");
		assert!(matches!(refresh_config(&f.shared, Some(&revision)), Response::Error { code: ErrorCode::Storage, .. }));
		let store = f.shared.store.lock().unwrap();
		assert!(!store.participants().unwrap().contains("a"));
		assert!(!f.shared.config().knows("a"));
	}
	#[test]
	fn retained_name_refusal_preserves_state() {
		let f = Fixture::new();
		let mut store = f.shared.store.lock().unwrap();
		store.add_participants(&["retired".into()]).unwrap();
		store.endpoint_bind("retired", "session", "/missing", BindMode::Plain).unwrap();
		store
			.send(&crate::proto::SendReq {
				from: "claude".into(),
				to: Some("retired".into()),
				conversation: Some("retained".into()),
				kind: Kind::Request,
				reply_to: None,
				idempotency_key: "pending".into(),
				summary: None,
				body: "outstanding".into(),
			})
			.unwrap();
		let head = store.head_seq().unwrap();
		let endpoints = serde_json::to_value(store.endpoints().unwrap()).unwrap();
		drop(store);
		let revision = f.candidate("[participant.retired]\nwake_kinds=['all']");
		refused(refresh_config(&f.shared, Some(&revision)), &["retained participant retired", "restart"]);
		let store = f.shared.store.lock().unwrap();
		assert_eq!(head, store.head_seq().unwrap());
		assert_eq!(endpoints, serde_json::to_value(store.endpoints().unwrap()).unwrap());
		assert!(!f.shared.config().knows("retired"));
		assert_eq!(store.unanswered_to("retired").unwrap(), 1);
		assert!(store.health_record("retired").unwrap().is_none());
	}
	#[test]
	fn competing_captured_candidates_revalidate_current_policy() {
		let f = Fixture::new();
		let barrier = Arc::new(std::sync::Barrier::new(3));
		let mut joins = Vec::new();
		for name in ["a", "b"] {
			let shared = f.shared.clone();
			let barrier = barrier.clone();
			joins.push(std::thread::spawn(move || {
				let config = parse(&format!("[participant.{name}]"));
				barrier.wait();
				apply_config(&shared, config, name.into(), true)
			}));
		}
		barrier.wait();
		let responses: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
		assert_eq!(responses.iter().filter(|r| matches!(r, Response::ConfigRefresh { .. })).count(), 1);
		assert_eq!(responses.iter().filter(|r| matches!(r, Response::Error { .. })).count(), 1);
		let store = f.shared.store.lock().unwrap();
		for name in ["a", "b"] {
			assert_eq!(store.participants().unwrap().contains(name), f.shared.config().knows(name));
		}
	}
	#[test]
	fn publication_barrier_covers_commit_to_swap() {
		let f = Fixture::new();
		let (committed_tx, committed_rx) = std::sync::mpsc::channel();
		let (release_tx, release_rx) = std::sync::mpsc::channel();
		let shared = f.shared.clone();
		let writer = std::thread::spawn(move || {
			let mut store = shared.store.lock().unwrap();
			let mut config = shared.config.lock().unwrap();
			publish_config(&mut store, &mut config, Arc::new(parse("[participant.new]")), &["new".into()], || {
				committed_tx.send(()).unwrap();
				release_rx.recv().unwrap();
			})
			.unwrap();
		});
		committed_rx.recv().unwrap();
		assert!(f.shared.store.try_lock().is_err());
		assert!(f.shared.config.try_lock().is_err());
		// SQLite has committed, but neither admission nor policy readers can pass the barrier.
		assert!(Store::open(&f.shared.db_path).unwrap().participants().unwrap().contains("new"));
		release_tx.send(()).unwrap();
		writer.join().unwrap();
		let store = f.shared.store.lock().unwrap();
		assert!(store.participants().unwrap().contains("new") && f.shared.config().knows("new"));
	}

	#[test]
	fn send_rate_defaults_overrides_and_config_apply_rules() {
		let c: Config = toml::from_str(
			"participants = ['claude', 'codex', 'sluice']
send_rate_per_min = 6
send_rate_per_hour = 24
[participant.claude]
send_rate_per_hour = 40
[participant.sluice]
send_rate_per_min = 0
send_rate_per_hour = 0
",
		)
		.unwrap();
		assert_eq!(c.send_limits("codex"), SendLimits { per_min: 6, per_hour: 24 });
		assert_eq!(c.send_limits("claude"), SendLimits { per_min: 6, per_hour: 40 });
		assert_eq!(c.send_limits("sluice"), SendLimits { per_min: 0, per_hour: 0 });

		// Explicit defaults normalize identically to omitted overrides.
		let omitted = parse("participants=['a']");
		let explicit = parse(
			"participants=['a']
[participant.a]
send_rate_per_min=8
send_rate_per_hour=32",
		);
		assert_eq!(config_revision(&omitted), config_revision(&explicit));

		// Changing global or existing participant send rates is refused by ConfigApply (add-only).
		let f = Fixture::new();
		let rev = f.candidate(
			"send_rate_per_min = 12
",
		);
		refused(refresh_config(&f.shared, Some(&rev)), &["send_rate_per_min"]);
		let rev = f.candidate(
			"[participant.claude]
send_rate_per_hour = 50
",
		);
		refused(refresh_config(&f.shared, Some(&rev)), &["changed participant claude"]);

		// Adding a new participant with custom limits succeeds and takes effect at once.
		let rev = f.candidate(
			"[participant.burst]
send_rate_per_min = 2
send_rate_per_hour = 10
",
		);
		let Response::ConfigRefresh { added, applied, .. } = refresh_config(&f.shared, Some(&rev)) else { panic!() };
		assert!(applied && added == ["burst"]);
		assert_eq!(f.shared.config().send_limits("burst"), SendLimits { per_min: 2, per_hour: 10 });
		for i in 0..2 {
			let req = crate::proto::SendReq {
				from: "burst".into(),
				to: Some("claude".into()),
				conversation: Some("c".into()),
				kind: Kind::Info,
				reply_to: None,
				idempotency_key: format!("k{i}"),
				summary: None,
				body: "hi".into(),
			};
			assert!(matches!(dispatch(&f.shared, Request::Send(req)), Response::Stored(_)));
		}
		let third = crate::proto::SendReq {
			from: "burst".into(),
			to: Some("claude".into()),
			conversation: Some("c".into()),
			kind: Kind::Info,
			reply_to: None,
			idempotency_key: "k2".into(),
			summary: None,
			body: "hi".into(),
		};
		assert!(matches!(dispatch(&f.shared, Request::Send(third)), Response::Error { code: ErrorCode::RateLimited, .. }));
	}

	#[test]
	fn concurrent_sends_from_one_sender_admit_exact_token_budget() {
		let dir = std::env::temp_dir().join(format!("chatd-conc-rl-{}", uuid::Uuid::new_v4()));
		std::fs::create_dir_all(&dir).unwrap();
		let cfg: Config = toml::from_str(
			"health_interval_ms=0
send_rate_per_min=4
send_rate_per_hour=32
",
		)
		.unwrap();
		let (shared, listener) = prepare(cfg, &dir.join("state"), &dir.join("socket"), &dir.join("config")).unwrap();
		drop(listener);
		let n = 16usize;
		let barrier = Arc::new(std::sync::Barrier::new(n));
		let mut joins = Vec::new();
		for i in 0..n {
			let shared = shared.clone();
			let barrier = barrier.clone();
			joins.push(std::thread::spawn(move || {
				let req = crate::proto::SendReq {
					from: "claude".into(),
					to: Some("codex".into()),
					conversation: Some("c".into()),
					kind: Kind::Info,
					reply_to: None,
					idempotency_key: format!("conc-{i}"),
					summary: None,
					body: format!("body {i}"),
				};
				barrier.wait();
				dispatch(&shared, Request::Send(req))
			}));
		}
		let results: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
		let stored = results.iter().filter(|r| matches!(r, Response::Stored(_))).count();
		let limited = results.iter().filter(|r| matches!(r, Response::Error { code: ErrorCode::RateLimited, .. })).count();
		assert_eq!(stored, 4);
		assert_eq!(limited, n - 4);
		let rows = shared.store.lock().unwrap().recent_sender_timestamps(0).unwrap();
		assert_eq!(rows.len(), 4);
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn scope_health_audience_and_stall_window_validation_and_refresh_rules() {
		// Validation: empty allowed_conversations, bad conversation token, bad health_audience, bad stall window.
		for (text, needle) in [
			("[participant.v]\nallowed_conversations = []\n", "allowed_conversations is empty"),
			("[participant.v]\nallowed_conversations = [\"bad space\"]\n", "allowed_conversations"),
			("health_audience = [\"nobody\"]\n", "unknown participant"),
			("health_audience = [\"chatd\"]\n", "reserved"),
			("health_audience = [\"v\"]\n[participant.v]\nallowed_conversations = [\"strix\"]\n", "not allowed in conversation \"health\""),
			("health_interval_ms = 5000\nhealth_stall_ms = 30000\nhealth_stall_window_ms = 34999\n", "health_stall_window_ms"),
			("health_interval_ms = 0\nhealth_stall_ms = 30000\nhealth_stall_window_ms = 29999\n", "health_stall_window_ms"),
		] {
			let c: Config = toml::from_str(text).unwrap();
			let e = c.validate().unwrap_err();
			assert!(e.contains(needle), "expected {needle:?} in {e:?} for {text:?}");
		}

		// Valid boundary cases: exact stall + interval, 0 (unbounded), health_audience = [], subject excluded.
		let exact: Config = toml::from_str("health_interval_ms = 5000\nhealth_stall_ms = 30000\nhealth_stall_window_ms = 35000\n").unwrap();
		exact.validate().unwrap();
		let unbounded: Config = toml::from_str("health_stall_window_ms = 0\nhealth_audience = []\n").unwrap();
		unbounded.validate().unwrap();
		assert!(unbounded.health_recipients("codex").is_empty());

		let explicit: Config = toml::from_str(
			"participants = [\"claude\", \"codex\", \"visitor\", \"mon\"]
health_audience = [\"codex\", \"mon\", \"claude\", \"claude\"]
[participant.visitor]
allowed_conversations = [\"strix\"]
[participant.mon]
allowed_conversations = [\"strix\", \"health\"]
",
		)
		.unwrap();
		explicit.validate().unwrap();
		assert_eq!(explicit.health_recipients("codex"), vec!["mon", "claude"], "subject excluded and deduped");

		let default_aud: Config = toml::from_str(
			"participants = [\"claude\", \"codex\", \"visitor\", \"mon\"]
[participant.visitor]
allowed_conversations = [\"strix\"]
[participant.mon]
allowed_conversations = [\"strix\", \"health\"]
",
		)
		.unwrap();
		default_aud.validate().unwrap();
		assert_eq!(default_aud.health_recipients("codex"), vec!["claude", "mon"], "visitor without health excluded by default");

		// Normalization: allowed_conversations and health_audience normalize order and duplicates.
		let a = parse("participants=['a','b']\nhealth_audience=['b','a','a']\n[participant.a]\nallowed_conversations=['s','health','s']");
		let b = parse("participants=['a','b']\nhealth_audience=['a','b']\n[participant.a]\nallowed_conversations=['health','s']");
		assert_eq!(config_revision(&a), config_revision(&b));

		// ConfigApply allows hot-adding a new scoped visitor, refuses changing existing scope or top-level settings.
		let f = Fixture::new();
		let rev = f.candidate("[participant.visitor]\nproduct='claude'\nallowed_conversations=['strix']\n");
		let Response::ConfigRefresh { added, applied, .. } = refresh_config(&f.shared, Some(&rev)) else { panic!() };
		assert!(applied && added == ["visitor"]);
		assert_eq!(f.shared.config().allowed_conversations("visitor"), Some(vec!["strix".into()]));

		let edit_scope = f.candidate("[participant.visitor]\nproduct='claude'\nallowed_conversations=['strix','other']\n");
		refused(refresh_config(&f.shared, Some(&edit_scope)), &["changed participant visitor"]);
		let edit_aud =
			f.candidate("health_audience=['claude']\n[participant.visitor]\nproduct='claude'\nallowed_conversations=['strix']\n");
		refused(refresh_config(&f.shared, Some(&edit_aud)), &["health_audience"]);
		let edit_win = f.candidate("health_stall_window_ms=0\n[participant.visitor]\nproduct='claude'\nallowed_conversations=['strix']\n");
		refused(refresh_config(&f.shared, Some(&edit_win)), &["health_stall_window_ms"]);
	}

	#[test]
	fn broker_name_validation_normalization_and_refresh_rules() {
		for bad in ["", "bad space", "bad/slash", "bad.dot"] {
			let c: Config = toml::from_str(&format!("broker_name = {bad:?}\n")).unwrap();
			let e = c.validate().unwrap_err();
			assert!(e.contains("broker_name"), "expected broker_name error for {bad:?}, got {e:?}");
		}
		let valid: Config = toml::from_str("broker_name = \"slim-1_lan\"\n").unwrap();
		valid.validate().unwrap();
		assert_eq!(valid.broker_name.as_deref(), Some("slim-1_lan"));

		// Normalization distinguishes omitted vs configured broker_name.
		let omitted = parse("participants=['a']");
		let named = parse("broker_name='broker-a'\nparticipants=['a']");
		assert_ne!(config_revision(&omitted), config_revision(&named));

		// ConfigApply refuses changing broker_name (requires restart).
		let f = Fixture::new();
		let rev = f.candidate("broker_name = 'broker-a'\n");
		refused(refresh_config(&f.shared, Some(&rev)), &["broker_name"]);
	}

	#[test]
	fn non_waking_push_receipt_fresh_vs_duplicate_after_digest_and_ack() {
		let dir = std::env::temp_dir().join(format!("chatd-nonwake-{}", uuid::Uuid::new_v4()));
		std::fs::create_dir_all(&dir).unwrap();
		let cfg: Config = toml::from_str(
			"health_interval_ms = 0
push_min_interval_ms = 0
push_inflight_ms = 0
send_rate_per_min = 0
send_rate_per_hour = 0
[participant.codex]
product = 'codex'
wake_kinds = ['request', 'final']
",
		)
		.unwrap();
		let (shared, listener) = prepare(cfg, &dir.join("state"), &dir.join("socket"), &dir.join("config")).unwrap();
		drop(listener);
		assert!(matches!(
			dispatch(&shared, Request::EndpointRegister { name: "codex".into(), session: "sess-1".into(), exe: "/bin/true".into() }),
			Response::Registered(_)
		));

		let send_info = || {
			dispatch(
				&shared,
				Request::Send(crate::proto::SendReq {
					from: "claude".into(),
					to: Some("codex".into()),
					conversation: Some("c".into()),
					kind: Kind::Info,
					reply_to: None,
					idempotency_key: "nonwake-1".into(),
					summary: None,
					body: "fyi".into(),
				}),
			)
		};

		// 1. Fresh non-waking send: explicitly says queued for a future waking push digest and mentions operator override.
		let Response::Stored(fresh) = send_info() else { panic!() };
		assert!(!fresh.duplicate);
		let fresh_text = &fresh.delivery.as_ref().unwrap().text;
		assert!(fresh_text.contains("queued for a future waking push digest; not pushed on its own"), "got: {fresh_text}");
		assert!(fresh_text.contains(&format!("chatctl redeliver {}", fresh.id)), "got: {fresh_text}");

		// 2. Duplicate immediately after fresh send: no future-delivery promise.
		let Response::Stored(dup0) = send_info() else { panic!() };
		assert!(dup0.duplicate);
		let dup0_text = &dup0.delivery.as_ref().unwrap().text;
		assert!(dup0_text.contains("does not wake it by kind"), "got: {dup0_text}");
		assert!(!dup0_text.contains("queued for a future waking"), "duplicate must not claim queued: {dup0_text}");

		// 3. Deliver via a waking push digest without ack: send a waking request, begin and finish its attempt
		// with `fresh.id` in `digested`.
		assert!(matches!(
			dispatch(
				&shared,
				Request::Send(crate::proto::SendReq {
					from: "claude".into(),
					to: Some("codex".into()),
					conversation: Some("c".into()),
					kind: Kind::Request,
					reply_to: None,
					idempotency_key: "wake-1".into(),
					summary: None,
					body: "wake up".into(),
				}),
			),
			Response::Stored(_)
		));
		{
			let mut store = shared.store.lock().unwrap();
			let cfg = shared.config();
			let due = store.due_deliveries(now_ms(), &|n| cfg.wake_kinds(n)).unwrap();
			assert_eq!(due.len(), 1);
			let attempt = store.begin_attempt(&due[0]).unwrap().unwrap();
			store.finish_attempt(attempt, "submitted", Some(0), None, &[], std::slice::from_ref(&fresh.id)).unwrap();
		}
		let Response::Stored(dup_delivered) = send_info() else { panic!() };
		assert!(dup_delivered.duplicate);
		let dup_del_text = &dup_delivered.delivery.as_ref().unwrap().text;
		assert!(dup_del_text.contains("digest"), "got: {dup_del_text}");
		assert!(dup_del_text.contains("does not wake it by kind"), "got: {dup_del_text}");
		assert!(!dup_del_text.contains("queued for a future waking"), "delivered duplicate must not claim queued: {dup_del_text}");

		// 4. Ack the message and re-send duplicate: must show acknowledged and no queued/future-delivery promise.
		assert!(matches!(dispatch(&shared, Request::Ack { as_: "codex".into(), ids: vec![fresh.id.clone()] }), Response::Acked { .. }));
		let Response::Stored(dup_acked) = send_info() else { panic!() };
		assert!(dup_acked.duplicate);
		let dup_ack_text = &dup_acked.delivery.as_ref().unwrap().text;
		assert!(dup_ack_text.contains("acknowledged"), "got: {dup_ack_text}");
		assert!(!dup_ack_text.contains("queued for a future waking"), "acked duplicate must not claim queued: {dup_ack_text}");

		let _ = std::fs::remove_dir_all(dir);
	}
}
