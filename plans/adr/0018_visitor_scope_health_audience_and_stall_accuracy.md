# ADR 0018: Visitor conversation scope, health audience isolation, and stall accuracy

Status: Accepted

Implementation plan: ../impl/0018_visitor_scope_health_audience_and_stall_accuracy.md.
Scope: `config.toml` participant/health policy, daemon enforcement (`src/server.rs`, `src/store.rs`,
`src/store/bulk.rs`, `src/health.rs`, `src/proto.rs`), CLI (`src/bin/chatctl.rs`, `src/gate.rs`),
`README.md`, and tests. No SQLite schema version bump (reuses Schema 3 `work_annotations.retired`).

## Problem

First cross-machine use on `slim` (2026-12-14, adding `rune-claude` from `nano` for the `strix`
slot-coordination conversation) exposed three isolation and health-alarm defects:

1. **Visitor scope is unenforced.** `rune-claude` is configured as a full participant in
   `config.toml`. Staying inside `strix` is a convention only: any participant can send, reply,
   read, watch, or run `chatctl log` / `status` across every conversation, and any SSH invocation
   under the shared Unix user can pass `--as claude` or `--body-file /path/on/slim`.
2. **Health notices fan out to visitors.** `health::report` sends `chatd` notices in conversation
   `health` to every configured participant other than the subject (`seq 48996-49001` delivered
   `codex STALLED` to `rune-claude`).
3. **False `STALLED` alarms from lifetime-wide request counts.** `Store::unanswered_to` counts
   every `kind = 'request'` addressed to a participant with no `final` reply for all time
   (`unanswered requests addressed to codex: 184`). It does not exclude annotated requests
   (`work_annotations`: retired, superseded, rehearsal), does not bound age, and `health::classify`
   only checks `now - modified_ms >= health_stall_ms` without checking whether any open request has
   waited `health_stall_ms` without a log write. As a result, an idle `codex` that answered its
   latest request (`01a2753a-35d2`) fires a false `STALLED` alarm 30 minutes after going idle.
   Senders also have no single-ID `retire` command to close an open request that needs no reply.

## Decision

### 1. Per-participant conversation allowlist and SSH visitor gate

1. **Configuration (`[participant.<name>]`).**
   - Add optional `allowed_conversations: Option<Vec<String>>` to `ParticipantConf`.
   - Omitted (`None`) means unrestricted (home participant; existing configs behave identically).
   - Present (`Some(list)`) must be non-empty; every entry must satisfy the existing conversation
     token rule (`valid_token(c, MAX_CONVERSATION_LEN)`).
   - Normalization (`normalized(config)`): sort and deduplicate `allowed_conversations` so
     `config preview`/`apply` (ADR 0012) continues to allow hot-adding a new scoped visitor while
     refusing live edits to an existing participant's scope (which require a coordinated restart).
   - Expose optional `allowed_conversations` on `ParticipantView` so `chatctl peers` shows visitor
     scope (`scope: strix` in `NOTE`, and structured field in `--json`).

2. **Fail-closed daemon enforcement (including pre-existing data after restart).**
   For any participant `P` with `allowed_conversations = Some(A)`:
   - **`Send` (including `reply`):** After resolving `(recipient, conversation)`, require both
     `from` and `recipient` to allow `conversation`. Check before idempotency lookup, rate-limit
     debit, and write; refuse with `ErrorCode::BadRequest`. Neither a visitor nor a home
     participant can send or reply across a visitor's boundary.
   - **`Receive`:** After the existing sender/recipient ownership check (preserving `NotFound` for
     unrelated IDs so callers cannot probe foreign UUIDs), require `as_` to allow `m.conversation`,
     else refuse with `ErrorCode::BadRequest`.
   - **`Ack`:** Before committing any ack in the transaction, require `as_` to allow every
     referenced message's conversation.
   - **Push delivery, digests, and stall checks for existing data after restart:** Apply `P`'s
     effective `allowed_conversations` to `Store::due_deliveries`, `Store::queued_for_wake`,
     `Store::begin_attempt`, and `Store::stall_open_requests`. If a formerly unrestricted
     participant is restarted with `allowed_conversations = Some(A)`, pre-existing pending messages
     outside `A` are not pushed, digested, replayed on watch, or counted as stalling work, while
     pre-existing pending work inside `A` continues normally.
   - **`Watch` and set-based overlap:** If `conversation` is `Some(c)` and `c` is not in `A`,
     refuse with `ErrorCode::BadRequest`. If `conversation` is `None`, clamp the watch snapshot
     (`unacknowledged_page`, `unacknowledged_count`) and live `events_after` strictly to
     `conversation IN A` (excluding `conversation IS NULL` events). Include the effective
     normalized conversation set in `filter_hash` so resume tokens cannot cross scope boundaries.
     Track each active watcher's actual effective conversation set (`Option<BTreeSet<String>>`,
     where `None` means all conversations) alongside `WatcherView`; compute `--exclusive` overlap,
     `DeliveryPolicy::Pull { matching_watcher }`, and scoped watcher visibility by exact set
     intersection even when `WatcherView.conversation` displays a comma-joined summary for
     multi-conversation scopes.
   - **`Log`:** Add `Request::LogScoped { as_: String, conversation: Option<String>, since_seq:
     Option<i64>, limit: u32 }` and optional explicit `--as <WHO>` on `chatctl log` (not
     `CHATD_AS`, matching `chatctl status`). An older daemon rejects `LogScoped` fail-closed rather
     than ignoring `as_`. For an unscoped `as_`, behavior matches `Request::Log`; for a scoped
     `as_`, refuse disallowed explicit `conversation` and clamp `conversation = None` strictly to
     `conversation IN A` (excluding `conversation IS NULL`).
   - **`Status`, `Current`, and `Peers` redaction:** When `as_` is a scoped participant, refuse
     disallowed explicit `conversation` and clamp `unacknowledged`, `unanswered`, `attempts`, and
     `current` rows strictly to `conversation IN A`. Filter `watchers` to watchers owned by `as_`
     or whose effective conversation set intersects `A`, and pass only those visible watchers into
     `directory()` so `watchers` and `watching_since_ms` counts reflect visible rows only. Pass the
     real endpoints into `directory()` so `transport` (`push`/`pull`) and `path_ready` remain
     accurate, then redact sensitive fields on every returned row (`session = None`,
     `health = None`, `queued_for_wake = None`) and return `endpoints = vec![]`. In `chatctl
     status` text output, omit the `queued for next wake:` count when `queued_for_wake` is `None`.
     Add optional explicit `--as <WHO>` on `chatctl peers` forwarding `as_` into `Request::Status`.
   - **`Supersede`, `ClassifyRehearsal`, `Retire`, `BulkPreview`, `BulkApply`, `Lookup`:** Refuse
     if the target message or explicit `conversation` filter is outside `A`; for bulk operations
     with `conversation = None`, clamp candidate selection strictly to `conversation IN A` and
     bind the effective allowed set into the preview/apply revision hash.

3. **SSH forced-command gate (`chatctl ssh-gate --as <PARTICIPANT>`).**
   - Designed for `~/.ssh/authorized_keys` per-visitor keys:
     `command="/home/me/.local/bin/chatctl ssh-gate --as rune-claude",restrict,no-port-forwarding,no-X11-forwarding,no-agent-forwarding,no-pty ssh-ed25519 ...`
   - Reads `SSH_ORIGINAL_COMMAND` (refuses interactive/empty invocations with exit 5).
   - Tokenizes with a minimal POSIX-style word splitter in Rust with **no shell invocation**,
     refusing unquoted shell metacharacters (`; | & < > $ \` ( ) \n \r \0`) and unterminated
     quotes. Requires `argv[0]` to be `chatctl` (or a path whose basename is `chatctl`).
   - Allows only global `--json` and an explicit subcommand allowlist, with per-command identity
     rules applied after parsing the command name:
     - **No identity flag accepted or injected:** `health`, `new-key` (refuse `--as`, `--from`,
       `--sender`).
     - **`--as` pinned & injected (`--from` refused):** `reply`, `receive`, `take`, `retire`,
       `supersede`, `rehearsal`, `wait`, `watch`, `status`, `log`, `peers`.
     - **`send`:** both `--as` and its alias `--from` name the actor; any provided value must equal
       `<PARTICIPANT>`, and `--as <PARTICIPANT>` is injected if omitted.
     - **`ack`:** `--as` is pinned & injected; `--from` is a sender filter and passes through.
     - **`lookup`:** `--sender` is pinned & injected (refuse any other `--sender` or `--as`).
   - **Refused subcommands:** `config`, `endpoint`, `redeliver`, `backup`, `import-legacy`,
     `journal`, `ssh-gate`, and any unknown subcommand.
   - **Local file isolation:** Refuses `--body-file` (and `--body-file=...`) on `send` and `reply`
     so a remote visitor must stream bodies over stdin and cannot read files on `slim`.
   - Execs `std::env::current_exe()` directly with the validated argument vector and
     `CHATD_AS=<PARTICIPANT>` in the child environment.

### 2. Health notice audience isolation and redaction

- Add optional top-level `health_audience: Option<Vec<String>>` to `Config`.
- Default (`None`): `health::report` delivers notices for `subject` to every configured participant
  `p != subject` that allows conversation `"health"` — all unrestricted (home) participants plus
  any scoped participant whose `allowed_conversations` explicitly includes `"health"`. Scoped
  visitors like `rune-claude` (`allowed_conversations = ["strix"]`) are automatically excluded.
- Explicit (`Some(list)`): validated at startup (`Config::validate`) that every entry is a known
  participant, is not `SYSTEM_SENDER`, and allows `"health"`. `Config::health_recipients(subject)`
  always excludes `subject`, even if `subject` appears in `health_audience`. Empty
  `health_audience = []` is valid and silences health messages while keeping `peers`/`status`
  health inspection active.
- **Scoped notice redaction:** Unrestricted (home) recipients receive the full health notice body
  (including local `log` path, qualifying open-request count, lookback window, and oldest open
  request ID/age). Any scoped recipient explicitly allowed `"health"` receives a redacted notice
  body containing only the summary, state description, `last log write`, and polling/threshold
  parameters — omitting local log paths, foreign request counts, and request IDs.
- Normalized as `null` or sorted deduplicated list in `normalized(config)` (non-reloadable via
  `config apply`, matching other top-level settings).

### 3. Stall detection accuracy and single-request retirement

1. **Active open-request stall rule.**
   - Add `health_stall_window_ms: u64` to `Config` (default `24 * 60 * 60_000` = 24 hours; `0`
     disables the upper age bound). Normalized in `normalized(config)`.
   - Validate nonzero `health_stall_window_ms` in `Config::validate`: require
     `health_stall_window_ms >= health_stall_ms + health_interval_ms` (when `health_interval_ms >
     0`, or `>= health_stall_ms` when `health_interval_ms == 0`) so an open request always has at
     least one poll opportunity after reaching `health_stall_ms` before aging out.
   - Replace `health::check`'s use of lifetime `Store::unanswered_to` with
     `Store::stall_open_requests(recipient, allowed, created_since_ms)`, which counts requests `m`
     addressed to `recipient` that have:
     - `m.kind = 'request'`
     - `m.conversation IN allowed` when `recipient` is scoped
     - no `final` reply (`NOT EXISTS (SELECT 1 FROM messages r WHERE r.reply_to = m.id AND r.kind = 'final')`)
     - no work annotation (`NOT EXISTS (SELECT 1 FROM work_annotations w WHERE w.message_id = m.id)`),
       excluding retired, superseded, and rehearsal requests
     - `m.created_at_ms >= created_since_ms` when `health_stall_window_ms > 0`
     and returns `(count, oldest_created_at_ms, oldest_id)`.
   - `health::classify` reports `HealthState::Stalled` (after `Filtered`/`Errored` precedence) only
     when `count > 0`, `now - modified_ms >= health_stall_ms`, **and**
     `now - oldest_created_at_ms >= health_stall_ms` (equivalently
     `now - max(modified_ms, oldest_created_at_ms) >= health_stall_ms`), with
     `since_ms = max(modified_ms, oldest_created_at_ms)`. This prevents stale/retired requests and
     brand-new requests during grace from triggering false alarms.
   - `health::body` (for home recipients) reports the qualifying open-request count, lookback
     window, and oldest open request ID/age. For `HealthState::Ok` transitions (including recovery
     from `STALLED` via retirement or window age-out without a log write), the body states that no
     failed turn and no qualifying stalled request remain, explicitly noting that clearing `STALLED`
     alone does not prove the session resumed activity.
   - Historical `StatusView.unanswered_total` is unchanged (preserving ADR 0014 semantics).

2. **Single-request retirement (`chatctl retire --as X --id ID --reason '...'`).**
   - Add `Request::Retire { as_: String, id: String, reason: String }` (parallel to `Supersede`
     and `ClassifyRehearsal`, rejected fail-closed by older daemons).
   - Extend `Store::annotate_work` to support single-request retirement writing
     `work_annotations(message_id, NULL, 0, actor, reason, now, 1)` and emitting `"retired"`
     events to `{sender, recipient}` in one transaction (no SQLite schema bump).
   - Match `bulk.rs:13` for already-final requests:
     - If an existing `work_annotations` row already exists for `id`: return `Ok(())` on exact
       repeat (`retired = 1`, same actor and reason) even if a `final` reply arrived afterwards, or
       `Conflict` on any differing annotation.
     - If no annotation exists and a `final` reply already exists for `id`: refuse with
       `ErrorCode::Conflict` (`request already has a final reply`).
   - On `chatctl retire`, allow either `--id <ID>` (mutually exclusive with `--before-seq`, `--to`,
     `--conversation`, `--revision`) or the existing `--before-seq <N>` bulk mode.

## Consequences and limits

- Existing `config.toml` files without `allowed_conversations`, `health_audience`, or
  `health_stall_window_ms` keep backward-compatible defaults except for the stall-detection fixes.
- Enforcing `allowed_conversations` on `rune-claude` on `slim` requires a single coordinated
  restart window after the binary is upgraded and the config change is voted on.
- `chatctl ssh-gate` enforces visitor identity at the SSH key boundary for remote shells; local
  shells running as the same Unix user remain governed by local trust as documented in `README.md`.

## Not in this record

- Remote visitor watch docs, protocol-level multi-conversation `wait`/`watch` (including `health`
  for eligible home participants), broker display identity, and receipt clarity for queued vs
  waking messages (items 4-6; planned for ADR 0019 so both deploy in one coordinated `slim` restart
  outside ADR 0770 timing; `text::notification` keeps `receive` while AGENTS requires separate
  `receive` then `ack`, and `wake_kinds` stays recipient-controlled with no sender override).
- Shared multi-host broker or broker federation between `nano` and `slim`.
