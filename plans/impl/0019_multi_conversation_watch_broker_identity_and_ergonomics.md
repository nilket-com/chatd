# Implementation plan 0019: Multi-conversation watch, health wake, remote visitor watch, and broker identity

Status: Implemented

Paired ADR: ../adr/0019_multi_conversation_watch_broker_identity_and_ergonomics.md.

1. **Protocol (`src/proto.rs`).**
   - Add `Request::WatchSet { as_: String, conversations: Vec<String>, #[serde(default)]
     include_health: bool, resume_token: Option<String>, #[serde(default)] exclusive: bool }`.
   - Add `#[serde(default, skip_serializing_if = "Option::is_none")] pub broker_name: Option<String>`
     to `Response::Health`, `StatusView`, and `CurrentView`.

2. **Configuration, watch set handling, and receipt wording (`src/server.rs`).**
   - Add `#[serde(default)] pub broker_name: Option<String>` to `Config`; validate with
     `valid_token` when `Some`; include in `normalized(config)` (non-reloadable via `config apply`).
   - Populate `broker_name` in `Response::Health`, `StatusView`, and `CurrentView` (for both home
     and scoped callers).
   - Handle `Request::WatchSet` in `handle()`:
     - Validate `as_` is not `SYSTEM_SENDER` and is a known participant, `conversations` is
       non-empty, every entry passes `valid_token(c, MAX_CONVERSATION_LEN)` and
       `config.allows_conversation(&as_, c)`.
     - Build normalized `BTreeSet<String>` from `conversations`, inserting `"health"` when
       `include_health && config.allows_conversation(&as_, HEALTH_CONVERSATION)`.
     - Share snapshot/stream/overlap/resume handling with `Request::Watch` via a unified
       `watch_with_scope` helper using `unacknowledged_count_scoped`, `unacknowledged_page_scoped`,
       `events_after_scoped`, and `filter_hash_scoped`.
   - Update non-waking push receipt wording in `receipt_delivery()`:
     - When `fresh` (new, unretired, no prior attempts/digest/ack/final): emit `"{recipient} wakes
       on {kinds}: {kind} does not wake it by kind"` plus `"queued for a future waking push digest;
       not pushed on its own (operator override: chatctl redeliver {id}, subject to push spacing)"`.
     - When `!fresh` (duplicate or already evidenced): emit only the recorded evidence and
       `"{recipient} wakes on {kinds}: {kind} does not wake it by kind"` with no future-delivery or
       queued claim.

3. **CLI (`src/bin/chatctl.rs`).**
   - Add `parse_conversations` supporting comma-separated and/or repeated `--conversation` flags
     while rejecting empty segments.
   - Add shared `is_selected(m: &MessageView, wake_on: Option<&WakeKinds>, no_health: bool) -> bool`
     used in both `SnapshotPage` and `Response::Event` after `skipped_by_floor` and deduplication:
     when `!no_health && m.sender == SYSTEM_SENDER && m.conversation == HEALTH_CONVERSATION`, return
     `true`; otherwise check `wake_on` (or `true` when unfiltered).
   - On `Cmd::Wait`:
     - Accept comma-separated/repeated `--conversation` and add `#[arg(long)] no_health: bool`.
     - Send `Request::Watch` when no conversation is given, or when 1 unique conversation is given
       with `--no-health`; otherwise send `Request::WatchSet { conversations, include_health:
       !no_health, .. }`.
     - Detect exact serde prefix `unreadable frame: unknown variant \`watch_set\`, expected ` and
       exit 5 (`EXIT_REFUSED`) with an explicit upgrade diagnostic.
   - On `Cmd::Watch`:
     - Accept comma-separated/repeated `--conversation` and add `#[arg(long, requires =
       "conversation")] include_health: bool`.
     - Send `Request::Watch` when 0 conversations or (1 conversation and `!include_health`),
       otherwise `Request::WatchSet { conversations, include_health, .. }` with the same old-daemon
       upgrade diagnostic.
   - Display `broker_name` when present in `chatctl status` (`broker <name>  store ...  head ...`),
     `chatctl status --current` (`broker: <name>` header), and `chatctl peers` text (`broker:
     <name>` header; unchanged when `None`), while preserving `chatctl --json peers` as the
     unchanged JSON array of `ParticipantView` rows in both configurations.

4. **Documentation and public-text hygiene (`README.md`, `src/health.rs`).**
   - Document multi-conversation `--conversation a,b` / repeated flags, default health-always-wakes
     and exact `--no-health` semantics, `--exclusive` overlap on `"health"`, standing remote
     visitor watch over SSH (`--follow --full` without `--take` by default, explicit remote `ack`,
     `--take` as optional tradeoff, `peers` `PATH=yes` / `WATCHING`), `broker_name`, and
     `wake_kinds = ["request", "final"]`.
   - Replace `/home/me` in `README.md`'s `authorized_keys` example and `src/health.rs` unit test
     with `/home/user`.

5. **Tests (`src/server.rs`, `src/bin/chatctl.rs`, `tests/broker.rs`, `tests/health.rs`,
   `tests/visitor_scope.rs`).**
   - Unit tests: `broker_name` validation/normalization/non-reloadability; `parse_conversations`;
     `is_selected` (with and without `--no-health`); `WatchSet` validation (empty list, invalid
     token, reserved actor); non-waking receipt wording on fresh send vs duplicate replay after
     digest without ack and after ack (confirming absence of any future-delivery/queued claim).
   - Integration tests:
     - Multi-conversation `wait` (`--conversation a,b` and repeated `--conversation a --conversation
       b`) across snapshot & live events, excluding `c`; same-set resume (`a,b` -> `b,a` and single
       `a` <-> `WatchSet([a], include_health=false)`) without resync, and changed-set resync.
     - `--no-health` exact semantics:
       - home `wait --conversation a --wake-on request,final` wakes immediately on `chatd/health`;
       - filtered `wait --conversation a --no-health` does not subscribe to `"health"`;
       - wildcard `wait --no-health --wake-on request` holds `chatd/health` as context (and default
         `--wake-on all` delivers it);
       - explicit `wait --conversation health --no-health --wake-on request` holds `chatd/health`
         (and default `--wake-on all` delivers it);
       - `--since`/`--new-only` floors and dedup preserved on `chatd/health`;
       - two `--exclusive` home waiters on `a` and `b` conflict on `"health"`, whereas `--no-health`
         makes them disjoint.
     - Scoped visitor (`allowed_conversations = ["strix"]`): `wait --conversation strix` (default
       `include_health = true`) succeeds without error and receives no `"health"`; `wait
       --conversation strix,nilket` refused (exit 5) directly and via `ssh-gate`.
     - Old-daemon `unreadable frame: unknown variant \`watch_set\`, expected ...` response tested
       against a fake Unix socket server verifying exit 5 and upgrade diagnostic.
     - `broker_name` in `health`, `status`, `status --current` (JSON and text) and `peers` text
       header, omitted when unconfigured, while `peers --json` remains a JSON array in both cases.

6. **Verification (in a separate clone, built and tested on `bigfoot`).**
   - `cargo fmt --check`
   - `cargo clippy --locked --all-targets -- -D warnings`
   - `cargo test --locked`
   - `cargo build --locked --release`
   - `python3 -B ci/commit_subjects.py`

## Results

- Implemented `Request::WatchSet`, `broker_name`, `parse_conversations`, `is_selected` (exact
  `--no-health` and default health-always-wakes semantics), `watch --include-health`, old-daemon
  `watch_set` upgrade diagnostic, fresh-vs-duplicate non-waking receipt wording, `README.md`
  standing remote visitor watch guidance, and `/home/user` cleanup (`src/proto.rs`, `src/store.rs`,
  `src/server.rs`, `src/bin/chatctl.rs`, `src/health.rs`, `src/gate.rs`, `README.md`).
- Added unit tests in `src/server.rs` and `src/bin/chatctl.rs`, integration tests in
  `tests/watch_set.rs`, and updated `tests/broker.rs` (`exclusivity_only_counts_overlapping_filters`)
  for ADR 0019's default `"health"` overlap on filtered home waiters.
- Verified cleanly with `cargo fmt --check`, `cargo clippy --locked --all-targets -- -D warnings`,
  `cargo test --locked`, `cargo build --locked --release`, and `python3 -B ci/commit_subjects.py`.
