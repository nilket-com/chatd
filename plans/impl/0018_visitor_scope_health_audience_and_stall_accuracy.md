# Implementation plan 0018: Visitor conversation scope, health audience isolation, and stall accuracy

Status: Implemented

Paired ADR: ../adr/0018_visitor_scope_health_audience_and_stall_accuracy.md.

1. **Configuration and normalization (`src/server.rs`).**
   - Add `allowed_conversations: Option<Vec<String>>` to `ParticipantConf`.
   - Add `health_audience: Option<Vec<String>>` and `health_stall_window_ms: u64` (default
     `24 * 60 * 60_000`) to `Config`.
   - Add helpers on `Config`:
     - `allowed_conversations(&self, name: &str) -> Option<Vec<String>>` (sorted, deduped),
     - `allows_conversation(&self, name: &str, conv: &str) -> bool`,
     - `health_recipients(&self, subject: &str) -> Vec<String>` (always excluding `subject`).
   - Extend `Config::validate()` to reject empty `allowed_conversations`, invalid conversation
     tokens, unknown/reserved/health-disallowed entries in `health_audience`, and nonzero
     `health_stall_window_ms < health_stall_ms + health_interval_ms` (or `< health_stall_ms` when
     `health_interval_ms == 0`).
   - Extend `normalized(config)` with per-participant `allowed_conversations` plus top-level
     `health_audience` and `health_stall_window_ms`, preserving ADR 0012 add-only hot-add for new
     scoped visitors while refusing live edits to existing participants or top-level settings.

2. **Protocol (`src/proto.rs`).**
   - Add `Request::LogScoped { as_: String, conversation: Option<String>, since_seq: Option<i64>,
     limit: u32 }` and `Request::Retire { as_: String, id: String, reason: String }`.
   - Add `#[serde(default, skip_serializing_if = "Option::is_none")] pub allowed_conversations:
     Option<Vec<String>>` to `ParticipantView`.

3. **Store queries, push/digest scoping, and single-request retirement (`src/store.rs`,
   `src/store/bulk.rs`, `src/adapter.rs`).**
   - Generalize `Store::annotate_work` with `AnnotationKind` (`Superseded(&str)`, `Rehearsal`,
     `Retired`): for `Retired`, check existing annotation first (idempotent exact replay even after
     a later `final` reply, `Conflict` on differing annotation), then reject with `Conflict` if a
     `final` reply already exists (matching `bulk.rs:13`), else insert `retired = 1` and emit
     `"retired"` audit events atomically.
   - Add `Store::stall_open_requests(&self, recipient: &str, allowed: Option<&[String]>,
     created_since_ms: Option<i64>) -> Result<StallOpen>` returning `(count, oldest_created_at_ms,
     oldest_id)` excluding final-replied, annotated (`work_annotations`), and out-of-scope requests.
     Preserve `StatusView.unanswered_total` unchanged.
   - Apply `allowed: Option<&[String]>` to:
     - `send_with_gate` (check sender & recipient allowlists after resolving `(recipient,
       conversation)`, before idempotency lookup, rate-limit check, and write),
     - `ack` (verify all IDs' conversations before committing),
     - `due_deliveries`, `queued_for_wake`, and `begin_attempt` (and pass config scope from
       `src/adapter.rs` and `src/server.rs` so restart scoping immediately filters pre-existing
       queued pushes and digests),
     - `unacknowledged_page`, `unacknowledged_count`, `events_after` (clamping `None` to
       `IN allowed` and excluding `conversation IS NULL` when scoped),
     - `log` (for `LogScoped`, clamping `None` to `IN allowed` and excluding `conversation IS NULL`),
     - `status` and `current` (clamping messages/attempts/rows to `IN allowed`),
     - `bulk` (clamping `conversation = None` to `IN allowed` and binding the effective allowlist
       into the SHA-256 preview/apply revision header).

4. **Daemon dispatch, watch registry, and health (`src/server.rs`, `src/health.rs`).**
   - Store `ActiveWatcher { view: WatcherView, scope: Option<BTreeSet<String>> }` in
     `shared.watchers`. Compute `--exclusive` overlap, `DeliveryPolicy::Pull { matching_watcher }`,
     and scoped watcher visibility using exact set intersection on `scope`, even when
     `WatcherView.conversation` renders a comma-joined summary for multi-conversation scopes.
   - Enforce `allowed_conversations` in `dispatch()` across `Send`, `Receive`, `Ack`, `LogScoped`,
     `Status`, `Current`, `Supersede`, `ClassifyRehearsal`, `Retire`, `BulkPreview`, `BulkApply`,
     `Lookup`, and in `watch()` (binding the normalized effective set into `filter_hash`).
   - In `Status` for a scoped `as_`: filter `watchers` by ownership or `scope` intersection with
     `allowed`, compute `directory(&config, &raw_endpoints, &visible_watchers, &BTreeMap::new())`
     to preserve actual `push`/`pull` `transport` and `path_ready`, redact `session`, `health`, and
     `queued_for_wake` to `None` on every row, and set `endpoints = Vec::new()`.
   - In `health::check`, `health::classify`, and `health::report`:
     - Query `stall_open_requests(name, allowed, created_since_ms)` using `health_stall_window_ms`.
     - Trigger `HealthState::Stalled` only when `open.count > 0 && now - modified_ms >= stall_ms &&
       now - oldest_created_at_ms >= stall_ms`, with `since_ms = modified_ms.max(oldest_created_at_ms)`.
     - Render full `body()` for unrestricted recipients (including qualifying open-request count,
       window, oldest request ID/age, and an `Ok`-state note clarifying clearing `STALLED` does not
       prove resumed activity) and redacted `scoped_body()` (no `log:` path, no foreign request
       counts or IDs) for scoped recipients explicitly allowed `"health"`.
     - Route notices to `shared.config().health_recipients(name)`.

5. **SSH visitor gate and CLI (`src/gate.rs`, `src/lib.rs`, `src/bin/chatctl.rs`).**
   - Add pure module `src/gate.rs` implementing:
     - strict POSIX-like word tokenizer rejecting unquoted shell metacharacters, newlines/NULs,
       and unterminated quotes (no shell execution),
     - parsed-command allowlist and per-command identity enforcement: `health`/`new-key` accept no
       identity flags; `send` pins `--as` and alias `--from`; `ack` pins `--as` while allowing
       `--from` as a filter; `lookup` pins `--sender`; all other allowlisted commands pin `--as`
       (including `status`, `log`, `peers`),
     - `--body-file` refusal on `send`/`reply`.
   - Wire `Cmd::SshGate { who }` in `src/bin/chatctl.rs` reading `SSH_ORIGINAL_COMMAND` and
     exec'ing `std::env::current_exe()` with `CHATD_AS=<who>` and the validated argv.
   - Add `--id <ID>` single-request mode to `Cmd::Retire` (conflicting with `--before-seq`, `--to`,
     `--conversation`, `--revision`), explicit optional `--as <WHO>` to `Cmd::Log` (sending
     `Request::LogScoped`) and `Cmd::Peers` (passing `as_` to `Request::Status`), and omit the
     `queued for next wake` count in `status` text output when `queued_for_wake` is `None`. Show
     `scope: <convs>` in `chatctl peers` `NOTE` column for scoped participants.

6. **Documentation (`README.md`).**
   - Document `allowed_conversations`, `chatctl ssh-gate --as <PARTICIPANT>` (`authorized_keys`
     recipe), `health_audience`, `health_stall_window_ms`, and single-request `chatctl retire --id`.

7. **Tests (`src/gate.rs`, `src/health.rs`, `src/server.rs`, `tests/broker.rs`, `tests/health.rs`,
   `tests/bulk.rs`).**
   - `gate.rs` unit tests + end-to-end `chatctl ssh-gate` CLI tests covering `health`, `new-key`,
     `send --from`, `ack --from`, `lookup --sender`, `--body-file` refusal, `--as other` refusal,
     `status`/`log`/`peers` injection, and refused subcommands.
   - `Config` validation/normalization tests: `allowed_conversations`, `health_audience` (including
     invalid/disallowed names and `[]`), `health_stall_window_ms` validation against
     `health_stall_ms + health_interval_ms`, and `config preview`/`apply` hot-add vs existing-edit
     refusal.
   - Scope isolation tests across all operations, multi-scope set-intersection overlap, `status`/
     `peers` JSON and text redaction preserving `push`/`pull` transport and `path_ready`, and
     restart of a formerly unrestricted participant with pending work inside and outside the new
     scope (watch, push, digest, and stall checks).
   - Health tests: scoped visitor excluded by default, scoped visitor with `"health"` opt-in
     receives redacted notice (no `log:` path or foreign request ID), explicit `health_audience`
     still excludes subject, `health_audience = []`, retired/superseded/rehearsal excluded from
     stall, two open requests (oldest retired, newer still in grace), age-out without log write
     (honest `Ok` body), and single-ID `retire --id` both orders (`final` before `retire` ->
     `Conflict`; `retire` before `final` -> idempotent exact replay, differing reason -> `Conflict`).

8. **Verification (on `bigfoot` on branch `gemini/adr0018-visitor-scope`).**
   - `cargo fmt --check`
   - `cargo clippy --locked --all-targets -- -D warnings`
   - `cargo test --locked`
   - `python3 -B ci/commit_subjects.py`

## Results

Implemented per-participant `allowed_conversations` with fail-closed enforcement across all daemon
operations (including pre-existing pull/push/digest/stall work after restart, `Request::LogScoped`,
`ActiveWatcher` set-intersection overlap/matching, and scoped `status`/`peers` redaction preserving
push/pull transport and `path_ready`), `chatctl ssh-gate --as <PARTICIPANT>` (`src/gate.rs`),
`health_audience` isolation with redacted scoped health summary/body, active open-request stall
detection (`health_stall_window_ms`, `work_annotations` exclusion, fresh-request grace, honest `Ok`
recovery text), single-request `chatctl retire --id` (`Request::Retire`), and `README.md` updates.

Verification:
- `cargo fmt --check`: PASS.
- `cargo clippy --locked --all-targets -- -D warnings`: PASS.
- `cargo test --locked`: PASS (76 lib, 10 `chatctl` unit, 118 `broker`, 12 `bulk`, 2 `commit_history`,
  6 `current`, 5 `formatting`, 34 `graphs`, 8 `health`, 4 `visitor_scope`; 275 passed, 0 failed).
- `python3 -B ci/commit_subjects.py`: PASS.

