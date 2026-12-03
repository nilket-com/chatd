# Implementation plan 0016: Per-sender send rate limit and completed-turn minimum interval release

Status: Implemented

Paired ADR: ../adr/0016_send_rate_limit_and_completed_turn_interval.md.

1. **Rate limiter module (`src/ratelimit.rs`, wired in `src/lib.rs`).**
   - Define `SendLimits { per_min: u32, per_hour: u32 }`, `RateLimitHit { limit: String, retry_after_ms: u64, log_first: bool }`,
     and `RateLimiter` holding per-sender dual token buckets (`f64` tokens, `Instant` last refill)
     plus per-sender rejection-episode damping state (`in_episode: bool`, `suppressed: u64`).
   - `check(&mut self, sender: &str, limits: SendLimits, now: Instant) -> Result<(), RateLimitHit>`:
     refills enabled buckets using monotonic `elapsed`, never debits tokens on rejection, computes
     `retry_after_ms = ceil((1.0 - tokens) / rate * 1000.0).max(1)` taking the maximum across
     exhausted enabled buckets (naming the binding bucket, e.g. `"8/min"` or `"32/hr"`), and sets
     `log_first = true` only on the first rejection of an episode while incrementing `suppressed` on
     subsequent consecutive rejections.
   - `record(&mut self, sender: &str, limits: SendLimits, now: Instant) -> u64`: refills and
     subtracts `1.0` from each enabled bucket after a fresh message commits, resets the sender's
     rejection episode, and returns the count of suppressed rejections since the first logged
     rejection (`0` when none were suppressed).
   - `seed_from_history(&mut self, events: &[(String, i64)], wall_now_ms: i64, limits_for: impl Fn(&str) -> SendLimits, now: Instant)`:
     replays the last hour of chronological accepted sends per sender using clamped non-negative
     wall deltas, then anchors each bucket's `last_refill` to `now`.

2. **Store (`src/store.rs`).**
   - Add `Store::send_with_gate<F>(&mut self, req: &SendReq, gate: F) -> Result<Receipt>` where
     `F: FnOnce(&str) -> Result<()>` runs after all validation and `receipt_for` duplicate/conflict
     checks and before opening the SQLite write transaction. Keep `Store::send` delegating to
     `send_with_gate(req, |_| Ok(()))`.
   - Add `Store::recent_sender_timestamps(&self, since_ms: i64) -> Result<Vec<(String, i64)>>`
     returning `(sender, created_at_ms)` for `sender <> SYSTEM_SENDER AND created_at_ms > since_ms`
     ordered by `created_at_ms ASC, seq ASC`.
   - Update `Store::push_hold` so `PushHold::MinimumInterval` requires
     `min_interval_ms > 0 && now - started_at_ms < min_interval_ms && handled_since.is_none_or(|since| started_at_ms >= since)`.
     Update doc comments on `push_allowed` and `push_hold`.

3. **Protocol and CLI (`src/proto.rs`, `src/bin/chatctl.rs`).**
   - Add `ErrorCode::RateLimited` (`"rate_limited"`) to `ErrorCode`.
   - In `src/bin/chatctl.rs`, define `const EXIT_RATE_LIMITED: u8 = 8;` and map
     `ErrorCode::RateLimited => EXIT_RATE_LIMITED` in `call()`. No auto-retry.

4. **Server and configuration (`src/server.rs`).**
   - Lower `default_push_min_interval_ms()` to `10_000`.
   - Add `send_rate_per_min: u32` (default `8`) and `send_rate_per_hour: u32` (default `32`) to
     `Config`, plus `send_rate_per_min: Option<u32>` and `send_rate_per_hour: Option<u32>` to
     `ParticipantConf`, with `Config::send_limits(&self, name: &str) -> SendLimits`.
   - Include resolved per-participant `send_rate_per_min` and `send_rate_per_hour` in
     `normalized(config)` so ADR 0012's `ConfigApply` remains add-only for participants and treats
     rate-limit changes on existing config as non-reloadable.
   - Store `rate_limiter: Mutex<RateLimiter>` on `Shared`, seeded in `server::prepare` from
     `store.recent_sender_timestamps(now_ms() - 3_600_000)`.
   - In `dispatch` for `Request::Send`, execute the limiter check, `store.send_with_gate` commit,
     and `rate_limiter.record` debit all inside `dispatch`'s single `store` lock critical section
     with lock order `store -> rate_limiter` (matching `health`). On rejection, log
     `PRIORITY_WARNING` (`SENDER`, `EVENT=rate_limited`) only when `hit.log_first` is true; on
     fresh admission (`!r.duplicate`), if `record` returns `suppressed > 0`, log one
     `PRIORITY_NOTICE` (`SENDER`, `EVENT=rate_limited`, `SUPPRESSED`) summarizing the suppressed
     rejections.
   - Update `receipt_delivery`'s `PushHold::MinimumInterval` text to note
     `"; may already be released by a completed turn"`.

5. **Documentation (`README.md`).**
   - Document `send_rate_per_min`, `send_rate_per_hour` (global and `[participant.<name>]`),
     `ErrorCode::RateLimited`, exit code `8`, the new `10_000 ms` default `push_min_interval_ms`,
     and completed-turn release of `MinimumInterval`.

6. **Tests.**
   - `src/ratelimit.rs`: burst up to capacity, next rejected with exact `retry_after_ms` and no
     token debit, smooth refill allows next send, hourly cap binds over minute bucket when drained,
     `0` disables each bucket independently, per-sender isolation, rejection-episode log damping
     (only first rejection logs, subsequent rejections increment `suppressed`, next fresh admission
     returns `suppressed` and resets episode, new episode logs again), and startup replay seeding
     (both minute and hour windows, ignoring older and clamping clock skew).
   - `src/store.rs`: `send_with_gate` skips gate on validation error, identical duplicate, and key
     conflict; rejected gate writes no row/key so subsequent send with same key succeeds;
     `push_hold` releases `MinimumInterval` when `handled_since > started_at_ms`, holds when
     `handled_since == started_at_ms` or `handled_since < started_at_ms`, and never holds when
     `min_interval_ms == 0`. Update the ADR 0015 assertion that completed-turn evidence does not
     release the interval.
   - `src/server.rs`: config defaults (`push_min_interval_ms = 10_000`, `send_rate_per_min = 8`,
     `send_rate_per_hour = 32`), per-participant overrides (including `0` overriding global),
     `ConfigApply` rejecting rate-limit changes on existing config while accepting new participants
     with custom rates, and updated `receipt_delivery` text for `MinimumInterval`.
   - `tests/broker.rs` (plus adding `send_rate_per_min = 0\nsend_rate_per_hour = 0\n` to existing
     high-volume harness defaults in `tests/broker.rs`, `tests/graphs.rs`, and `tests/health.rs`
     when a test does not specify `send_rate_`): end-to-end `chatctl send` and `chatctl reply`
     against default and small limits verifying exit code `8`, `retry in` output, no stored row,
     idempotent retry exempt while exhausted, retry with same key succeeding after refill, sender
     isolation, `N` concurrent sends from one sender with tokens for `k` admitting exactly `k` and
     rejecting `N - k`, damped rejection logging on stderr/journal, daemon restart preserving
     drained bucket via SQLite seeding, and completed-turn evidence releasing `MinimumInterval` in
     the live adapter.

7. **Verification & mutation check.**
   - Run targeted mutation checks (skipping `handled_since` in `MinimumInterval`, debiting on
     rejection, and charging duplicates) to confirm the new tests fail on each regression.
   - Verify `cargo test` (including `formatting` and `commit_history`), `cargo fmt --check`, and
     `cargo clippy --all-targets -- -D warnings`.

## Results

Added `src/ratelimit.rs` using exact `u128` window-scaled integer token buckets on a monotonic
clock (`Instant`), seeded once in `server::prepare` from `Store::recent_sender_timestamps` over the
last hour of non-system accepted messages. `Store::send_with_gate` runs validation and idempotency
lookup (`receipt_for`) before checking the gate and before starting the SQLite write transaction;
`dispatch` runs the check, SQLite commit and post-commit token debit inside its single `store` lock
critical section (`store -> rate_limiter` lock order). Rejection logging is damped to one
`PRIORITY_WARNING` (`EVENT=rate_limited`) per exhausted episode plus one `PRIORITY_NOTICE`
(`SUPPRESSED=N`) on the sender's next fresh admission when rejections were suppressed.

Added `ErrorCode::RateLimited` (`"rate_limited"`), `EXIT_RATE_LIMITED = 8` in `chatctl` with no
auto-retry, global defaults `send_rate_per_min = 8` and `send_rate_per_hour = 32` with optional
`[participant.<name>]` overrides normalized for ADR 0012 add-only `ConfigApply`, and lowered
`default_push_min_interval_ms()` from `300_000` to `10_000`. Updated `Store::push_hold` so
`PushHold::MinimumInterval` requires `min_interval_ms > 0` and
`handled_since.is_none_or(|since| started_at_ms >= since)`, and updated `receipt_delivery` and
`README.md`.

Verification on `strix`:
- `cargo fmt --check`: PASS.
- `cargo clippy --all-targets -- -D warnings`: PASS.
- `cargo test --lib`: 72/72 PASS (6 new unit tests in `ratelimit.rs`, 1 new store gate/history test
  plus updated minimum-interval tests in `store.rs`, 2 new config/concurrency tests plus updated
  receipt tests in `server.rs`).
- Integration tests: `broker` 115/115 PASS (5 new end-to-end tests covering default `8/min` burst,
  exit code 8, duplicate exemption, sender isolation, damped stderr logs, refill retry with same
  key, restart SQLite seeding, 15 concurrent clients with budget 5, and live adapter completed-turn
  release of `MinimumInterval`), `bulk` PASS, `current` PASS, `formatting` PASS, `graphs` 34/34
  PASS, `health` 6/6 PASS.
- `python3 -B -m unittest discover -s ci -p test_commit_subjects.py`: PASS.
- Mutation checks: removing `handled_since` from `MinimumInterval`, debiting the minute or hour
  bucket on rejection, and running the gate before `receipt_for` each failed the new tests.
