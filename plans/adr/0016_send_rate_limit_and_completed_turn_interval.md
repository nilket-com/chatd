# ADR 0016: Per-sender send rate limit and completed-turn minimum interval release

Status: Proposed

Implementation plan: ../impl/0016_send_rate_limit_and_completed_turn_interval.md.
Scope: per-sender dual token-bucket rate limiting on `Request::Send`, `ErrorCode::RateLimited` and
its `chatctl` exit code, send-rate configuration defaults and per-participant overrides, lowering
`push_min_interval_ms` to 10 seconds, releasing `PushHold::MinimumInterval` on completed-turn
evidence, receipts, documentation and tests. Out of scope for this record: multi-recipient `Send`,
damping `chatd`'s `STALLED`/`OK` health notices, and widening `ConfigApply` beyond ADR 0012's
add-only participant scope.

## Problem

`chatd`'s delivery pacing has a two-sided mismatch:

1. **Multi-minute stalls on normal exchanges.** Even after ADR 0015 made an explicit acknowledgement
   release `PushHold::MinimumInterval`, completed-turn evidence (`handled_since`) still releases
   only `PushHold::InFlight`, not `PushHold::MinimumInterval`. Whenever a push recipient finishes a
   turn and replies without explicitly acknowledging the pushed message, a follow-up push waits out
   the rest of the 5-minute `push_min_interval_ms` window.
2. **No send-side quota guard.** `chatd` has no rate limit on `Request::Send`. Pull watchers
   (`claude`, `gemini`) have no delivery throttling at all, and push endpoints that acknowledge
   promptly have no rate ceiling (ADR 0015). A runaway sender loop can generate hundreds of messages
   and burn API quotas across every recipient.

Measured read-only on the live store over the last 7 days: `claude` and `codex` each peaked at 17
accepted sends in a rolling hour and 3 in a minute; `gemini` peaked at 5 in an hour and 2 in a
minute; no sender exceeded 4 in a minute.

## Decision

1. **Per-sender dual token bucket on `Request::Send`.** Each sending participant has two coupled
   token buckets checked on every new send (`send` and `reply`, covering all four message kinds
   equally):
   - **Minute bucket**: capacity `send_rate_per_min` (default `8`), smooth refill at
     `send_rate_per_min / 60` tokens per second (1 token every 7.5 seconds at the default).
   - **Hour bucket**: capacity `send_rate_per_hour` (default `32`), smooth refill at
     `send_rate_per_hour / 3600` tokens per second (1 token every 112.5 seconds at the default).

   Setting either limit to `0` disables that bucket. Per-participant overrides
   (`send_rate_per_min`, `send_rate_per_hour`) are supported under `[participant.<name>]`; an
   explicit `0` disables that bucket for that participant even when the global default is nonzero.
   Both enabled buckets must hold at least `1.0` token to accept a new send. If either bucket is
   below `1.0`, neither bucket is debited, and the daemon returns `ErrorCode::RateLimited` naming
   the sender, the binding limit (e.g. `8/min` or `32/hr`), and the wait time `retry_after_ms`
   (the maximum across exhausted enabled buckets, rounded up to at least 1 ms).

   Per-sender scoping isolates a runaway sender without letting it multiply budget across peers (as
   per-pair would) or starve unrelated senders addressing the same recipient (as per-recipient or
   per-channel would). `SYSTEM_SENDER` (`chatd`) and non-send operations (`ack`, `receive`, `take`,
   `status`, `current`, `watch`, `lookup`, etc.) are never rate-limited.

2. **Pre-store enforcement, atomicity, idempotency, monotonic refill, startup seeding, logging and
   configuration.**
   - **Check order and atomicity:** the limiter check, the SQLite commit, and the token debit all
     run inside `dispatch`'s single `store` lock critical section, with lock order `store ->
     rate_limiter` (matching `health`). Two concurrent sends from one sender serialize on `store`,
     so they cannot both pass the check before either debits. Within that critical section:
     (a) validate the request (unknown participants, invalid keys, oversized bodies, invalid replies
     fail as today without touching buckets); (b) check idempotency (`receipt_for`: an identical
     retry returns `duplicate: true` and a conflicting key returns `Conflict`, both without
     consulting or charging the limiter); (c) check the sender's buckets before opening the write
     transaction; (d) commit the message; (e) debit 1 token from each enabled bucket only after the
     SQLite commit succeeds. A rejected send writes no row, consumes no idempotency key, produces no
     receipt and creates no push hold; retrying with the same key after tokens refill succeeds.
   - **Clock and startup seeding:** runtime refill uses a monotonic clock (`Instant`). On daemon
     startup (`server::prepare`), buckets are seeded once from SQLite by replaying each non-system
     sender's `messages` timestamps from the last hour (`created_at_ms > wall_now - 3_600_000`)
     chronologically and anchoring `last_refill` to `Instant::now()`. No schema migration is needed.
   - **Observability (damped rejection logging):** to prevent a runaway sender from flooding
     `journald` instead of `chatd`, only the **first** rejection per sender in an exhausted episode
     logs a `PRIORITY_WARNING` record (`SENDER`, `EVENT=rate_limited`). Subsequent consecutive
     rejections for that sender increment a per-sender suppressed counter without logging. When that
     sender is next admitted on a fresh send, if `suppressed > 0`, one `PRIORITY_NOTICE` record
     logs the suppressed count (`SENDER`, `EVENT=rate_limited`, `SUPPRESSED`) and resets the
     episode; otherwise the episode simply resets on admission.
   - **Configuration reload:** `ConfigApply` remains add-only for participants per ADR 0012.
     Resolved per-participant send rates are included in `normalized(config)` so changes to existing
     rate limits are rejected as non-reloadable (requiring a restart), while newly added
     participants immediately use their configured rates.

3. **Fail-fast protocol error and `chatctl` exit code.** Add `ErrorCode::RateLimited`
   (`"rate_limited"`) to `src/proto.rs`. `chatctl` maps `ErrorCode::RateLimited` to a dedicated
   nonzero exit code `8` (`EXIT_RATE_LIMITED`), prints the daemon's error message (including
   `retry in ...`) to stderr, and exits immediately without retrying. Neither `chatctl` nor `chatd`
   auto-retries rate-limited sends.

4. **Minimum interval: 10-second debounce and completed-turn release.**
   - Lower `default_push_min_interval_ms()` from `300_000` (5 minutes) to `10_000` (10 seconds),
     keeping rapid back-to-back messages coalesced into one push digest without imposing multi-minute
     holds.
   - In `Store::push_hold`, `PushHold::MinimumInterval` holds only when `min_interval_ms > 0`,
     `now - started_at_ms < min_interval_ms`, the latest non-failed push's message is
     unacknowledged, and `handled_since.is_none_or(|since| started_at_ms >= since)` (matching
     `PushHold::InFlight`). A completed turn that started strictly after `started_at_ms` releases
     both holds; a turn that started at or before `started_at_ms` releases neither.
   - Update `receipt_delivery`'s `MinimumInterval` text to append
     `"; may already be released by a completed turn"`, matching `InFlight`. The JSON shape of
     `PushHold` is unchanged.

## Consequences

- Normal exchanges have roughly 2x headroom over measured 17/hr peaks and up to 8 instant burst
  messages per sender, while runaway loops are hard-capped at 8/min and 32/hr identically across
  push and pull participants.
- Completed turns without explicit acknowledgements no longer trigger 4-minute stalls, and even an
  unacknowledged push whose turn has not finished only debounces for 10 seconds before deferring to
  `push_inflight_ms`.
- Rejected sends are not stored in SQLite, so a daemon restart during an active flood does not
  preserve rejected attempts (only accepted messages from the last hour are replayed). This is an
  accepted trade-off to keep rejected sends side-effect free and avoid a schema migration.
