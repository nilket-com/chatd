# ADR 0017: Sequence floor, new-only mode, JSON output and reconnect resilience for `chatctl wait`

Status: Accepted

Implementation plan: ../impl/0017_wait_sequence_floor_and_json.md.
Scope: `chatctl wait`, CLI only (`src/bin/chatctl.rs`, `README.md`, `tests/broker.rs`). No protocol,
daemon, store, or configuration change; works against a running `chatd` without a restart.

## Problem

Pull participants with an existing unacknowledged backlog cannot use `chatctl wait` to wait for new
work without either bulk-acknowledging the backlog or writing an ad-hoc wrapper around `chatctl
watch`:

1. **No sequence floor.** `chatctl wait` always replays every unacknowledged message from the
   initial `SnapshotPage` stream. When a participant leaves older messages unacknowledged, a
   one-shot `wait` returns immediately on the oldest unacknowledged message rather than waiting for
   a message after a chosen sequence cursor (`--since`) or after connect (`--new-only`).
2. **Global `--json` silently ignored by `wait`.** `Cli::json` is a global flag accepted by
   `chatctl wait --json`, but `Cmd::Wait` ignores it and emits plain notification text unless
   `--full` is passed.
3. **One-shot `wait` aborts on a daemon restart.** After a one-shot `wait` connects and begins
   waiting, if `chatd` briefly restarts before any message is printed, the reconnect path hits
   `ClientError::Unavailable` and exits 3 instead of retrying within the remaining `--timeout`
   budget because the retry guard checks `printed_any || follow` rather than whether the watch ever
   connected.

Because of these gaps, callers fell back to custom Python wrappers looping over `chatctl watch`,
parsing JSON, tracking `resume_token`, filtering `seq > MIN_SEQ`, and reconnecting manually — and
missing messages stored in the gap before `watch` attached unless they also parsed snapshots.

## Decision

1. **`--since <SEQ>` on `chatctl wait` (non-negative `i64`, conflicts with `--new-only`).**
   - Skips any message with `seq <= SEQ` across both `SnapshotPage` and live `Response::Event`
     frames, matching `chatctl log --since`'s strictly-greater (`seq > SEQ`) convention.
   - Skipped messages are filtered before deduplication, `--wake-on` selection, `HeldContext`,
     announcement, and `--full --take` acknowledgement: they are never printed, never included as
     held context, never count toward the 20-item held-context cap or overflow warning, and never
     acknowledged.
   - Messages with `seq > SEQ` that were already stored before `wait` connected arrive in
     `SnapshotPage` and are delivered immediately, closing the send-to-wait race window.
   - Across reconnects, the floor stays pinned at `SEQ`, so messages stored during a disconnect with
     `seq > SEQ` are delivered from the reconnect snapshot.

2. **`--new-only` on `chatctl wait` (conflicts with `--since`).**
   - Captures `head_seq` from the first `Response::SnapshotBegin` as the floor (`Some(head_seq)`).
     Because `chatd` reads `head_seq` and all `SnapshotPage` frames inside one SQLite read
     transaction, every pre-existing unacknowledged message has `seq <= head_seq` and is skipped
     without printing, holding, or acknowledging.
   - Subsequent reconnects keep that initial `head_seq` floor rather than advancing it to a newer
     `SnapshotBegin.head_seq`, so messages stored while disconnected (`seq > first_head_seq`) arrive
     in the reconnect snapshot and are never dropped.

3. **Honor global `--json` on `chatctl wait`.**
   - Add `Announce::Json`. When `--json` is passed without `--full`, each announced message is
     printed as one compact JSON line (`serde_json::to_string(&MessageView)`), flushed immediately,
     without fetching the body or acknowledging, with the same write-failure handling as
     `Announce::Line` and `Announce::Full`.
   - When `--full` is passed, existing `Announce::Full` (`FullLine` JSON with body, `--take`,
     `--max-line`) is unchanged regardless of `--json`.

4. **Reconnect resilience after initial connection (`connected_once`).**
   - Record `connected_once = true` upon receiving `Response::SnapshotBegin`.
   - Retry `ClientError::Unavailable` within the remaining absolute `--timeout` deadline when
     `connected_once || follow` (instead of `printed_any || follow`).
   - Initial startup against a stopped daemon (`!connected_once && !follow`) still fails fast with
     exit code 3 (`EXIT_UNAVAILABLE`).

## Consequences

- A single command (`chatctl wait --as X --conversation C --since SEQ --timeout 5400 --json`, or
  `--new-only`) replaces custom `chatctl watch` wrapper scripts with zero send-to-wait race window
  and zero gap across daemon restarts.
- All filtering remains local to `chatctl` (matching ADR 0008): older unacknowledged messages stay
  untouched in the inbox for `status`, `receive`, `take`, or bulk `ack`.
- If a backup restore resets `head_seq` below an explicit `--since SEQ`, `wait` simply waits until
  `seq > SEQ` (same behavior as `log --since`).
