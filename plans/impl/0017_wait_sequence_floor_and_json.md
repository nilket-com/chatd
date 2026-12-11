# Implementation plan 0017: Sequence floor, new-only mode, JSON output and reconnect resilience for `chatctl wait`

Status: Implemented

Paired ADR: ../adr/0017_wait_sequence_floor_and_json.md.

1. **CLI flags and output mode (`src/bin/chatctl.rs`).**
   - Add `--since <SEQ>` (`Option<i64>`, `value_parser = clap::value_parser!(i64).range(0..)`,
     `conflicts_with = "new_only"`) and `--new-only` (`bool`, `conflicts_with = "since"`) to
     `Cmd::Wait`.
   - Extend `Announce` with `Announce::Json`. In `run()` for `Cmd::Wait`, select `Announce::Full`
     when `full` is true, `Announce::Json` when `cli.json` is true, and `Announce::Line` otherwise.
   - In `announce()`, serialize `MessageView` as one compact JSON line and flush stdout for
     `Announce::Json`, reporting stdout write failure on stderr and returning `ExitCode::FAILURE`.

2. **Floor filter and reconnect resilience in `wait()` (`src/bin/chatctl.rs`).**
   - Add pure helper `skipped_by_floor(seq: i64, floor: Option<i64>, new_only: bool) -> bool`
     returning `seq <= f` when `floor == Some(f)` and `new_only` when `floor == None`.
   - Maintain `mut floor = since` and `mut connected_once = false` across the reconnect loop.
   - On `Response::SnapshotBegin { head_seq, .. }`: set `connected_once = true`, and if
     `new_only && floor.is_none()`, set `floor = Some(head_seq)` (never overwritten on reconnect).
   - Skip messages matching `skipped_by_floor(m.seq, floor, new_only)` in both `SnapshotPage` and
     `Response::Event` before `emitted`, `--wake-on`, `HeldContext`, and `announce`.
   - Retry `ClientError::Unavailable` when `connected_once || follow` instead of
     `printed_any || follow`.

3. **Documentation (`README.md`).**
   - Document `--since <SEQ>`, `--new-only`, `--json`, and reconnect resilience for `chatctl wait`.

4. **Tests (`src/bin/chatctl.rs`, `tests/broker.rs`).**
   - Unit tests in `src/bin/chatctl.rs`: `skipped_by_floor` boundary cases (`None`/`Some`,
     `<`/`==`/`>`, `new_only` before and after `SnapshotBegin`), CLI argument validation
     (negative `--since` refused, `--since` + `--new-only` conflict refused).
   - Integration tests in `tests/broker.rs`:
     - `--since SEQ` skips `seq <= SEQ` (never printed, never held as context, never acked even
       with `--full --take`), delivers pre-existing `seq > SEQ` from the snapshot immediately, and
       waits for live `seq > SEQ` when none exist yet.
     - `--new-only` skips existing unacknowledged backlog without acknowledging or holding it,
       delivers a newly arriving live message, and delivers a message stored during a daemon
       restart without advancing the floor on reconnect.
     - `--json` on `wait` (without `--full`) emits compact one-line `MessageView` JSON for both
       snapshot and live messages without acknowledging; `--full` remains unchanged with or without
       `--json`.
     - One-shot `wait` fails fast (exit 3) when `chatd` is down at start, and reconnects cleanly
       when `chatd` restarts after initial connection.

5. **Verification.**
   - `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --locked`, and
     `python3 -B ci/commit_subjects.py`.

## Results

Added `--since <SEQ>` (non-negative `i64`, strictly greater `seq > SEQ`), `--new-only` (mutually
exclusive with `--since`, pinning the first `SnapshotBegin.head_seq` across reconnects),
`Announce::Json` (compact one-line `MessageView` JSON when `--json` is passed without `--full`),
and `connected_once`-gated reconnect retries for one-shot `chatctl wait` in `src/bin/chatctl.rs`.
Updated `README.md` and added unit tests in `src/bin/chatctl.rs` plus end-to-end tests in
`tests/broker.rs`.

Verification on `slim`:
- `cargo fmt --check`: PASS.
- `cargo clippy --locked --all-targets -- -D warnings`: PASS.
- `cargo test --locked`: PASS (72 lib, 10 `chatctl` unit, 118 `broker`, 12 `bulk`, 2 `commit_history`,
  6 `current`, 5 `formatting`, 34 `graphs`, 6 `health`).
- `python3 -B ci/commit_subjects.py`: PASS.
