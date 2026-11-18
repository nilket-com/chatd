# Implementation plan 0015: The minimum interval holds only unacknowledged pushes

Status: Implemented

Paired ADR: ../adr/0015_minimum_interval_holds_only_unacknowledged_pushes.md.

1. Store: `push_hold` reads whether the latest non-failed attempt's message is acknowledged by its
   recipient in the same query that selects that attempt, and returns `MinimumInterval` only when it
   is not. The in-flight query, generation fencing and precedence are unchanged. Update the
   `push_allowed` and `push_hold` doc comments.
2. Configuration: the `push_min_interval_ms` doc comment describes the interval as spacing pushes
   while the last one is unacknowledged, no longer as a fixed ceiling on the wake rate.
3. Receipts: the minimum-interval statement names the unacknowledged message and says an
   acknowledgement releases the hold. No protocol change.
4. README: the delivery table row and the paragraph on precedence, and the paragraph on the
   in-flight release that says the minimum interval still applies.
5. Tests, in `store.rs` next to the existing throttle tests: an acknowledged previous push leaves the
   next waking message eligible at once; an unacknowledged one is held by the interval; an
   acknowledgement arriving releases that hold; the interval elapsing still releases it; a failed
   latest attempt still imposes no interval; generation fencing is unchanged (an old generation's
   unacknowledged push does not hold a new binding, and the new binding's own push does). Update the
   existing assertion that an acknowledgement does not bypass the interval. In `server.rs` receipt
   tests: receipt text and candidate for the unacknowledged case and for the acknowledged case
   (eligible by kind, no candidate), each equal to `push_hold` for the same inputs.
6. Mutation check: restore the old rule locally and confirm a new test fails; then the whole crate's
   `cargo test` (format and history checks included) and Clippy with warnings denied.

## Results

`push_hold` selects the latest non-failed attempt of the generation as before, joined to its
message, with an `EXISTS` over `acks` for that message's recipient; a `MinimumInterval` candidate
is returned only when it is false. The in-flight query is untouched. The receipt statement adds
"ID still unacknowledged, ack releases it"; the JSON candidate is unchanged.

Three new store tests (each of started, submitted and uncertain held by the interval with
precedence over the in-flight window, not released by completed-turn evidence, released by the
interval elapsing and by an acknowledgement, after which the next message is due and allowed; only
the latest push decides and a failed latest push is skipped; an old generation's unacknowledged push
is fenced while the new binding's own push holds until acknowledged) and one receipt test (text and
candidate equal to `push_hold` before and after the acknowledgement). The rebind test's assertion
that an acknowledgement does not bypass the interval now asserts that it does. Restoring the old
rule fails all four new tests and the updated rebind test. `cargo test` (format and history checks
included) and `cargo clippy --all-targets -- -D warnings` pass.
