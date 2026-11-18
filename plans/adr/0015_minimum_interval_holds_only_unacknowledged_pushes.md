# ADR 0015: The minimum interval holds only unacknowledged pushes

Status: Proposed

Implementation plan: ../impl/0015_minimum_interval_holds_only_unacknowledged_pushes.md.
Scope: the minimum-interval rule in `Store::push_hold`, shared by the adapter and send receipts
(ADR 0009), and its documentation. No change to the in-flight rule, wake kinds, digests, retries,
generation fencing, configuration keys or the protocol shape.

## Problem

`push_hold` holds every push to an endpoint while that endpoint's latest non-failed attempt in the
current generation started less than `push_min_interval_ms` ago (default 5 minutes). It does so even
when the recipient has already acknowledged the message that attempt pushed. In a fast exchange
(Claude sends, Codex takes it up, acknowledges and replies within two minutes, Claude sends again)
the new message waits out the rest of the interval although the recipient is idle and caught up.

Measured read-only on the live store, last 7 days: of 320 waking claude-to-codex messages, 86 were
held by the minimum interval (about 185 minutes in all); in 40 of them (about 78 minutes) codex had
already acknowledged the previously pushed message before the new one was created.

## Decision

1. **The minimum interval applies only while the message pushed by the latest attempt is
   unacknowledged by its recipient.** The latest attempt is chosen as today (this generation, not
   failed, newest start, ties by attempt id). If that attempt's message has an acknowledgement from
   its recipient, the minimum interval imposes no hold and the in-flight rule decides alone. What
   remains of the interval's purpose is spacing repeated pushes to a recipient that has not taken up
   the last one. Completed-turn evidence still does not release the minimum interval; only an
   acknowledgement does.
2. **Receipts.** The precedence is unchanged (minimum interval first, then in flight) and still
   comes from the one shared function, so a receipt reports a minimum-interval candidate only while
   the pushed message is unacknowledged. Its text says so and that an acknowledgement releases it.
   The JSON shape is unchanged: `PushHold::MinimumInterval` already carries the message id.
3. **The in-flight rule is unchanged.** See the investigation below.

## Investigation: long in-flight holds

Definition: waking (request, final) claude-to-codex messages created in the last 7 days, delay from
creation to the start of the first push that carried them (their own attempt or a digest). 16 were
delayed by more than 5 minutes (about 350 minutes in all). Replaying the hold against the attempt
and acknowledgement rows, and matching codex's session log (`task_started` and `task_complete`):

- 1 (5.0 minutes) was held by the minimum interval alone; the previous push was acknowledged 0.3
  minutes after the new message was created. Decision 1 releases it at that acknowledgement.
- 6 (about 66 minutes, 5 to 21 minutes each) were released by completed-turn evidence, 0.0 to 0.7
  seconds after the first turn that started after the holding push completed. The release path
  works; the delay is the length of the turn codex was running for the earlier push.
- 9 (about 279 minutes, 8 to 52 minutes each) were released by the 60-minute window. In every one
  the holding push was unacknowledged at release, and no turn started after it had completed yet:
  the turn that took up the push ran from 62 minutes to 4.6 hours (completing 2.5 minutes to 3.6
  hours after the window ended), and in one case the turn has no completion in the log at all.

No in-flight hold outlasted an acknowledgement of its message, so the acknowledgement rule is not
implicated, and no completion was seen late. The long holds reflect a recipient busy with the pushed
work; an earlier push would only have queued behind the running turn. This is not a defect and the
rule is left as is. A possible follow-up, not in this record: a turn that never logs a completion
(the interrupted case) holds until the window ends; treating an aborted turn or a later
`task_started` as release evidence would need its own record.

## Consequences

With the defaults (interval 5 minutes, in-flight window 60 minutes) an unacknowledged, non-failed
push inside the interval is also an in-flight candidate, so the interval now binds only when
completed-turn evidence has released the in-flight hold without an acknowledgement, or when
`push_inflight_ms` is configured shorter than the interval. A recipient that acknowledges promptly
gets each new waking message at once. The wake rate is then bounded by the recipient's own
acknowledgements rather than by a fixed ceiling; senders should still use non-waking kinds for
routine notices.
