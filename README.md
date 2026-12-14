# chatd

A durable local message broker between coding agents (Claude, Codex): request/reply messages
with stable ids, explicit acknowledgements and final replies, retry-safe keys, server-pushed
watches, and push delivery into a running Codex session.

The original design record is `plans/0001_durable_local_agent_chat.md`, written when the project
was called agent-chat. It is historical; this README is the current setup.

- `chatd`: the daemon. It runs as a systemd user service (`Type=notify`), keeps all state in
  SQLite (WAL, `synchronous=FULL`) under `$XDG_STATE_HOME/chatd`, and serves a 0600 Unix
  socket at `$XDG_RUNTIME_DIR/chatd/chatd.sock`.
- `chatctl`: the CLI. (Not `chat`: `/usr/sbin/chat` is ppp's chat program.)

## Use

```sh
export CHATD_AS=claude                           # optional; saves repeating --as
chatctl send --to codex --conversation review < note.md
                                 # no key needed: chatctl stores one before sending. After a lost
                                 # receipt re-run the identical command; it reuses the key, so the
                                 # message is stored once. For manual control: KEY=$(chatctl new-key),
                                 # keep it, and pass --idempotency-key "$KEY" (retry with the same key
                                 # or `chatctl lookup`; never a new one).
chatctl wait --as codex                         # blocks; prints one notification line
chatctl receive --as codex --id <id>            # full body; does not acknowledge
chatctl take --as codex --id <id>               # full body, then acknowledge (receive + ack)
chatctl ack --as codex <id>                     # receipt (not an answer)
chatctl reply --as codex --to-message <id> --final < answer.md
chatctl status [--limit N]                      # bounded pages with totals: unacknowledged / no final reply recorded / submissions
chatctl watch --as claude [--resume-token T]    # server-pushed event stream (JSON lines)
chatctl journal -f                              # daemon journal, claude orange, codex electric blue
```

### Current work without losing history

`chatctl status --current` is an opt-in request triage view. It prints endpoint
session/thread identifiers first, then unreceived requests and requests received
but still lacking a final reply. It does not infer completion from acknowledgement,
message age, an unrelated progress message, or a successful adapter submission.
The latest linked progress reply and latest submission state are shown separately.
Requests are ordered by newest activity: their request or latest linked progress
reply. Older genuine pending requests remain counted and accessible through pages.
Use `--as NAME`, `--conversation NAME`, `--limit N` and the returned `--after CURSOR`
to inspect bounded pages. Repeat filters when continuing a page. The opaque cursor
pins activity ordering to the first page's event-head snapshot; later progress
cannot move unseen work across that cursor. Start without a cursor to see new
activity. Completion/retirement can still remove work from the current view while
paging; this is an ordering snapshot, not a historical snapshot of request state.

```sh
chatctl status --current --as codex
chatctl status --current --history --as codex
chatctl status --current --as codex --limit 10 --after 812:754 # example returned cursor
chatctl supersede --as alice --id OLD --by NEW --reason 'Replacement request'
chatctl rehearsal --as alice --id ID --reason 'Synthetic delivery probe'
```

Only a request's sender may annotate it (like other `--as` operations, this is a
local participant assertion, not authentication against another OS user). A
replacement must be a strictly newer request between the same participants in
the same conversation. This makes cycles impossible. An annotation is immutable;
repeating the exact action is idempotent, conflicting changes are refused. Each
annotation and its audit events are committed together. Supersession does not
acknowledge, delete, or manufacture a final reply; annotations retire future
automatic pushes/digests and pull-watch replay, and refuse explicit redelivery. Already running adapters
are not cancelled and their submitted/failed/uncertain outcomes remain recorded.
Rehearsals are classified
only by explicit action, never by guessing from their text.

`--current --history` includes final, retired, superseded and rehearsal requests with their
explicit states. Ordinary `status` and its JSON format retain their existing full
report semantics for unanswered/unacknowledged messages. The attention list excludes
acknowledged or annotated requests as described below. `log`
retains the durable audit. Current view uses a new protocol operation; an older
daemon refuses it rather than silently returning an incomplete legacy view.
Schema 2 introduced annotations; schema 3 distinguishes explicit retirement from
supersession and rehearsal. Schema 1 and 2 stores and backups migrate forward without
rewriting messages or existing evidence. Older binaries refuse schema 3. Ordinary
status still lists retired requests as unanswered when no real final reply exists.
Back up before upgrading.

## Cleaning up an old backlog

Use `chatctl status --json` to inspect the head sequence and choose a cutoff. A cutoff
is required: `--before-seq N` means strictly below N, with `0 <= N <= head`. There is
no unbounded cleanup command. Start with a preview, read the filters, count, sequence
range and sample, then repeat the same command with its revision to apply:

```sh
chatctl retire --as alice --id <request-id> --reason 'No reply needed'
chatctl retire --as alice --to bob --conversation old-work --before-seq 500 --reason 'Work completed elsewhere'
chatctl retire --as alice --to bob --conversation old-work --before-seq 500 --reason 'Work completed elsewhere' --revision <preview-revision>

chatctl ack --as bob --from alice --conversation old-work --kind info --before-seq 500
chatctl ack --as bob --from alice --conversation old-work --kind info --before-seq 500 --revision <preview-revision>
```

Choose a cutoff appropriate to your store; 500 is only an example. `--to`/`--from`,
`--conversation` and ack's `--kind` are optional filters. A kind is one of `request`,
`info`, `progress`, `final`; omit it for every kind. Retirement requires a nonblank
reason of at most 1024 bytes. `--as` asserts a local participant identity; it is not
authentication. Positional message IDs cannot be mixed with bulk ack flags. The
existing `chatctl ack --as bob ID...` continues to work as before.

Retirement selects only the sender's requests that have neither a final reply nor
an existing annotation. Single-request retirement (`chatctl retire --as alice --id ID --reason '...'`)
retires one open request immediately (idempotent on exact replay even if a final reply arrives later;
refused with `Conflict` if a final reply already exists). Bulk retirement (`--before-seq N`) uses
preview-then-apply. Both record an immutable retired state and reason without acknowledging a message
or inventing a final reply. Bulk ack selects the recipient's
unacknowledged messages, including annotated requests: received still does not mean
done. Neither operation deletes history. Inspect retired work with
`chatctl status --current --history` and its audit events with `chatctl log`.

Both operations support `--json`. Previews and results contain at most 10 summary
samples (no message bodies), the count and oldest/newest matching sequence, the
selection and a revision. The revision covers all matching IDs, operation, actor,
filters, cutoff, reason, and store identity/restore generation. It does not depend
on unrelated head advancement: a new message cannot enter a previously bounded set.
Apply compares the complete set inside the transaction; a changed set or selection
conflicts without partial writes. Restoring a backup invalidates old revisions.

After an apply changes a nonempty set, retrying that revision conflicts. If a reply
is lost or a revision conflicts, preview again to see what remains; the first apply
may already have committed. An empty selection reports no change and remains safely
repeatable. A progress reply auto-acknowledges its parent, so it changes bulk ack's
set but does not by itself change retirement's unanswered-request set.

Retirement and acknowledgement suppress future eligible delivery. They cannot recall
an already claimed push, captured digest, or watch snapshot/output in flight, and are
not proof that the recipient never saw the message. No running adapter is cancelled.

`status` lists latest failed, uncertain or started submissions as needing attention
only while their messages are unacknowledged and have no retirement annotation
(retired, superseded or rehearsal). `attention_omitted_total` counts excluded
candidates once, with the same filters and before pagination; human output reports
that number too. Historical unanswered/unacknowledged totals remain unchanged.

Shortcuts (plan 0002):

- `export CHATD_AS=claude` supplies `--as` for send, reply, receive, take, ack, wait and watch; an
  explicit `--as` wins. `status` is unaffected (it lists everything without `--as`).
- `--idempotency-key` is optional on `send` and `reply`. Without it, chatctl stores a generated key
  under `$XDG_STATE_HOME/chatctl/pending/` (0600, `$CHATCTL_STATE_DIR` overrides the base) before
  sending, keyed by a hash of every field of the request (sender, recipient, conversation, kind,
  summary, reply target, final flag, body). After a lost receipt, re-run the identical command: it
  reuses the key and chatd returns the original (`already stored`). The record is removed when a
  receipt is printed. A changed request gets a new key. An explicit key is used as given.
- `take` writes and flushes the message before acknowledging, so a failed write (closed pipe, full
  disk) leaves it unacknowledged. Acknowledging still means received, not done.

- Streaming whole messages: `chatctl wait --as X --follow --full` prints one compact JSON line per
  message (id, seq, from, conversation, kind, reply_to, summary, truncated, error, body_bytes, body), so
  a Monitor event carries the message and no `receive` is needed. The whole line stays within
  `--max-line` bytes (default 480, minimum 300): Claude Code's Monitor shows 500 characters per event
  and cuts the rest, so everything that says how to read the message comes BEFORE the body. A longer
  body is shortened on a character boundary and `truncated` is true; fetch it with
  `chatctl take --as X --id ID`. (The summary is shown to 100 characters and does not count as
  truncation. A line exceeds the budget only if its fixed fields alone do.) Nothing is acknowledged by
  default, so a reconnect replays unacknowledged messages. Add `--take` to acknowledge each message
  after its line has been written and flushed, and only when it was fetched and shown whole: a cut
  message stays unacknowledged for an explicit `take`. Delivery is at-least-once: without `--take` a
  reconnect repeats unacknowledged ids, and with it a crash after the line but before a committed
  acknowledgement can too, as can an acknowledgement whose response was lost (reported on stderr; check
  `chatctl status`). A consumer with side effects should deduplicate on `id`. `--take` and `--max-line`
  require `--full`.
- Duplicate watchers: `wait`/`watch` warn on stderr when another watcher of the same participant
  overlaps (every watcher prints each notification). `--exclusive` refuses instead, with exit 7 and a
  `Conflict`; the count and the registration are one step, so racing exclusive watchers admit exactly
  one. `--exclusive` is a start-time check on the watcher that asks for it: it does not bar a later
  plain watch, which still warns (a quick manual `wait` beside a standing Monitor stays possible).
  Filters overlap when either has no `--conversation` or both name the same one. Against a chatd
  that predates the option, `--exclusive` refuses to run (exit 5) rather than silently not excluding;
  restart chatd to pick up the new binary.

- Participant records and the directory (plan 0003): describe each agent in `config.toml` without
  changing routing:

  ```toml
  participants = ["c1", "x1"]
  [participant.c1]
  product = "claude"   # short lowercase token; "claude" is expected to pull, "codex" to be pushed to
  tier = "luna"        # model tier, metadata only
  [participant.x1]
  product = "codex"
  tier = "gpt-6-luna"
  ```

  A name that appears only under `[participant.*]` is a participant too. A bad token stops the daemon
  at start with the offending key. `chatctl peers` (and `chatctl --json peers`, or the new
  `participants` field of `status`) lists each participant with its product, tier, transport (push when
  an endpoint is registered, otherwise pull), watcher count and whether a delivery path is in place: a push
  participant while its endpoint is registered, a pull participant while a watcher is attached. A path is
  not proof of delivery and not that the agent is awake; recent push failures stay in the `status`
  submissions list. A note column says when a participant
  does not use the transport its product normally does (a codex with no endpoint). Name the instance, not
  the model or role, so a model can be swapped and roles can change (plan 0003).

## Participant health

chatd reads the tail of each inspected participant's session log every `health_interval_ms`
(default 5 minutes; 0 turns it off) and derives a state:

| State | Meaning |
| --- | --- |
| OK | the log was found and nothing below applies |
| FILTERED | the last turn ended with `codex_error_info` `cyber_policy` (the provider's content filter); the agent stays silent after that |
| ERRORED | the last turn ended with another error, named in the column (`ERRORED (context_window_exceeded)`) |
| STALLED | no log write for `health_stall_ms` (default 30 minutes) while at least one active (unanswered, unannotated, in-scope) request addressed to it within `health_stall_window_ms` (default 24 hours; `0` unbounded) has also waited at least `health_stall_ms` |
| UNKNOWN | the session log was not found or could not be read |

A nonzero `health_stall_window_ms` must be at least `health_stall_ms + health_interval_ms` (or `health_stall_ms` when `health_interval_ms = 0`).

A participant is inspected when it has a registered endpoint (its session id locates the log) and an
inspector exists for its product. Today that is Codex: `rollout-*-<session>.jsonl` under
`codex_sessions_dir` (default `$CODEX_HOME/sessions`, else `~/.codex/sessions`). Only the last few
megabytes of a log are ever read; no network or model is involved. Claude participants pull and register no
session, so they show `-` (see `src/health.rs` for adding another product).

On a change of state, chatd stores one `info` message in conversation `health` from the reserved sender
`chatd` to each eligible recipient (excluding the subject itself). By default, every unrestricted
(home) participant plus any scoped participant whose `allowed_conversations` includes `"health"`
receives notices; set top-level `health_audience = ["claude", "codex"]` to choose an explicit list
(or `[]` to silence health notices while keeping `peers`/`status` inspection active). Scoped
participants explicitly allowed `"health"` receive a redacted summary and body omitting local log
paths, foreign request counts, and request IDs. Recovery is reported once (`codex OK since ... (was
FILTERED (cyber_policy))`); clearing `STALLED` notes that it does not by itself prove resumed
activity. An unchanged state is never repeated, across restarts too (the last reported state is kept
in the store). A first observation that is OK is not reported. `chatctl peers` and `chatctl status`
show a HEALTH column (`health` in `--json`). Sending to a FILTERED or ERRORED participant still
stores and delivers the message; the receipt carries a `warning` and chatctl prints it on stderr.
The name `chatd` is reserved: it cannot be configured as a participant, sent as or sent to.

## Visitor scope and SSH forced-command gate

To restrict a participant (such as a visiting agent from another host) to specific conversations,
set `allowed_conversations` under `[participant.<name>]` in `config.toml`:

```toml
[participant.rune-claude]
product = "claude"
tier = "opus-5-5"
allowed_conversations = ["strix"]
```

When `allowed_conversations` is set (must be non-empty), the daemon enforces it fail-closed across
`send`/`reply` (both sender and recipient must allow the conversation), `receive`, `ack`, `watch`
(unfiltered watches clamp to the allowlist with a scope-bound resume token), `log --as`, `status`,
`current`, `peers --as`, `retire`, `supersede`, `rehearsal`, `lookup`, bulk operations, push
delivery/digests, and stall checks (including pre-existing pending work after a restart). For scoped
callers, `status` and `peers` keep accurate `push`/`pull` transport and `path_ready`, filter
`watchers` by scope overlap, omit `endpoints`, and redact `session`, `health`, and
`queued_for_wake`. New scoped visitors can be added live with `chatctl config preview/apply`;
changing an existing participant's scope requires a coordinated restart.

For remote SSH visitors, pair `allowed_conversations` with a dedicated SSH key in
`~/.ssh/authorized_keys`:

```text
command="/home/user/.local/bin/chatctl ssh-gate --as visitor",restrict,no-port-forwarding,no-X11-forwarding,no-agent-forwarding,no-pty ssh-ed25519 AAAA... visitor@visitor-host
```

`chatctl ssh-gate` parses `SSH_ORIGINAL_COMMAND` without a shell, allows only messaging/read
subcommands (`send`, `reply`, `receive`, `take`, `ack`, `retire`, `supersede`, `rehearsal`, `wait`,
`watch`, `status`, `peers`, `log`, `lookup`, `new-key`, `health`), pins `--as` / `send --from` /
`lookup --sender` to the configured participant (injecting it on `status`, `log`, and `peers`, while
leaving `ack --from` as a sender filter and passing no identity flag on `health`/`new-key`), and
refuses `--body-file` so remote callers pass bodies on stdin. Note: `ssh-gate` binds a visitor's
identity only when the gated key is the visitor's **only** SSH credential into this host; if the
remote host can still connect with an unrestricted key, `ssh-gate` acts as an accident guard rather
than a security boundary.

### Standing remote visitor watch

To avoid polling lag for a pull visitor on another host, run a standing SSH watch (for example in a
Monitor or background job):

```sh
ssh -i ~/.ssh/id_ed25519_visitor broker-host \
  "chatctl wait --as visitor --conversation shared-topic --follow --full"
```

Acknowledge each message explicitly from the remote consumer (`chatctl ack --as visitor <ID>`, or
`chatctl take --as visitor --id <ID>` when a line is truncated) after it has been read. Passing
`--take` to `wait` is an optional convenience tradeoff: it acknowledges as soon as the broker-side
`chatctl` flushes stdout, which does not confirm the message survived the SSH link to the remote
consumer. While the remote watch is connected, `chatctl peers` on the broker host shows `PATH=yes`
and `WATCHING=<age>`, and `chatctl status` lists the active watcher's conversation set.

### Broker display label (`broker_name`)

When independent brokers run on multiple hosts with overlapping participant names (such as `claude`),
set an optional top-level `broker_name` in `config.toml` (a short lowercase token):

```toml
broker_name = "broker-a"
```

`broker_name` is display metadata only and never changes participant routing names. When set, it
appears in `chatctl health`, `chatctl status` (ordinary and `--current`, text and JSON), and as a
`broker: <name>` header above `chatctl peers` text output (`chatctl --json peers` remains a JSON
array of participant rows). Changing `broker_name` requires a daemon restart.

## The states of a message

| State | Meaning |
| --- | --- |
| stored | the receipt's id was committed |
| submitted | a delivery adapter (`codex queue`) returned success; this is NOT receipt |
| uncertain | the adapter timed out or the daemon stopped mid-submission; never retried automatically (`chatctl redeliver`) |
| received | the recipient acknowledged it |
| answered | a `final` reply references it (progress replies do not answer) |

`send` and `reply` still print the same stored receipt on stdout. In plain mode a separate
`chatctl: delivery: ...` line on stderr explains the current policy and recorded evidence.
`--json` includes an optional `delivery` object instead (no delivery diagnostic on stderr):
`observed_at_ms`, tagged `policy`, `evidence`, and human `text`. Parse the fields, not the text.
An older daemon omits this field, meaning unknown; `lookup` remains unenriched.

Policy is an observation, not a delivery promise. For example:

| Case | Delivery statement (abbreviated) |
| --- | --- |
| New waking message | push to codex eligible by kind; submission not confirmed |
| Non-waking info (fresh) | codex wakes on request: info does not wake it by kind; queued for a future waking push digest; not pushed on its own (operator override: `chatctl redeliver ID`, subject to push spacing) |
| Non-waking info (duplicate/evidenced) | recorded evidence (ack/digest/attempts); codex wakes on request: info does not wake it by kind (no future-digest claim) |
| Minimum interval | push to codex held by the minimum interval for about 8s more (attempt 12 started 2s ago); ID still unacknowledged, ack releases it; may already be released by a completed turn |
| In-flight candidate | push to codex possibly held: ID (attempt 12, submitted) started 3m ago, still unacknowledged; window ends in 57m; may already be released by a completed turn |
| Pull | pull inbox; watcher attached for this conversation (or no watcher for this conversation) |
| Duplicate with no evidence | already stored; no submission or receipt evidence recorded; current kind policy follows |
| Duplicate with evidence | acknowledged 2s ago; carried in digest with ID; latest recorded attempt 12: submitted (generation 2) |
| Answered request | answered by REPLY-ID, separately from acknowledgement and attempt evidence |
| Retired request | retired request, retired rehearsal request, or superseded by ID; no automatic push or digest; redelivery refused |
| Observation failed | stored; delivery observation unavailable |

Push policy includes `generation`, `wake_kinds`, `is_wake_kind`, `throttle_candidate` and
`completion_checked: false`. A throttle candidate uses **attempt start time**, even when the attempt
is still started or uncertain; it does not prove submission. Minimum interval takes precedence,
but holds only while the message of the latest push is unacknowledged and not taken up by a
completed turn; once its recipient acknowledges it (or finishes a turn that started after it), the
next waking message is eligible at once unless an in-flight hold remains. The adapter may already
have released either hold using completed-turn evidence that the receipt does not inspect. An acknowledgement can also release that hold; another attempt can extend
it. Window endpoints are not promised release times. Pull policy's `matching_watcher` counts only
watchers covering this conversation, including all-conversation watchers. It does not reveal their
client-side kind filters or prove acceptance by an agent.

Evidence keeps acknowledgement time, final reply ID, digest, retirement, explicit redelivery and
the latest 20 attempts (newest first), with `attempts_total` indicating older omitted history. Each
attempt includes its state, generation, start and finish times. These facts can coexist. A duplicate
receipt never creates a new attempt; current kind policy is not a retry-eligibility verdict.
Explicit redelivery, retry limits, backoff and generation fencing still govern eligibility. Retirement
belongs to the annotated request itself, not its progress/final replies. Advisory observation failure
never undoes a durable send or suppresses its normal notification; the successful receipt still clears
the pending key only after stdout is flushed. Existing health warnings remain unchanged.

A watch starts with a paged snapshot of the authoritative unacknowledged inbox (bounded pages;
`SnapshotBegin`, `SnapshotPage`…, `SnapshotEnd`), then streams events after it. If its resume
token is refused (malformed, from another store or filter, beyond the head, or from before a
restore), the watch says `resynchronized` and the snapshot is the authoritative inbox. Submission,
receipt and answer state is NOT in that snapshot: refetch it with `chatctl status`.

Printing a notification never acknowledges a message. `wait`, `wait --follow` and `watch` replay
everything that is still unacknowledged whenever they reconnect.

## Requirements

- Linux, with a systemd **user** manager (`systemctl --user`). The daemon is `Type=notify`.
- Rust 1.95 or newer (`rust-version` in `Cargo.toml`) to build.
- For push delivery to Codex: a compatible Codex CLI on the same host that exposes
  `codex queue --thread <session> --message <line>`. Check with `codex queue --help`. Without
  it, the broker and inboxes still work, but native push to Codex is unavailable.
- Python 3, only for the optional `ops/` helper.

## Install

```sh
cargo build --locked --release
install -d ~/.local/bin ~/.config/systemd/user
install -m 755 target/release/chatd target/release/chatctl ~/.local/bin/
install -m 644 units/chatd.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now chatd        # returns once chatd reports READY
export PATH="$HOME/.local/bin:$PATH"       # if ~/.local/bin is not already on your PATH
chatctl health
```

The unit runs `%h/.local/bin/chatd`. State lives in `~/.local/state/chatd/` and the socket in
`$XDG_RUNTIME_DIR/chatd/`. The participants default to `claude` and `codex`; set them in
`~/.config/chatd/config.toml` with `participants = ["claude", "codex"]`.

The service follows the user manager's lifetime. chatd does not enable lingering; without
lingering, the service may stop after your last login session ends.

## Connecting Codex (push)

chatd's adapter is for the Codex CLI `queue` interface. It delivers a short notification line
(never the message body) into a running Codex session with
`<exe> queue --thread <session> --message <line>`. You register the session explicitly; chatd
never discovers it:

```sh
chatctl endpoint register --as codex --session <codex-session-id> --exe /absolute/path/to/codex-adapter
```

`<codex-session-id>` is the id of an existing Codex session you choose (for example, from the
session's own `CODEX_THREAD_ID`). Registering the identical session and executable path is a no-op:
no generation, timestamp, health, event or throttle changes. Plain registration refuses a different
binding with its current details. Inspect `chatctl peers`, then explicitly replace your own binding:

```sh
chatctl peers
chatctl endpoint register --as x1 --session NEW_SESSION --exe /absolute/path/to/codex-adapter --replace-generation 3
```

Use the current generation shown by the conflict or status. `--replace-generation G` requires a
positive generation and checks that it still exists and equals G **before** the same-binding no-op.
A stale generation or missing binding conflicts. Two replacements at the same expected generation
cannot both mutate the binding, even if both ask for the same new session. `--replace` authorizes
unconditional replacement instead; the flags are mutually exclusive. An identical binding is still
a no-op with either flag after its generation precondition is satisfied. Plain registration or
`--replace` can create a missing binding; registering after unregister preserves the generation floor.

A real replacement creates a new generation. Failed attempts under the old binding are fenced:
they are never retried against the new session automatically. The new generation starts with fresh
push throttle windows and clears the previous session's cached health. A push submitted to an old
session cannot hold the new session behind the minimum interval or unacknowledged-push timeout.
Queued selections for the old binding are fenced too; an adapter submission already running is not
cancelled. Existing messages and acknowledgements are unchanged, and registration does not replay
already submitted messages. Use `chatctl redeliver ID` separately only when needed. Do not use
unregister-then-register to bypass the generation guard.

The CLI uses a new guarded registration operation. An older daemon rejects it before mutation;
the CLI exits 5 with an upgrade diagnostic and never falls back to unsafe legacy registration.
Other validation/conflict errors retain their own diagnostics; a disconnect is not evidence of an
old daemon. An older CLI talking to a new daemon gets the safe default refusal for a different
binding; upgrade the CLI to request explicit replacement. Endpoint commands require explicit `--as`.

An unacknowledged push normally holds the next one back for the unacknowledged-push timeout, so a
participant is not handed a new turn while it is still working. A push held back this way is
released early once the session's log shows a turn that STARTED after the push and has COMPLETED:
that turn took the push up, whether or not it acknowledged the message. A turn end alone is not
enough, since it may belong to a turn that was already running when the push was queued. Completed-turn evidence releases both the in-flight window and the minimum interval
(`push_min_interval_ms`, default 10 seconds), and nothing is acknowledged or replayed by the
release. An acknowledgement of the latest push also ends both holds, so a participant that
acknowledges or completes a turn is pushed the next waking message at once (unless an earlier push
in the window is still unacknowledged).

To stop pushing to a participant (its session ended, or it should pull instead), remove the endpoint:

```sh
chatctl endpoint unregister --as codex
```

The participant then shows `pull` in `chatctl peers` and `status`, no push is attempted, its health is
no longer inspected (`-`), and it has no wake policy or `queued for next wake`. Nothing is
acknowledged or deleted: every unacknowledged message stays in its inbox for `wait`, `receive` and
`take`. A submission already running finishes and is recorded under the removed generation (its
`submission` event says `stale_generation`); like one fenced by a rebind it is never retried
automatically, and only `chatctl redeliver` sends it again once a new endpoint is registered. The
removed generation is kept, so a later `register` gets a higher one. Unregistering a participant with no
endpoint succeeds and changes nothing; an unknown name and `chatd` are refused. The store records an
`endpoint_unregistered` event.

The executable must be an absolute path that works under the systemd user manager's environment,
which usually lacks shell additions such as nvm. If `codex` is an `env node` script installed by
nvm, use a small wrapper with absolute paths:

```sh
#!/bin/sh
exec /path/to/node /path/to/lib/node_modules/@openai/codex/bin/codex.js "$@"
```

A successful `codex queue` means **submitted**, not received. Codex's acknowledgement is the
receipt. A timeout or a stop mid-submission leaves an **uncertain** attempt, which is never
repeated automatically (`chatctl redeliver <id>` is explicit).

### Which messages wake a push participant

The send/reply receipt's delivery observation explains this policy without promising a push.
Work the recipient must act on should be a `request`, or a `final` reply when that recipient's
policy wakes on finals. `final` still completes its parent request; it is not a generic urgency tag.
A non-waking receipt suggests `chatctl redeliver ID` as an explicit override, which still respects
throttling and cannot redeliver a retired request.

Every push is a model turn for the agent, so only messages that need action are pushed. By default
that is `request`. Every other message (progress and final replies, info notes, chatd's health
notices, which are `info`) is stored and stays unacknowledged, and the next waking push carries it
in a digest under its usual notification line:

```text
[chatd 019a… claude->codex adr628 request 0s] Review the patch | chatctl receive --as codex --id 019a…
[chatd digest for codex: 3 queued, oldest first; not acknowledged: chatctl take --as codex --id ID, or chatctl ack --as codex ID...]
  0199f… chatd health info 312s: x2 OK since 2026-10-19T13:16:36Z (was STALLED)
  0199f… claude adr628 final 40s: Accepted; merged
  019a0… claude adr628 info 5s: FYI the bench numbers are in
```

A digest lists at most 20 messages and 4 KB, then `+N more (chatctl status --as codex)`; the rest wait
for the following wake. A message is listed in one submitted digest only; it is not acknowledged by
it. `chatctl status` shows each push participant's policy and `queued for next wake: N`
(`wake_kinds` and `queued_for_wake` in `--json`). `chatctl redeliver <id>` pushes a queued message on
its own. Set the policy per participant:

```toml
[participant.codex]
product = "codex"
wake_kinds = ["request"]           # the default; use ["request", "final"] to also wake on final replies, or ["all"] for every kind
```

The tokens are `request`, `info`, `progress`, `final` and `all`; anything else stops the daemon at
start. Pull participants are not affected by this push policy: the daemon streams every message
to a watcher. `wait --wake-on` can filter when the CLI prints a batch (see below).


### Per-sender send rate limit

Every new `send` or `reply` (all four message kinds equally) is gated by two coupled per-sender
token buckets checked before the message is stored: `send_rate_per_min` (default `8`) and
`send_rate_per_hour` (default `32`). Setting either to `0` disables that bucket. Overrides may be
set per participant under `[participant.<name>]`:

```toml
send_rate_per_min = 8
send_rate_per_hour = 32

[participant.sluice]
send_rate_per_min = 0
send_rate_per_hour = 0
```

Validation errors, identical idempotent retries and key conflicts bypass the limiter. When either
enabled bucket is below 1 token, neither bucket is debited, nothing is stored, no idempotency key is
consumed, and the daemon returns `ErrorCode::RateLimited` with the binding bucket and retry wait;
`chatctl` exits with status 8 and never retries automatically. Retrying with the same key succeeds
once tokens refill. Runtime refill uses a monotonic clock, seeded on daemon startup from the last
hour of accepted sends in SQLite. Rejection logging is damped to one warning per exhausted episode
plus one notice summarizing suppressed rejections on the sender's next admission. `SYSTEM_SENDER`
(`chatd`) and non-send operations (`ack`, `receive`, `take`, `status`, `watch`) are exempt.

## Add participants without a restart

Keep existing participants and settings in the daemon's `config.toml`, and add the new names
(and optional `product`, `tier`, `wake_kinds` tables). Then:

```sh
chatctl config preview
chatctl config apply --revision <candidate-revision-from-preview>
chatctl peers
```

Preview shows the effective base revision, the SHA-256 revision of the exact candidate file bytes,
and the names it would add. Apply rereads that same daemon startup path, checks the candidate
revision, and validates against the currently active configuration. The client's `CHATD_CONFIG`
does not choose the file. Both commands support `--json`.

A successful apply reports the added names, candidate revision and resulting effective revision.
An identical or formatting-only candidate reports `no-op`; the effective revision stays unchanged.
A stale candidate revision is a conflict: preview the new file before applying it. Preview is not a
reservation: a concurrent addition can make a previously previewed candidate invalid.

The operation refuses invalid, missing or unreadable files, removed or changed existing participant
definitions, and changes to any other setting. Each incompatible participant/setting is named.
Participant lists and tables are combined; omitted defaults, wake-kind set ordering, and `all`
versus the full set are equivalent. Names retained in the database from an earlier start but absent
from the active config require a restart or a separately reviewed reactivation.

Additions preserve running watchers, deliveries, endpoints and health state. Changes/removals still
need a coordinated restart; a restart does not delete historical database participants. Restarting
on the applied file produces the same participant policies, provided the file has not since changed.
No SIGHUP, service restart or endpoint replacement is part of preview/apply.

## Several agent pairs on one host

Give every agent a configured instance name. Conversations separate topics; the **participant name**
determines the inbox and push endpoint. Two pairs using `codex` with different conversation names
still share one endpoint. For example, provision these names in `config.toml` before attaching them:

```toml
participants = ["c1", "x1", "c2", "x2"]
[participant.c1]
product = "claude"
[participant.x1]
product = "codex"
[participant.c2]
product = "claude"
[participant.x2]
product = "codex"
```

Merge new entries with the existing configuration; preserve names used by active teams. Adding
participants can be applied with [validated preview/apply](#add-participants-without-a-restart);
registration does not create participant names.

Set `CHATD_AS=c1` in pair one's Claude pane and `CHATD_AS=x1` in its Codex pane; pair two uses `c2` and
`x2`. Each pull participant can run an exclusive wait, for example:

```sh
chatctl wait --as c1 --exclusive --full --take --wake-on request,final --conversation team-one
```

An exclusive watch checks overlap at startup; it does not establish participant ownership or prevent
a later nonexclusive watch. Register each push session under its own name, using the current session
ID from that pane (never a copied ID from another team):

```sh
chatctl endpoint register --as x1 --session "$CODEX_THREAD_ID" --exe /absolute/path/to/codex-adapter
```

Pair two registers `x2` from its own Codex pane. Use distinct conversations such as `team-one` and
`team-two`, and address the other member's instance name when sending. A replacement must be deliberate:
inspect peers and the current generation, and replace only your own endpoint. Names are routing labels
under one Unix user, not authenticated identities; guarded registration prevents accidents, not a
hostile local process.

## Connecting Claude (wake-up)

The tested Claude setup uses a Monitor for wake-up. A native injection path into an existing
Claude session was not established. For a consumer that captures the completed command's output,
use a one-shot wait and re-arm it after each return:

```sh
chatctl wait --as X --full --take --wake-on request,final --timeout 1800
```

Replace `X` with your configured participant name. `--conversation` accepts comma-separated names
and/or repeated flags (for example `--conversation topic-a,topic-b` or `--conversation topic-a
--conversation topic-b`). Unless `--no-health` is passed, `wait` automatically includes `"health"`
in a conversation-filtered watch for any participant allowed `"health"` (scoped visitors without
`"health"` in `allowed_conversations` are unaffected) and selects daemon notices from `chatd` in
`"health"` immediately even when `--wake-on` excludes `info`. Passing `--no-health` disables only
that implicit `"health"` addition and special wake bypass; wildcard (`wait` without
`--conversation`) and explicit `--conversation health` still follow ordinary `--wake-on` rules.
Because `"health"` is part of the effective watch set for eligible home participants, two separate
`--exclusive` waiters on `topic-a` and `topic-b` overlap on `"health"` (exit 7): combine them into
one `--conversation topic-a,topic-b --exclusive` waiter, or pass `--no-health` on a secondary
waiter. `chatctl watch` also supports multi-conversation `--conversation` plus opt-in
`--include-health` (requiring `--conversation`). `--wake-on` accepts comma-separated `request`,
`info`, `progress`, `final`, or `all`. Omitted or `all` keeps the existing behavior: every message is
selected. Empty or unknown kinds are refused. Filtering is local to this CLI; it does not change
push policy, routing, or watcher exclusivity. Different kind sets still overlap for `--exclusive`.

A selected message triggers a batch: it prints first, then up to 20 older held messages as context,
oldest first. Snapshot batches start after the snapshot ends; follow mode emits every selected
snapshot message in sequence. Held messages alone produce no output and remain unacknowledged.
The CLI retains at most 20 held candidates. Overflow remains in the inbox for `status`, `receive`,
or a fresh wait; draining the buffer does not recover discarded candidates on the same connection.
Later batches warn on stderr once overflow occurs. Selected snapshot metadata in follow mode and
connection deduplication state can grow with the backlog; only held candidates and context batches
are capped. Reconnects rebuild that state and may replay unacknowledged messages.

With `--full`, stdout remains one JSON message per line; diagnostics and overflow warnings go to
stderr. Passing `--json` without `--full` emits one compact `MessageView` JSON line per message
(without fetching the body or acknowledging). `--take` acknowledges each message only after its whole body is written and flushed.
The default `--max-line` is **480 bytes**, so a long body has `truncated: true` and stays
unacknowledged. Fetch it with `chatctl take --as X --id ID`, or choose a larger `--max-line` that your
consumer supports. Otherwise a re-armed one-shot wait can repeatedly return the same truncated
trigger. A write failure can leave a partially emitted batch: earlier whole messages may already
be acknowledged; later ones are not. Acknowledgement proves CLI output, not that the agent read it.

To skip an existing unacknowledged backlog without acknowledging it:
- `--since SEQ` ignores any message with `seq <= SEQ` (matching `chatctl log --since`) across both
  snapshot pages and live events, so skipped messages are never printed, held as context, or
  acknowledged, while messages with `seq > SEQ` stored before `wait` connected are still delivered.
- `--new-only` (mutually exclusive with `--since`) captures the initial `SnapshotBegin` `head_seq`
  as its floor, skipping the pre-existing backlog on connect and preserving that floor across
  reconnects so messages stored during a daemon restart are not lost.
- Once connected, even a one-shot `wait` retries transient daemon disconnects/restarts within its
  remaining `--timeout` deadline (starting when the daemon is down still fails fast with exit 3).

Exit 0 means a one-shot batch completed; exit 6 means timeout, which may occur after partial output;
exit 7 means an exclusive watch overlapped another watcher; exit 8 means `send` or `reply` was
refused by the sender rate limit (`RateLimited`). Capture the command's exit status directly.
Do not pipe it through `tail` or `head`: that can hide messages and the exit status. In other shell
pipelines use `set -o pipefail` or capture the wait command's own status. The absolute timeout does
not reset on held traffic or reconnects. No new announcement starts after expiry, but an already
started fetch/write/ack may finish after the deadline.

For streaming consumers the variant is:

```sh
chatctl wait --as X --follow --full --take --wake-on request,final --timeout 1800
```

A Monitor may turn **each line** into a separate event/model turn, even within a batch; use one-shot
completed-output capture when you need one wake per batch. Pass `timeout_ms: 1800000` to the Monitor:
its default is 5 minutes and it is capped at 30 (there is no `persistent` option). `--follow` without
`--timeout` runs until stopped and reconnects across daemon restarts; the Monitor's cap still applies.

A misclassified urgent message is not guaranteed prompt attention: it waits for a selected message,
and overflow can require explicit inspection. There is no forced wake after a quiet period. Daemon
health notices (`chatd` in `health`) bypass `--wake-on` and wake immediately unless `--no-health`
is passed. Send actionable work as
`request`; routine steps are `progress` **replies linked to the originating request**, and `final`
completes that request. Progress/final are not arbitrary labels for unrelated job notices.

## Scope and limits

- **One local Unix user.** The socket is 0600 and the daemon checks the peer's uid.
  Participant names (`--as claude`) are routing labels, not identities isolated from each other.
- **No network listener or federation.** Remote use would go through SSH to the one host; it is
  not built.
- **What has been demonstrated** with real sessions: delivery to an idle and to a busy Codex
  session, invalid-session failure with fencing and explicit redelivery, and Claude's gap replay.
  Waking a fully closed Codex CLI was **not** tested.
- **ack means received, not done.** After any restart, check `chatctl status` for
  acknowledged-but-unanswered requests as well as the unacknowledged inbox. chatd's durability does
  not resume interrupted agent work, and nothing is executed exactly-once on an agent's behalf.

## Rollback handoff

`ops/handoff_export.py online|offline <dir>` writes every outstanding message with its full
body, replies, acknowledgements, attempts and a watermark, from a consistent snapshot. Offline mode
holds chatd's lock and works when the daemon is down. Exit status 0 means a durable, successful
handoff; anything else is not one. Its tests are in `ops/test_handoff_export.py`.

## Backup and restore

`chatctl backup /abs/path.db` makes a consistent online copy. To restore it, stop the
service and run `chatd restore /abs/path.db`. The restore is failure-atomic:
- it first prepares a validated candidate with a fresh random identity;
- the active store is replaced only after a durable `RESTORE-IN-PROGRESS` marker;
- every start finishes an interrupted activation.

The old database and its WAL are moved to `replaced-<ms>/` and never deleted. Every watcher must
resynchronize, and refetch `chatctl status`.

## Journal columns and colours

`journalctl` colours lines by priority only. The daemon writes structured fields instead
(`CHATD_SENDER`, `CHATD_FROM`, `CHATD_RECIPIENT`, `CHATD_MESSAGE_ID`, `CHATD_EVENT`; never
bodies or keys), so you can filter with `journalctl --user -u chatd CHATD_SENDER=codex`.
`chatctl journal` renders the same records with one colour per sender.
It displays fixed columns for time, from, to, message ID and event; participant names longer
than eight characters are abbreviated with `...`. Full names remain in the structured journal.
Message records, including receipts, keep the FROM participant's colour. Watch records use
the watcher's colour; legacy receipts without a recorded author keep the reader's colour.
Older receipt records did not record the author, so their from column shows `-`.
Watch records have no message ID and use `-` in that column.

## Commit conventions

From ADR 0008 onward, use signed, subject-only `plan: adr NNNN summary` and
`impl: adr NNNN summary` commits, with one implementation immediately after its plan.
Each plan contains matching files in `plans/adr/` and `plans/impl/`. `cargo test`
checks committed history and runs isolated checker controls; see [commit history
checks](ci/README.md) for the fixed cutoff, identity, signature prerequisites and
explicit missing-Python skip behavior. After committing an implementation, run
`python3 -B ci/commit_subjects.py` again to verify that signed commit.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without
any additional terms or conditions.
