# ADR 0019: Multi-conversation watch, health wake, remote visitor watch, and broker identity

Status: Accepted

Implementation plan: ../impl/0019_multi_conversation_watch_broker_identity_and_ergonomics.md.
Scope: protocol `Request::WatchSet`, daemon watch/config/receipt wording (`src/proto.rs`,
`src/server.rs`), CLI (`src/bin/chatctl.rs`), documentation (`README.md`), and tests. No SQLite
schema change.

## Problem

Items 4-6 from cross-machine `chatd` use remain after ADR 0018 (`38bde8a`):

1. **One conversation per `wait`/`watch`, and health notices miss conversation-filtered waiters.**
   `chatctl wait --conversation` accepts a single value, so participants watching two conversations
   (such as `nilket` and `strix`) must run two watchers. Neither watcher receives daemon notices
   in conversation `health` (and `--wake-on request,final` also holds `health` notices because
   they are `kind = info`).
2. **Remote visitor delivery lag.** Visitors on another host had no documented standing watch
   recipe (`peers` showed `PATH=no`), leading to 30+ minute polling delays.
3. **Cross-broker ambiguity and receipt wording.** Participant names such as `claude` exist on
   multiple independent brokers without a broker display label in `status`/`peers`/`health`. Push
   receipts for non-waking `info` messages say `(override: chatctl redeliver ID, still throttled)`,
   which reads as if the message is currently throttled rather than queued for a future wake
   digest.

## Decision

### 1. Protocol-level multi-conversation watch (`Request::WatchSet`) and health wake

1. **Wire operation (`src/proto.rs`).**
   - Add `Request::WatchSet { as_: String, conversations: Vec<String>, #[serde(default)]
     include_health: bool, resume_token: Option<String>, #[serde(default)] exclusive: bool }`.
   - Using a dedicated variant ensures an older daemon rejects multi-conversation / health-inclusive
     watches fail-closed (`BadRequest: unreadable frame: unknown variant \`watch_set\`, expected
     ...`) instead of silently widening a watch to `*` or dropping `health`. `chatctl` detects that
     exact prefix and reports an explicit upgrade diagnostic (exit 5).
   - Existing `Request::Watch { as_, conversation, resume_token, exclusive }` remains unchanged and
     fully supported.

2. **Server semantics (`src/server.rs`).**
   - Validate `as_` is a known non-reserved participant, `conversations` is non-empty, every entry
     satisfies `valid_token(c, MAX_CONVERSATION_LEN)`, and every explicitly requested entry is
     permitted by `config.allows_conversation(&as_, c)` (refusing disallowed entries with
     `ErrorCode::BadRequest`).
   - Build the normalized effective conversation set `E: BTreeSet<String>` from `conversations`.
     When `include_health` is true and `config.allows_conversation(&as_, HEALTH_CONVERSATION)` is
     true, insert `"health"` into `E`. Scoped visitors not allowed `"health"` are **not** refused
     for `include_health = true`; `"health"` is simply omitted from `E`.
   - Snapshot (`unacknowledged_count_scoped`, `unacknowledged_page_scoped`), live event streaming
     (`events_after_scoped`), `WatcherView.conversation` (comma-joined sorted `E`),
     `ActiveWatcher.scope = Some(E)`, `--exclusive` overlap (`filters_overlap`), and
     `DeliveryPolicy::Pull { matching_watcher }` all operate on the exact normalized set `E`.
   - **Resume-token compatibility:** `filter_hash_scoped(&as_, Some(&E))` matches legacy
     `filter_hash(&as_, Some(c))` whenever `E == {c}` (order- and duplicate-independent for
     `|E| > 1`). Reconnecting with the same effective set `E` resumes without resynchronization;
     changing `E` (adding/removing a conversation or toggling `include_health`) changes the filter
     hash and triggers clean resynchronization.

3. **CLI flags (`chatctl wait` and `chatctl watch`).**
   - `--conversation` accepts comma-separated values and/or repeated flags (e.g.
     `--conversation a,b` or `--conversation a --conversation b`), rejecting empty elements.
   - **`chatctl wait` and precise `--no-health` semantics:**
     - Add `--no-health` (default false). `--no-health` disables **only** implicit `"health"`
       addition to conversation-filtered watches and the special health wake bypass of `--wake-on`:
       - When `--conversation` is omitted: sends legacy `Request::Watch { conversation: None, .. }`
         (which still includes `"health"` as part of `*`).
       - When `--conversation` is given with `--no-health` and 1 unique conversation: sends legacy
         `Request::Watch { conversation: Some(c), .. }` (preserving compatibility with older
         daemons; `"health"` is subscribed only if `c == "health"`).
       - Otherwise (any `--conversation` without `--no-health`, or `>= 2` unique conversations):
         sends `Request::WatchSet { conversations, include_health: !no_health, .. }`.
     - **Shared selection predicate across snapshot and live events:** Apply one helper
       `is_selected(m, wake_on, no_health)` after `--since`/`--new-only` floor filtering and
       deduplication in both `SnapshotPage` and `Response::Event`. When `!no_health`, messages
       with `sender == "chatd"` and `conversation == "health"` are always selected even when
       `--wake-on` excludes `info`. With `--no-health`, wildcard (`*`) and explicitly requested
       `"health"` messages follow ordinary `--wake-on` rules (held as context when `info` is not
       in `--wake-on`, or selected immediately under default `--wake-on all` / `info`).
     - Because `include_health = true` puts `"health"` into `E` for eligible home participants, two
       separate `--exclusive` waiters on `a` and `b` overlap on `"health"` and refuse the second
       watcher; use one multi-conversation waiter (`--conversation a,b --exclusive`), or pass
       `--no-health` when running a secondary conversation-only waiter.
   - **`chatctl watch`:**
     - Accept comma-separated/repeated `--conversation` and add `--include-health` (default false,
       `requires = "conversation"`, preserving exact raw-stream filtering for existing callers).
       Sends `Request::Watch` for 0 or 1 conversation when `!include_health`, and
       `Request::WatchSet { include_health, .. }` for `>= 2` conversations or `--include-health`.

### 2. Remote visitor watch documentation

- Document the standing remote visitor watch recipe in `README.md` using generic placeholders
  (`broker-host`, `visitor`, `/home/user/.local/bin/chatctl`):
  `ssh -i ~/.ssh/id_ed25519_visitor broker-host "chatctl wait --as visitor --conversation shared-topic --follow --full"`
  inside a background watcher / Monitor, acknowledging explicitly (`chatctl ack --as visitor <ID>`,
  or `chatctl take` if truncated) after the remote consumer reads the message. Note that `--take`
  is an optional convenience tradeoff because it acknowledges on broker-side stdout flush rather
  than confirming remote consumer receipt. Note that `chatctl peers` on the broker host shows
  `PATH=yes` and `WATCHING=<age>` while the remote watch is connected.

### 3. Broker display identity, push receipt clarity, and public-text hygiene

1. **Optional `broker_name` in `config.toml`.**
   - Add optional top-level `broker_name: Option<String>` to `Config` (validated as a short
     lowercase token via `valid_token`, normalized in `normalized(config)`, non-reloadable via
     `config apply`).
   - Add additive `#[serde(default, skip_serializing_if = "Option::is_none")] pub broker_name:
     Option<String>` to `Response::Health`, `StatusView`, and `CurrentView`.
   - When configured, `chatctl status` prefixes its header (`broker <name>  store ...  head ...`),
     `chatctl status --current` and `chatctl peers` print `broker: <name>` before their body
     (unchanged when omitted), and `--json` outputs of `health`, `status`, and `status --current`
     include `broker_name`. `chatctl --json peers` remains an unchanged JSON array of
     `ParticipantView` rows (no `broker_name` wrapper or per-row duplication). Participant routing
     names are unchanged.
2. **Notification text and push `wake_kinds` policy.**
   - `text::notification` intentionally retains `chatctl receive --as <reader> --id <id>` while
     agent instructions require explicit separate `receive` then `ack`.
   - Push `wake_kinds` stays strictly recipient-controlled with no sender-side wake override.
     In `receipt_delivery()` (`src/server.rs`), distinguish fresh eligible non-waking messages
     from duplicate/evidenced replays:
     - Fresh unretired non-waking message (`fresh == true`): emit `"{recipient} wakes on {kinds}:
       {kind} does not wake it by kind"` plus `"queued for a future waking push digest; not pushed
       on its own (operator override: chatctl redeliver {id}, subject to push spacing)"`.
     - Duplicate or already-evidenced non-waking receipt (`fresh == false`): emit only the recorded
       evidence and `"{recipient} wakes on {kinds}: {kind} does not wake it by kind"` with **no**
       future-digest or queued claim (since a message already digested or acknowledged will not be
       digested again).
     - Document `wake_kinds = ["request", "final"]` in `README.md` as the recipient-side option
       when `final` replies should wake directly.
3. **Public-text hygiene.**
   - Replace `/home/me` in `README.md`'s `authorized_keys` example and `src/health.rs` unit-test
     fixture with `/home/user`, and use generic placeholders in all new docs and tests.

## Not in this record

- Changing `text::notification` from `receive` to `take`.
- Adding a sender-side push wake override flag.
- Multi-host broker sharing or federation between brokers.
