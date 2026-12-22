# Interested transcript delivery

The company WebSocket is a presentation channel. Its subscriptions cannot change
runner execution, PRP acknowledgements, recovery checkpoints, accounting, or
canonical run logs. Authorization and redaction still run at delivery, including
after access is revoked. A subscription is never an authorization grant. Full event
rows and log chunks require the current `company_scope:read` permission used by
HTTP transcript reads, as well as access to the run's task. A restricted agent
can still receive authorized lifecycle and lightweight activity notifications.
The check runs at delivery on both negotiated and older connections; changing a
trust policy takes effect without reconnecting.

## Shared reads for queued output

Output can arrive faster than one permission check completes. Each event then
waited for its own sequential database reads, the queue grew, and the connection
reached its backlog limit. Events that are already queued when a set of reads
opens now share that set: the membership or key check, the transcript scope
decision, the run binding, the task read decision, the username-censoring
setting and the run's registered secret values.

An event never uses a read that began before the event was queued. An event that
arrives while a read is in flight starts a new set. A set is also replaced after
250 ms or 100 events, so a large queue or slow per-event work cannot extend it.
(Fork: the fork drops the 250 ms age limit and keeps the 100-event limit and the
rule above. With a slow database the first read of a set took longer than 250 ms,
so each set expired before a second event could use it: every event read its
permissions again (about 4 reads per frame), the database slowed further, and open
pages fell behind until the connection was closed for its backlog. In a measured
run of 20 signed-in pages and 100 run events a second, with a single database
connection standing in for a slow database, the 250 ms limit delivered about 5,200
of 60,000 frames and closed all 20 pages. Without it, all 60,000 frames arrived,
with a 95th-percentile lag of about 1 s, no page was closed, and the pages made
about 0.8 reads per frame.) A failed read is not shared;
the next event reads again. The set is discarded when the queue empties, so
decrypted secret values are not retained by an idle connection. For signed-in
session sockets outside privacy shadow mode, each authorization pass uses a fresh
read scope, separate from the publisher. One `company_scope:read` decision covers
the company and transcript gates. Task-bound frames use the same single-query
task check as the live run list. A revocation still applies to the first event
published after it. Events that were already queued when access was revoked can
still be delivered until their set is replaced: at most 100 events or 250 ms of
output produced before the revocation. (Fork: at most 100 events queued before the
revocation, with no time limit.)

The open pages of one signed-in person can also share one event's reads, so an
isolated event can cost one set of permission reads for all of that person's
pages in the company instead of one set per page. For a task or run event that
set is one shared read: the company check, the run binding and the task read
decision, and the page makes no company check or run binding read of its own
first. A page joins a permission read only for the same event, person and
company, and only before the read is sent: it is sent on the next turn of the
event loop, and it reads every permission input it uses itself, including the
instance administrator status that selects the task privacy check. So it reads
permissions no older than the request of any page that shares it. A page that
asks later makes its own read, so a removal, revocation or erasure committed
before a page asks applies to that page. With cross-process live events an event
is identified by its publisher and its id. A finished read is not handed to
another page, and a joined read is not kept for that page's later events. If the
shared read fails, each page that joined it makes its own read. Agent-key,
delegated and cloud-header connections and privacy shadow mode keep one set of
reads per page.

## Additive negotiation

Older clients receive the existing full event stream. New clients first send
`live.hello` with `version: 1` and `capabilities: ["run-interests"]`. A compatible
server replies with `live.capabilities` carrying the same version and capability.
An older server can ignore the hello; the client retains HTTP polling.

The browser then sends `live.interests`, a monotonically increasing `revision`,
and a replacement `runIds` array. The server applies that complete set before
replying with `live.subscribed` and the applied revision. The browser ignores
stale acknowledgements. Every connection starts a new revision sequence.
An unchanged run stays healthy while unrelated interests change. New interests
wait for an acknowledgement that includes them; only connection changes or an
explicit resynchronization advance the shared recovery generation. This avoids
aborting existing readers when another view starts or stops watching a run.
Views exceeding the 1,000-interest protocol limit retain HTTP fallback for
interests that cannot be advertised.

All mounted consumers share the existing company connection. Interests are
reference counted: removing one of two views of the same run does not unsubscribe
the other. Disabled views and hidden tabs withdraw their interests. Company and
account changes dispose the old connection. Progress, lifecycle, attention, and
activity notifications continue independently of transcript interests.

For an uninterested run, full `heartbeat.run.event` and `heartbeat.run.log`
payloads become an authorized `heartbeat.run.activity` notification containing
only run ID, agent ID, and last-output time. These notifications are coalesced to
at most one per run per second, driven by output rather than an idle timer.

The same interests decide how often a run's log is written to object storage, when
`PAPERCLIP_RUN_LOG_BACKGROUND_FLUSH_MS` is set (fork). See
[Runs that nobody watches](run-evidence-storage.md#runs-that-nobody-watches-fork).

## Catch-up and ordering

Consumers install their event listener before advertising interest. After the
latest subscription is acknowledged they read canonical history, merging it with
events that arrive during the read. Native events deduplicate by run sequence;
legacy logs also track log identity and persisted byte offsets. Streamed rows
never advance the persisted-history cursor. A second sequence gap observed during
an in-flight read remains pending until history covers it.

Compact conversation history intentionally excludes tool and reasoning rows.
After a complete filtered scan, its coverage includes the committed sequence known
before that read began, even when no matching conversation row has that sequence.
This settles excluded activity without recurring reads or downloading the full
event stream. A later notification cannot be covered by an older in-flight scan;
its catch-up must still recover any intervening conversation rows.

For completed replies, Inline reasoning uses a separate `view=reasoning` read on
the run-events route for visible runs whose work preview has a reasoning mark.
The preview never contains reasoning text. The read uses the same authorization
and redaction as other event reads and returns only reasoning starts and
completions. It does not open tool activity or fetch logs.

Native publication signals carry a committed sequence without a PRP body. They
trigger a canonical read through that sequence, including consecutive signals,
and never enter the transcript merge. A delayed signal cannot replace complete
text. Signals that arrive during an older read remain pending until history
covers them. This adds event-driven reads for payload-free notifications, not a
recurring poll or a recovery-checkpoint write.

Live catch-up refreshes only the affected run. Each run has at most one history
read in flight and one retry timer. Terminal notifications during a read coalesce
into one subsequent read. A busy run cannot cancel a sibling's paginated history.
This applies to both native commit signals and truncated legacy log chunks.
If subscription acknowledgement aborts Agent Detail's first history request,
negotiated recovery still drains the saved live tail without waiting for another
source event. Its first page initializes the manual history cursor; subsequent
catch-up pages use the independent recovery cursor. A completed run that was
never live retains manual pagination.

Agent Detail also refreshes its event history and shell log independently. A
signal for one cannot abort the other's page or advance its persisted cursor;
terminal notifications queue a follow-up for each active reader.

Catch-up runs on subscription, reconnect, show, explicit resynchronization, gaps,
and terminal status. Task transcript catch-up drains pending pages. Failed reads retry even
when the socket remains connected. After successful negotiated catch-up there
are no recurring transcript reads. Historical agent-detail logs retain their
existing explicit pagination. Agent Detail event history also reads at most one
1,000-row page automatically; a full page exposes **Load more events** and pauses
automatic history reads until the user requests the next page. Full live events
continue to arrive. Live retention keeps the opening 200 events (including the
invocation card) plus the latest 2,000, including through terminal transition.
Completed runs retain explicitly requested history. Initial and paginated read
failures remain visible, preserve loaded rows, and offer **Retry events**. Older clients and servers
retain fallback polling when no explicit event page is waiting.

## Backpressure

Each connection retains at most 1,000 queued items and 1 MiB across queued payloads
and socket buffering. Authorization that is still in flight counts toward the
queue. Interests are checked again after asynchronous authorization. Incoming
interest messages have a 64 KiB transport limit and at most 1,000 run IDs.

Overflow discards pending delivery work, invalidates in-flight results, and sends
`live.resync` with the affected revision. The browser replaces its interests and
catches up after the new acknowledgement. It also refreshes active application
queries because overflow can drop lifecycle messages. Persistent congestion
closes the socket with code 1013 after five seconds; this timer exists only while
congestion is pending. An older client is closed on overflow so its normal
reconnect path can catch up.

A new interest acknowledgement does not cancel the congestion deadline while an
old authorization or decoration read remains in flight. If that read settles,
the connection may recover; if it remains stalled, the original deadline closes
the socket even without another source event.

The server does not persist a browser-specific event backlog. Canonical history
is the recovery source. Execution continues whether there are zero viewers or
many viewers.

## Cross-process delivery

With `PAPERCLIP_CROSS_PROCESS_WORK=true` outside volume-free mode, company
WebSockets receive events from the shared PostgreSQL listener. API and
controller processes both publish and receive the same committed stream. This
does not grant run ownership to API processes. With the switch unset, sockets
use the in-process emitter and activity IDs are generated by the database as
before. Volume-free deployment notifications do not change.

During normal operation, a busy publisher sends at most one event-batch commit
per 100 ms, using at most 32 notifications in that commit. Each JSON item is bounded to 7,000 bytes after
escaping. The receiver reads referenced activity and run-event rows with one
company-scoped statement per batch when local sockets need those rows. Status
transitions and other frames without an immutable source travel inline. The
same statement reads each transition's run status, and the receiver drops a
transition that a later committed one has already replaced, so batches from two
processes arriving out of order cannot show a stopped run as running again. A frame
that exceeds one item is split into ordered chunks in the same commit when it
fits within the batch bound. Socket authorization and redaction still run at
delivery time.

Each company's events are delivered in order, independently of other companies.
The batch statement runs read-only with a two-second statement timeout, and at
most two run at once. A read that fails or times out asks only that batch's
companies to catch up; another company's later batch does not wait for it.

On orderly shutdown, publishers stop taking new events and flush queued batches
before closing their database connections. Publishers announce their presence
every five seconds and announce departure only after a successful flush. A live
batch also confirms the publisher is present. Presence announcements are not
admitted work: they do not change the idle-work generation, so a publisher with
nothing to send cannot invalidate an idle inspection or backup checkpoint.
Queued publications remain tracked work. If an observed publisher stops
sending both for 15 seconds without announcing departure, surviving servers
request catch-up on their next five-second check, even if no event follows the
loss.

With background log writes enabled, a single write can release more than the ordinary
queue holds. The publisher pulls those pieces directly into the same wire batches,
alternating companies and runs with a FIFO per run inside each company. Later log pieces and run
status stay behind that run's tail. Normally a batch takes about 64 KiB of encoded
log traffic, subject to the packet limit. Above 1 MiB on one run, its next committed
native input can pause for up to one second for the queue to fall below half that
size. A watch, Stop or shutdown releases this pause. On shutdown the publisher
paces the remaining batches within its existing five-second deadline. Network
failure, an expired deadline and receiver or socket congestion can still cause loss.

PostgreSQL notifications are not a durable replay log. A publisher discards its
ordinary backlog at 4,000 events or 1 MiB. Log chunks, tool progress, last-output times
and plain `assistant` or `item.delta` rows alone do not require a workspace
refresh. As before, no recovery path restores a lost transcript chunk to an
open live view. Zero gaps does not mean nothing was lost. A later history
read can still show output that was saved.

A native `prpEvent` can reveal the run's runtime mode. The first event a tab
sees for an issue and run triggers a context usage read. Both count as state,
even for text deltas. So do plugin activations, connection and startup receipts,
and all other run event types. A lost state change queues a gap for its company.
Subsequent overflows retain the unpublished gap. A publisher reports the loss
with counts and sizes, not event contents. Older receivers treat a scoped gap
as an unknown packet and recover broadly. Legacy gaps, unrepresentable scopes,
missing batches, listener reconnects, publisher loss and receiver backlog still
request broad recovery from authorized reads. Enable this mode only with a
trusted database: roles that can listen on the database can see
inline notification payloads. Server logs never carry them: transport failures
log only a PostgreSQL or driver error code, and work-signal debugging of these
topics reports item counts and bytes, not items.

## Verification

### Cross-process queue overflow

Regression setup: use three publishers and one API receiver on one disposable
PostgreSQL database. Open a visible primary chat without a plan or live run in
one company and a second visible chat in another. Publish only log events for
the first company. Each publisher sends eight 8 KiB chunks every 250 ms. For
70 seconds, change the first publisher's interval to 30 ms, then restore it.
Count the gap entries, WebSocket resyncs and plan GETs on both pages. The
original run on `a3abff9e26` produced 67 gaps and refreshed both companies,
although neither lost a state change. No socket reconnect was needed.

The PostgreSQL integration check crosses the same limit in one burst. It also
loses a comment notification before two consecutive overflows and checks that
only its company refreshes. A gap from a publisher that does not identify the
lost companies must still refresh every subscriber.

The delivery tests cover legacy compatibility, authorization/redaction, revoked
access, interest changes during authorization, item and byte bounds, and the
congestion deadline. Browser-hook tests cover reference counting, acknowledgement
races, history/live ordering, failed reads, hide/show, company changes, terminal
catch-up, and zero recurring reads after negotiation.

Run the native browser journey with
`pnpm exec playwright test --config tests/e2e/playwright-transcript-delivery.config.ts`.
It uses the production runner and the existing deterministic Codex app-server
fixture. It creates a task through the current composer, opens two views, verifies
zero recurring transcript reads during settled streaming, changes companies,
disconnects the presentation socket, and checks terminal output after reload.
The fixture pins provider selection through the existing acceptance-only loader;
it does not contact a real model or add a production admission option.

The legacy journey is
`pnpm exec playwright test --config tests/e2e/playwright.config.ts agent-chat-sessions.spec.ts --grep 'chat first open'`.
Both use a disposable server and can use an explicitly supplied disposable
`DATABASE_URL` when local embedded Postgres is unavailable. Browser fixtures
establish delivery behavior, not native-provider or hosted-upgrade qualification.

`server/src/__tests__/live-events-run-read.test.ts` publishes 200 transcript
events in one burst against PostgreSQL. It requires every event in order, at most
40 statements where separate reads issued 1,401, and no delivery after the grant
is revoked.

`server/src/realtime/live-event-delivery.cost.test.ts` compares identical output
with zero interests, one viewer, three browser connections, and simulated socket
congestion. Set `PAPERCLIP_LIVE_DELIVERY_COST_REPORT` to retain its JSON report.
This measures the in-process presentation boundary, not production network or
database cost. CPU, heap deltas, and latency are diagnostic measurements, not
performance assertions. Current acceptance evidence lives in
`doc/plans/2026-10-22-hot-upgrade-qualification.md`.

Agent Detail's event log also treats notifications without a message or payload as
commit signals. It retains saved event details when a delayed signal arrives and
requests canonical history for a signal not yet covered by its persisted cursor,
including consecutive sequences. Complete live rows still merge directly without
recurring history reads. Both development and production page variants use this
behavior; their regressions fail on the preceding merge and pass after the fix.

## Recovery reads and plugin delivery

Resynchronization can also discard lifecycle events used by application lists.
Those views refresh after the replacement interest acknowledgement, when the
server has resumed delivery. An older in-flight query cannot satisfy that
boundary. One follow-up waits for it without cancelling the useful older read.
The follow-up checks the current company, connection, visibility and query cache
identity. Ordinary interest acknowledgements add no application refresh.

The five-second delivery deadline also covers an authorization, redaction or
decoration read that stalls before a queue reaches its bounds. Ping traffic and
interest revisions cannot reset that deadline. Closing disposes queued work and
rejects late results; the one already-started dependency read may still finish.
A legacy browser retains its existing skip-and-poll handling of a rejected read.
Transcript and activity events skip toast decoration and its business lookup.

Plugin run notifications share the bounded queue and canonical structural,
current-user and registered-secret redaction after their existing scope checks.
This work belongs to the active recipient, never the producer. Plugins do not
poll canonical history. Any failed delivery, backlog closure or subscription
timeout sends one content-free stream error and removes the subscription.
Disposal suppresses late notifications and new lookups. The error ends plugin
delivery without changing the underlying execution or recorded run status.

Explanatory code comments introduced by this slice are kept in this document,
as required by the contribution guide. Vitest environment and scoped lint
directives remain because they configure test execution and analysis.
