# Board UI internals

Browser-side behavior: the saved read cache, write and connection recovery, startup, and bundled fonts.

## UI Fonts And Screenshots

The board UI ships its own sans-serif webfont assets in `ui/public/fonts/`.
`ui/src/index.css` declares Inter v4.1 variable regular and italic faces and wires
the Tailwind `font-sans` token to those bundled files before system fallbacks.
Linux screenshot or Storybook capture jobs should not install host Inter packages
or inject external font CSS to make Paperclip text render correctly.

Font assets live in Vite's public directory so `pnpm --filter @paperclipai/ui build`
emits them under `ui/dist/fonts/`. The server package copies the same output into
`server/ui-dist/fonts/` through `scripts/prepare-server-ui-dist.sh`.

## Recent task ordering

The streamlined sidebar keeps recent task candidates per company and account in browser
storage. A task appears only after the authenticated navigation summary confirms
personal participation using the same rule as Mine: manual creation, human assignment,
a direct comment, a meaningful audited action, or a live request addressed to the viewer.
Routine ownership, connected-account provenance and read-only visits do not qualify.
Inbox archive is independent of this personal history. Readable children remain
contextual navigation beneath a qualifying parent.

Local human actions advance recency. Passive visits and background title, status
and readiness refreshes preserve the recorded time and never promote a task.
New passive candidates enter below existing history without using server update
time. A successful sidebar rename records explicit local human activity.
Activity-only reorderings wait for one second without further activity changes;
new and removed tasks appear immediately. Titles, status, and live indicators stay
current during that delay.

The sidebar validates saved candidates with company/account-scoped summary queries,
using bounded parallel chunks for long histories. Viewer participation and unread
facts are session data and are never trusted from browser storage. Passive refreshes do not fetch
full task details or inspect workspaces. Successful omissions remove unavailable
tasks and nonparticipants; failed batch reads retain saved history and any
previously confirmed session state, including after a change to the candidate batch.
These confirmed facts never cross account or company scopes. Unverified history
stays out of the visible list and does not affect the activity reorder delay.
Existing full-detail cache data
can update an entry only after the current account's summary confirms access.
The first healthy live subscription reconciles domain data without re-fetching
session and health; reconnects and visibility recovery retain full reconciliation.

## Authenticated board startup

`GET /api/auth/get-session` can include an optional `boardBootstrap` for the same
authenticated session or Cloud tenant actor. It contains accessible company
snapshots and the existing current-board-access projection. Directory visibility
through instance admin alone does not add accessible companies. The ordinary
session schema stays compatible with clients that ignore this projection.

The browser seeds account-keyed navigation and board-access queries from this
response, avoiding two serial startup reads. Normal company/access readers still
own invalidation and refresh. A new successful session snapshot replaces older
cached membership/access for a returning account once; later ordinary reads and
mutations can update those queries. Missing, malformed, or failed optional bootstrap
falls back to those readers; a failed session does not become an anonymous cache
entry. Local trusted startup keeps its existing synthetic `local-board` principal.

## Browser write recovery

Use `useDurableAutosave` for replayable field updates and `useDurableSubmit` for
user submissions that have an idempotent server contract. Bind queued jobs to
the original task and save callback. A task switch must not retarget pending work.
Keep the original creation key when a restored draft needs its attachments again;
attachment selection order does not create a new request. Document and decision
writes with an uncertain response verify the saved result before reporting failure.
Verification reads can themselves need retry. Conflicts and permanent failures
must reach the caller. Once automatic attempts stop, show **Resend now** instead
of promising another automatic attempt. See the hook, document, task creation and
connected-task banner tests for these contracts.

Inline editors preserve typing through the first owner lookup and remount after
a known draft owner changes. Connected-channel sends use
account-scoped storage and publication queries; retries and receipts retain the
original account generation. Returning to that account restores its saved send
for an explicit same-key retry. Earlier unowned channel receipts are preserved
without revealing or replaying their text. They require inspecting Activity
before a new send because their original sender cannot be established safely.
After checking Activity, a person can explicitly discard the unowned browser
record to start a fresh update. This never replays the old text or cancels an
already accepted publication; storage failures keep the hold in place.

Task-creation drafts and recovery state are account-scoped. A known account
change remounts the dialog, clears staged in-memory files and stops old creates
before any subsequent upload. An interrupted account-bound request stays pending
under its original key; it is never relabelled as a provider refusal. Legacy
unowned form drafts remain in browser storage but are not restored into another
account. Storybook fixtures seed the same account-specific keys.

New-task submissions use `useBackgroundSubmitQueue` around `useDurableSubmit`.
The account-scoped queue retains each request's original key and draft snapshot
before the composer closes. The worker sends requests in order. A request with an
uncertain receipt retains its key; a rejection restores the submitted draft or
offers a retry beside a newer draft. Submitted files use separate IndexedDB keys
for the account, company, and request, so finishing an older save cannot remove
newer files. Each submitted request has its own local-storage entry. A write or
receipt in one tab cannot replace another tab's queued requests. Legacy queue
arrays migrate to separate entries before the shared array is removed. Legacy
single-request recovery records remain readable.

New-task staged file bytes are stored in IndexedDB for the account and company.
Writes merge the selected files with the current saved list in one read/write
transaction. Removal and successful creation delete only the files that the
mounted draft removed. Other open tabs keep their saved files across reloads.

Successful pending-record writes have the same readable size range as browser
storage. In particular, a large task description cannot silently drop its
creation key on reload. Reselected text documents recover their original
file-to-document-key mapping before fingerprint comparison and upload.
Document editors remount on subject changes, and a message attempt settles only
once when a server receipt races its HTTP retry. Startup autosaves bind to the
first resolved account; a later known-account change still cancels old work.
Account-bound status changes and decisions also wait for the first lookup rather
than rejecting an action made while it loads. Waiting work starts a bounded retry
of a failed session lookup; exhaustion reaches the original error callback instead
of leaving the operation pending. Removing that session scope cancels its lookup
work. Account cancellation after an uncertain POST keeps the original request key.
Comment retries check the original
account generation at the click and again immediately before their POST, including
after optimistic cache cancellation or conversation creation. A retained accepted
comment returns its existing receipt before the route can reopen a completed task.
`server/src/services/issue-comment-receipt.ts` completes reference and activity
records for keyed board comments. It locks the same-company task before its
comment, matching task and company deletion, comment removal and tombstoning. It repairs references and
inserts a missing activity record in one
transaction, and publishes after commit. The task uses `FOR NO KEY UPDATE` so
concurrent comments can reference each other without blocking foreign-key checks. Both the initial send and a retained
receipt use this owner so concurrent completion cannot duplicate the activity.
Large comment request records use the same readable range as successful writes,
including JSON-escaped bodies. Account changes retire only the original optimistic
echo and cannot apply its rollback to the next account.

## Browser realtime connection recovery

If a browser cannot construct a WebSocket, the live-update and run transcript
clients use their disconnected retry paths. While the company event stream is
disconnected, visible active queries refresh every 15 seconds. This fallback
stops when the socket opens, the tab is hidden, or the provider unmounts. A
reconnected socket also refreshes visible queries to recover missed events.
Run log views retain their existing HTTP polling fallback.

## Company context during hot reload

The company React context retains only its object identity in Vite's per-module
`hot.data`. Provider values remain in the mounted React tree and keep their normal
account scope. This lets a refreshed consumer read a provider from the preceding
module version. Production builds do not use the development cache.

Run `pnpm test:e2e:browser-context` to test this with real Vite modules and
Chromium. The test starts its own loopback Vite server and mocks API responses;
it needs no running Paperclip instance or provider credentials. The same spec lives
in the default `test:e2e` discovery tree, so the existing Chrome CI shards run it
on pull requests.

## Read resilience during deploys

Read surfaces use `useQueryView` and `QueryErrorState`. Transient refetch failures keep loaded data visible. An initial outage keeps a quiet placeholder until recovery. Authorization, missing resources and validation failures still show readable errors. Exhausted first reads on a reachable server offer Retry, including task filters and hierarchy reads. Health probes and the socket own app-wide recovery; a successful component load may be an older in-flight response or a local no-op. Sensitive manual reads use `useResilientFetch`; browser viewer URLs and pairing previews remain in component memory and never enter a shared cache.

Run `node scripts/check-query-error-rendering.mjs`. The guard now enforces across `ui/src`, including multiline expressions, and CI runs it as a policy check. Its small allowlist covers standalone preview/performance fixtures, transcript protocol result flags, and the existing account-resolution and Copilot discovery retry owners. These are not ordinary read-error renders. Additions require a specific reason; do not allowlist a page to hide an outage regression.

The browser saves a small read cache in `paperclip:query-cache:v1:*` local storage records. It contains session display identity, health and shell preferences, company and sidebar data, agent/project lists, plugin UI contribution metadata, the first inbox page (including up to 100 rows per legacy Inbox query), and up to 20 recently opened tasks. Records belong to one user and company, expire 24 hours after each read, and are discarded when the build changes. Normal in-memory query garbage collection does not erase saved recent tasks or extend their expiry. Builds without a source commit stamp skip read-cache hydration and persistence, but still revoke and clear saved reads on sign-out. Plugin contributions use the existing instance-wide query inside the user's root record. Session tokens, bootstrap payloads, documents, comments, browser viewer capabilities, pairing data, other queries and mutations are excluded, with one exception for the saved recent tasks below. Task content in this allowlist remains on the browser until expiry or sign-out; use the normal sign-out action to clear it across tabs.

The first chat frame of each saved recent task is also saved, so a hard load of a task the user opened before shows its conversation before any server response. The owner approved saving recent comments for this on 2026-11-14. The saved reads are only the ones that first frame waits for: the recent comments window (at most 50 comments, the newest ones), their input facts, recent activity, the recent run window, interactions, attachment metadata (never file contents), live and active runs, work products and the plan document. They follow the 20-task limit and are stored in the task's own user and company record. The limit keeps the tasks the user opened first, newest first; the time each saved task was last opened is saved with the record, so tasks that a list or Recents only preloaded never push out tasks the user opened. Each task's saved chat is limited to 192 KiB and all saved chat to 1 MiB, newest tasks first. A record that storage refuses is saved again without its chat, so saved chat never displaces the rest of the cache. The other field exclusions (tokens, credentials, environment values and the like) still apply. Saved chat expires 24 hours after it was read, like every other entry. A 401 or 403 on the task or on any of its chat reads, or a 404 on the task or its comments, removes the task and its saved chat from memory and storage at once. A 404 on a plan, run or work-product read does not, because it does not mean the task is gone (a task without a plan answers 404). Restored reads are shown immediately and revalidated through the page's chat bootstrap; its answer replaces them, and they never replace newer data already in the page. Account changes also detach pending shared GETs so a new user cannot join the previous user’s private reads. Editors that need fields excluded from the display cache, including bulk agent settings, fetch complete current data before opening.

An agent chat's last screen is saved apart from the read cache, in `paperclip:last-screen:v1:<address>` local storage records, so that its text can stand there while the chat is still loading. A record is plain data: the lines of text, their places and looks, the outline of the boxes around them, and the six facts it was saved under (person, company, agent, conversation, may read, and the sign-in). `ui/src/lib/last-screen.fork.ts` copies it from a closed list of elements, by name, when the thread is still at its newest message and when the page is left. It measures only the visible lines of long paragraphs, using character positions to find the edges. It leaves out messages still being sent and messages that wait for the person, for example with “Send now” after Stop, because the picture would lose the line under them and they would look sent. A message that the server already has, and that only waits for the agent, stays in. It never copies an agent's reasoning, tool calls, the details that open under a reply, unsent drafts or choices, or any card but a plain question. A question's card says itself, in `data-question-touched`, whether anything in it is chosen or typed yet; from then on only its empty box is copied. A second after a press in the card the thread is read again, while it is in view. A page that is left sooner saves its last reading: without the card's words once something in it is chosen or typed, and after a mere Skip or Next with the question that stood there before. An answered question is a sent message, and is copied like one.

An inline script (`last-screen-early.fork.ts`) asks `GET /api/companies/by-prefix/{prefix}/chats/{agent}/facts` before anything of the chat is read, and draws the record, as text, only if this opening's answer names the same six facts and the record is young enough at that moment. The app asks again when the chat stands there and saves only if both answers are equal and nobody signed out or in meanwhile. (A chat opened inside the app is asked about twice too, but the first time after the page has begun to read it.) It asks once more before it saves again when that answer is an hour old, when the browser gives back a page it had kept or frozen, when the live line was down and is back, and when the chat was refused in any tab. For refusals it asks at most once a minute, however many come. Without a yes it waits a minute before it asks again. Leaving the page or the address, and a sign-out, cancel a question under way.

A refusal, by this answer or by the app's own reads, deletes the record and is noted in `paperclip:last-screen-refused`: no tab saves that chat again on a yes from before. A chat has two addresses, its agent's id and name. Every record and every yes holds both, and the chat's id, so a refusal at one address counts for the other too. The note holds fifty entries; when all of them are newer than a yes, that yes doesn't count either. A browser tells a tab only between its tasks what another tab has written, so a busy tab may save once more on a yes from before. Every look through the records therefore also deletes those that are older than a refusal or a sign-out noted since, or than the list of companies, which is written anew after every sign-in and when it changes. Every open tab looks as soon as it hears of one. A noted time that is still to come doesn't count, because the clock was ahead then. A full storage may not take the note. Then `paperclip:last-screen-companies` is removed, which always works, and ends every yes from before, also once it is written again; without that entry no record and no note stands. With nobody signed in nothing is noted. The ten seconds run to the draw: even a timely answer that expires while the page is loading deletes the original record, not a newer one. "Nobody is signed in", as the answer to this question or to any read of the app's, and the click on "Sign out" delete all of them, and end drawing and saving in every tab. Each read of the person's companies deletes the records of all others. So do another window width or theme, another sign-in, and age: every page load and, in an open tab, every five minutes by the time of day and on each return, anything older than 23 hours and 50 minutes goes, and so does a record that can't be read. The inline script starts that cleanup even if the app never starts. It compares the time of day every ten seconds, because a computer that wakes with the tab in view sends the page no event. A browser that is closed deletes nothing until its next page load, which deletes first and draws after. Deleting makes a record unreadable for pages; the browser can keep the bytes in its own files for a time that no page controls. At most ten records are kept, each at most 48 KiB. A record outlives a new build on purpose. A page without a build's stamp saves none. All of this is off until an operator sets `PAPERCLIP_CHAT_LAST_SCREEN=on`. Without that word the server answers everybody as if nobody were signed in, and every page carries `<meta name="paperclip-last-screen" content="off">`: either deletes all records.

While the picture stands there, `<html data-last-screen>` hides the app's own loading pages. While the app loads, the picture stands in the thread, in a shadow tree of its own (the style sheet's `:has()` rules would otherwise restyle the whole page each time it comes or goes), can't be pressed or focused, and goes when the page is hidden or left, so it is never in a page kept for Back. In the frame that shows the chat, the card and the message box are the app's; over the messages the picture stays until every row stands where it stood, or for about 1.5 seconds; a busy page takes it away a little later. It goes at once when a message was added or taken back.

Restored identity permits cached display only. Restored inline task drafts compare their saved base with a fresh field read before each replay; conflicting edits stay in the editor for review. Account-bound writes wait for a fresh server session and are cancelled if its user changes. A definitive session denial removes saved account reads. Service-worker updates reload hidden tabs only after connectivity is online and mutations, durable sends and autosaves have settled. Durable queues synchronously report each unresolved operation, including the intervals between online rate-limit retries. Sign-out revocation also works on plain-HTTP installs without `crypto.randomUUID`.

The read cache also retains up to 100 learned link previews for the current user
and accessible companies, including unavailable results. Reloading restores the
last known PR status without a provider request. Preview timestamps keep their
original age: hover or keyboard focus reuses a fresh result and refreshes a stale
one. Stale status stays visible until then. Preview retention uses the same
24-hour expiry, build boundary, membership checks, and sign-out cleanup as other
saved reads. It does not add polling or fetch every PR on page load.

Embedded plan documents and preview work products are stripped from saved payloads. A denied task clears its UUID and identifier projections. Sign-out revocation markers contain no task content and remain after sign-out to reject stale records and delayed writes from older tabs. Session responses started before revocation cannot restore those reads, even before the storage event reaches the other tab.

Cached agents retain only safe adapter display fields and an empty runtime configuration. Their configuration objects remain present for existing display consumers; provider credentials and environment values are excluded.

A restored task shows its header and properties while uncached history is still loading. History is not persisted, and its normal placeholder remains until reads recover. The header stays visible across recovery.

Query-cache cleanup snapshots storage keys before deletion because native storage can reorder them as records are removed. Flush cleanup affects only its owning account and yields if another account becomes active.

Run `pnpm exec playwright test -c tests/e2e/playwright.config.ts tests/e2e/disconnect-resilience.spec.ts` for the built-UI outage regressions. The suite uses fresh isolated local data, 20-second API interceptions, and a controlled sign-out session response. It covers retained tasks, comment and document recovery, queued-comment reloads, cached settings/sidebar/task reads, legacy Inbox reloads, real error status handling and sign-out clearing across several company records. The existing CI e2e shards discover it automatically. A real hosted restart or deploy remains a separate acceptance check.

## Task Files panel navigation

The task Files panel reports browse state only when its values change. File and
folder URL updates apply only on the current task path; a stale panel must not
undo a sidebar navigation.
