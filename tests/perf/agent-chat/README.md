# Long-running agent chats

`agent-chat-startup.spec.ts` drives the real standing-chat route with a retained
600-message, 300-run synthetic conversation. Completed runs have valid native
assistant events; there are no model calls. It verifies recent-only startup,
one backward page per upward gesture, delayed/error recovery, an unobscured latest reply, retained rows and
drafts, Back, older links, one saved live message, and sending before the first upward scroll. The send check uses separate retained fixture files per browser project so queued board input cannot alter the main history dataset. The live-message check posts one reply with a temporary key for the fixture agent, then tries to revoke it. If the creation response is lost, the spec looks up the key by its unique name. It reports a failed revoke. It starts no agent execution. Delayed inline images verify both following the latest reply and retaining an unpinned reading anchor. Additional checks keep message paging available during a receipts outage and verify that successive pages request each newly revealed metadata id once and avoid rereading previously hydrated terminal streams. Native stream recovery still refreshes on retry, resume, mode change, or reconnect. The disposable board user dismisses the current optional announcement before the journeys.

Use a disposable loopback instance in `local_trusted` mode with Agent Chat enabled;
the spec does not sign in. The first seed needs the instance's PostgreSQL URL: a
loopback host, a database name ending in `_test`, and no query or fragment. The
database clients read `host`, `database` and other settings from the query. The
spec checks any supplied URL before it changes server settings, even with a saved
chat. Verify that the server uses the same disposable database. The URL check
cannot verify the server's configuration:

```sh
PAPERCLIP_ISSUE_PERF_BASE_URL=http://127.0.0.1:3221 \
PAPERCLIP_CHAT_PERF_DATABASE_URL=postgres://paperclip@127.0.0.1:55503/fast_chat_preview_test \
  pnpm exec playwright test --config tests/perf/agent-chat/playwright.config.ts
```

The recipe enables Streamlined UI and the disposable board user's Coordinator
preference. It creates isolated fixture records through the API and database;
never point it at a shared instance. The fixture is retained at
`test-results/agent-chat/fixture-600.json`. Override
`PAPERCLIP_CHAT_PERF_SEED_FILE` to reuse an existing matching fixture; retained
fixtures need no database connection for browser journeys.
`PAPERCLIP_CHAT_PERF_MESSAGES=6000` creates a larger fixture for the same assertions.
The rig blocks service workers so fixture responses are intercepted deterministically and build-update reloads cannot change the selected UI artifact. The ordinary local prototype keeps the normal service worker enabled.
The rig runs the same journeys on desktop and mobile. Use `--project=desktop`
for the smaller iteration loop, then run both projects before handoff.

`PAPERCLIP_TASK_COLD_OPEN_DATABASE_URL` lets the focused server suite reuse a
separate disposable loopback database ending in `_test`; it applies migrations
and retains randomly scoped fixture records until that database is discarded.
The normal CI path still uses the embedded PostgreSQL helper.

Measure startup latency separately from these assertions: use matched production
builds, the same retained fixture and server, alternate baseline/candidate order,
and stop this task's builds and suites during timing samples. Readiness is the
visible recent conversation at its intended position with an editable composer,
not the loading shell. Retain per-frame geometry and server timings alongside
sample medians/ranges; do not treat fewer transcript requests as latency proof.

Terminal native transcripts read during a visit are retained in the application's
query cache by company, run, status and projection. A cached return can reveal
those rows immediately while the normal cursor-based catch-up read runs in the
background. Live runs and uncached projections still wait for hydration. Cache
reuse does not remove reconnect or retry reads. Return navigation also exercises
cached question editors: a scroll event queued before their layout grows must
retain bottom-follow, while an upward gesture and Back reading anchors still win.
Mounted rows survive query-cache eviction. Expanding a cached preview restores
the full projection before catch-up, including older rows and late events.

### Local comparison, 2026-11-06

Compared baseline `523818ea9bf81f96abf4e6b73e81c2ce87518c07` with the
terminal-history cache and scroll-event fix using production assets, Chromium
151.0.7922.34, a 1440×900 viewport and the same retained 600-message/300-run
fixture (with the rig's saved live replies). Five alternating pairs per profile;
no CPU throttling, profiling, builds or this task's test suites during samples.
Other worktrees remained active on the shared host. Browser contexts had fresh
HTTP/application caches for direct opens; in-app entry started from a freshly
loaded task collection; return reused that visit's application cache.

Times are median milliseconds, with min–max in parentheses. Readiness means a
revealed conversation at the bottom with an editable composer.

| Network | Journey | Baseline | Candidate | Median paired saving |
| --- | --- | --- | --- | --- |
| Loopback | Direct open | 439 (420–489) | 425 (409–474) | 10 |
| Loopback | In-app entry | 277 (268–284) | 279 (271–285) | −3 |
| Loopback | Cached return | 115 (106–120) | 118 (113–120) | −4 |
| 150 ms latency | Direct open | 3586 (3573–3597) | 3575 (3418–3595) | 10 |
| 150 ms latency | In-app entry | 1956 (1930–1959) | 1958 (1955–1961) | −4 |
| 150 ms latency | Cached return | 547 (538–553) | 131 (120–137) | 416 |

Only the slower-network cached return establishes a reliable speed improvement:
all five paired deltas are positive. Direct opens and uncached navigation remain
unchanged. The unchanged server's issue-read timing medians were 18.2 vs 16.9 ms
on the latency profile (20 reads per variant). Baseline and candidate entry assets
were `index-8fGouAl3.js` and `index-BVkn60XK.js`. This is local synthetic proof,
not a claim about deployed staging latency. The cached-question reproduction went
from a persistent 198-pixel bottom gap to zero.

The chat's pending task questions use the attention service's scoped question
projection. It keeps current access, audience, dismissal, queue, snooze and archive
rules without constructing the company feed. Ranks are relative to the returned
questions. Seeded queue membership checks use bounded batches on both scoped
questions and the company feed. New memberships keep their existing audit path.
The first reveal still waits for these cards so their arrival does not move an
already visible conversation.

Compare the full service against a pinned commit before this optimization:

```sh
pnpm --filter @paperclipai/server exec tsx ../scripts/benchmark-chat-questions.ts \
  --baseline-ref=909e29dd07 --unrelated=1000
```

The benchmark creates a disposable PostgreSQL database with two relevant tasks
and the requested number of unrelated blocked tasks and questions. It alternates
five baseline/candidate pairs for chat questions and the company badge summary,
compares all returned fields except contextual rank and the generated timestamp,
counts SQL calls and captures the actual interaction query plans.
`PAPERCLIP_CHAT_QUESTIONS_TEST_DATABASE_URL` can reuse a dedicated database ending
in `_test`. `PAPERCLIP_COORDINATOR_HANDOFF_TEST_DATABASE_URL` provides the same
option for the canonical handoff service tests. These paths retain synthetic
fixtures when an external test database is used.

## Open timer

`open-timer.mjs` times opening the standing chat on two or more production UI
builds behind one disposable loopback server. It is opt-in. It writes one JSON
line per measured open to stdout and paired comparisons and totals to stderr.
Use only synthetic data, a disposable loopback database and a test board session.
The timer inserts chat rows and types and removes a character. It never submits
an edit, starts an agent run or calls a model.

You need Google Chrome, and an empty PostgreSQL database on this machine whose name
ends in `_test`. Run every command from the repository root. Discard the server,
the database, the server home and the cookie jar after the comparison.

1. Install the dependencies in each checkout you use:
   `pnpm install --frozen-lockfile && pnpm --filter @paperclipai/plugin-sdk ensure-build-deps`.
2. Build each revision's UI from a clean checkout of that commit, into its own
   directory, before you start the server. These limits (one CPU, a 1500 MB heap)
   are for a machine with 4 GB of memory:

```sh
(cd ui && NODE_OPTIONS=--max-old-space-size=1500 PAPERCLIP_BUILD_COMMIT=<sha> \
  taskset -c 0 ./node_modules/.bin/vite build --outDir /abs/dist-<sha>)
```

   Identity is the SHA-256 of `index.html`, not the entry script. On the build
   and served document the timer ignores only the contents of the three marked
   blocks the server replaces (`PAPERCLIP_FAVICON`, `PAPERCLIP_RUNTIME_BRANDING`,
   `PAPERCLIP_OPEN_GRAPH`); on the response it also removes the server's CSP
   nonce meta insertion. A single preload line distinguishes two builds even
   with identical JavaScript. Use unique names. The timer rejects builds with
   indistinguishable documents before writing rows.
3. Point `server/ui-dist` at the base build. The server reads `index.html` per
   request and `/assets/` names are hashed, so the timer switches builds by moving
   this link, without a restart. The page's `paperclip-build-commit` meta tag names
   the server's commit, not the UI build, so it does not identify the UI. Set
   `DB_URL` to the empty database's plain loopback URL, then start the server:

```sh
ln -sfn /abs/dist-<base sha> server/ui-dist
mkdir -p /tmp/perf-home
(cd server && env -i PATH="$PATH" HOME=/tmp/perf-home PAPERCLIP_HOME=/tmp/perf-home PAPERCLIP_INSTANCE_ID=perf \
  NODE_ENV=production PORT=3199 SERVE_UI=true PAPERCLIP_BIND=loopback PAPERCLIP_PUBLIC_URL=http://127.0.0.1:3199 \
  PAPERCLIP_DEPLOYMENT_MODE=authenticated PAPERCLIP_DEPLOYMENT_EXPOSURE=private PAPERCLIP_OPEN_ON_LISTEN=false \
  PAPERCLIP_MIGRATION_PROMPT=never PAPERCLIP_MIGRATION_AUTO_APPLY=true DATABASE_URL="$DB_URL" \
  BETTER_AUTH_SECRET="$(openssl rand -hex 32)" PAPERCLIP_AGENT_JWT_SECRET="$(openssl rand -hex 32)" \
  PAPERCLIP_TOOL_ACTION_SIGNING_SECRET="$(openssl rand -hex 32)" \
  taskset -c 0 ./node_modules/.bin/tsx src/index.ts)
```

4. When `http://127.0.0.1:3199/api/health` answers, seed the chat in a second
   shell with the same `DB_URL`:

```sh
PAPERCLIP_ISSUE_PERF_BASE_URL=http://127.0.0.1:3199 PAPERCLIP_CHAT_PERF_DATABASE_URL="$DB_URL" \
PAPERCLIP_OPEN_TIMER_COOKIE_JAR=/tmp/board.jar \
  server/node_modules/.bin/tsx tests/perf/agent-chat/seed-chat.ts
```

   `seed-chat.ts` checks the database URL, server origin and presence of the cookie
   jar setting before sign-up. It signs up one test user, makes that user an
   admin of this server in the database, and writes the same fixture as the spec
   (`test-results/agent-chat/fixture-600.json`). It saves the user's session in the
   cookie jar, readable by you only, and prints the chat path. It works once per
   database, because the test user can sign up only once. The command checks the
   message count and reads the seed file after it changes the server. It writes
   the cookie jar last.
5. Run the timer, with the base build first:

```sh
PAPERCLIP_OPEN_TIMER_ORIGIN=http://127.0.0.1:3199 \
PAPERCLIP_OPEN_TIMER_DATABASE_URL="$DB_URL" \
PAPERCLIP_OPEN_TIMER_FIXTURE=test-results/agent-chat/fixture-600.json \
PAPERCLIP_OPEN_TIMER_CHAT_PATH='<chat path from step 4>' \
PAPERCLIP_OPEN_TIMER_COOKIE_JAR=/tmp/board.jar \
PAPERCLIP_OPEN_TIMER_UI_DIST_LINK=server/ui-dist \
PAPERCLIP_OPEN_TIMER_VARIANTS='base=/abs/dist-<base sha>,head=/abs/dist-<head sha>' \
PAPERCLIP_OPEN_TIMER_KINDS=afterbuild,nostore,saved \
PAPERCLIP_OPEN_TIMER_ROUNDS=10 PAPERCLIP_OPEN_TIMER_ITALIC=0 \
PAPERCLIP_OPEN_TIMER_PHONE=1 PAPERCLIP_OPEN_TIMER_CPU=4 PAPERCLIP_OPEN_TIMER_LATENCY_MS=90 \
PAPERCLIP_OPEN_TIMER_DOWN_BPS=1125000 PAPERCLIP_OPEN_TIMER_UP_BPS=187500 \
PAPERCLIP_OPEN_TIMER_CHROME_CPUS=1 PAPERCLIP_OPEN_TIMER_REQUEST_LOG=test-results/agent-chat/open-timer \
  node tests/perf/agent-chat/open-timer.mjs > test-results/agent-chat/open-timer.jsonl
```

   Run `PAPERCLIP_OPEN_TIMER_ITALIC=0` before `=1`, with separate output names, so
   that no italic message is on screen in the plain run.

Use a bare HTTP(S) loopback origin, a loopback database URL with no query or
fragment, and a local chat path. The timer checks for the `_test` suffix before
it connects. The URL checks reject nonempty queries and fragments. If the URL has
one, confirm the intended database and use its plain address. Do not just remove
the query. Database URL errors name the setting, not the supplied value. Accepted settings are not hidden: variant labels (letters,
digits, underscores, hyphens and non-leading dots), kinds, the network and CPU
settings and request paths appear in the results, so keep them synthetic. Request
diagnostics omit URL credentials, queries and fragments.

- **Fixture text.** Before each open the timer adds one agent row to the chat.
  `PAPERCLIP_OPEN_TIMER_ITALIC=1` (the default) requests an italic run in that
  row. `PAPERCLIP_OPEN_TIMER_ITALIC=0` gives it none.
- **Kinds of open** (`PAPERCLIP_OPEN_TIMER_KINDS`, default all three):
  `afterbuild` is a new browser profile with no cache or storage; `nostore`
  keeps the build's own profile and its HTTP cache but clears site storage and
  the service worker; `saved` keeps everything. Each build gets its own kept
  profile, primed by one open before the first round. In every round the timer
  also opens the chat once with that profile, unmeasured, before the build's
  first `nostore` or `saved` open, and again if another kind added a row since.
  So the profile has displayed the newest row, and both builds get the same
  preparation. These visits type nothing, add no row and are not in the results.
  One browser runs at a time, and the build order rotates each round.
- **Clocks** are milliseconds from navigation start. For `nostore` and `saved`,
  `seen` is the newest row that this kept profile displayed before, painted in
  view again. A row that only another browser displayed does not count. A new
  profile (`afterbuild`) has displayed nothing, so its `seen` is the newest row
  that was in the chat before the timer added this open's row. `wsOpen` is a
  101 upgrade for the fixture company's `/api/companies/<id>/events/ws` on this
  origin, not another socket.
  `fresh` needs both the new row painted in view and that live socket. A row
  under the loading shell or hidden while the thread settles does not count.
  For `ready`, the same socket must stay open through the edit.
  Chrome must hit a visible, enabled, non-inert field, focus it, type `x` at
  the end and verify the text changed. The clock includes the input check, not
  the subsequent Backspace and verification that the original text returned.
  The timer waits up to 30 seconds for the new row, the live socket and an
  editable field. It types once, when all are there, then observes requests for
  two more seconds within the same 30 seconds. An open that never gets that far
  takes the full 30 seconds. A socket close after the verified edit does not
  undo `ready`. These are open checks, not proof of sending or receiving a
  message.
- **Validity.** An invalid sample has `valid: false`, `ready: null` and all
  applicable `invalidReasons`: `wrongArtifact`, `missingNavigation`,
  `missingSeen`, `missingNewRow`, `socket`, `composer`, `failedRequest`,
  `httpError`. Rejected, missing and already closed sockets do not count.
  Non-canceled page failures and service-worker failures invalidate the open,
  as does any HTTP status of 400 or higher except the known 404 for
  `GET /api/issues/<fixture issue id>/documents/plan` (the chat has no plan).
  The exception stays in `httpErrors`. Unfinished requests are counted, not
  assumed to have succeeded. Valid opens have `valid: true` and no reasons.
- **Per open** it compares `servedHtmlSha256` from Chrome's main document with
  `expectedHtmlSha256` (`artifactOk`). `servedEntry` is diagnostic only. It
  records every request of the page and service worker with timing, bytes and
  source (with
  `PAPERCLIP_OPEN_TIMER_REQUEST_LOG`), the font files, failed requests, HTTP
  errors and requests with no recorded end. After the open, not at first paint,
  `italicPlatform` reports the face Chrome drew for the emphasis in the new
  marker's paragraph only. If requested but no such face can be read, it is
  `null` with `italicMissing: true`. With italics off it is `null` with
  `italicMissing: false`. A face in older history never counts.
- **Summary and exit.** For each kind and later variant, only rounds with two
  valid opens contribute to `readyDeltaMs` (variant minus base), `faster` and
  `pairs` (the number used). `medianMs` is the middle sorted difference, or
  the unrounded midpoint of the two middle differences for an even count
  (the fifth and sixth for ten valid pairs). With no pairs it is `null`.
  The final line gives `opens`,
  `invalid` and `invalidByReason`; a sample can have several reasons. The CLI
  finishes collecting the rounds, then exits 1 if any measured open was invalid,
  0 otherwise. Configuration errors and a failed cleanup also exit non-zero.
- **Cleanup.** On success and on an error the timer closes its browsers and its
  database client, and removes the temporary folder it made for the browser
  profiles. It keeps the added chat rows, the UI link and the request log.
  Stopping the timer with a signal (Ctrl-C) skips this cleanup: close its Chrome
  and delete its `open-timer-*` folder in the temporary directory yourself.

Run the black-box checks from the repo root with workspace dependencies installed:

```sh
node --test --test-reporter=spec tests/perf/agent-chat/open-timer.integration.test.mjs
node --test --test-reporter=spec tests/perf/agent-chat/chat-seed.integration.test.mjs
```

Both start their own disposable embedded Postgres on loopback, which does not run as
root. The first needs Chrome (`PAPERCLIP_OPEN_TIMER_CHROME` can select the binary)
and starts its own HTTP/WebSocket fixture. The second needs a UI build in `ui/dist`
or `server/ui-dist` and Playwright's Chromium (`pnpm exec playwright install
chromium`). It starts two real Paperclip servers, and runs `seed-chat.ts` and the
browser spec against them.

Stop builds and other suites while timing, and keep the server and Chrome on
separate CPUs where you can (`PAPERCLIP_OPEN_TIMER_CHROME_CPUS`).
