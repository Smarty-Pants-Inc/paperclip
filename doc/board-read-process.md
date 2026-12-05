# Board-read process

`PAPERCLIP_PROCESS_ROLE=board-read` starts a second HTTP process for a deliberately
small set of ordinary board reads. Unset (or `full`) keeps normal server behavior.
Unknown values refuse startup. This is not a PostgreSQL replica or a second
execution controller.

Start the full server first. Give the read process the same existing external
`DATABASE_URL`, instance ID, authentication signing configuration, public origin,
cookie security, secret-provider configuration for stored run redactions, and
trusted proxy/hostname settings, but its own listen `PORT`.
It refuses embedded database ownership and pending migrations. Schema inspection
only reads the migration journal: it never creates a database, repairs a journal,
applies migrations, seeds principals, backfills data or claims the board. Managed
instances read their already-persisted cloud configuration snapshot; a missing
snapshot refuses startup rather than seeding it.

Launch the server entry point directly with this setting, for example
`PAPERCLIP_PROCESS_ROLE=board-read node server/dist/index.js` from the repository
root after the normal build. This selects the Node server role, not an external
container/CLI/dev wrapper's setup policy. Do not run migration/provisioning or
recursive shared-volume ownership repair in the read process's launch wrapper.

The separate boot lane never calls full boot or `createApp`. It registers no
workers, schedules, outboxes, recovery, accounting, cleanup, plugin host,
controller-instance lease, deployment listener, database backup, telemetry SDK,
live-event hub or terminal/runner/plugin upgrade handlers. Its HTTP upgrades
answer 404. Database pools have a distinct `paperclip:board-read:<pid>` application
name and start with `default_transaction_read_only=on` as defense in depth.
Use a SELECT-only database account as an additional deployment boundary if desired.

## Routes

Only GET and HEAD of these exact `/api` paths are admitted:

- `/companies/:companyId/issues`
- `/companies/:companyId/issues/count`
- `/companies/:companyId/issues/summaries`
- `/issues/:id` (default detail or `view=core`)
- `/companies/:companyId/dashboard`
- `/companies/:companyId/sidebar-badges`
- `/companies/:companyId/search`
- `/companies/:companyId/heartbeat-runs` (durable run list, including summary mode)

The explicit query-key allowlists are in `server/src/board-read-policy.ts`.
Query values must be scalar strings; existing handlers retain their validation.
Only `compact`, `index` and `rows` list views, and `core` detail view are accepted
when a view is supplied. Unsupported/compound queries (including break-glass and
provider refresh) answer 503 before auth. All other paths/methods answer 404.

Existing board sessions and board API keys retain the ordinary authorization and
row-level redaction policy. Session lookup does not refresh or prune rows; board
keys are not touched. Agent keys/JWTs and task-bridge authority are rejected before
any agent-auth writes. Trusted cloud tenant header authentication and requests
with a run-ID header must go to the full process (503 here): their current
provisioning/auth path is not read-only. This role does not weaken deployment mode
to `local_trusted`; an already local-trusted instance keeps its existing policy.

Issue read projections render persisted recovery actions without resolving or
logging them. Recovery remains on the full server. Thus a stale recovery action
can differ until the full process resolves it. Issue-list TTL response caching is
disabled here; request-scoped authorization/coalescing and ETags remain. Other
existing short-lived settings caches retain their existing TTLs.

## Front-door routing

Keep one public browser origin. Route only the above exact GET/HEAD paths with
approved scalar query shapes and board authentication to the read upstream.
Route everything else, including **every upgrade**, to the full upstream. On a
read-lane 503, retry only the original GET/HEAD against full (not mutations).
Do not use a blanket `GET /api/*` rule or round-robin either upstream.
Preserve Host, cookies, Authorization and the existing trusted proxy headers.

In pseudocode:

```
if upgrade or method not in [GET, HEAD]: full
else if cloud-tenant-auth or run-id-header: full
else if exact_board_read_path_and_query_allowlist(request): board_read
else: full
# Optional failover: board_read 503 -> full, once, for GET/HEAD only.
```

Keep detailed live-run/active-run endpoints, task chat bootstrap, run detail/logs,
auth flows/callbacks, mark-read, preferences, plugin/bridge/runtime/files,
webhooks and all mutations on full. Browser WebSockets must remain on full:
its event emitter and volatile runtime-status map are process-local. Killing the
read process should remove only this read capacity, never run ownership. The
front door should fall back to full when the read process is unavailable.
