---
title: Activity
summary: Activity log queries
---

Query the audit trail of all mutations across the company.

## List Activity

```
GET /api/companies/{companyId}/activity
```

Query parameters:

| Param | Description |
|-------|-------------|
| `agentId` | Filter by actor agent. Must be a UUID; an empty value applies no filter. A malformed value returns `400` with validation details. |
| `entityType` | Filter by entity type (`issue`, `agent`, `approval`) |
| `entityId` | Filter by specific entity |

## Personal keys and assistant connections

A call and a change are different events. A call can be refused, repeat an
earlier request, or change several things. The change itself does not identify
a key or connection. A missing name does **not** mean someone used a browser.

- `board_api_key.called` identifies the user and the personal key. Its details
  include the masked `keyName`, HTTP `method`, route **pattern** (for example,
  `/api/agents/:id/pause`, or `unknown`), and `answer` (HTTP status or
  `client_left`). Each authenticated POST, PUT, PATCH or DELETE counts, even
  a lookup sent as POST, a retry, or a refused call. A change can commit
  before an error or a disconnect. GETs and browser sessions add no key row.
- `mcp.tool_called` identifies the user and the assistant connection. It records
  the operation, the masked registered `clientName` and the masked
  `connectionName` if the owner gave it one. An unnamed connection shows
  the assistant's own registered name in parentheses, not as an owner label.
  An ordinary tool write records the call **before** attempting the change.
  It means **called**, not completed. Repeating the same operation and request
  ID does not add a row.
- Two kinds of operation record the call **with** the change, in the same transaction.
  A personal file upload records it on the first successful upload, not when
  requesting the transfer URL. Each saved `events/subscribe` (including a
  refresh) or `events/unsubscribe` records the method, without a tool request
  ID, callback address, task or signing secret. If the call row cannot be
  saved, the upload or subscription change rolls back too.

The server saves key rows after the response closes, one company at a time.
If an insert fails, PostgreSQL tries smaller parts of the batch in the same
transaction, larger parts first. A row that fails on its own while others
succeed waits apart from that company's new calls, unless its data or a
constraint rules it out.
After the first lock timeout, the batch waits at most 10 ms per lock. If
nothing has been saved after ten more lock timeouts, the batch stops.
During shutdown, a company's first attempt stops at the **first** lock
timeout if it hasn't saved anything yet. A company with an unfinished batch
goes behind the others. Later attempts can use the ten short waits. Many
individually locked rows can still delay good rows beyond a normal shutdown.
Rows saved in one batch share a timestamp. It comes from the database
transaction that saves them, not from the request, so a row that had to
wait can show up later than its own time. Background imports can answer
202 before choosing a company: the row waits for the job and keeps that 202.
When the server stops, it saves waiting rows first, for up to five seconds.
A request or import cut off by the stop
gets its row then. If the database is away, rows wait for it for about ten
minutes. A crash can still cost a row, and so can a stop while the database
doesn't answer or something locks the row's company. The server logs a warning
if it notices. PostgreSQL's own log can show the text of a statement that
failed, and with it the key's name, its ID and the user's ID.

### Which company sees a key call?

Creating, importing into or joining a new company puts the row there once
the caller becomes a member. Otherwise the server uses the key's company
if restricted, or the owner's only active company. Only active memberships
at sign-in qualify. With several, exactly one eligible company must have
passed an access check for this call. A company ID in the URL is not enough.
If an instance admin acts in a company they don't belong to, it does not get
the row: the owner's sole active company gets it, or none if there are several.

With several companies, calls without a single checked destination have no
key row. Examples include instance settings, database backups, pausing new
tasks for the whole instance, plugins, their jobs and adapters, creating,
changing, testing or deleting an environment, creating an unrestricted key or
revoking a key, granting instance admin rights, changing a person's companies,
asking to join a company from a chat account, updating one's own
profile or company order, uploading an import package in parts before it is
applied, and deleting a company. A deleted company cannot
retain a row even if it was the only one. The server logs a warning if it
cannot choose a company or save the row.

Key calls do not generate live updates or contribute to profile action
counts. Neither kind of call is available to plugins. Basic audit entries
omit details and names.

### Name an assistant connection

Use the connection page or `GET /api/mcp/connections` and
`PATCH /api/mcp/connections/:id` with `{"name":"Build assistant"}`.
Use 1–80 characters or `{"name":null}` to clear the label. Only the signed-in
owner or the owner's personal key without company, profile or scope limits
can list and name connections. The assistant cannot choose the label.
Renaming records `mcp.connection_renamed` without changing existing call
rows, permissions or tokens.

## List runs for a task

`GET /api/issues/{issueId}/runs` returns run summaries newest first. The default list, including the JSON from `issue runs`, includes `workPreview` only for the two newest runs. An omitted preview means the work was not read. An empty array means the preview has no work marks.

For older work, request `GET /api/issues/{issueId}/runs?runIds={runId}`. Supply up to 100 comma-separated run UUIDs per request. Each matching run includes its preview. Use `?view=recent` for only the two newest summaries.

## Create Activity

```
POST /api/companies/{companyId}/activity
```

Requires board access to the company. Records a custom activity entry for the company and returns `201`.

Reserved call and plugin lifecycle events cannot be submitted directly through this endpoint and return `403`:

- `entityType` equal to `plugin` (case-insensitive, trimmed)
- `action` equal to `board_api_key.called` or `mcp.tool_called` (case-insensitive, trimmed)
- `action` starting with `plugin.` (case-insensitive, trimmed)

## Activity Record

Each entry includes:

| Field | Description |
|-------|-------------|
| `actor` | Agent or user who performed the action |
| `action` | What was done (created, updated, commented, etc.) |
| `entityType` | What type of entity was affected |
| `entityId` | ID of the affected entity |
| `details` | Specifics of the change |
| `createdAt` | When the action occurred |

## What Gets Logged

All mutations are recorded:

- Issue creation, updates, status transitions, assignments
- Agent creation, configuration changes, pausing, resuming, termination
- Approval creation, approval/rejection decisions
- Comment creation
- Budget changes
- Company configuration changes

The activity log is append-only and immutable.
