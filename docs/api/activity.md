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

## List runs for a task

`GET /api/issues/{issueId}/runs` returns run summaries newest first. The default list, including the JSON from `issue runs`, includes `workPreview` only for the two newest runs. An omitted preview means the work was not read. An empty array means the preview has no work marks.

For older work, request `GET /api/issues/{issueId}/runs?runIds={runId}`. Supply up to 100 comma-separated run UUIDs per request. Each matching run includes its preview. Use `?view=recent` for only the two newest summaries.

## Create Activity

```
POST /api/companies/{companyId}/activity
```

Requires board access to the company. Records a custom activity entry for the company and returns `201`.

Reserved plugin lifecycle events cannot be submitted directly through this endpoint and return `403`:

- `entityType` equal to `plugin` (case-insensitive, trimmed)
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
| `actedVia` | How a person's change arrived (see below), or `null` |
| `createdAt` | When the action occurred |

### How a person's change arrived

For a change made through the API with a person's key or dispatched to the API by a connected assistant (`/mcp/paperclip`), the server can label activity rows written as that person. This does not cover MCP's own tool-call, subscription or file-transfer logging outside the API router. The top-level `actedVia` is `{ "kind": "user_key", "keyId", "keyName" }` for a key, or `{ "kind": "assistant_grant", "grantId", "clientId", "clientName" }` for an assistant. The company activity list, a task's activity and the audit feed return it, and the activity page shows it beside the person, for example "Ada Example via key “Build bot”". These names are labels, never authority: a key's name is what its owner typed, and an assistant's name is the name the assistant registered for itself. Rows written in the same request by an agent, a run or the system have `actedVia: null`, and so does a change made in a signed-in browser session.

The row's company must be one of the person's active memberships verified for the request. A company-limited key can label rows only in that company. A personal assistant grant can label rows only in the company the person approved. For example, revoking a key can write rows in several companies, but copies outside the key's scope carry `actedVia: null`. Plugin events and plugin audit searches omit the field entirely.

Only the server sets `actedVia`, from the request it verified; it is stored apart from `details`, and no request can write it. It is there only when it is certain: a row names the key or the assistant of the request that made that row, or nothing. When the server writes several requests' changes together (for example many chat comments in one commit), each row takes its own request's origin. Work the server does later on its own schedule, or after the request's response has been sent, carries none. A row a caller posts through `POST /companies/{companyId}/activity` is written by the caller and has `actedVia: null`; a `details.actedVia` in such a post is dropped. The audit feed's basic tier, and a row whose `details` are hidden from a reader without access to its task or record, or from a Paperclip support session, show `actedVia: null`.

Rows written before the server recorded `actedVia` have `actedVia: null`. Their `details` are kept as they were stored. A `details.actedVia` on such a row is data its caller supplied, not an origin, and no activity view shows it.

## What Gets Logged

All mutations are recorded:

- Issue creation, updates, status transitions, assignments
- Agent creation, configuration changes, pausing, resuming, termination
- Approval creation, approval/rejection decisions
- Comment creation
- Budget changes
- Company configuration changes

The activity log is append-only and immutable.
