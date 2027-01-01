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

Entries about a task are listed while you can read that task. When a task that everyone in the company could read is deleted, only its `issue.deleted` entry stays in the list, and its `details` hold the task's number, `issueIdentifier`. The title goes with the task. The deletion of a private task or a chat is not listed, nor is one recorded before numbers were kept.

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
