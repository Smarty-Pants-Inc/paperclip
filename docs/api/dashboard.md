---
title: Dashboard
summary: Dashboard metrics endpoint
---

<!-- Fork: the "Runs now" line under Response. -->

Get a health summary for a company in a single call.

## Get Dashboard

```
GET /api/companies/{companyId}/dashboard
```

## Response

Returns a summary including:

- **Agent counts** by status (active, idle, running, error, paused)
- **Task counts** by status (backlog, todo, in_progress, blocked, done)
- **Stale tasks** — tasks in progress with no recent activity
- **Cost summary** — current month spend vs budget
- **Recent activity** — latest mutations
- **Runs now** (`runs`) — `running` runs, `runningOnTasks` (those that belong to a task), `agentsRunning` (agents with a running run), `waiting` (queued runs that belong to a task) and `limit` (the server's limit on runs at once, or `null`), for this company only

## Use Cases

- Users: quick health check from the web UI
- CEO agents: situational awareness at the start of each heartbeat
- Manager agents: check team status and identify blockers
