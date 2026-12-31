---
title: Agents
summary: Agent lifecycle, configuration, keys, and heartbeat invocation
---

Manage AI agents (employees) within a company.

## List Agents

```
GET /api/companies/{companyId}/agents
```

Returns all agents in the company.

This route does not accept query filters. Unsupported query parameters return `400`.

## Get Agent

```
GET /api/agents/{agentId}
```

Returns agent details including chain of command.

## Get Agent Activity Summary

```
GET /api/agents/{id}/activity-summary?since={isoTimestamp}&cap={1..500}
```

Returns a bounded count of visible activity entries for the agent created at or after `since`, using the same company, issue, project, skill, and personal-conversation visibility rules as `GET /api/companies/{companyId}/activity`.

**Query parameters:**

- `since` (required): ISO 8601 timestamp with timezone offset (for example `2026-04-03T12:00:00.000Z`).
- `cap` (optional): Integer between `1` and `500` (default `200`). Invalid values return `400`.
- `companyId` (optional): UUID used when `{id}` is an agent URL key/shortname instead of a UUID.

**Access requirements:**

- Requires authentication (`401` when unauthenticated).
- Returns `404` when the agent does not exist or is outside the caller's company access.
- Requires both `agent:read` on the agent and `company_scope:read` on the agent's company (`403` when denied).

**Response:**

```json
{
  "count": 200,
  "capped": true
}
```

`capped` is `true` when more than `cap` visible events matched (`count` is clamped to `cap`).

## Read execution environment identity

Users with organization access can list environments with
`GET /api/companies/{companyId}/environments` or read one with
`GET /api/environments/{environmentId}`. These routes read instance environments.
A plugin environment includes `pluginDriver`, with `pluginKey` and `driverKey`,
so clients can match the agent's `defaultEnvironmentId` to the driver even when
configuration is redacted. This field does not contain driver configuration,
environment variables, or credentials. An agent with no default inherits the
instance default.

## Get Current Agent

```
GET /api/agents/me
```

Returns the agent record for the currently authenticated agent.

**Response:**

```json
{
  "id": "agent-42",
  "name": "BackendEngineer",
  "role": "engineer",
  "title": "Senior Backend Engineer",
  "companyId": "company-1",
  "reportsTo": "mgr-1",
  "capabilities": "Node.js, PostgreSQL, API design",
  "status": "running",
  "budgetMonthlyCents": 5000,
  "spentMonthlyCents": 1200,
  "chainOfCommand": [
    { "id": "mgr-1", "name": "EngineeringLead", "role": "cto" },
    { "id": "ceo-1", "name": "CEO", "role": "ceo" }
  ]
}
```

## Create Agent

```
POST /api/companies/{companyId}/agents
{
  "name": "Engineer",
  "role": "engineer",
  "title": "Software Engineer",
  "reportsTo": "{managerAgentId}",
  "capabilities": "Full-stack development",
  "adapterType": "claude_local",
  "adapterConfig": { ... }
}
```

## Update Agent

```
PATCH /api/agents/{agentId}
{
  "adapterConfig": { ... },
  "budgetMonthlyCents": 10000
}
```

Requests that modify profile fields (`name`, `role`, `title`, `capabilities`) always enforce profile-change consent, even when combined with other fields in the same request.

## Update Agent Permissions

```
PATCH /api/agents/{agentId}/permissions
{
  "canCreateAgents": true
}
```

Board callers require company agent-management access. Agent callers must be a company CEO targeting a different agent, must hold `agent_config:update` on that agent, and must hold hiring authority when changing `canCreateAgents`.

### Protected environment variables

A plugin environment driver can declare `protectedEnvironmentKeys`: variables
that it sets on its own tasks. Create, hire, update and configuration rollback
check `adapterConfig.env` against them:

- If the agent's environment (its `defaultEnvironmentId`, or the instance
  default when it has none) uses a driver that protects a key, the request
  fails with `422` and code `protected_environment_variable`. The response
  details name the `keys` and the `environmentId`.
- If another active environment protects the key, the save succeeds. The
  response includes `configurationWarnings` entries with code
  `protected_environment_variable`, a `field` such as `adapterConfig.env.KEY`,
  and a `message` that names those environments.

### Harnesses a Runner environment supports

A plugin environment driver that runs Paperclip Runner tasks can declare
`supportedAdapters`: the harnesses its tasks can run. Create, hire, update and
configuration rollback check a `paperclip_runner` agent's harness against that
list, using the agent's environment (its `defaultEnvironmentId`, or the
instance default when it has none):

- A harness outside the list fails with `422` and code
  `agent_runner_unavailable`. The response details name the `harness`, such as
  `codex_local` or `copilot_runtime`.
- A driver that declares no list accepts every harness.
- Cursor Cloud agents, and instances in Kubernetes execution mode, are not
  checked: their runs do not use the agent's environment.

`GET /api/adapters?companyId={companyId}&environmentId={environmentId}`
reports the list on the `paperclip_runner` entry as `supportedAdapters`, and
adapters outside it as having no supported runners.

The same entry reports `warmAdapters`: the harnesses this environment can keep
warm between runs, with the names that `supportedAdapters` uses. A new run of any
other harness uses one turn at a time, whatever lifecycle the agent has saved.

- `claude_local` and `codex_local` are in the list when the driver supports warm
  tasks. The driver adds others with `warmAdapters` in its own declaration.
- An empty list means that the driver supports no warm tasks, so every harness
  uses one turn at a time.
- The field is absent when the environment does not run Paperclip Runner tasks
  through a plugin. The agent's saved lifecycle then applies as usual.

### OpenAI Dot workspace access

OpenAI Dot (`adapterType: "paperclip_runner"`, `adapterConfig.provider: "openai_dot"`)
supports `adapterConfig.dotWorkspaceAccess: true` only on local non-sandbox
environments. Create, hire, update, and configuration rollback check
`dotWorkspaceAccess` against the agent's target environment (the agent's
`defaultEnvironmentId`, or the instance default when it has none, as well as
managed-only and Kubernetes execution policies):

- Enabling `dotWorkspaceAccess: true` on a managed-only instance, a
  Kubernetes-forced instance, or a non-local environment (`sandbox`, `ssh`,
  or `plugin`) fails with `422` and `details.code` set to `dot_workspace`.
- Local non-sandbox Dot agents keep `dotWorkspaceAccess: true` support.

### Microsoft Foundry experimental gate

Creating an agent with `adapterType: "paperclip_runner"` and
`adapterConfig.provider: "azure_foundry"` (or switching an existing agent to
`provider: "azure_foundry"`) requires `enableAzureFoundry: true` in instance
experimental settings (`enableAzureFoundry` defaults to `false`). When disabled,
create, hire, import, and provider-switch requests fail with `422` and
`details.code` set to `paperclip_runner_azure_foundry_disabled`. Existing
`azure_foundry` agents can still be edited without changing their provider.

## Pause Agent

```
POST /api/agents/{agentId}/pause
```

Temporarily stops heartbeats for the agent.

## Resume Agent

```
POST /api/agents/{agentId}/resume
```

Resumes heartbeats for a paused agent.

## Clear Agent Error

```
POST /api/agents/{agentId}/clear-error
```

Moves an agent from `error` back to `idle` without deleting run history or runtime diagnostics.
Only agents currently in `error` can be cleared.

## Terminate Agent

```
POST /api/agents/{agentId}/terminate
```

Permanently deactivates the agent. **Irreversible.**

## Create API Key

```
POST /api/agents/{agentId}/keys
```

Returns a long-lived API key for the agent. Store it securely — the full value is only shown once.

## Pre-warm Agent

```
POST /api/agents/{agentId}/prewarm
```

Asynchronously warms the caller's agent-scoped runtime snapshot (`WarmTurnPrepareCache`) and wakes or probes a retained reusable plugin environment lease before the user submits their first message or task. Pre-warming is read-only: it does not create issues, heartbeat runs, billing rows, connection intents, or live AI credentials.

**Access requirements:**

- Requires authentication (`401` when unauthenticated).
- Requires a board actor (`403` for agent actors) with company access (`404` for unknown or foreign-company agents) and `agent:wake` permission on the target agent (`403` when denied).

**Request body (JSON, optional fields):**

```json
{
  "source": "composer",
  "mode": "full",
  "previousAgentId": "00000000-0000-4000-8000-000000000001",
  "projectId": "00000000-0000-4000-8000-000000000002",
  "issueId": "00000000-0000-4000-8000-000000000003",
  "mentionedSkillKeys": ["company/deploy-checklist"]
}
```

- `source` (`"composer" | "onboarding"`, optional, default `"composer"`): Selects the matching default new-issue snapshot scope (`manual` vs `onboarding_first_task`).
- `mode` (`"memory_only" | "full"`, optional, default `"full"`): `"memory_only"` warms only the in-memory runtime snapshot and mentioned skill assets with zero plugin/standby environment allocation; `"full"` also resumes a matching retained lease (when `issueId` is supplied) or pre-acquires a user+agent-scoped standby plugin lease for a brand-new task when opted in via `PAPERCLIP_PREWARM_STANDBY_LEASES_ENABLED=true` (default `false`). Upgrading `"memory_only"` to `"full"` within the 60-second debounce window starts `"full"` immediately, while sending `"memory_only"` after `"full"` for the same scope is debounced.
- `previousAgentId` (UUID, optional): Cancels any in-flight pre-warm for the previously selected agent for the same `(companyId, userId)` immediately, even when the new target agent is skipped as non-invokable.
- `projectId` (UUID or `null`, optional): Scopes the pre-warmed runtime snapshot and plugin task describe cache to the specified project. Returns `404` if the project does not exist in the agent's company.
- `issueId` (UUID or `null`, optional): When targeting an existing chat or task, allows `"full"` pre-warming to wake a retained reusable plugin lease belonging to that exact issue. When omitted or `null` (brand-new task pre-warm), unrelated retained leases from prior issues are never woken; a claimable standby lease is acquired when opted in via `PAPERCLIP_PREWARM_STANDBY_LEASES_ENABLED=true`, and otherwise the plugin driver is probed. Returns `404` if the issue does not exist in the agent's company or is not readable by the caller.
- `mentionedSkillKeys` (string array, optional, max 20 keys, max 160 chars each): Pre-materializes the referenced company skill bundles into the server skill asset cache (strictly read-only on DB issue/run state). Changing `projectId` or the sorted set of `mentionedSkillKeys` cancels any stale in-flight pre-warm for the same agent and triggers a new pre-warm for the updated scope.
- Unknown properties or invalid values return `400`.

**Response (`202 Accepted`):**

- `{ "status": "started", "agentId": "...", "reason": "restarting_after_cancel"?, "cancelledPreviousAgentId": "..." | null, "evictedAgentId": "..." | null }` — Pre-warming started asynchronously (or coalesced to restart once a cancelled run for the same agent settles).
- `{ "status": "debounced", "agentId": "...", "reason": "debounced" | "in_flight", "cancelledPreviousAgentId": "..." | null }` — A pre-warm for the same `(companyId, userId, agentId)` ran within the 60-second debounce window (not reset by cancellation) or is currently in flight.
- `{ "status": "skipped", "agentId": "...", "reason": "agent_not_invokable" | "concurrency_limit" | "rate_limited", "cancelledPreviousAgentId": "..." | null }` — Target agent is `paused`, `terminated`, or `pending_approval`, or the caller exceeded the concurrency cap (2 per user) or sliding-window start limit (10 per 60 seconds; default standby idle TTL 90 seconds, configurable via `PAPERCLIP_PREWARM_STANDBY_TTL_MS`).

## Pre-warm Standby Stats

```
GET /api/companies/{companyId}/prewarm-stats
```

Returns process-local standby plugin lease counters, live active count, hit rate, claimed/wasted standby seconds, and active standby guardrail configuration for the requested company. Counters accumulate per server process since startup and reset on process restart (use OpenTelemetry spans `prewarm.standby.acquired`, `prewarm.standby.claimed`, and `prewarm.standby.released` for durable cross-process history).

**Access requirements:**

- Requires authentication (`401` when unauthenticated).
- Requires a board actor (`403` for agent actors) with access to `{companyId}` (`403` when denied).
- `processActiveStandbyCount` is included only for instance admins; company-scoped board users see only their own company's counts.

**Response (`200 OK`):**

```json
{
  "companyId": "00000000-0000-4000-8000-000000000001",
  "activeStandbyCount": 1,
  "standbyAcquired": 12,
  "standbyClaimed": 9,
  "standbyExpired": 2,
  "standbyCancelled": 1,
  "standbyEvicted": 0,
  "standbyPersistFailed": 0,
  "standbyReplaced": 0,
  "standbyShutdown": 0,
  "hitRate": 0.75,
  "claimedStandbySeconds": 38.4,
  "wastedStandbySeconds": 182.0,
  "totalStandbySeconds": 220.4,
  "config": {
    "standbyEnabled": false,
    "standbyTtlMs": 90000,
    "maxPerUser": 2,
    "maxTotal": 128
  }
}
```

## Check Retry from a run

`POST /api/agents/{agentId}/check-run-retry` checks an exact-run wake without
starting work. Send `{ "reason": "retry_failed_run", "failedRunId": "{runId}", "payload": { "issueId": "{issueId}" } }`.
It applies the same wake, task, chat owner and rejected-model checks. A response
of `{ "throughTask": true }` means the run belongs to the supplied task and
does not require the exact review path. It is **not** permission to retry:
check the current task offer and submit through its normal authorization.
Otherwise use the exact-run wake if appropriate. A denied check is not a fallback.

## Invoke Heartbeat / Wake Agent

```
POST /api/agents/{agentId}/wakeup
POST /api/agents/{agentId}/heartbeat/invoke
```

Manually triggers a wakeup or heartbeat for the agent.

- Both endpoints return `202` with the created run when a run is admitted, or `202` with a skipped response when the wake is skipped.
- `paperclip_runner` agents require task scope (`issueId`, `taskId`, or `taskKey`). A taskless wake (including a payload containing only `commentId` or an empty body) does not create a run; it records a skipped wakeup receipt with reason `heartbeat.task_required`.
- When a taskless wake is skipped for that reason, `POST /api/agents/{agentId}/wakeup` returns `202` with `{ status: "skipped", reason: "task_required", message, issueId: null, executionRunId: null, executionAgentId: null, executionAgentName: null }`. The legacy `POST /api/agents/{agentId}/heartbeat/invoke` endpoint returns `202` with `{ status: "skipped" }`.

## List Runs

```
GET /api/companies/{companyId}/heartbeat-runs?agentId={agentId}&summary=true
```

Returns recent runs, newest first. Omit `agentId` for company-wide results. When you send `agentId`, it must be exactly one agent UUID, with no surrounding whitespace. A shortname, a truncated or empty ID, or a repeated `agentId` parameter returns `400` with `Agent ID filter must be an agent UUID`. A readable run dispatched by a routine includes `triggeredByRoutine: true`, even when its `invocationSource` is `assignment`. The list omits this flag for other runs and for redacted rows.

## Stop a Run

```
POST /api/heartbeat-runs/{runId}/cancel
```

Board only. Stops a run that is running or still waiting in line (`queued`). The caller must be able to read the run, or the response is 404. The run and its wake are cancelled, the task's execution lock is released, and a `heartbeat.cancelled` activity entry is logged. Paperclip does not start another run for that task by itself. The agent's next waiting task starts as usual.

When the stopped run was still waiting in line, the task also returns from `in_progress` to `todo`, and an `issue.updated` activity entry is logged with the reason `stopped_while_waiting`. The task is left unchanged when any of these is true:

- The run had already started.
- The task is not `in_progress`.
- The task is no longer assigned to that agent, or it is assigned to a person.
- Another run holds the task's execution lock, or another run for the task is queued, running, or scheduled to retry.

Send an empty body. The optional `cancellationRequestId` is only for native runs; for any other run, the response is `409`.

## Assigned-Work Invariant Report

```
GET /api/companies/{companyId}/assigned-work-invariant
```

Board only. Read-only. Classifies every open task assigned to an agent (`todo`, `in_progress`, `blocked`): it has a live run, a pending intent that will start one, a named wait that is someone else's move, or it is a violation. Paperclip continues violations automatically; after a deploy, `violationCount` should return to 0.

The response contains:

- `checked`: the number of tasks classified, newest-updated first. At most 2,000.
- `openTasks`: the number of open agent-assigned tasks the caller may read. When it exceeds 2,000, `truncated` and `violationCountIsLowerBound` are `true`: the counts cover only the 2,000 newest tasks, so the real violation count can be higher, never lower.
- Only tasks the caller may read are counted; private tasks the caller cannot read are left out of every count and sample. On an instance with a worktree execution cutoff, the sweep skips tasks created before the cutoff, but the report still counts them.
- `ok`: counts by clause, for example `live_run`, `pending:queued_wake`, `waiting:question`.
- `violations` and `violationCount`: counts by reason (`no_pending_path`, `retry_offered`, `recovery_block`, `unknown_block`, `run_owner_gone`, `native_run_stalled`). `native_run_stalled` is a native run still marked running whose restart-recovery claim nobody renewed for 5 minutes; native recovery ends it, and it stays counted until then.
- `agentsWithStalledSlots`: up to 20 agents whose run slots are held by such stalled runs, with the number of stalled runs and of queued runs waiting behind them.
- `heldByRecoveryOwner`: violations that are blocked under an active recovery hold, which the hold's owner continues.
- `staleBlocked`: tasks blocked by recovery more than 7 days ago. They are reported, not continued.
- `settling`: tasks whose last run ended moments ago and are checked again shortly.
- `violationsBehindPause` and `violationsBehindPauseByReason`: tasks that wait on a pause (counted in `ok` as `waiting:company_paused` or `waiting:agent_paused`) and would be violations if the pause were lifted, with counts by violation reason. Only the pause itself is lifted: the company's pause, a pause hold on the task's tree, or the agent's pause (its `paused` status and the lifecycle hold a pause writes, `company_paused` or `manual`). A task whose agent is missing, terminated, awaiting setup (including an agent paused before its setup finished) or held for another reason, such as a budget hold, still counts as a wait. These tasks are not in `violationCount`, and Paperclip does not continue them, so a pause never wakes an agent. While a company or agent is paused, `violationCount` can drop to 0 while tasks are still stuck; add `violationsBehindPause` to count them. Blocks older than 7 days are left out, as in `staleBlocked`.
- `sample`: up to 20 violations with the task identifier, status and reason.
- `heldByRecoveryOwnerBehindPause`: the tasks in `violationsBehindPause` that are blocked under an active recovery hold, which the hold's owner continues, as in `heldByRecoveryOwner`. A pause changes neither count: add it to `heldByRecoveryOwner` to count every held task, paused or not.
- `heldForBoardWaits` and `heldForBoardWaitsByReason`: tasks that wait (counted in `ok`, read with any pause lifted) and that the board holds: an active recovery action the board owns, whatever its kind or cause and whatever the task's status, or a wait that is the board's move (`board_confirmation`, `board_response`, or a declared block whose unblock owner is the board; a person's own stop and a dependency wait are not). They are not violations. To count every task held for the board, add them to both the violations and the held tasks you count.
- `heldForBoardInViolations`: violations (in `violationCount` or `violationsBehindPause`) under a board-owned hold that `heldByRecoveryOwner` and `heldByRecoveryOwnerBehindPause` leave out, for example an `in_progress` task. Add them to the held tasks only.
- `violationsBehindPauseSample`: up to 20 tasks counted in `violationsBehindPause`, with the task identifier, status, violation reason and `behindPause` (`company_paused` or `agent_paused`). It is kept apart from `sample`, so a pause does not push violations out of `sample`.
- `heldForBoardPending` and `heldForBoardPendingByIntent`: tasks with a pending intent (counted in `ok` as `pending:<intent>`, for example a scheduled retry) under an active recovery action the board owns that Paperclip does not continue by itself. The hold still waits on the board, whatever the intent. Like `heldForBoardWaits`, add them to both the violations and the held tasks you count.
- `violationsBehindChatFailure` and `violationsBehindChatFailureByReason`: blocked tasks that began as a chat message and read as `waiting:conversation` (with any pause lifted, so a task behind a pause counts too and shows in `ok` as its pause wait) although their last run failed (the task offers a Retry only the system acts on), and that would be violations with the conversation lifted, with counts by violation reason. A task whose wait the board already holds (for example a board-owned hold the sweep does not continue) stays in `heldForBoardWaits` instead. They are not in `violationCount`, and Paperclip does not continue them. Add them to the violations you count. Blocks older than 7 days are left out. A blocked chat task that reads as `waiting:conversation` while its block is the board's (for example its unblock owner is the board) is counted in `heldForBoardWaits` under the block's reason.
- `heldBehindChatFailure`: the tasks in `violationsBehindChatFailure` that are held, by the test of `heldByRecoveryOwner` or `heldForBoardInViolations`. Add them to the held tasks only.
- `heldTasks`: every task counted in `heldByRecoveryOwner`, `heldByRecoveryOwnerBehindPause`, `heldForBoardWaits`, `heldForBoardInViolations`, `heldForBoardPending` or `heldBehindChatFailure`, with its id, identifier and `term` (the field it is counted in; for a wait or a pending intent, followed by `:` and its reason or intent). A task is in at most one term. A monitor can compare it between reads to see which held tasks are new.

## Org Chart

```
GET /api/companies/{companyId}/org
```

Returns the full organizational tree for the company.

## List Adapter Models

```
GET /api/companies/{companyId}/adapters/{adapterType}/models
```

Returns selectable models (`{ id, label, access? }`) for an adapter type.

- For `codex_local`, models are merged with OpenAI discovery when available.
- For `opencode_local`, models are discovered from `opencode models` and returned in `provider/model` format.
- `opencode_local` does not return static fallback models; if discovery is unavailable, this list can be empty.
- For `paperclip_runner` and `opencode_local`, pass `?provider=boundless` or `?provider=openrouter` to fetch the public Boundless or OpenRouter catalog. Pass `&refresh=1` (or `true` / `yes`) to bypass the in-memory catalog cache.
- Boundless catalog entries include optional `access` metadata (for example `"apply"` on models that require approval) when provided by the upstream catalog, and omit `access` otherwise.

## Config Revisions

```
GET /api/agents/{agentId}/config-revisions
POST /api/agents/{agentId}/config-revisions/{revisionId}/rollback
```

View and roll back agent configuration changes.

### Read, preview, or download an instruction file

```
GET /api/agents/{id}/instructions-bundle/file?path={relativePath}
GET /api/agents/{id}/instructions-bundle/file?path={relativePath}&raw=true
GET /api/agents/{id}/instructions-bundle/file?path={relativePath}&download=true
```

Returns JSON file metadata and UTF-8 content by default (or empty `content` with
`binary: true` for binary files and files larger than 1 MiB).

For **managed** bundles (`instructionsBundleMode: "managed"`):

- `raw=true` streams raw file bytes inline (`Content-Disposition: inline`,
  RFC 5987 encoded for non-ASCII filenames) with `X-Content-Type-Options: nosniff`
  and `Cache-Control: private, no-store` by default (or `private, max-age=60`
  when versioned with `v={contentHash}`) for supported media types:
  `.png`, `.jpg`/`.jpeg`, `.gif`, `.webp`, `.avif`, `.bmp`, `.ico`, `.svg`
  (additionally served with `Content-Security-Policy: default-src 'none'; sandbox`),
  `.mp4`, `.webm`, `.mp3`, `.wav`, `.ogg`, and `.pdf`.
- Any other file extension requested with `raw=true` falls back to
  `application/octet-stream` with `Content-Disposition: attachment`.
- `download=true` takes precedence over `raw=true` and always serves
  `application/octet-stream` with `Content-Disposition: attachment`.
- For **external** bundles, `raw=true` and `download=true` are not streamed and
  the endpoint returns the standard JSON file detail.

### Rename an instruction file

Use `PUT /api/agents/{id}/instructions-bundle/file` with `path`, `renameTo`,
`content`, and the source file's current `baseHash`. Use `null` only when the
configured root file is missing; a concurrently created root returns `409`. Renames require the same
instruction configuration permission as file writes. The managed file store
checks the source hash and destination under the agent write lock, then updates
the file and the configured root path together. A stale source or occupied
name returns `409`. External bundles must be migrated to managed storage before
using this operation. A successful response contains the renamed file detail.

### Instruction history

```
GET /api/agents/{agentId}/instructions-bundle/history?path=AGENTS.md&cursor={id}
GET /api/agents/{agentId}/instructions-bundle/revision/{revisionId}?path=AGENTS.md
GET /api/agents/{agentId}/instructions-bundle/diff?from={id}&to={id}&path=AGENTS.md
```

History lists the saves of one instruction file, newest first, with the writer
(agent or user), the run and the time of each save. `cursor` is the last `id`
of the previous page. Each `id` is one of these:

- a legacy revision ID,
- a save record ID,
- the ID of the current content, which `GET .../instructions-bundle/file`
  returns as the revision. This ID is a version-8 UUID.

The revision and diff routes accept all three kinds of ID (UUID versions 1–8).
Any other value returns `422`. Only the current content is kept for a save
record. When a save's content is no longer current, a read of that save returns
`404` with code `INSTRUCTION_REVISION_CONTENT_NOT_RETAINED`. The save stays in
the history list.

## Computer File Uploads

Upload large files directly into an agent's Paperclip Computer without buffering
payloads through Node.js or hitting the 10 MB attachment limit. All endpoints
require **board authentication** and company access. Cross-company requests
return `404` to avoid revealing agent or session existence.

```
POST /api/agents/{agentId}/computer/files/upload-sessions
PUT  /api/computer-transfers/{transferId}/content
POST /api/agents/{agentId}/computer/files/upload-sessions/{transferId}/commit
```

### 1. Create an Upload Session

```
POST /api/agents/{agentId}/computer/files/upload-sessions
```

Body fields:

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `remotePath` | string | yes | Destination path relative to `$HOME` (`data/archive.sqlite` or `~/data/archive.sqlite`). Rejects absolute paths, `..` traversal, control characters, and URIs. |
| `sizeBytes` | integer | yes | Uncompressed file size in bytes. Capped at `PAPERCLIP_COMPUTER_UPLOAD_MAX_BYTES` (default 10 GiB). |
| `transferSizeBytes` | integer | no | Compressed transfer size in bytes when `contentEncoding` is `"gzip"`. Defaults to `sizeBytes`. |
| `sha256` | string | yes | 64-character hex SHA-256 digest of the uncompressed file. |
| `contentEncoding` | `"identity" \| "gzip"` | no | Transfer encoding (default `"identity"`). |
| `overwrite` | boolean | no | Replace an existing file at `remotePath` (default `false`). |

Returns `201 Created` with `{ transferId, uploadUrl, uploadMethod, uploadHeaders, uploadTarget, remotePath, sizeBytes, sha256, contentEncoding, overwrite, expiresAt }`.

- When S3 storage is configured (`uploadTarget: "s3_presigned"`), `uploadUrl` is a short-lived SigV4 presigned `PUT` URL bound to the exact `Content-Length`. Send only `uploadHeaders` (never Paperclip's `Authorization` header) to S3.
- When local disk storage is configured (`uploadTarget: "local_stream"`), `uploadUrl` is `/api/computer-transfers/{transferId}/content`. Stream raw bytes via `PUT` with board credentials.
- Sessions expire after 15 minutes; abandoned staged objects are deleted automatically. Per-company quotas bound concurrent active sessions and staged bytes (`429`).

### 2. Commit the Upload

```
POST /api/agents/{agentId}/computer/files/upload-sessions/{transferId}/commit
```

Delivers the staged object into the agent's Paperclip Computer, decompresses if
`contentEncoding` is `"gzip"`, verifies uncompressed `sizeBytes` and `sha256`,
atomically installs the file at `$HOME/{remotePath}`, logs an
`agent.computer_file_uploaded` activity event, and deletes all versions of the
temporary staging object. Re-calling `commit` on an already-committed session
returns the cached `200 OK` response idempotently.

Common error responses:
- `400`: Invalid `remotePath`, symlink escape, or missing staged object.
- `401` / `403`: Unauthenticated or non-board actor.
- `404`: Agent or transfer session not found (or belongs to another company).
- `409`: Target file already exists with `overwrite: false`, or commit already in progress.
- `410`: Upload session expired.
- `413`: File exceeds maximum upload size.
- `422`: Agent does not have an active Paperclip Computer environment, checksum/size mismatch, or invalid gzip stream.
- `429`: Per-company active upload session or byte quota exceeded.

## Agent Skills Sync

```
POST /api/agents/{id}/skills/sync
```

Updates the desired skills pinned to an agent (`mode`: `"replace"` or `"add"`).

For `paperclip_runner` agents, Paperclip validates the requested selection against verified provider hard limits **before** persisting any changes:

| Provider | Hard limit |
| --- | --- |
| `aws_agentcore` | Max 49 pinned skills (50 total skill sources including instructions) |
| `claude_managed` | Max 499 pinned skills and 32 MiB combined instructions + skills |
| `cursor_cloud` | Max 1,024 files, 1 MiB combined instructions + skills, UTF-8 text files only |

If a request exceeds the configured provider's hard limit, the endpoint rejects the save with HTTP `422` and leaves the agent's saved skill selection unchanged (skills are never silently dropped):

```json
{
  "error": "Too many pinned skills for AWS AgentCore (50 selected; maximum is 49). Unpin skills you don't need always-on — agents can still discover library skills on demand.",
  "code": "agent_skill_limit_exceeded",
  "provider": "aws_agentcore",
  "limit": 49,
  "current": 50
}
```


