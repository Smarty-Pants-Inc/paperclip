---
title: Attention inbox
summary: Personal request routing, close actions, and decision history
---

The attention API projects pending requests and operational alerts into an inbox.
All routes require a board user with access to the company. Task and approval
privacy checks apply to cards, counts, history, and receipts. Agents cannot use
these board routes.

## Read the inbox

```text
GET /api/companies/{companyId}/attention
GET /api/companies/{companyId}/attention/summary
GET /api/companies/{companyId}/attention/tasks
```

The feed accepts these query parameters:

| Parameter | Meaning |
| --- | --- |
| `view` | `mine`, `unassigned`, `company`, `waiting`, `archived`, or `all`. The API default is `all`. |
| `includeDismissed` | Include personally hidden cards. Default: `false`. |
| `archived` | Read retained source archives instead of current sources. This differs from personal `view=archived`. |
| `all` | Return a complete snapshot instead of a page. |
| `limit`, `cursor` | Page size and opaque continuation cursor. Default size: 50; maximum: 100. |
| `sort` | `activity` or `decide`. |
| `activitySince`, `activityUntil` | Inclusive activity bounds in ISO date-time format. |
| `queue` | Filter by a decision queue key. |

The response includes `items`, `totalCount`, `countsBySourceKind`, `viewCounts`,
`deskBadgeCount`, and `nextCursor`. Related evidence shares one obligation lead
and counts once. `deskBadgeCount` counts requests assigned to the viewer.
Summary returns the same current counts without card bodies. Tasks also returns
unique `taskIds` for visible requests. Neither endpoint returns card bodies.

`view=waiting` returns automatic provider retries visible to the caller and
cards the caller has snoozed. The optional `waitingCount` counts waiting cards.
The optional `nextSnoozeAt` gives the earliest active snooze expiry.
A provider-limit card carries `providerLimit`. Its `grouping` is
`account_window` for a verified account and reset, or `retry_chain` for
linked attempts on one task. Its `state` is `scheduled`, `retry_requested`,
or `needs_retry`. The provider's `resetAt` and Paperclip's scheduled
`retryAt` can each be null.

Routing uses explicit recipients, chat ownership, review participants, task
assignees, then human instigators. If none applies, the task's responsible user
comes before the project and company decision owners, provided that user is an
active company member who can read the task. A company can name service accounts
(`serviceAccountUserIds`, set by an owner or admin through the company update
route). The rule goes by card kind, not by who raised the card. It covers
decision cards, interaction cards (a `request_human_input` question or a
confirmation, whether an agent or a person created it) and approval cards. For
those, routing never treats a service account as a task's creator, its
responsible user or a decision owner, so the card goes on to the next step.
Every other card (blocker, failed run, recovery, review, budget alert, agent
error alert, join request) treats a service account like any member. Cards that
form one obligation have one reader, that of the lead card. So a card grouped
under another goes where that one goes: a review returned as evidence for a
pending approval follows the approval's reader. A card addressed to a service
account still goes to it.
For approvals, the responsible user must be able to read
every linked task and task referenced in the payload.
This affects placement, not permission to act.
A card with no owner enters Unassigned. After seven days it moves to Company. A required
request that waits 30 days escalates to the configured decision owner or Company.
Task privacy still applies. Escalation keeps the request pending and its gate closed.

An open question stays in the Inbox after any comment if
`supersedeOnUserComment` is `false`, even when it names nobody. If the field is
`true`, any person's comment on a task ends the question. If it is missing, any
person's comment removes an unaddressed question, but only the named person's own
comment on a task removes a question addressed to them. Comments they wrote before
the question was handed to them do not count. In a chat with an agent, a question
addressed to a person stays even after their own messages, also when the field is
`true`. An unaddressed one leaves after any person's message unless the field is
`false`. Questions leave the Inbox when answered, withdrawn, dismissed or expired,
or when the task closes. If company policy narrows who may answer, a dismissal alone
does not remove the question; it leaves once any person has also commented.

`view=mine` also includes receipts when someone else handles the viewer's request.
Receipts expire after seven days. They do not count as decisions or in the badge.
Every approval-linked task must remain readable to return an approval receipt.

## Claim or transfer

```text
POST /api/companies/{companyId}/attention/{sourceKind}/{sourceId}/claim
POST /api/companies/{companyId}/attention/{sourceKind}/{sourceId}/transfer
```

Claim has no body. Transfer takes `{ "userId": "<user ID>", "reason": "optional" }`.
These operations support `issue_thread_interaction` sources. Claim assigns an
ownerless request to the caller. Changing an addressed request requires its current
addressee or an active company owner/administrator (or an instance administrator).
Transfer assigns it to a writer who can read the task and satisfy the interaction
creator exclusions and the task review policy. Viewers cannot claim or transfer
requests. A chat question stays with its chat owner. A request to an agent that
can still answer stays with that agent.

The addressee is part of resolution authorization, so routing validates authority
and the recipient under task and interaction row locks before updating it. Inbox
view placement alone grants no authority. Concurrent claims and transfers retain
their compare-and-set checks. An identical repeated assignment returns
`alreadyClaimed` or `alreadyTransferred`. Changes record `attention.claimed` or
`attention.transferred` activity.

## Close a card

```text
POST /api/companies/{companyId}/attention/{sourceKind}/{sourceId}/close
```

Use one of these bodies:

```json
{ "mode": "archive", "fingerprint": "<changeFingerprint from the card>" }
```

```json
{ "mode": "snooze", "until": "2099-01-01T12:00:00.000Z", "fingerprint": "<changeFingerprint>" }
```

```json
{ "mode": "withdraw", "reason": "The proposal is no longer needed" }
```

Archive and snooze affect only the caller. The source stays pending. Hiding
obligation evidence hides its lead and all related evidence. The returned
`itemKey` identifies the personal dismissal. Restore it through the existing
inbox-dismissal restore endpoint. A content change or a new assignment to the
viewer can make a hidden card return. A snoozed card also returns when time expires.

Withdrawal affects everyone. It cancels an interaction, approval, or decision
through that source's existing lifecycle. Review policy and execution checks
still apply. A hire request must be rejected through approvals instead.
The card's `closeModes` lists its supported actions. A successful close records
`attention.closed` activity and returns the source, mode, dismissal key, and time.

## Decision history

```text
GET /api/companies/{companyId}/attention/history
```

History includes resolved interactions, decisions, and approvals. `scope=mine` shows work handled by or for the caller. `scope=all`
shows accessible company history. `handledForMe=true` narrows it to work handled
for the caller. Filters include `search`, `outcome`, `agentId`, `projectId`,
`since`, `sort=newest|oldest`, `limit` (maximum 100), and `cursor`.
Withdrawn requests, expired requests, and requests closed with their task have
separate outcomes. Personal archive and snooze do not record consent.

## Finished work

```text
GET /api/companies/{companyId}/attention/finished
```

Returns a JSON array of up to 100 finished tasks that the caller asked for and
has not looked at since, newest first. A task counts as asked for when the caller
made it, or when it was made in the caller's own chat with an agent. A sub-task of
such a task is left out. Each entry has `id`, `identifier`, `title`, `finishedAt`,
`agentId` and `projectId`.

Nothing is stored for this list. A task leaves it when the caller opens or archives
it, and returns when it is finished again. The Inbox shows it as "Ready to look
at", and the Inbox badge counts it. `deskBadgeCount` does not.

Tasks finished before January 4, 2027, 05:00 UTC are left out. Set
`PAPERCLIP_FINISHED_WORK_SINCE` to an ISO date-time to start at another moment.

## Recent run history

```text
GET /api/companies/{companyId}/attention/run-history
```

Returns a JSON array of up to 100 failed, timed-out, or provider-held runs
on tasks the board user can read. Each entry includes `runId`, `agentId`,
`agentName`, `taskId`, `taskTitle`, `identifier`, `recordedAt`, `reason`,
and `outcome`. Rows are ordered by run creation time, newest first, then by
run ID descending when times match.

Omit query parameters for the first page. For the next page, pass the last
row’s exact `recordedAt` string as `at` and its `runId` as `id`. Keep the
timestamp’s fractional seconds. The next page starts after that row. A page
with fewer than 100 rows is the last page. A partial or invalid cursor returns
HTTP 400. Each company and board user can make up to 60 run-history
requests per minute. HTTP 429 includes a `Retry-After` header in seconds.

## Errors

| Status | Meaning |
| --- | --- |
| `400` | Invalid source kind, UUID, filters, cursor, or request body; a snooze needs a future time. |
| `403` | No company access, no board user context, read-only membership, or a denied review policy. |
| `404` | Missing source or a source the caller cannot read. |
| `409` | Another person claimed, routed, or answered first; the request is already closed; or execution prevents withdrawal. |
| `422` | Unsupported operation, unavailable recipient, recipient without task access, or a chat ownership constraint. |

A closed-source conflict includes `code: attention_already_closed` and the
recorded resolver when known. Clients should refresh the feed and show that
outcome instead of retrying a decision automatically.
