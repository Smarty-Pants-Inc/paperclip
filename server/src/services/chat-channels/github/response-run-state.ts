import { and, desc, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { agentWakeupRequests, chatActions, chatDeliveries, chatMessageLinks, heartbeatRuns, issueComments, runIdentityContexts, type Db } from "@paperclipai/db";
import type { HttpError } from "../../../errors.js";
import { chatRunSourceMessageId, chatRunSourceMessageIds } from "../run-origin.js";
import { continuesAutomaticallySql } from "../../continuation-cause.js";
import { canonicalExecutionUuid } from "../../execution-identity.js";
import type { DbOrTransaction } from "../runtime-types.js";
import { pinned, rowsOfLists } from "../../prepared-pins.js";

type WakeKey = string | ReturnType<typeof sql.placeholder>;

/** Fork: the request that a message joined while both waited, or its own. It closes for all of them. */
const joinedRequestId = sql`case when ${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
  then (${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId')::uuid else ${agentWakeupRequests.id} end`;

/** Without a delivery ID this is only a prefilter: absence rules out a closed
 * request, but a match still requires checking the exact inbound delivery. */
export function closedInboundWakeQuery(db: DbOrTransaction, input: {
  companyId: WakeKey; endpointId: WakeKey; issueId: WakeKey; agentId: WakeKey; deliveryId?: string;
}) {
  const owner = alias(agentWakeupRequests, "closed_wake_owner");
  return db.select({ id: agentWakeupRequests.id, reason: owner.error }).from(chatActions)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, chatActions.companyId),
      eq(agentWakeupRequests.id, chatActions.id)))
    .innerJoin(owner, and(eq(owner.companyId, chatActions.companyId), sql`${owner.id} = ${joinedRequestId}`))
    .where(and(eq(chatActions.companyId, input.companyId), eq(chatActions.endpointId, input.endpointId),
      input.deliveryId === undefined ? undefined : eq(chatActions.deliveryId, input.deliveryId),
      sql`${chatActions.kind} = 'inbound_wakeup'`, eq(chatActions.status, "processed"),
      sql`${chatActions.payload}->>'issueId' = ${input.issueId}`, eq(agentWakeupRequests.agentId, input.agentId),
      sql`${owner.payload}->>'silentSettlement' is distinct from 'true'`,
      eq(owner.status, "skipped"), eq(owner.agentId, input.agentId),
      // Fork: or it went through all its tries, and then also for the messages that joined it.
      sql`(${owner.error} = 'task_closed' and ${owner.id} = ${agentWakeupRequests.id} or ${owner.error} like 'retry_exhausted:%')`,
      isNull(owner.runId), isNull(agentWakeupRequests.runId)))
    .limit(1);
}

/** A task can have many requests, even on the same head. Only the exact
 * inbound delivery whose receipt was settled without a run is finished. */
export async function closedBeforeRun(db: DbOrTransaction, input: {
  companyId: string; endpointId: string; issueId: string; deliveryId: string; agentId: string;
}) {
  return Boolean(await closedRequestReason(db, input));
}

/** Fork: `task_closed`, or `retry_exhausted:` and why its last try failed. */
export async function closedRequestReason(db: DbOrTransaction, input: Parameters<typeof closedBeforeRun>[1]) {
  if (!input.deliveryId) return null;
  const [wake] = await closedInboundWakeQuery(db, input);
  return wake?.reason ?? null;
}

/** Fork: the deliveries of one request and of the messages that joined it, newest first. */
export async function joinedDeliveries(db: DbOrTransaction, input: { companyId: string; issueId: string; requestId: string }) {
  return db.select({ deliveryId: chatDeliveries.id, endpointId: chatActions.endpointId,
    automatic: sql<boolean>`${chatDeliveries.normalizedEvent} ? 'githubAutomatic'`,
    removed: sql<boolean>`not ${liveSourceComment}` }).from(chatActions)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, chatActions.companyId), eq(agentWakeupRequests.id, chatActions.id)))
    .innerJoin(chatDeliveries, and(eq(chatDeliveries.companyId, chatActions.companyId), eq(chatDeliveries.id, chatActions.deliveryId)))
    .where(and(eq(chatActions.companyId, input.companyId), sql`${chatActions.kind} = 'inbound_wakeup'`, eq(chatActions.status, "processed"),
      sql`${chatActions.payload}->>'issueId' = ${input.issueId}`, sql`${joinedRequestId} = ${input.requestId}::uuid`))
    .orderBy(desc(chatActions.createdAt), desc(chatActions.id));
}

/** Fork: nobody has removed the message of this inbound action. */
export const liveSourceComment = sql`exists (select 1 from ${issueComments} source_comment where source_comment.company_id = ${chatActions.companyId}
  and source_comment.id::text = ${chatActions.payload}->>'commentId' and source_comment.deleted_at is null)`;

/** Fork: a request that went through all its tries. Whoever wrote it and the messages that joined it is told once: `speaks` is the
 * newest of them that nobody removed. An automatic review has its check instead. */
export async function outOfTriesGroup(db: DbOrTransaction, input: { companyId: string; issueId: string; deliveryId: string }) {
  const [own] = await db.select({ requestId: sql<string>`${joinedRequestId}` }).from(chatActions)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, chatActions.companyId), eq(agentWakeupRequests.id, chatActions.id)))
    .where(and(eq(chatActions.companyId, input.companyId), eq(chatActions.deliveryId, input.deliveryId), sql`${chatActions.kind} = 'inbound_wakeup'`));
  const group = own ? await joinedDeliveries(db, { ...input, requestId: own.requestId }) : [];
  const live = group.filter(message => !message.removed && !message.automatic).map(message => message.deliveryId);
  return { deliveryIds: group.map(message => message.deliveryId), live, speaks: live[0] === input.deliveryId,
    removed: group.find(message => message.deliveryId === input.deliveryId)?.removed ?? true };
}

/** Run statuses after which a run publishes nothing more for its request. */
export const FINISHED_RUN_STATUSES = ["succeeded", "failed", "interrupted", "timed_out", "cancelled"] as const;
/** `status in (...)` for FINISHED_RUN_STATUSES, for raw SQL over a run alias. */
export const finishedRunStatusSql = (status: SQL) =>
  sql`${status} in (${sql.raw(FINISHED_RUN_STATUSES.map(value => `'${value}'`).join(", "))})`;

export const responseRunColumns = {
  id: heartbeatRuns.id,
  companyId: heartbeatRuns.companyId,
  agentId: heartbeatRuns.agentId,
  responsibleUserId: heartbeatRuns.responsibleUserId,
  activeIdentityContextId: heartbeatRuns.activeIdentityContextId,
  nativeIssueId: heartbeatRuns.nativeIssueId,
  issueId: heartbeatRuns.issueId,
  status: heartbeatRuns.status,
  createdAt: heartbeatRuns.createdAt,
  updatedAt: heartbeatRuns.updatedAt,
  continuesAutomatically: sql<boolean>`coalesce(${continuesAutomaticallySql("heartbeat_runs")}, false)`,
  // Terminal execution can precede native presentation commit. Until its
  // durable decision exists, missing output is undecided rather than failure.
  nativePresentationPending: sql<boolean>`coalesce(
    ${heartbeatRuns.status} = 'succeeded'
    and ${heartbeatRuns.runtimeMode} = 'native'
    and ${heartbeatRuns.resultJson} #>> '{responsePublication,state}' is distinct from 'failed'
    and (${heartbeatRuns.nativePhase} is distinct from 'committed'
      or ${heartbeatRuns.resultJson}->'presentationDecision'->>'schema' is distinct from 'paperclip.run_presentation_decision.v1'
      or coalesce(${heartbeatRuns.resultJson}->'presentationDecision'->>'commentAction', '') not in ('none', 'create', 'reuse')),
    false
  )`,
  // Project only the server-committed no-publication decision, never the
  // potentially large native result or model-authored summary.
  responsePublicationFailed: sql<boolean>`coalesce(${heartbeatRuns.resultJson} #>> '{responsePublication,state}' = 'failed', false)`,
  passiveResponseWait: sql<boolean>`coalesce(
    ${heartbeatRuns.status} = 'succeeded'
    and ${heartbeatRuns.runtimeMode} = 'native'
    and ${heartbeatRuns.nativePhase} = 'committed'
    and ${heartbeatRuns.resultJson}->>'finalizationPhase' = 'committed'
    and ${heartbeatRuns.resultJson}->>'finalizationReasonCode' in
      ('external_chat_response_waiting', 'preserved_result_status_unproven')
    and ${heartbeatRuns.resultJson}->'nativeResult'->>'schema' = 'paperclip.run_result.v1'
    and ${heartbeatRuns.resultJson}->'nativeResult'->>'reportedWorkDisposition' = 'yielded'
    and ${heartbeatRuns.resultJson}->'nativeResult'->'continuation'->>'kind' = 'response_wake'
    and ${heartbeatRuns.resultJson}->'presentationDecision'->>'schema' = 'paperclip.run_presentation_decision.v1'
    and ${heartbeatRuns.resultJson}->'presentationDecision'->>'chosenSource' = 'none'
    and ${heartbeatRuns.resultJson}->'presentationDecision'->>'commentAction' = 'none'
    and ${heartbeatRuns.resultJson}->'presentationDecision'->'reasonCodes' @> '["yielded_control_plane_wait"]'::jsonb,
    false
  )`,
  contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object(
    'issueId', ${heartbeatRuns.contextSnapshot}->'issueId',
    'taskId', ${heartbeatRuns.contextSnapshot}->'taskId',
    'wakeCommentId', ${heartbeatRuns.contextSnapshot}->'wakeCommentId',
    'wakeCommentIds', ${heartbeatRuns.contextSnapshot}->'wakeCommentIds'
  )`,
};

export type GitHubResponseRunInput = {
  companyId: string; endpointId: string; agentId: string; issueId: string | null;
  deliveryId: string; sourceMessageId: string | null;
};
type RunRow = Omit<Awaited<ReturnType<typeof readRunRows>>[number], "ordinal">;
type ResponseRun = Omit<RunRow, "wokeForRequest" | "requestRunId">;
export type GitHubResponseRunState = { latestRun: ResponseRun | undefined; ownsLatestRequest: boolean;
  /** The latest finished run that woke for this request, which can differ from the latest run. */
  finishedRequestRun: ResponseRun | null;
  latestContinuesRequestRun: boolean };
/** The state of one request of a batch, or the 403 that its single read throws. */
export type GitHubResponseRunRead = GitHubResponseRunState | { forbidden: HttpError };

/** A value of the run reads: a literal of one request in a single read, or a
 * column of the request row in a batch read. */
type Value = string | SQL;
type Of = Record<"companyId" | "endpointId" | "agentId" | "issueId" | "deliveryId", Value>;

/** The assigned agent's latest run bound to the issue, where a run's issue is
 * coalesce(native_issue_id, context_snapshot->>'issueId'). The two precedence
 * branches are disjoint and each uses an issue index. */
const latestRunId = (of: Of) => sql`(select latest.id from (
    (select r.id, r.created_at from ${heartbeatRuns} r
      where r.company_id = ${of.companyId}::uuid and r.native_issue_id = ${of.issueId}::uuid and r.agent_id = ${of.agentId}::uuid
      order by r.created_at desc, r.id desc limit 1)
    union all
    (with issue_runs as materialized (
       -- As in the terminal sweep, look up the issue before testing the agent.
       select r.id, r.created_at, r.agent_id from ${heartbeatRuns} r
       where r.company_id = ${of.companyId}::uuid and r.native_issue_id is null
         and r.context_snapshot->>'issueId' = ${of.issueId}::text
     )
     select id, created_at from issue_runs where agent_id = ${of.agentId}::uuid
     order by created_at desc, id desc limit 1)
  ) latest order by latest.created_at desc, latest.id desc limit 1)`;
/** Whether one of the request's inbound comments matches `match`. */
const requestLink = (of: Of, match: (commentId: SQL) => SQL) => sql<boolean>`exists (select 1 from ${chatMessageLinks} l
  where l.company_id = ${of.companyId}::uuid and l.endpoint_id = ${of.endpointId}::uuid
    and l.delivery_id = ${of.deliveryId}::uuid and l.direction = 'inbound' and (${match(sql`l.comment_id`)}))`;
/** Whether a run with this context snapshot woke for the comment. */
const wokeFor = (snapshot: SQL, commentId: SQL) => sql`${commentId}::text = ${snapshot}->>'wakeCommentId'
  or coalesce(${snapshot}->'wakeCommentIds', '[]'::jsonb) ? ${commentId}::text`;
/** Whether the run woke for one of the request's inbound comments. */
const wokeForRequest = (of: Of) => requestLink(of, commentId => wokeFor(sql`${heartbeatRuns.contextSnapshot}`, commentId));

/** The request's own run when it has finished: the latest run that woke for
 * the request, by a wake comment or by an accepted identity context for the
 * request's comment. Null while that run is still queued or running. A newer
 * run woken by another request can follow it within seconds, so the task's
 * latest run alone cannot say how this request ended. */
/** Whether the run aliased `run` is bound to the issue: its native issue, else
 * its context snapshot's issue. Index-friendly form of
 * coalesce(native_issue_id, context_snapshot->>'issueId'). */
export const runBoundToIssue = (run: SQL, issueId: Value) => sql`(${run}.native_issue_id = ${issueId}::uuid
  or (${run}.native_issue_id is null and ${run}.context_snapshot->>'issueId' = ${issueId}::text))`;
/** Whether the run aliased `run` woke for the comment: by a wake comment, or by
 * an accepted identity context for that comment. */
export const runWokeForComment = (run: SQL, commentId: SQL) => sql`(${wokeFor(sql`${run}.context_snapshot`, commentId)}
  or exists (select 1 from ${runIdentityContexts} c where c.id = ${run}.active_identity_context_id
    and c.run_id = ${run}.id and c.company_id = ${run}.company_id and c.status = 'accepted' and c.message_id = ${commentId}))`;

/** Whether the message of the identity context aliased `context` arrived over a channel. */
const inboundMessage = (context: SQL) => sql`exists (select 1 from ${chatMessageLinks} cl
  where cl.company_id = ${context}.company_id and cl.comment_id = ${context}.message_id and cl.direction = 'inbound')`;
/** Whether the run aliased `run` continues the comment through its identity
 * lineage, as chatRunSourceMessageId decides: walking from its active context
 * through accepted parents of the same person and agent on the issue, the first
 * message that arrived over a channel is the comment. A run that a person's task
 * message woke after a stopped run continues that run's request this way. */
const runContinuesComment = (run: SQL, commentId: SQL, issueId: Value) => sql`exists (with recursive lineage(parent_context_id, message_id, linked, depth) as (
      select c.parent_context_id, c.message_id, ${inboundMessage(sql`c`)}, 1 from ${runIdentityContexts} c
      where c.id = ${run}.active_identity_context_id and c.run_id = ${run}.id and c.company_id = ${run}.company_id
        and c.status = 'accepted' and c.responsible_user_id is not distinct from ${run}.responsible_user_id
    union all
      select p.parent_context_id, p.message_id, ${inboundMessage(sql`p`)}, l.depth + 1 from lineage l
      join ${runIdentityContexts} p on p.id = l.parent_context_id and p.company_id = ${run}.company_id
        and p.status = 'accepted' and p.responsible_user_id is not distinct from ${run}.responsible_user_id
      join ${heartbeatRuns} pr on pr.id = p.run_id and pr.company_id = p.company_id and pr.agent_id = ${run}.agent_id
        and ${runBoundToIssue(sql`pr`, issueId)}
      where not l.linked and l.depth < 20)
    select 1 from lineage where linked and message_id = ${commentId})`;

/** Whether the run aliased `run` is a later run of the request whose GitHub
 * response a status notice settled, so the terminal sweeps may settle it again:
 * the run woke for one of the request's comments, or it continues the request
 * through its identity lineage AND published on GitHub for this request. Every
 * later run of the task inherits the lineage, so a run that published nothing
 * for the request, such as a failed unrelated question, never replaces its notice. */
export const runRevisitsRequest = (run: SQL, request: Record<"companyId" | "endpointId" | "deliveryId" | "issueId", SQL>) =>
  sql`exists (select 1 from ${chatMessageLinks} sl
    where sl.company_id = ${request.companyId} and sl.endpoint_id = ${request.endpointId}
      and sl.delivery_id = ${request.deliveryId} and sl.direction = 'inbound'
      and (${runWokeForComment(run, sql`sl.comment_id`)} or (${runContinuesComment(run, sql`sl.comment_id`, request.issueId)}
        and exists (select 1 from ${chatActions} pa where pa.company_id = ${request.companyId}
          and pa.endpoint_id = ${request.endpointId} and pa.delivery_id = ${request.deliveryId}
          and pa.kind = 'github_review_publication' and pa.status = 'processed'
          and pa.payload->'session'->>'runId' = ${run}.id::text))))`;

const finishedRequestRunId = (of: Of) => sql<string | null>`(select case
    when ${finishedRunStatusSql(sql`q.status`)} then q.id end
  from ${heartbeatRuns} q
  where q.company_id = ${of.companyId}::uuid and q.agent_id = ${of.agentId}::uuid
    and ${runBoundToIssue(sql`q`, of.issueId)}
    and ${requestLink(of, commentId => runWokeForComment(sql`q`, commentId))}
  order by q.created_at desc, q.id desc limit 1)`;

const request = sql.identifier("github_response_request");
const column = (name: string) => sql`${request}.${sql.identifier(name)}`;
const columns: Array<[keyof Of, string]> = [["companyId", "company_id"], ["endpointId", "endpoint_id"],
  ["agentId", "agent_id"], ["issueId", "issue_id"], ["deliveryId", "delivery_id"]];

/** The latest run of each request, in one statement. For each request row the
 * lateral subquery is the single read with the request columns in place of
 * the literals. */
async function readRunRows(db: Db, inputs: Array<GitHubResponseRunInput & { issueId: string }>) {
  const of = Object.fromEntries(columns.map(([key, name]) => [key, column(name)])) as Of;
  return db.select({ ordinal: sql<number>`${pinned("github.response-run-state")} ${column("ordinal")}`.mapWith(Number), ...responseRunColumns,
    wokeForRequest: wokeForRequest(of), requestRunId: finishedRequestRunId(of) })
    .from(sql`${rowsOfLists("github_response_request", columns.map(([key, name]) => ({ name, type: "uuid" as const, values: inputs.map(input => input[key]) })))}
      cross join lateral (select ${latestRunId(of)} as id) latest_request_run`)
    .innerJoin(heartbeatRuns, and(sql`${heartbeatRuns.id} = latest_request_run.id`,
      sql`${heartbeatRuns.companyId} = ${column("company_id")}`));
}

const NO_RUN: GitHubResponseRunState = { latestRun: undefined, ownsLatestRequest: false, finishedRequestRun: null,
  latestContinuesRequestRun: false };

function ownership(input: GitHubResponseRunInput, row: RunRow | undefined, originMessageId: string | null,
  finished: Map<string, ResponseRun>, continuations: Set<string>): GitHubResponseRunState {
  if (!row) return NO_RUN;
  const { wokeForRequest: requestRunIsLatest, requestRunId, ...latestRun } = row;
  const ownsLatestRequest = requestRunIsLatest ||
    (!!input.sourceMessageId && originMessageId === input.sourceMessageId);
  return { latestRun, ownsLatestRequest,
    finishedRequestRun: !requestRunId ? null : requestRunId === latestRun.id ? latestRun : finished.get(requestRunId) ?? null,
    latestContinuesRequestRun: !!requestRunId && continuations.has(`${latestRun.id}:${requestRunId}`) };
}

const continuedRunId = (run: SQL) => sql`coalesce(${canonicalExecutionUuid(sql`${run}.context_snapshot->>'previousRunId'`)},
  ${run}.retry_of_run_id, ${canonicalExecutionUuid(sql`${run}.context_snapshot->>'retryOfRunId'`)})`;

async function readContinuations(db: Db, rows: RunRow[]) {
  const pairs = [...new Map(rows.filter(row => row.continuesAutomatically && row.requestRunId && row.requestRunId !== row.id)
    .map(row => [`${row.id}:${row.requestRunId}`, row])).values()];
  const found = new Set<string>();
  if (!pairs.length) return found;
  const result = await db.execute<{ latest_id: string; request_id: string }>(sql`with recursive
    pairs(company_id, latest_id, request_id) as (select * from unnest(
      ${sql.param(pairs.map(row => row.companyId))}::uuid[], ${sql.param(pairs.map(row => row.id))}::uuid[],
      ${sql.param(pairs.map(row => row.requestRunId))}::uuid[])),
    chain(company_id, latest_id, request_id, run_id, depth) as (
      select p.company_id, p.latest_id, p.request_id, ${continuedRunId(sql`r`)}, 1
        from pairs p join ${heartbeatRuns} r on r.id = p.latest_id and r.company_id = p.company_id
      union all
      select c.company_id, c.latest_id, c.request_id, ${continuedRunId(sql`r`)}, c.depth + 1
        from chain c join ${heartbeatRuns} r on r.id = c.run_id and r.company_id = c.company_id
        where c.run_id <> c.request_id and c.depth < 20)
    select distinct latest_id, request_id from chain where run_id = request_id`);
  for (const row of result)
    found.add(`${row.latest_id}:${row.request_id}`);
  return found;
}

/** The response columns of the earlier finished runs of the rows, in one statement. */
async function readFinishedRuns(db: Db, rows: RunRow[]) {
  const ids = [...new Set(rows.flatMap(row => row.requestRunId && row.requestRunId !== row.id ? [row.requestRunId] : []))];
  const found = new Map<string, ResponseRun>();
  if (!ids.length) return found;
  for (const run of await db.select(responseRunColumns).from(heartbeatRuns).where(inArray(heartbeatRuns.id, ids))) found.set(run.id, run);
  return found;
}

/** Shared request ownership and presentation state for delivery and recovery. */
export async function readGitHubResponseRun(db: Db, input: GitHubResponseRunInput): Promise<GitHubResponseRunState> {
  const { issueId } = input;
  if (!issueId) return NO_RUN;
  const of = { ...input, issueId };
  const [row] = await db.select({ ...responseRunColumns, wokeForRequest: wokeForRequest(of),
    requestRunId: finishedRequestRunId(of) }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), sql`${heartbeatRuns.id} = ${latestRunId(of)}`));
  const originMessageId = row?.activeIdentityContextId ? await chatRunSourceMessageId(db, row,
    { allowLegacyWakeComment: true, provider: "github" }) : null;
  const rows = row ? [row] : [];
  return ownership(input, row, originMessageId, await readFinishedRuns(db, rows), await readContinuations(db, rows));
}

/** `readGitHubResponseRun` for a page of requests: one latest-run read for the
 * whole page, then one batched provenance check of its distinct runs, which
 * reuses the single check's reads. Each request gets, by position, the state a
 * separate call returns or the 403 that call throws. */
export async function readGitHubResponseRuns(db: Db, inputs: GitHubResponseRunInput[]): Promise<GitHubResponseRunRead[]> {
  const bound = inputs.flatMap((input, index) => input.issueId ? [{ index, input: { ...input, issueId: input.issueId } }] : []);
  const found = new Map<number, RunRow>();
  if (bound.length) {
    for (const { ordinal, ...row } of await readRunRows(db, bound.map(entry => entry.input))) found.set(bound[ordinal - 1]!.index, row);
  }
  const runs = [...new Map([...found.values()].filter(row => row.activeIdentityContextId).map(row => [row.id, row])).values()];
  const checked = await chatRunSourceMessageIds(db, runs, { allowLegacyWakeComment: true, provider: "github" });
  const finished = await readFinishedRuns(db, [...found.values()]);
  const continuations = await readContinuations(db, [...found.values()]);
  const origins = new Map(runs.map((run, index) => [run.id, checked[index]!]));
  return inputs.map((input, index) => {
    const row = found.get(index);
    const origin = row ? origins.get(row.id) : undefined;
    if (origin && "forbidden" in origin) return { forbidden: origin.forbidden };
    return ownership(input, row, origin?.messageId ?? null, finished, continuations);
  });
}
