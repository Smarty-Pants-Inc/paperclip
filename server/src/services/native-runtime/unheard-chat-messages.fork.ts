// Fork: in a chat, a person's start fell before its turn, and something else ran there before the person's next start: a
// report, or a run for somebody else. Admission looks at the chat's latest run only, so nobody brought that message any
// more. The person's next start takes it along here, under the task's lock, where every start of a chat passes.
import { and, asc, desc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, nativeRunResults, type issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext } from "../../lib/queued-comment-context.js";
import { currentConversationCommentCondition } from "../agent-conversations.js";
import { answeredFromAlarmSql } from "../conversation-owed-input.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { isReattachmentLoss } from "../heartbeat/restart-interrupted-turn.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";

type Row = Record<string, unknown>;
const record = (value: unknown): Row => value && typeof value === "object" && !Array.isArray(value) ? value as Row : {};
const FELL = ["failed", "timed_out", "interrupted"], LIVE = ["queued", "running", "scheduled_retry"];
/** Somebody stopped the run, or a pause holds it: its messages went back to the person or wait for the pause's end. */
const STOPS = ["personStop", "personStopHeld", "startupCancellation", "cancelledByUserId", "cancellation", "treeHoldSuppression"] as const;
/** How far back to look, and in how many fallen starts of the person a message may have been. A message that makes every
 * start fall must not keep the later ones from an answer for good. */
const RUNS = 32, STARTS = 5;

/** A start for a message, not a report, a card's answer or a run that sends its one request only. */
const forMessage = (context: Row) => context.wakeReason !== "chat_task_completed" && !context.interactionId && !context.antigravitySwarmCommentId;

/** The run's context with the unheard messages before its own, or null when there are none. The run's own message stays the
 * last one: what the agent may do for the person is read from it, and from its request, which isn't touched. */
export async function withUnheardMessages(tx: Pick<Db, "select">, issue: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect,
  context: Row): Promise<Row | null> {
  const person = issue.conversationUserId, last = context.wakeCommentId, { companyId, agentId } = run;
  if (!person || run.responsibleUserId !== person || typeof last !== "string" || !isUuidLike(last) || !forMessage(context) ||
      run.resultJson?.firstTurnDispatchCommitted) return null;
  // Columns only: a chat in which nothing fell lately asks no more than this.
  const recent = await tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, person: heartbeatRuns.responsibleUserId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issue.id), eq(heartbeatRuns.agentId, agentId), ne(heartbeatRuns.id, run.id)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(RUNS);
  if (!recent.some(row => row.person === person && FELL.includes(row.status))) return null;

  const runs = await tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, person: heartbeatRuns.responsibleUserId, error: heartbeatRuns.error,
    mode: heartbeatRuns.runtimeMode, startedAt: heartbeatRuns.startedAt, retryOf: heartbeatRuns.retryOfRunId,
    context: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["wakeReason", "interactionId", "antigravitySwarmCommentId", "conversationSessionGeneration",
      "wakeCommentId", "wakeCommentIds", "firstTurnQueuedInput"]),
    result: heartbeatRunJsonKeys(heartbeatRuns.resultJson, [...STOPS, "executionRecovery", "firstTurnDispatchCommitted", "queuedSteeringAcknowledgements"]),
    // The outer table is named in full: a selected column alone would mean the inner table's.
    worked: sql<boolean>`case when heartbeat_runs.status in ('failed', 'timed_out', 'interrupted') then exists (select 1 from ${heartbeatRunEvents} e
        where e.company_id = heartbeat_runs.company_id and e.run_id = heartbeat_runs.id and (e.event_type like 'turn.%' or e.event_type like 'tool.%' or e.event_type like 'item.%'
          or e.event_type in ('provider.event', 'provider.rpc_result', 'run.result.proposed') or (e.event_type = 'adapter.invoke' and heartbeat_runs.runtime_mode <> 'native')))
      or exists (select 1 from ${nativeRunResults} r where r.company_id = heartbeat_runs.company_id and r.run_id = heartbeat_runs.id) else true end`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, recent.map(row => row.id))))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id));
  const fallen = new Map<string, number>(), had = new Set<string>();
  for (const row of runs) {
    const from = record(row.context), result = record(row.result), claimed = record(from.firstTurnQueuedInput);
    if (from.conversationSessionGeneration != null && from.conversationSessionGeneration !== issue.conversationSessionGeneration) break;
    const ids = [...new Set([...queuedCommentIdsFromRunContext(from), from.wakeCommentId,
      ...(claimed.runId === row.id && Array.isArray(claimed.commentIds) ? claimed.commentIds : []),
      ...Object.keys(record(result.queuedSteeringAcknowledgements))])].filter((id): id is string => typeof id === "string" && isUuidLike(id));
    const stopped = STOPS.some(key => result[key] != null);
    // A native run commits its first turn before it sends anything. Before a run is native, only its own record says that no work began.
    if (row.person === person && FELL.includes(row.status) && !stopped && !row.worked && result.firstTurnDispatchCommitted !== true && !isReattachmentLoss(row.error) &&
        (row.mode === "native" || record(result.executionRecovery).providerWorkStarted === false)) {
      for (const id of ids) fallen.set(id, (fallen.get(id) ?? 0) + (row.retryOf ? 0 : 1));
      continue;
    }
    // The server's own next start was withdrawn before it began: what it was for is still in the fallen one.
    if (row.status === "cancelled" && !row.startedAt && !stopped) continue;
    for (const id of ids) had.add(id);
    // The person's last start that had a turn had brought all that was unheard until then.
    if (row.person === person && forMessage(from) && !stopped && row.status !== "cancelled" && !LIVE.includes(row.status)) break;
  }
  const own = queuedCommentIdsFromRunContext(context);
  let unheard = [...fallen].filter(([id, starts]) => starts < STARTS && !had.has(id) && id !== last && !own.includes(id)).map(([id]) => id);
  if (!unheard.length) return null;

  // A message that still waits on a request of its own gets its turn from that one.
  const waiting = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId), isNull(agentWakeupRequests.runId),
    inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
    sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`));
  const owned = new Set(waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
  const delivered = await deliveredQueuedCommentIds(tx, { companyId, issueId: issue.id, agentId, commentIds: unheard });
  unheard = unheard.filter(id => !owned.has(id) && !delivered.has(id));
  if (!unheard.length) return null;

  const carried = queuedCommentIdsFromRunContext({ wakeCommentIds: context.carriedQuestionCommentIds }).filter(isUuidLike);
  const saved = (await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issue.id), inArray(issueComments.id, [...new Set([...unheard, ...carried, last])]),
    eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, person), isNull(issueComments.authorAgentId), isNull(issueComments.createdByRunId),
    isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration), sql`btrim(${issueComments.body}) <> '/new'`,
    // One that the agent has answered from the alarm's own task isn't unheard any more.
    sql`(${issueComments.id} = ${last} or not ${answeredFromAlarmSql({ companyId: sql`issue_comments.company_id`, issueId: sql`issue_comments.issue_id`, id: sql`issue_comments.id` })})`,
    currentConversationCommentCondition())).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).map(row => row.id);
  // This start is for somebody else's words, or for a message that is gone.
  if (!saved.includes(last) || !saved.some(id => unheard.includes(id))) return null;
  const before = saved.filter(id => id !== last), rest = own.filter(id => id !== last && !before.includes(id));
  return { ...withQueuedCommentIdsInRunContext(context, [...before, ...rest, last]), carriedQuestionCommentIds: [...new Set([...before, ...carried])] };
}

/** Whether a later start in the chat has this fallen run's message with it. The caller holds the task's lock, as that start did
 * when it took the message: of the two, the one that comes second sees the other. Planned as well, the message would be answered twice. */
export async function laterStartHasMessage(tx: Pick<Db, "select">, run: typeof heartbeatRuns.$inferSelect, issueId: string) {
  const commentId = run.contextSnapshot?.wakeCommentId;
  if (typeof commentId !== "string") return false;
  const [later] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.agentId, run.agentId), ne(heartbeatRuns.id, run.id),
    sql`${heartbeatRuns.createdAt} >= ${run.createdAt.toISOString()}::timestamptz and exists (select 1 from issues chat where chat.id = ${issueId} and chat.conversation_agent_id is not null)`,
    sql`${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds' ? ${commentId}`,
    // One that was withdrawn before it began leaves the message where it was, unless the person stopped it.
    sql`(${heartbeatRuns.status} <> 'cancelled' or ${heartbeatRuns.startedAt} is not null or coalesce(${heartbeatRuns.resultJson} ? 'personStop', false))`)).limit(1);
  if (later) return true;
  // Or HQ's own alarm has asked for this message's start since (person-message-alarm.ts), whether that has its run already or not.
  const [asked] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.idempotencyKey, `person-message:${commentId}`),
    sql`${agentWakeupRequests.createdAt} >= ${run.createdAt.toISOString()}::timestamptz and (${agentWakeupRequests.status} <> 'cancelled' or ${agentWakeupRequests.runId} is not null)`)).limit(1);
  return !!asked;
}
