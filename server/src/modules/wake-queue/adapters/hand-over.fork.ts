import { randomUUID } from "node:crypto";
import { agentWakeupRequests as wakes, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { and, asc, eq, inArray, isNotNull, isNull, or, sql } from "drizzle-orm";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../../../lib/queued-comment-context.js";
import { notifyCancelledWorkspacePreservation } from "../../../services/cancelled-workspace-preservation-notifications.js";
import { notifyChatRunMilestones } from "../../../services/chat-run-milestone-notifications.js";
import { notifyDeferredExecutionWork } from "../../../services/deferred-execution-notifications.js";
import { notifyExecutionRunWork } from "../../../services/execution-control-notifications.js";
import { notifyInstructionCollection } from "../../../services/instruction-collection-notifications.js";
import { deliveredQueuedCommentIds } from "../../../services/queued-comment-delivery.js";
import { notifyScheduledRetryCancellation } from "../../../services/scheduled-retry-cancellation-notifications.js";
import { deferredWorkIntentWait } from "../../../services/work-intent-outbox.js";
import { parseObject } from "../domain/values.js";

const HANDED_OVER = "The task was handed on before this start began. What a person had written went to the new holder.";
/** No agent holds the task: the next one that gets it receives what a person had put into this request. */
export const KEPT_FOR_NEXT_HOLDER = "The task was handed on before this start began. What a person had written waits for the next agent.";

/** The task changed hands after a person's message was saved and before its start was: the present holder is asked. */
export class TaskHandedOnError extends Error {
  constructor(readonly holderAgentId: string) { super("The task was handed on before this message's start was saved"); }
}

/** A person's own words, answer or question. What an approved tool or a new connection gave back stays with the agent that had asked for it. */
export const isForTheHolder = (actorType: string | null | undefined, payload: Record<string, unknown> | null) => actorType === "user" &&
  ["comment", "interaction", "annotation_reaction"].includes(String(payload?.mutation)) && !payload?.toolAction && payload?.interactionKind !== "connection_intent";

/** Under the caller's task lock: a former holder's start that has not begun ends. What a person had put into it (messages, a card's answer, an annotation
 * question) is saved once for the new holder, in its order and on that person's access; the hand-over's own start takes it, or the saved-request worker
 * starts it. A start that has begun and an external chat's own receipt are left alone. Returns the requests saved for the new holder. */
export async function handOverWaitingStarts(tx: Db, input: { companyId: string; issueId: string; fromAgentId: string | null; toAgentId: string | null }): Promise<string[]> {
  const { companyId, issueId, fromAgentId, toAgentId } = input;
  if (fromAgentId && fromAgentId === toAgentId) return [];
  const byPerson = eq(wakes.requestedByActorType, "user");
  const waiting = await tx.select({ wake: wakes, run: { id: heartbeatRuns.id, status: heartbeatRuns.status, context: heartbeatRuns.contextSnapshot } })
    .from(wakes).leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, wakes.runId)))
    .where(and(eq(wakes.companyId, companyId), sql`${wakes.payload}->>'issueId' = ${issueId}`, sql`coalesce(${wakes.idempotencyKey}, '') not like 'chat-inbound:%'`,
      or(eq(wakes.error, KEPT_FOR_NEXT_HOLDER), and(sql`${wakes.error} is distinct from ${HANDED_OVER}`, or(
        and(eq(wakes.status, "deferred_issue_execution"), isNull(wakes.runId)),
        and(isNotNull(heartbeatRuns.id), isNull(heartbeatRuns.startedAt), fromAgentId ? or(byPerson, eq(wakes.agentId, fromAgentId)) : byPerson, or(
          inArray(heartbeatRuns.status, ["queued", "scheduled_retry"]),
          // The request that hands the task on may have stopped it already, just before this transaction.
          and(eq(heartbeatRuns.status, "cancelled"), eq(heartbeatRuns.errorCode, "issue_reassigned"), sql`not exists (select 1 from heartbeat_runs later
            where later.company_id = ${companyId} and later.context_snapshot->>'issueId' = ${issueId} and later.started_at > ${heartbeatRuns.createdAt})`))))))))
    .orderBy(asc(wakes.id)).for("update", { of: wakes }); // Locked by id, as promoteDeferredWorkIntents does.
  if (!waiting.length) return [];
  waiting.sort((a, b) => a.wake.requestedAt.getTime() - b.wake.requestedAt.getTime());
  const now = new Date(), ended = new Set<string>();
  for (const run of new Map(waiting.flatMap(({ run }) => run ? [[run.id, run] as const] : [])).values()) {
    if (run.status !== "cancelled") {
      for (const notify of [notifyExecutionRunWork, notifyInstructionCollection, notifyCancelledWorkspacePreservation, notifyScheduledRetryCancellation]) await notify(tx, { companyId, runId: run.id });
      await notifyChatRunMilestones(tx, { companyId, issueId });
      const stopped = await tx.update(heartbeatRuns).set({ status: "cancelled", finishedAt: now, updatedAt: now, error: HANDED_OVER, errorCode: "issue_reassigned",
        executionStatusDeliveryId: randomUUID(), // It never started: nothing of it is left to reconcile.
        resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"executionRecovery":{"kind":"bootstrap","providerWorkStarted":false}}'::jsonb`,
      }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, run.status), isNull(heartbeatRuns.startedAt))).returning({ id: heartbeatRuns.id });
      if (!stopped.length) continue;
    }
    ended.add(run.id);
  }
  const rows = waiting.filter(({ run }) => !run || ended.has(run.id)).map(({ wake, run }) => {
    const payload = parseObject(wake.payload);
    return { wake, run, payload, typed: payload.mutation !== "comment" && isForTheHolder(wake.requestedByActorType, payload),
      ids: [...queuedCommentIdsFromRunContext(run?.context), ...queuedCommentIdsFromWakePayload(payload), ...queuedCommentIdsFromRunContext(payload.taskRetry), payload.commentId]
        .filter((id): id is string => typeof id === "string" && id !== payload.sourceCommentId) };
  });
  const comments = new Map((await tx.select({ id: issueComments.id, author: issueComments.authorUserId, createdAt: issueComments.createdAt }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), sql`${issueComments.id}::text = any(${sql.param(rows.flatMap(row => row.ids))}::text[])`,
    eq(issueComments.authorType, "user"), isNotNull(issueComments.authorUserId), isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt)))).map(row => [row.id, row]));
  const executionWait = deferredWorkIntentWait("wake_lost", "The task was handed on. This goes to the agent that has it now.");
  const saved: Array<typeof wakes.$inferInsert> = [], settled: string[] = [];
  // A typed answer's own comment stays with that answer.
  const taken = new Set(rows.flatMap(row => row.typed ? queuedCommentIdsFromRunContext(row.payload) : []));
  for (const { wake, run, payload, typed, ids } of rows) {
    const live = ids.filter(id => comments.has(id));
    // A request saved beside a running turn may name a message that this turn has taken.
    const delivered = run ? new Set<string>() : await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId: wake.agentId, commentIds: live });
    const own = live.filter(id => !delivered.has(id));
    // Without a person's input a saved request keeps the rules it has.
    if (!run && !typed && !own.length && wake.error !== KEPT_FOR_NEXT_HOLDER) continue;
    settled.push(wake.id);
    const base = { companyId, agentId: toAgentId ?? wake.agentId, source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user" };
    if (typed) {
      const { [DEFERRED_WAKE_CONTEXT_KEY]: context, executionWait: _wait, ...fields } = payload;
      saved.push({ ...base, requestedByActorId: wake.requestedByActorId, requestedAt: wake.requestedAt, idempotencyKey: wake.idempotencyKey,
        payload: { ...fields, executionWait, [DEFERRED_WAKE_CONTEXT_KEY]: { ...fields, taskId: issueId, wakeReason: "issue_commented",
          source: parseObject(context).source ?? run?.context?.source, ...(payload.annotationReaction ? { annotationReactionUserId: wake.requestedByActorId } : {}) } } });
    }
    for (const id of own) {
      if (taken.has(id)) continue;
      taken.add(id);
      saved.push({ ...base, requestedByActorId: comments.get(id)!.author, requestedAt: comments.get(id)!.createdAt,
        payload: withQueuedCommentIdsInWakePayload({ issueId, mutation: "comment", executionWait, [DEFERRED_WAKE_CONTEXT_KEY]: {
          issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented" } }, [id]) });
    }
  }
  await tx.update(wakes).set({ status: "cancelled", finishedAt: now, updatedAt: now, error: toAgentId ? HANDED_OVER : KEPT_FOR_NEXT_HOLDER })
    .where(and(eq(wakes.companyId, companyId), or(inArray(wakes.id, settled), inArray(wakes.runId, [...ended]))));
  if (!toAgentId || !saved.length) return [];
  const requests = await tx.insert(wakes).values(saved).returning({ id: wakes.id });
  for (const { id } of requests) await notifyDeferredExecutionWork(tx, { companyId, requestId: id, immediate: true });
  return requests.map(request => request.id);
}
