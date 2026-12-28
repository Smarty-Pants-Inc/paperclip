import { and, asc, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issueRelations, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../lib/queued-comment-context.js";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { projectHumanInteractionResponse } from "./execution-continuation.js";
import { listIssueDependencyReadinessMap } from "./issues.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { isVerifiedDependencyInteractionResponse, queuedInteractionId } from "./queued-interaction-response.js";

export async function listUnresolvedBlockerSummaries(
  dbOrTx: Pick<Db, "select">,
  companyId: string,
  issueId: string,
  unresolvedBlockerIssueIds: string[],
) {
  const ids = [...new Set(unresolvedBlockerIssueIds.filter(Boolean))];
  if (ids.length === 0) return [];
  return dbOrTx
    .select({
      id: issues.id,
      identifier: issues.identifier,
      title: issues.title,
      status: issues.status,
      priority: issues.priority,
      assigneeAgentId: issues.assigneeAgentId,
      assigneeUserId: issues.assigneeUserId,
    })
    .from(issueRelations)
    .innerJoin(issues, eq(issueRelations.issueId, issues.id))
    .where(
      and(
        eq(issueRelations.companyId, companyId),
        eq(issueRelations.type, "blocks"),
        eq(issueRelations.relatedIssueId, issueId),
        inArray(issues.id, ids),
      ),
    )
    .orderBy(asc(issues.title));
}

/** What admission writes into the run of an answer that starts at once while other tasks still block its task. Null: the
 * task has no open blocker, or this is no answer of a person to this agent's card. The caller holds the task's lock. */
async function blockedAnswerScope(tx: Db, input: { companyId: string; issueId: string; agentId: string; context: unknown }) {
  if (!await isVerifiedDependencyInteractionResponse(tx, input)) return null;
  const readiness = (await listIssueDependencyReadinessMap(tx, input.companyId, [input.issueId])).get(input.issueId);
  if (!readiness || readiness.isDependencyReady) return null;
  return {
    dependencyBlockedInteraction: true,
    unresolvedBlockerIssueIds: readiness.unresolvedBlockerIssueIds,
    unresolvedBlockerCount: readiness.unresolvedBlockerCount,
    unresolvedBlockerSummaries: await listUnresolvedBlockerSummaries(tx, input.companyId, input.issueId, readiness.unresolvedBlockerIssueIds),
  };
}

/** An answer that waited in line was saved before admission looked at the blockers, or before there were any. Its run gets
 * the scope when it leaves the line. Without it the start rule cancels the run because the task is blocked. */
export async function scopeWaitingAnswer(tx: Db, input: { companyId: string; issueId: string; agentId: string; context: Record<string, unknown> }) {
  Object.assign(input.context, await blockedAnswerScope(tx, input));
}

/** The turn before, a comment's for example, opened with this very answer and replied, and the task is blocked: the answer
 * needs no turn of its own. Until now the start rule cancelled that second turn. */
export async function blockedTaskHeardAnswer(tx: Db, input: { companyId: string; issueId: string; agentId: string; runId: string; payload: unknown }) {
  const id = queuedInteractionId(input.payload);
  if (!id || !await blockedAnswerScope(tx, { ...input, context: input.payload })) return false;
  const [row] = await tx.select({ card: issueThreadInteractions, opening: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeOpeningHumanResponses'` })
    .from(heartbeatRuns).innerJoin(issues, and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId), eq(issues.status, "blocked")))
    .innerJoin(issueThreadInteractions, and(eq(issueThreadInteractions.id, id), eq(issueThreadInteractions.issueId, issues.id)))
    .innerJoin(issueComments, and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, issues.id),
      eq(issueComments.createdByRunId, heartbeatRuns.id), eq(issueComments.authorAgentId, input.agentId), isNull(issueComments.deletedAt),
      sql`length(btrim(${issueComments.body})) > 0`,
      sql`coalesce(${issueComments.clientRequestId}, '') not like ${`${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX}%`}`))
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.status, "succeeded"))).limit(1);
  const answer = row && projectHumanInteractionResponse(row.card);
  if (!answer) return false;
  const opening = parseObject(row.opening), revision = nativeSha256(answer);
  return parseObject(opening.bootstrap)[id] === revision || parseObject(opening.resume)[id] === revision;
}

/** The task was blocked after the answer's run was queued, so the run has no scope and is refused. The answer goes back in
 * line, and leaves it with the scope. A run that has the scope is never returned here, so this cannot go round. */
export async function returnAnswerRefusedByBlock(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string, errorCode: string, now: Date) {
  const context = parseObject(run.contextSnapshot);
  if (errorCode !== "issue_not_in_progress" || !run.wakeupRequestId || context.dependencyBlockedInteraction === true
    || run.resultJson?.firstTurnDispatchCommitted || parseObject(run.usageJson?.budgetDispatch).handedOffAt) return null;
  const [task] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId }).from(issues)
    .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId)));
  if (task?.status !== "blocked" || task.assigneeAgentId !== run.agentId
    || !await blockedAnswerScope(tx, { companyId: run.companyId, issueId, agentId: run.agentId, context })) return null;
  const [returned] = await tx.update(agentWakeupRequests).set({
    status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null, error: null, reason: "issue_commented", updatedAt: now,
    // A request that started at once may not have kept its context. The line reads it from there.
    payload: sql`jsonb_build_object(${DEFERRED_WAKE_CONTEXT_KEY}::text, ${JSON.stringify(context)}::jsonb) || ${agentWakeupRequests.payload}`,
  }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
    inArray(agentWakeupRequests.status, ["queued", "claimed"]))).returning({ id: agentWakeupRequests.id });
  if (returned) await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: returned.id });
  return returned?.id ?? null;
}
