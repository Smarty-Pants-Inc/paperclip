import { and, eq, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, environmentLeases, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { parseObject } from "../adapters/utils.js";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../lib/queued-comment-context.js";
import { currentConversationCommentCondition, isConversationReset } from "./agent-conversations.js";
import { openReplacement, readOperatorReplacement, unresolvedReplacement, writeOperatorReplacement,
  type OperatorReplacement } from "./operator-replacement.js";
import { lockReplacementSource, noCompetingReplacementWork } from "./operator-replacement-source.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Wake = typeof agentWakeupRequests.$inferSelect;
const phase = sql`${environmentLeases.operatorReplacement}->>'phase'`;

// Build on use: the lease and admission modules can load in either order.
function replacementHold() {
  return or(and(openReplacement, sql`${phase} = 'claimed'`), unresolvedReplacement,
    sql`${phase} = 'committed' and ${environmentLeases.operatorReplacement}->>'publicationPending' = 'true'`);
}

/** Intent alone never holds a task. A recovery or publication fence survives disabling the setting. */
export async function hasReplacementHold(db: Db, companyId: string, issueId: string): Promise<boolean> {
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, companyId), eq(environmentLeases.issueId, issueId), replacementHold(),
  )).limit(1);
  return Boolean(row);
}

const expired = sql`${environmentLeases.expiresAt} <= clock_timestamp()`;

/** The normal cleanup sweep owns expiry. Discovery is not authority: a claim,
 * cancellation or renewal can win while we wait for the original parents. */
export async function expireReplacementRequest(db: Db): Promise<void> {
  const [row] = await db.select({ move: environmentLeases.operatorReplacement }).from(environmentLeases)
    .where(and(openReplacement, sql`${phase} = 'requested'`, expired)).limit(1);
  const found = readOperatorReplacement(row?.move);
  if (!found) return;
  await db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const { lease } = await lockReplacementSource(tx, found);
    const move = readOperatorReplacement(lease.operatorReplacement);
    if (move?.phase !== "requested" || move.requestId !== found.requestId || !lease.expiresAt) return;
    const [due] = await tx.select({ due: expired }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, move.companyId), eq(environmentLeases.id, lease.id),
    ));
    if (due?.due) await writeOperatorReplacement(tx, lease, { ...move, phase: "blocked", reason: "expired" }, expired);
  });
}

// Accept only the ordinary issue.comment envelope. In particular, a reset,
// relay, plan, retry or interrupt isn't an ordinary Send with an extra field.
const commentContext = new Set(["source", "taskId", "issueId", "taskKey", "projectId", "commentId", "wakeReason", "wakeSource",
  "wakeCommentId", "wakeCommentIds", "wakeTriggerDetail", "conversationSessionGeneration", "conversationMode"]);
const commentPayload = new Set(["issueId", "commentId", "mutation", "interactionOrigin", DEFERRED_WAKE_CONTEXT_KEY]);
// Execution configuration persists these on the run before the session
// decision (heartbeat/execution-configuration.ts). They select credentials and
// skills for the turn; none changes which input the turn answers or how.
const preparedRunContext = new Set([...commentContext, "paperclipSecretIdentity", "paperclipHeldConfiguration",
  "aiConnection", "aiRouterTaskKey", "aiRouterSelection", "skillVersions", "skillSelectionSnapshot", "shadowedSkills"]);

function ordinaryComment(run: Run, wake: Wake, move: OperatorReplacement, task: typeof issues.$inferSelect, configured = false) {
  const payload = parseObject(wake.payload);
  const origin = parseObject(payload.interactionOrigin);
  const { commentId } = payload;
  if (run.companyId !== move.companyId || run.agentId !== move.agentId || run.issueId !== move.issueId
    || (run.nativeIssueId && run.nativeIssueId !== move.issueId) || run.scopeKind !== "issue"
    || run.invocationSource !== "automation" || run.triggerDetail !== "system" || run.retryOfRunId
    || run.scheduledRetryReason || run.scheduledRetryAttempt || run.processLossRetryCount
    || run.wakeupRequestId !== wake.id || wake.runId !== run.id || wake.companyId !== move.companyId || wake.agentId !== move.agentId
    || wake.source !== "automation" || wake.triggerDetail !== "system" || wake.reason !== "issue_commented" || wake.coalescedCount
    || wake.requestedByActorType !== "user" || wake.requestedByActorId !== move.actorId
    || origin.actorType !== "user" || origin.actorId !== move.actorId
    || payload.mutation !== "comment" || payload.issueId !== move.issueId || Object.keys(payload).some(k => !commentPayload.has(k))
    || typeof commentId !== "string" || !isUuidLike(commentId)) return null;
  // Before execution configuration the run context must be the bare envelope:
  // a pre-seeded router key or skill pin would steer that configuration.
  for (const [ctx, allowed] of [[parseObject(run.contextSnapshot), configured ? preparedRunContext : commentContext],
    [parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]), commentContext]] as const) {
    if (Object.keys(ctx).some(k => !allowed.has(k)) || ctx.source !== "issue.comment"
      || ctx.wakeReason !== wake.reason || ctx.wakeSource !== wake.source || ctx.wakeTriggerDetail !== wake.triggerDetail
      || ctx.issueId !== move.issueId || ctx.taskId !== move.issueId
      // The queue can add the owning project to the run after copying the wake context.
      || (ctx.projectId !== undefined && ctx.projectId !== task.projectId)
      || (ctx.taskKey !== move.issueId && (!task.identifier || ctx.taskKey !== task.identifier))
      || ctx.commentId !== commentId || ctx.wakeCommentId !== commentId
      || !Array.isArray(ctx.wakeCommentIds) || ctx.wakeCommentIds.length !== 1 || ctx.wakeCommentIds[0] !== commentId
      || (ctx.conversationSessionGeneration != null && ctx.conversationSessionGeneration !== task.conversationSessionGeneration)) return null;
  }
  return commentId;
}

/** Called under the issue lock, including at writer reservation. Re-read both
 * links: neither a queued projection nor a matching comment alone owns a run. */
export async function qualifyingReplacementComment(tx: Db, input: { move: OperatorReplacement; runId: string; configured?: boolean }) {
  const { move, runId } = input;
  const [row] = await tx.select({ run: heartbeatRuns, task: issues }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.id, move.issueId), eq(issues.companyId, move.companyId)))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, move.companyId), eq(heartbeatRuns.status, "running")));
  if (!row) return null;
  const { run, task } = row;
  if (!run.startedAt || run.finishedAt || task.executionRunId !== run.id || task.assigneeAgentId !== move.agentId
    || run.responsibleUserId !== move.actorId || (task.conversationUserId && task.conversationUserId !== move.actorId)
    || (task.conversationAgentId && task.conversationAgentId !== move.agentId) || ["done", "cancelled"].includes(task.status)) return null;
  const [wake, extra] = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, move.companyId), eq(agentWakeupRequests.runId, run.id),
  )).limit(2);
  if (!wake || extra || wake.status !== "claimed" || !wake.claimedAt || wake.finishedAt) return null;
  const commentId = ordinaryComment(run, wake, move, task, input.configured === true);
  if (!commentId) return null;
  const [comment] = await tx.select({ body: issueComments.body }).from(issueComments).where(and(
    eq(issueComments.id, commentId), eq(issueComments.issueId, move.issueId), eq(issueComments.companyId, move.companyId),
    eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, move.actorId), isNull(issueComments.authorAgentId),
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration),
    currentConversationCommentCondition(),
  ));
  if (!comment || isConversationReset(comment.body)) return null;
  const [idle] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.id, move.sourceLeaseId), eq(environmentLeases.companyId, move.companyId), noCompetingReplacementWork(move, run.id),
  ));
  return idle ? { commentId, wakeId: wake.id } : null;
}

/** Under the issue lock, before locking the queued wake/run. Hold the source
 * through the claim, but consume intent only on a successful dispatch in this
 * transaction. Also check the queued pair before queue normalization: it can
 * discard an extra ID or overwrite a disagreement between the two contexts. */
export async function checkOperatorReplacementDispatch(tx: Db, run: Run) {
  const issueId = run.contextSnapshot?.issueId ?? run.issueId ?? run.nativeIssueId ?? run.contextSnapshot?.taskId;
  if (typeof issueId !== "string" || !isUuidLike(issueId)) return {};
  const [row] = await tx.select({ move: environmentLeases.operatorReplacement }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.issueId, issueId), or(openReplacement, replacementHold())))
    .orderBy(sql`(${phase} = 'requested')`).limit(1);
  const found = readOperatorReplacement(row?.move);
  if (!found) return {};
  if (found.phase !== "requested") return null;
  const { task, lease } = await lockReplacementSource(tx, found);
  const move = readOperatorReplacement(lease.operatorReplacement);
  if (move?.phase !== "requested" || move.requestId !== found.requestId) return null;
  return {
    async dispatched(claimed: Run, queued?: { run: Run; wake: Wake }) {
      if (queued?.wake.status === "queued" && !queued.run.startedAt && !queued.wake.claimedAt
        && move.sourceVersion === lease.replacementVersion) {
        const commentId = ordinaryComment(queued.run, queued.wake, move, task);
        if (commentId && (await qualifyingReplacementComment(tx, { move, runId: claimed.id }))?.commentId === commentId) return;
      }
      await writeOperatorReplacement(tx, lease, { ...move, phase: "blocked", reason: "ineligible_dispatch" });
    },
  };
}
