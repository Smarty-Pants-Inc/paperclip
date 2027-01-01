import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, issueComments, type Db, type heartbeatRuns, type issues, type nativeRunFinalizations } from "@paperclipai/db";
import { CHAT_PROVIDERS, ISSUE_BLOCKER_STALLED_WAKE_REASON, isUuidLike } from "@paperclipai/shared";
import { parseObject } from "../../adapters/utils.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { allowsIssueInteractionWake, readRunStartDecision } from "../../modules/run-dispatch/index.js";
import { startsPastOpenDependency } from "../heartbeat/queued-dependency-start.fork.js";
import { hasVerifiedInteractionSource, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS } from "../issue-tree-control.js";
import { issueService } from "../issues.js";
import { isVerifiedDependencyInteractionResponse } from "../queued-interaction-response.js";
import { carriedOwnerWait } from "./native-blocker-stall-resume.fork.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS, waiterDidNoWork, waiterStopRecorded } from "./native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { handedBackDecision } from "./refused-waiter-handback.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Owner = typeof nativeRunFinalizations.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "executionRunId" | "checkoutRunId" | "assigneeAgentId">;

/** Under the claim's task, coordinator and run locks. A run that waits for the session another server holds has done nothing
 * yet, also when a preparation failed after that wait. So the question is the one its own wake was asked when it started,
 * read again: a comment, and a person's answer to the agent's card, start a run on a blocked task and past an open
 * dependency, an assignment only on the first. Every other run, and one with a recorded Stop, keeps the stricter rule of a
 * run that broke off. A stalled-blocker notice has a check of its own (readStallWaiter). */
export async function startsAfterItsWait(tx: Db, task: Task, run: Run, owner: Owner, now: Date): Promise<boolean> {
  const context = run.contextSnapshot ?? {}, carried = carriedOwnerWait(owner);
  if (run.status !== "running" || !run.wakeupRequestId || run.processStartedAt || run.sessionIdAfter || context.issueId !== task.id
    || context.wakeReason === ISSUE_BLOCKER_STALLED_WAKE_REASON || context.blockerStall != null
    || (task.executionRunId && task.executionRunId !== run.id) || (task.checkoutRunId && task.checkoutRunId !== run.id)
    || !run.runnerProfileJson?.nativeExecutionInput || run.runnerProfileJson.nativeControllerRecovery
    || parseObject(run.runnerProfileJson.sessionCheckpoint).activeTurnId != null
    || waiterStopRecorded(run)
    || owner.attempt !== 0 || owner.failureDetail?.restartOnlyRouting || owner.failureDetail?.providerEventsExist !== false
    || (owner.failureCode !== NATIVE_RETAINED_OWNER_WAIT && !carried)) return false;
  const since = parseObject(owner.failureDetail.waitingForOwner).since;
  const expired = typeof since !== "string" || !Number.isFinite(Date.parse(since)) || now.getTime() - Date.parse(since) >= WARM_OWNER_HANDOVER_TIMEOUT_MS;
  // With no named clock, or once it has run out, keep just the original exception: a comment or an answered card on a blocked task.
  if (expired && (task.status !== "blocked" || context.dependencyBlockedInteraction !== true || task.checkoutRunId || task.assigneeAgentId !== run.agentId)) return false;
  const [wake] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.status, "claimed"))).for("update");
  if (wake?.payload?.issueId !== task.id || !await waiterDidNoWork(tx, run)) return false;
  // An answer can bring a saved comment along. Recheck both as alternatives, even after a hand-back.
  const hasComment = allowsIssueInteractionWake(context, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS);
  if (expired || hasComment) {
    const commentStands = hasComment && await requestedLiveComment(tx, task, run);
    if (!commentStands && !await isVerifiedDependencyInteractionResponse(tx, { companyId: run.companyId, issueId: task.id, agentId: run.agentId, context })) return false;
  }
  if (!(await issueService(tx).getDependencyReadiness(task.id, tx)).isDependencyReady && !await startsPastOpenDependency(tx, run, task.id)) return false;
  return (await readRunStartDecision(tx, { companyId: run.companyId, runId: run.id, now }))?.stale === false;
}

/** A pause has its own, stricter source rule. Here a source identifies a route, never an author.
 * Bind the same live comment to its own request, including when the last comment in a batch is gone. */
async function requestedLiveComment(tx: Db, task: Task, run: Run): Promise<boolean> {
  const context = run.contextSnapshot ?? {};
  const { wakeReason, source, wakeCommentId, commentId } = context;
  const ids = [...queuedCommentIdsFromRunContext(context), wakeCommentId, commentId]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id));
  if (!ids.length || typeof wakeReason !== "string") return false;

  const usual = hasVerifiedInteractionSource(wakeReason, context);
  if (!usual && wakeReason !== "issue_commented") return false;
  const ofTask = and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`);
  const own = await tx.select().from(agentWakeupRequests).where(and(ofTask, eq(agentWakeupRequests.runId, run.id),
    inArray(agentWakeupRequests.status, ["claimed", "coalesced"])));
  // Returned messages share one receipt, in the name of the last author. What each author asked stays with the run that gave them back.
  const returnedBy = handedBackDecision(run.id, own.find(({ id }) => id === run.wakeupRequestId)?.payload)?.sourceRunId;
  if (returnedBy) own.push(...await tx.select().from(agentWakeupRequests).where(and(ofTask, eq(agentWakeupRequests.runId, returnedBy))));
  // A message that joined a saved wake keeps a request of its own. That one names the wake, and only the wake gets the run.
  const joined = await tx.select().from(agentWakeupRequests).where(and(ofTask, isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.status, "coalesced"),
    inArray(sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId'`, own.map(({ id }) => id))));
  const requests = [...own, ...joined];
  const live = await tx.select({ id: issueComments.id, user: issueComments.authorUserId, agent: issueComments.authorAgentId,
    type: issueComments.authorType, key: issueComments.clientRequestId }).from(issueComments).where(and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, task.id), inArray(issueComments.id, ids), isNull(issueComments.deletedAt)));
  const byId = new Map(live.map(comment => [comment.id, comment]));
  // The plugin tag can belong to a deleted tail. Bind that route to its request, not to whichever comment survived.
  const plugin = typeof source === "string" && /^plugin:\S+$/.test(source)
    && typeof context.sourceCommentId === "string" && ids.includes(context.sourceCommentId)
    && requests.some(({ payload }) => payload?.mutation === "comment" && payload.commentId === context.sourceCommentId);
  return requests.some(({ source: channel, triggerDetail: trigger, payload, requestedByActorType: actor, requestedByActorId: requester }) => {
    if (!requester || !payload) return false;
    const requested = [payload.commentId, payload.wakeCommentId, ...queuedCommentIdsFromWakePayload(payload)];
    return requested.some(id => {
      const comment = typeof id === "string" ? byId.get(id) : undefined;
      if (!comment) return false;
      // Only the two system relays write a parent's comment with this key. System isn't a wildcard for another author.
      if (actor === "system") return comment.type === "system" && typeof context.childIssueId === "string"
        && comment.key?.startsWith(`issue-stop-relay:${context.childIssueId}:`)
        && ((source === "issue.stop_relay" && requester === "issue_stop_relay")
          || (source === "native_status_decision" && typeof context.nativeStatusWakeIntentId === "string"
            && requester === `native-status-wake-dispatch:${context.nativeStatusWakeIntentId}`));
      if (!((actor === "user" && requester === comment.user) || (actor === "agent" && requester === comment.agent))) return false;
      if (usual || plugin) return true;
      // The board can interrupt with a queued comment. Stop and Pause also return comments without a source tag.
      if (source == null) return (channel === "issue" && trigger === "comment")
        || (context.triggeredBy === "board" && context.actorId === requester);
      // A finished tool job or a refresh of connected tools can join a queued message. It has none itself and leaves its tag on the run.
      return source === "mcp_task.settled" || source === "connection_tools.refreshed"
        || source === "interaction.permission_recheck" || source === "issue.document_annotation_reaction"
        || source === "issue.interaction.respond" || source === "external_chat.interaction.resolve"
        || (payload.mutation === "interaction" && CHAT_PROVIDERS.some(provider => source === `chat:${provider}`));
    });
  });
}
