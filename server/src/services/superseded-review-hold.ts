import { and, desc, eq, inArray, or, sql } from "drizzle-orm";
import { readRunCancellation } from "./run-cancellation.js";
import { attributeBlock, BLOCK_ATTRIBUTION_WINDOW_MS, blockedStatusDetailsSql } from "./interruption-block-release.js";
import { personStopOutcome } from "./person-stop-result.js";
import type { Db } from "@paperclipai/db";
import { activityLog, agentWakeupRequests, chatActions, heartbeatRuns, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations, runIdentityContexts,
  statusDecisionEffects } from "@paperclipai/db";
import { uncertainExternalAction } from "./workspace-recovery-fallback.js";
import { EXECUTION_RECONCILIATION_CAUSES } from "@paperclipai/shared";
import { persistActivity } from "./activity-log.js";
import { capturePolicyRearmPendingCondition, retainedSourceFallbackPendingCondition, stopProofRearmPendingCondition }
  from "./workspace-recovery-fallback-discovery.js";
import { isHumanGate } from "./fresh-continuation-fallback.js";
import { canAdoptNativeSourceRetention, isCapturePolicyRearmable, isExhaustedStopProofWait, readSystemRecovery,
  stopProofRearmsSpent } from "./system-recovery-state.js";

/**
 * Whether a hold still owes work on the stopped run's files or a recheck. Saved-work recovery owes it while it is
 * scheduled, running or awaiting evidence. An exhausted save owes it unless the retained-hold fallback refused it as
 * `workspace_authority_changed` for its current generation with no next check (due or overdue still owes): a newer
 * writer owns the workspace and is never touched, so nothing acts on that save again. Native source retention
 * adoption, a capture-policy re-arm and a stop-proof re-arm owe it too. So do a restore or export obligation with no
 * saved-work recovery yet, a pending continuation and, except for a superseded review's source, a fresh-continuation
 * recheck. The caller adds, under the hold's row lock, the recovery worker's own pending predicates, a person's input
 * waiting behind the task, and the source run's pending or uncertain external effects.
 */
export function holdOwesRecoveryWork(evidence: Record<string, unknown>, options: { supersededSource?: boolean } = {}): boolean {
  const object = (value: unknown) => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
  if (evidence.freshContinuation !== undefined || evidence.continuationDelivery === "pending") return true;
  // A fresh-continuation recheck can never act on a superseded review (continueFreshInTransaction refuses that source),
  // so for one it is orphaned, not owed: the settlement retires it.
  if (!options.supersededSource
    && ["exact_recovery_pending", "backoff"].includes(String(object(evidence.freshContinuationCheck).kind))) return true;
  if (evidence.systemRecovery === undefined) return evidence.workspaceRestoreFailure !== undefined
    || evidence.workspaceRestoreRecovery !== undefined || evidence.workspaceRecovery !== undefined;
  const save = readSystemRecovery(evidence);
  if (!save) return true;
  if (save.state === "complete") return false;
  if (save.state !== "exhausted") return true;
  if (canAdoptNativeSourceRetention(save) || isCapturePolicyRearmable(save)
    || (isExhaustedStopProofWait(save) && !stopProofRearmsSpent(evidence))) return true;
  // Only one refusal ends the save's claim: the workspace now has a newer writer, which nothing ever touches, so the
  // stopped run's unsaved changes can no longer be read from it. It must be final (no next check, due or not) and
  // recorded for this save's current generation. Any other refusal stays with its owner. The caller also applies
  // the fallback's own pending predicate under the hold's lock (late lease evidence reopens a final check).
  const check = object(evidence.retainedSourceFallbackCheck);
  return check.reason !== "workspace_authority_changed" || check.nextCheckAt !== null
    || check.generationId !== save.generationId;
}

/** The replay value of a reconciliation hold whose source was a GitHub review the system stopped as superseded. */
export const SUPERSEDED_REVIEW_REPLAY = "superseded";

/**
 * A GitHub review the system stopped because a newer review was queued (`github_review_superseded`) is never
 * continued: a continuation would deliver the old review to an old head. Recovery settles its hold under the
 * no-replay policy (`replay: "blocked"`) and leaves the task as it was, since the newer review owns the work. A
 * blocked-replay hold, however, blocks every later run of the task, so the newer review's own run was cancelled by
 * the dispatch gate (`execution_reconciliation_required`), and so was each run after it: the task sat in todo until
 * a person continued it.
 *
 * The run about to execute is that following work. This settles the hold as superseded, with a receipt naming
 * the source run and the following run, so the task proceeds. Nothing replays: the superseded run itself is never
 * resumed, retried or continued, and a run that retries it is not a following run (its caller passes it to no one).
 * Only a hold that is exactly the system's no-replay settlement of that superseded run is changed; a person's
 * decision, a hold that is still open, or a hold on any other run is left to its owner.
 */
export async function settleSupersededReviewHold(tx: Db, input: {
  companyId: string; issueId: string; recoveryActionId: string; sourceRunId: string; followingRunId: string; now: Date;
}): Promise<boolean> {
  const { companyId, issueId, recoveryActionId, sourceRunId, followingRunId, now } = input;
  if (sourceRunId === followingRunId) return false;
  const [source] = await tx.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode,
    runtimeMode: heartbeatRuns.runtimeMode, resultJson: heartbeatRuns.resultJson })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, sourceRunId)));
  // Only the server's own expected supersession, with no person's Pi Stop (confirmed, held or still settling): a
  // person's Stop is theirs to decide, and keeps the board route.
  if (!source || !isServerSupersessionWithoutPersonStop(source)) return false;
  // A person's veto on the task (a block they described or set, or an open task blocking it) stands: only that person's
  // own message continues it, as today.
  if (await personVetoStands(tx, { companyId, issueId }) && !await runIsPersonsMessage(tx, { companyId, runId: followingRunId }))
    return false;
  const [hold] = await tx.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId),
    eq(issueRecoveryActions.sourceIssueId, issueId))).for("update");
  // Exactly the system's own no-replay write for this superseded run, replay blocked, outcome of its actions unknown:
  // the settlement pass's (execution-recovery-resolution.ts, resolved as cancelled) or the run's native-workspace hold
  // (legacy-execution-recovery.ts, resolved as blocked, fingerprint `native-workspace:<run>`). Never a person's hold
  // or decision, and never a hold that still owes recovery work (holdOwesRecoveryWork).
  const systemWrite = hold?.outcome === "cancelled" || (hold?.outcome === "blocked" && hold.fingerprint === `native-workspace:${sourceRunId}`);
  if (!hold || hold.status !== "resolved" || !systemWrite || isHumanGate(hold) || hold.ownerUserId
    || !(EXECUTION_RECONCILIATION_CAUSES as readonly string[]).includes(hold.cause)) return false;
  const evidence = hold.evidence as Record<string, unknown>;
  const automatic = evidence.automaticRecovery as Record<string, unknown> | undefined;
  if (evidence.runId !== sourceRunId || !automatic || automatic.replay !== "blocked" || automatic.actionOutcome !== "unknown"
    || typeof automatic.policy !== "string" || !automatic.policy.startsWith("preserve_without_replay_") || automatic.runId !== sourceRunId
    || evidence.explicitUserContinuation || evidence.executionReconciliation || evidence.ownerGoneAttestation
    || evidence.supersededReviewSettlement
    || holdOwesRecoveryWork(evidence, { supersededSource: true })) return false;
  // The recovery worker's own discovery predicates, read under the hold's row lock: a fallback check still pending
  // (any next check, a changed generation, or lease evidence after the last check) or a re-arm still pending.
  const [pending] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId),
    or(retainedSourceFallbackPendingCondition(), stopProofRearmPendingCondition(), capturePolicyRearmPendingCondition())));
  if (pending) return false;
  // A person's input saved behind the task (a deferred user wake) is the worker's own obligation: it reconsiders the
  // hold, even after a final refusal, and resumes that input (workspace-recovery.ts, waitingInput). The hold stays.
  // A saved inbound chat delivery (the newer review's request) is not: its inbound owner releases it once the hold is
  // settled and the task is free (newerReviewWaiting), whichever actor type it carries.
  // Purity is read from the receipt's comment ids, never inferred from its key: a person's board comment can join a
  // chat-inbound receipt as a coalesced pointer, and its owner requeues only the chat comment.
  const waiting = await tx.select({ id: agentWakeupRequests.id, idempotencyKey: agentWakeupRequests.idempotencyKey,
    payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      // A system-actor chat receipt (an unlinked GitHub actor) can carry a person's joined comment too.
      or(eq(agentWakeupRequests.requestedByActorType, "user"), sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'chat-inbound:%'`),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  for (const wake of waiting) if (!await isPureChatInboundReceipt(tx, { companyId, ...wake })) return false;
  // Pending or uncertain external effects of the stopped run keep their reconciliation fence. The fallback refuses
  // workspace_authority_changed before it reaches these checks, so they are made here: a status decision effect
  // still pending or failed, or a write (API receipt or non-read tool call) whose outcome is unknown.
  const [sourceRun] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.id, sourceRunId)));
  if (!sourceRun || await uncertainExternalAction(tx, sourceRun)) return false;
  const [coordinator] = await tx.select({ decisionId: nativeRunFinalizations.decisionId }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, sourceRunId)));
  if (coordinator?.decisionId) {
    const [effect] = await tx.select({ id: statusDecisionEffects.id }).from(statusDecisionEffects).where(and(
      eq(statusDecisionEffects.companyId, companyId), eq(statusDecisionEffects.issueId, issueId),
      eq(statusDecisionEffects.decisionId, coordinator.decisionId), inArray(statusDecisionEffects.deliveryState, ["pending", "failed"])))
      .limit(1);
    if (effect) return false;
  }
  const supersededReview = { sourceRunId, followingRunId, by: followingRunId, settledAt: now.toISOString() };
  await tx.update(issueRecoveryActions).set({
    // An orphaned fresh-continuation recheck is retired with the hold, without replay; the receipt keeps it.
    evidence: sql`(${issueRecoveryActions.evidence} - 'freshContinuationCheck') || ${JSON.stringify({
      automaticRecovery: { ...automatic, replay: SUPERSEDED_REVIEW_REPLAY },
      supersededReview: { ...supersededReview, ...(evidence.freshContinuationCheck ? { retiredCheck: evidence.freshContinuationCheck } : {}) },
    })}::jsonb`,
    updatedAt: now,
  }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId)));
  await persistActivity(tx, {
    companyId, actorType: "system", actorId: "execution-recovery", action: "issue.execution_recovery_settled",
    entityType: "issue", entityId: issueId, runId: followingRunId,
    details: { recoveryActionId, outcome: "superseded", replay: "not_needed", ...supersededReview },
  });
  return true;
}

/**
 * Whether a run carries on from `sourceRunId` rather than following it: a retry, resume, continuation or replacement
 * of that run names it (as `retryOfRunId`, or anywhere in its wake context or runner profile, such as `previousRunId`
 * or a fresh continuation's `sourceRunId`). A run id is a UUID, so a mention is exact. A same-run resume is the run
 * itself and is refused by the caller.
 */
export function runCarriesOnFrom(run: { id: string; retryOfRunId: string | null; contextSnapshot: unknown;
  runnerProfileJson?: unknown }, sourceRunId: string): boolean {
  return run.id === sourceRunId || run.retryOfRunId === sourceRunId
    || JSON.stringify(run.contextSnapshot ?? {}).includes(sourceRunId)
    || JSON.stringify(run.runnerProfileJson ?? {}).includes(sourceRunId);
}

/** A hold this task's superseded review keeps once following work settled it, when `run` carries on from that review:
 * the hold still refuses it. */
export async function supersededReviewHoldRefusing(tx: Db, input: { companyId: string; issueId: string;
  run: Parameters<typeof runCarriesOnFrom>[0] }) {
  const holds = await tx.select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions)
    .where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
      sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = ${SUPERSEDED_REVIEW_REPLAY}`));
  return holds.find(hold => typeof hold.evidence.runId === "string" && runCarriesOnFrom(input.run, hold.evidence.runId)) ?? null;
}

/** Whether a run is a GitHub review the system stopped as superseded. */
export async function isSupersededReviewSource(tx: Db, input: { companyId: string; runId: string }) {
  const [run] = await tx.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  return run?.status === "cancelled" && run.errorCode === "github_review_superseded";
}

/**
 * The newer review's saved request: the task's deferred inbound chat wake (`chat-inbound:` key) with its own comment.
 * Only its inbound owner releases it (resumeDeferredChatWake, from the deferred-execution receipt pass), which
 * re-authorizes the source and queues a run that carries the NEW delivery. A run without a message of its own would
 * instead inherit the task's continuation identity, the superseded run's, and so the old delivery.
 */
export async function newerReviewWaiting(tx: Db, input: { companyId: string; issueId: string }) {
  const [wake] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'chat-inbound:%'`,
    sql`jsonb_typeof(${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}') = 'array'`,
    sql`${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}' <> '[]'::jsonb`)).limit(1);
  return wake ?? null;
}

/** Whether a run carries a message of its own (a comment, queued comments or an interaction), so it does not inherit
 * the task's continuation identity. */
export function runHasOwnMessage(contextSnapshot: Record<string, unknown>): boolean {
  const list = (value: unknown) => Array.isArray(value) && value.some(item => typeof item === "string" && item.length > 0);
  const text = (value: unknown) => typeof value === "string" && value.length > 0;
  return text(contextSnapshot.wakeCommentId) || text(contextSnapshot.commentId) || list(contextSnapshot.wakeCommentIds)
    || list(contextSnapshot.queuedCommentIds) || text(contextSnapshot.interactionId) || Boolean(contextSnapshot.durableChatRequest);
}

/** A hold of this task already settled for a superseded review (the newest). */
export async function settledSupersededHoldOnIssue(tx: Db, input: { companyId: string; issueId: string }) {
  const [hold] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = ${SUPERSEDED_REVIEW_REPLAY}`))
    .orderBy(sql`${issueRecoveryActions.updatedAt} desc`).limit(1);
  return hold?.id ?? null;
}

/**
 * Whether this run, once started, would inherit a superseded review's delivery. A run without a message of its own
 * and with no parent of its own takes the task's continuation identity, else its origin identity, as its parent
 * (heartbeat.ts, initializeRunIdentity's parentContextId), and so that run's chat source. It is the superseded
 * review's when that identity belongs to a run the system stopped as superseded.
 */
export async function inheritsSupersededDelivery(tx: Db, input: { companyId: string; issueId: string; run: {
  retryOfRunId: string | null; triggerDetail: string | null; contextSnapshot: unknown } }) {
  const context = (input.run.contextSnapshot ?? {}) as Record<string, unknown>;
  if (input.run.retryOfRunId || context.retryOfRunId || input.run.triggerDetail === "manual"
    || context.parentRunId || context.originIdentityContextId) return false;
  // A run's chat source is its own chat message when it has one; any other message (a board comment, a status note)
  // leaves the source to the inherited parent (chat-channels/run-origin.ts).
  if (await runCarriesChatMessage(tx, { companyId: input.companyId, issueId: input.issueId, contextSnapshot: context })) return false;
  const [issue] = await tx.select({ continuation: issues.continuationIdentityContextId, origin: issues.originIdentityContextId })
    .from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId)));
  const contextId = issue?.continuation ?? issue?.origin;
  if (!contextId) return false;
  const [identity] = await tx.select({ runId: runIdentityContexts.runId }).from(runIdentityContexts).where(and(
    eq(runIdentityContexts.companyId, input.companyId), eq(runIdentityContexts.id, contextId)));
  return Boolean(identity && await isSupersededReviewSource(tx, { companyId: input.companyId, runId: identity.runId }));
}

const chatInboundKey = sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'chat-inbound:%'`;
const wakeCommentOf = sql`coalesce(${agentWakeupRequests.payload}->>'wakeCommentId', ${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,wakeCommentId}')`;

/**
 * Keep the newer review's request when the gate cancels a run carrying it behind a superseded review's hold that still
 * owes work (the stopped run's save is being recovered). Without this the cancel marks the request skipped, and once
 * recovery settles nothing re-delivers the newer push (the Dec 17 record: each request ended skipped). The request goes
 * back to deferred, with the wait named, for its inbound owner (resumeDeferredChatWake from the deferred-execution
 * receipt pass) to release once the task is free. Not when another live run already carries the same comment.
 * Returns the request's id, or null.
 */
export async function retainNewerReviewRequest(tx: Db, input: { companyId: string; issueId: string; runId: string;
  commentId: string | null; recoveryActionId: string | null; executionWait: Record<string, unknown>; now: Date }) {
  const { companyId, issueId, runId, commentId, recoveryActionId, now } = input;
  if (!commentId || !recoveryActionId) return null;
  const [hold] = await tx.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId),
    eq(issueRecoveryActions.sourceIssueId, issueId)));
  const sourceRunId = hold && typeof hold.evidence.runId === "string" ? hold.evidence.runId : null;
  if (!sourceRunId || !await isSupersededReviewSource(tx, { companyId, runId: sourceRunId })) return null;
  const [carrier] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.id} <> ${runId}`,
    inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
    sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${commentId}`)).limit(1);
  if (carrier) return null;
  const [request] = await tx.update(agentWakeupRequests).set({
    status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null, error: null,
    payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({ executionWait: { ...input.executionWait,
      reason: "execution_recovery", message: "A newer review is waiting for the stopped review's recovery." } })}::jsonb`,
    updatedAt: now,
  }).where(and(eq(agentWakeupRequests.companyId, companyId), chatInboundKey,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${wakeCommentOf} = ${commentId}`,
    inArray(agentWakeupRequests.status, ["queued", "claimed", "skipped", "cancelled"]),
    sql`(${agentWakeupRequests.runId} is null or ${agentWakeupRequests.runId} = ${runId}
      or exists (select 1 from heartbeat_runs prior where prior.id = ${agentWakeupRequests.runId}
        and prior.status in ('cancelled', 'failed', 'timed_out', 'interrupted') and prior.started_at is null))`))
    .returning({ id: agentWakeupRequests.id });
  return request?.id ?? null;
}

/**
 * A run that carries the newer review's comment is that request's delivery: a request still saved for the same
 * comment is folded into it (coalesced), so its inbound owner does not deliver the comment twice.
 */
export async function foldNewerReviewRequestInto(tx: Db, input: { companyId: string; issueId: string; runId: string;
  commentId: string; carriedCommentIds: string[]; now: Date }) {
  const saved = await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), chatInboundKey,
      eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`, sql`${wakeCommentOf} = ${input.commentId}`)).for("update");
  // Only a request whose every comment the carrier delivers; one with a person's joined comment stays saved.
  const carried = new Set(input.carriedCommentIds);
  const folded = saved.filter(request => commentIdsOf(request.payload ?? {}).every(id => carried.has(id))).map(request => request.id);
  if (!folded.length) return;
  await tx.update(agentWakeupRequests).set({ status: "coalesced", runId: input.runId, updatedAt: input.now,
    payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({ coalescedIntoRunId: input.runId })}::jsonb` })
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), inArray(agentWakeupRequests.id, folded)));
}

function commentIdsOf(payload: Record<string, unknown>): string[] {
  const context = (payload._paperclipWakeContext ?? {}) as Record<string, unknown>;
  const ids = [payload.commentId, payload.wakeCommentId, context.wakeCommentId,
    ...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : []),
    ...(Array.isArray(payload.queuedCommentIds) ? payload.queuedCommentIds : []),
    ...(Array.isArray(context.queuedCommentIds) ? context.queuedCommentIds : [])];
  return [...new Set(ids.filter((id): id is string => typeof id === "string" && id.length > 0))];
}

/**
 * A chat-inbound receipt carrying nothing but its own chat comment. The own comment is the saved chat action's (the
 * receipt shares its id), never read from the receipt's payload: a person's board comment that joins the receipt
 * overwrites the payload's commentId (wake-queue mergeIntoExistingDeferredWake) and leaves a coalesced pointer row,
 * and the inbound owner requeues only the chat comment. Any other comment id, or any pointer row, makes it mixed.
 */
export async function isPureChatInboundReceipt(tx: Db, wake: { companyId: string; id: string; idempotencyKey: string | null;
  payload: Record<string, unknown> | null }) {
  if (!wake.idempotencyKey?.startsWith("chat-inbound:")) return false;
  const [action] = await tx.select({ payload: chatActions.payload }).from(chatActions).where(and(
    eq(chatActions.companyId, wake.companyId), eq(chatActions.id, wake.id), eq(chatActions.kind, "inbound_wakeup")));
  const own = action && typeof action.payload.commentId === "string" ? action.payload.commentId : null;
  if (!own || commentIdsOf(wake.payload ?? {}).some(id => id !== own)) return false;
  const [joined] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.status, "coalesced"),
    sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${wake.id}`)).limit(1);
  return !joined;
}

/** Whether one of the run's own comments is a chat delivery's comment (an inbound chat message on this task). */
export async function runCarriesChatMessage(tx: Db, input: { companyId: string; issueId: string; contextSnapshot: Record<string, unknown> }) {
  const ids = commentIdsOf(input.contextSnapshot);
  if (!ids.length) return false;
  const [action] = await tx.select({ id: chatActions.id }).from(chatActions).where(and(
    eq(chatActions.companyId, input.companyId), eq(chatActions.kind, "inbound_wakeup"),
    sql`${chatActions.payload}->>'issueId' = ${input.issueId}`, inArray(sql<string>`${chatActions.payload}->>'commentId'`, ids))).limit(1);
  return Boolean(action);
}

/**
 * The server's own expected cancellation of a superseded GitHub review (native, cancelled, github_review_superseded, from
 * the control plane, by the system, no cancelling actor), with no person's Pi Stop recorded: confirmed, held, or a
 * press still settling. Same reading as the retained-hold fallback's superseded-review guard.
 */
export function isServerSupersessionWithoutPersonStop(run: { status: string; errorCode: string | null; runtimeMode: string | null;
  resultJson: Record<string, unknown> | null }) {
  if (run.runtimeMode !== "native" || run.status !== "cancelled" || run.errorCode !== "github_review_superseded") return false;
  const cancellation = readRunCancellation(run.resultJson);
  const result = run.resultJson ?? {};
  if (!cancellation?.expected || cancellation.source !== "control_plane" || cancellation.initiator.type !== "system"
    || result.cancelledByActorType != null || result.cancelledByUserId != null) return false;
  return result.personStopHeld == null && personStopOutcome(result) === null;
}

/**
 * A person's veto on a blocked task: a block a person described (unblockDescriptor) or set (attributeBlock), or an open
 * task blocking it. The same reading as interruption-block-release.ts.
 */
export async function personVetoStands(tx: Db, input: { companyId: string; issueId: string }) {
  const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId)));
  if (!task || task.status !== "blocked") return false;
  if (task.unblockDescriptor) return true;
  const blockedAt = task.blockedTransitionAt?.getTime();
  const [blockEntry] = blockedAt === undefined ? [] : await tx.select({ actorType: activityLog.actorType, actorId: activityLog.actorId,
    agentId: activityLog.agentId, details: activityLog.details }).from(activityLog).where(and(
    eq(activityLog.companyId, task.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id),
    sql`${activityLog.createdAt} between ${new Date(blockedAt - BLOCK_ATTRIBUTION_WINDOW_MS).toISOString()}::timestamptz
      and ${new Date(blockedAt + BLOCK_ATTRIBUTION_WINDOW_MS).toISOString()}::timestamptz`,
    blockedStatusDetailsSql(activityLog.details))).orderBy(desc(activityLog.createdAt)).limit(1);
  if (attributeBlock(blockEntry, task.assigneeAgentId) === "user") return true;
  const [openBlocker] = await tx.select({ id: issueRelations.id }).from(issueRelations)
    .innerJoin(issues, and(eq(issues.id, issueRelations.issueId), eq(issues.companyId, issueRelations.companyId)))
    .where(and(eq(issueRelations.companyId, task.companyId), eq(issueRelations.relatedIssueId, task.id),
      eq(issueRelations.type, "blocks"), sql`${issues.status} not in ('done', 'cancelled')`)).limit(1);
  return Boolean(openBlocker);
}

/** Whether the run delivers a person's own message: its wake was requested by a person and carries a comment. */
async function runIsPersonsMessage(tx: Db, input: { companyId: string; runId: string }) {
  const [row] = await tx.select({ actorType: agentWakeupRequests.requestedByActorType, context: heartbeatRuns.contextSnapshot })
    .from(heartbeatRuns).innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
      eq(agentWakeupRequests.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  return row?.actorType === "user" && commentIdsOf((row.context ?? {}) as Record<string, unknown>).length > 0;
}
