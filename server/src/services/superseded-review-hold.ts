import { and, desc, eq, inArray, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { activityLog, agentWakeupRequests, chatActions, chatMessageLinks, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  runIdentityContexts } from "@paperclipai/db";
import { BLOCK_ATTRIBUTION_WINDOW_MS, blockedStatusDetailsSql } from "./interruption-block-release.js";
import { EXECUTION_RECONCILIATION_CAUSES } from "@paperclipai/shared";
import { persistActivity } from "./activity-log.js";
import { isHumanGate } from "./fresh-continuation-fallback.js";
import { SUPERSEDED_REVIEW_REPLAY, supersededReviewSettleVerdict } from "./superseded-review-guard.js";
import { isServerSupersededGitHubReview } from "./explicit-native-continuation.js";

/** The replay value of a reconciliation hold whose source was a GitHub review the system stopped as superseded. */
export { SUPERSEDED_REVIEW_REPLAY };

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
  companyId: string; issueId: string; recoveryActionId: string; sourceRunId: string; now: Date;
  /** The following run, or (for a person's own message not yet admitted) that message's saved wake. */
  followingRunId: string | null; followingWake?: { commentId: string; wakeId: string | null; actorId: string };
}): Promise<boolean> {
  const { companyId, issueId, recoveryActionId, sourceRunId, followingRunId, followingWake, now } = input;
  if (sourceRunId === followingRunId || (!followingRunId && !followingWake)) return false;
  // The shared guard's lock order: the issue, the stopped run, then the hold (the gate already holds the issue's).
  const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
  const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.id, sourceRunId))).for("update");
  const [hold] = await tx.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId),
    eq(issueRecoveryActions.sourceIssueId, issueId))).for("update");
  if (!issue || !source || !hold) return false;
  // The gate's own scope: exactly the system's own no-replay write for this superseded run, its actions' outcome unknown:
  // the settlement pass's (execution-recovery-resolution.ts, resolved as cancelled) or the run's native-workspace hold
  // (legacy-execution-recovery.ts, resolved as blocked, fingerprint `native-workspace:<run>`).
  const systemWrite = hold.outcome === "cancelled" || (hold.outcome === "blocked" && hold.fingerprint === `native-workspace:${sourceRunId}`);
  if (hold.status !== "resolved" || !systemWrite || isHumanGate(hold)
    || !(EXECUTION_RECONCILIATION_CAUSES as readonly string[]).includes(hold.cause)) return false;
  const evidence = hold.evidence as Record<string, unknown>;
  const automatic = evidence.automaticRecovery as Record<string, unknown> | undefined;
  if (!automatic || automatic.actionOutcome !== "unknown" || typeof automatic.policy !== "string"
    || !automatic.policy.startsWith("preserve_without_replay_")
    || evidence.explicitUserContinuation || evidence.executionReconciliation || evidence.ownerGoneAttestation) return false;
  // The shared guard (superseded-review-guard.ts), the same one the retained-hold fallback's settlement uses: the
  // server's own supersession with no person's Stop, a no-replay hold of this run that no person owns and neither
  // settlement took, the review's own saved work, owed recovery work (with the worker's own pending predicates), a
  // person's input waiting (a mixed chat receipt included), and uncertain or pending external effects.
  // A hold the retained-hold fallback already settled under a person's veto keeps its fence (replay still blocked) until
  // that person acts: their own later direction lifts it, and nothing else does. So does one it settled for a waiting
  // replacement when the task was blocked again after that settlement (supersededReviewReplacementVetoSql fences it).
  const settlement = evidence.supersededReviewSettlement as Record<string, unknown> | undefined;
  const laterVeto = settlement?.replacement === "waiting" && issue.status === "blocked" && typeof settlement.recordedAt === "string"
    && (issue.blockedTransitionAt ?? issue.updatedAt).getTime() >= Date.parse(settlement.recordedAt);
  const vetoFence = settlement !== undefined && evidence.supersededReview === undefined
    && (automatic.replay === "blocked" || laterVeto);
  const verdict = vetoFence ? { kind: "settle" as const, personVeto: true }
    : await supersededReviewSettleVerdict(tx, { hold, run: source, issue, stage: "following_run" });
  if (verdict.kind !== "settle") return false;
  // A person's veto on the task stands: only that person's own message settles the hold. The block is never changed.
  if (verdict.personVeto && !(followingWake
    ? await isVetoOwnersDirection(tx, { companyId, issueId, actorId: followingWake.actorId, key: null, commentIds: [followingWake.commentId] })
    : followingRunId && await runIsVetoOwnersDirection(tx, { companyId, issueId, runId: followingRunId }))) return false;
  const supersededReview = { sourceRunId, followingRunId, by: followingRunId ?? `comment:${followingWake!.commentId}`,
    ...(followingWake ? { followingCommentId: followingWake.commentId, followingWakeId: followingWake.wakeId } : {}),
    settledAt: now.toISOString() };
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
  id: string; retryOfRunId: string | null; triggerDetail: string | null; contextSnapshot: unknown } }) {
  const context = (input.run.contextSnapshot ?? {}) as Record<string, unknown>;
  if (input.run.retryOfRunId || context.retryOfRunId || input.run.triggerDetail === "manual"
    || context.parentRunId || context.originIdentityContextId) return false;
  // A run's chat source is its own chat message when it has one; any other message (a board comment, a status note)
  // leaves the source to the inherited parent (chat-channels/run-origin.ts).
  if (await runCarriesChatMessage(tx, { companyId: input.companyId, issueId: input.issueId, contextSnapshot: context })) return false;
  // A person's own message runs as work of its own: it never takes a server-superseded review's identity as its parent
  // (inheritableIdentityParent), so it carries only that message.
  if (await runIsPersonsMessage(tx, { companyId: input.companyId, issueId: input.issueId, runId: input.run.id })) return false;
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
  // Only behind the server's own supersession with no person's Pi Stop: a person's Stop leaves their saved input to them.
  if (!sourceRunId || !await isServerSupersededSource(tx, { companyId, runId: sourceRunId })) return null;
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
 * Whether comments are a person's own board direction: board comments (never a chat message, and never a chat-inbound
 * request, which an automatic review files under its configured responsible user) written by that person, after `after`.
 */
async function personsBoardDirection(tx: Db, input: { companyId: string; issueId: string; actorId: string | null; key: string | null;
  commentIds: string[]; after: Date | null }) {
  if (!input.actorId || !input.commentIds.length || input.key?.startsWith("chat-inbound:")) return false;
  const comments = await tx.select({ authorType: issueComments.authorType, authorUserId: issueComments.authorUserId,
    createdAt: issueComments.createdAt }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    eq(issueComments.issueId, input.issueId), inArray(issueComments.id, input.commentIds)));
  if (comments.length !== input.commentIds.length || comments.some(comment => comment.authorType !== "user"
    || comment.authorUserId !== input.actorId || (input.after && comment.createdAt <= input.after))) return false;
  const [chat] = await tx.select({ id: chatMessageLinks.id }).from(chatMessageLinks).where(and(
    eq(chatMessageLinks.companyId, input.companyId), inArray(chatMessageLinks.commentId, input.commentIds))).limit(1);
  return !chat;
}

/** The wake and comments a run delivers. */
async function runWake(tx: Db, input: { companyId: string; runId: string }) {
  const [row] = await tx.select({ actorType: agentWakeupRequests.requestedByActorType, actorId: agentWakeupRequests.requestedByActorId,
    key: agentWakeupRequests.idempotencyKey, context: heartbeatRuns.contextSnapshot })
    .from(heartbeatRuns).innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
      eq(agentWakeupRequests.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  return row && row.actorType === "user"
    ? { actorId: row.actorId, key: row.key, commentIds: commentIdsOf((row.context ?? {}) as Record<string, unknown>) }
    : null;
}

/** Whether the run delivers a person's own board message. */
async function runIsPersonsMessage(tx: Db, input: { companyId: string; issueId: string; runId: string }) {
  const wake = await runWake(tx, input);
  return Boolean(wake) && personsBoardDirection(tx, { companyId: input.companyId, issueId: input.issueId, ...wake!, after: null });
}

/**
 * Whether comments are the veto owner's own later direction: that person's board comments, written after the task was
 * blocked, by the block's owner (the person named in its unblock description, any person when it names the board, else
 * the person who set the block); with no person as owner, none.
 */
async function isVetoOwnersDirection(tx: Db, input: { companyId: string; issueId: string; actorId: string | null; key: string | null;
  commentIds: string[] }) {
  const [task] = await tx.select({ blockedAt: issues.blockedTransitionAt, descriptor: issues.unblockDescriptor })
    .from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId)));
  if (!task) return false;
  // The owner: the person named in the description, any person when it names the board, else the person who set the
  // block. With no person as owner (an agent named, or only an open blocking task), no message lifts the veto: it stands
  // until a person clears it. Never any user by default.
  const named = task.descriptor?.owner;
  const owner = named === "board" ? "board" : named && typeof named === "object"
    ? ("userId" in named ? named.userId : null)
    : await blockSetterUserId(tx, { companyId: input.companyId, issueId: input.issueId, blockedAt: task.blockedAt });
  if (!owner || (owner !== "board" && owner !== input.actorId)) return false;
  return personsBoardDirection(tx, { ...input, after: task.blockedAt });
}

async function runIsVetoOwnersDirection(tx: Db, input: { companyId: string; issueId: string; runId: string }) {
  const wake = await runWake(tx, input);
  return Boolean(wake) && isVetoOwnersDirection(tx, { companyId: input.companyId, issueId: input.issueId, ...wake! });
}

/** The person who set the task's block, from the activity that blocked it (as interruption-block-release.ts reads it). */
async function blockSetterUserId(tx: Db, input: { companyId: string; issueId: string; blockedAt: Date | null }) {
  if (!input.blockedAt) return null;
  const at = input.blockedAt.getTime();
  const [entry] = await tx.select({ actorType: activityLog.actorType, actorId: activityLog.actorId }).from(activityLog).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, input.issueId),
    sql`${activityLog.createdAt} between ${new Date(at - BLOCK_ATTRIBUTION_WINDOW_MS).toISOString()}::timestamptz
      and ${new Date(at + BLOCK_ATTRIBUTION_WINDOW_MS).toISOString()}::timestamptz`,
    blockedStatusDetailsSql(activityLog.details))).orderBy(desc(activityLog.createdAt)).limit(1);
  return entry?.actorType === "user" ? entry.actorId : null;
}

/** Whether a run is a GitHub review the server stopped as superseded, with no person's Pi Stop recorded. */
export async function isServerSupersededSource(tx: Db, input: { companyId: string; runId: string }) {
  const [run] = await tx.select({ runtimeMode: heartbeatRuns.runtimeMode, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode,
    resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.runId)));
  return Boolean(run && isServerSupersededGitHubReview(run));
}

/**
 * The identity a run inherits as its parent. A run that delivers a person's own board comment never inherits the
 * identity of a GitHub review the server stopped as superseded (with no person's Stop): that identity's chat source is
 * the old review's delivery, to an old head, so the comment's run inherits none and carries only the comment (its reply
 * goes to the board). Every other run inherits as before (heartbeat.ts, initializeRunIdentity's parentContextId).
 */
export async function inheritableIdentityParent(db: Db, input: { companyId: string; contextId: string | null; runId: string;
  issueId: string | null }) {
  if (!input.contextId || !input.issueId) return input.contextId;
  const [identity] = await db.select({ runId: runIdentityContexts.runId }).from(runIdentityContexts).where(and(
    eq(runIdentityContexts.companyId, input.companyId), eq(runIdentityContexts.id, input.contextId)));
  if (!identity?.runId) return input.contextId;
  const [run] = await db.select({ runtimeMode: heartbeatRuns.runtimeMode, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode,
    resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, identity.runId)));
  if (!run || !isServerSupersededGitHubReview(run)) return input.contextId;
  return await runIsPersonsMessage(db, { companyId: input.companyId, issueId: input.issueId, runId: input.runId })
    ? null : input.contextId;
}

/**
 * A person's own message, blocked by the hold of a GitHub review the server stopped as superseded: the hold is settled
 * for it through the shared guard (the message is the work that follows), so ordinary admission runs the message as work
 * of its own. It never continues the stopped review (explicit-native-continuation.ts) and never takes its identity as
 * its parent (inheritableIdentityParent). Returns whether the hold was settled; the caller saves the wake as usual.
 */
export async function settleSupersededHoldForPersonsMessage(tx: Db, input: { companyId: string; issueId: string;
  recoveryActionId: string | null; sourceRunId: string | null; commentId: string; wakeId: string | null; actorId: string | null;
  now: Date }) {
  if (!input.recoveryActionId || !input.sourceRunId || !input.actorId) return false;
  // Only a person's own board comment (never a chat message) is the work that follows.
  if (!await personsBoardDirection(tx, { companyId: input.companyId, issueId: input.issueId, actorId: input.actorId, key: null,
    commentIds: [input.commentId], after: null })) return false;
  return settleSupersededReviewHold(tx, { companyId: input.companyId, issueId: input.issueId, recoveryActionId: input.recoveryActionId,
    sourceRunId: input.sourceRunId, followingRunId: null,
    followingWake: { commentId: input.commentId, wakeId: input.wakeId, actorId: input.actorId }, now: input.now });
}
