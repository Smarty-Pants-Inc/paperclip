import { and, eq, inArray, isNotNull, isNull, sql } from "drizzle-orm";
import { readProviderFailure } from "@paperclipai/shared";
import { activityLog, agentWakeupRequests, agents, companies, heartbeatRuns, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import { evaluateAgentInvokabilityFromDb } from "../agent-invokability.js";
import { HttpError } from "../../errors.js";
import { logActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { enqueueWake } from "../native-runtime/status-decision-committer.js";
import { nativeReviewRepairKey } from "../deferred-execution-notifications.js";
import { getNativeReviewAssignment } from "../native-runtime/native-review-participant.js";
import { isPiPolicyRefusal, REFUSED_MODEL_REASON } from "../native-runtime/native-provider-failure.js";
import { reviewerMayStart } from "../native-runtime/model-after-refusal.fork.js";

export const NATIVE_REVIEW_REPAIR_GRACE_MS = 10 * 60 * 1000;
const LIVE_RUN_STATUSES = ["queued", "running", "scheduled_retry"];
const REPAIRED_ACTION = "issue.native_review_rewoken";

type ReviewRun = { status: string; errorCode: string | null; resultJson: unknown; createdAt: Date; finishedAt: Date | null };
type ReviewWake = { status: string; idempotencyKey: string | null; createdAt: Date };
export type LostNativeReviewDecision = { kind: "leave" } | { kind: "wait"; until: number } | { kind: "repair" };

/**
 * A pending agent completion review is owed one review turn. This decides whether
 * that turn was lost: every wake and run for the card has ended, none of the runs
 * completed a review turn (a run that failed before or during its turn did not; a turn
 * whose text the provider refused did, because the same text would only be refused again),
 * and no person stopped one. A lost turn is repaired once. A reviewer that finished
 * a turn without a verdict used its turn; the task waits for that reviewer or a
 * person, as documented. While a run or an execution lock holds the task nothing is
 * lost yet: a wake parked or merged behind it is released when it ends, so the
 * check comes back after the grace.
 */
export function decideLostNativeReview(input: {
  interactionId: string; interactionCreatedAt: Date; runs: ReviewRun[]; wakes: ReviewWake[];
  issueExecutionHeld: boolean; repairSpent?: boolean; now: Date; graceMs?: number;
}): LostNativeReviewDecision {
  const graceMs = input.graceMs ?? NATIVE_REVIEW_REPAIR_GRACE_MS;
  if (input.runs.some(run => LIVE_RUN_STATUSES.includes(run.status))) return { kind: "leave" };
  if (input.wakes.some(wake => wake.status === "queued" || wake.status === "claimed")) return { kind: "leave" };
  if (input.repairSpent || input.wakes.some(wake => wake.idempotencyKey === nativeReviewRepairKey(input.interactionId))) return { kind: "leave" };
  if (input.runs.some(run => run.status === "succeeded" || (run.status === "cancelled" && (run.errorCode === "operator_interrupted" ||
      ["user", "board"].includes(String((run.resultJson as { cancelledByActorType?: unknown } | null)?.cancelledByActorType)))))) {
    return { kind: "leave" };
  }
  // The provider refused this review by its own rules: only a person asks it again.
  // Only the latest run counts: a review that a person asked again and that was then lost is repaired as any other.
  const latest = input.runs.reduce<ReviewRun | null>((last, run) => !last || run.createdAt > last.createdAt ? run : last, null);
  const failure = readProviderFailure((latest?.resultJson as { providerFailure?: unknown } | null | undefined)?.providerFailure);
  if (isPiPolicyRefusal(failure)) return { kind: "leave" };
  if (input.issueExecutionHeld) return { kind: "wait", until: input.now.getTime() + graceMs };
  const until = Math.max(input.interactionCreatedAt.getTime(), ...input.runs.map(run => (run.finishedAt ?? run.createdAt).getTime()),
    ...input.wakes.map(wake => wake.createdAt.getTime())) + graceMs;
  return input.now.getTime() < until ? { kind: "wait", until } : { kind: "repair" };
}

/** The repair's activity row is its lasting receipt: it outlives the wake row. A card that only asked the
 * same submission again (`renew:<card>`) inherits its predecessor's; a new submission (`resubmit:`) does not. */
async function nativeReviewRepairSpent(db: Db, scope: { companyId: string; issueId: string }, card: { id: string; idempotencyKey: string | null }) {
  let current: { id: string; idempotencyKey: string | null } | undefined = card;
  for (let depth = 0; current && depth < 16; depth += 1) {
    const [receipt] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, scope.companyId),
      eq(activityLog.entityId, scope.issueId), eq(activityLog.action, REPAIRED_ACTION),
      sql`${activityLog.details}->>'interactionId' = ${current.id}`)).limit(1);
    if (receipt) return true;
    const predecessor: string | undefined = /:renew:([0-9a-f-]{36})$/i.exec(current.idempotencyKey ?? "")?.[1];
    if (!predecessor) return false;
    const rows: { id: string; idempotencyKey: string | null }[] = await db.select({ id: issueThreadInteractions.id,
      idempotencyKey: issueThreadInteractions.idempotencyKey }).from(issueThreadInteractions).where(and(eq(issueThreadInteractions.id, predecessor),
      eq(issueThreadInteractions.companyId, scope.companyId), eq(issueThreadInteractions.issueId, scope.issueId)));
    current = rows[0];
  }
  return Boolean(current);
}

function reviewRunCondition(companyId: string, reviewerId: string, interactionId: string) {
  return and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, reviewerId),
    sql`${heartbeatRuns.contextSnapshot}->>'nativeReviewInteractionId' = ${interactionId}`);
}

/** Every run and wake the reviewer has had for this card. */
async function readReviewDelivery(db: Db, companyId: string, reviewerId: string, interactionId: string) {
  const runs = await db.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, resultJson: heartbeatRuns.resultJson,
    createdAt: heartbeatRuns.createdAt, finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
    .where(reviewRunCondition(companyId, reviewerId, interactionId));
  const wakes = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status,
    idempotencyKey: agentWakeupRequests.idempotencyKey, createdAt: agentWakeupRequests.createdAt }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, reviewerId),
    sql`${agentWakeupRequests.payload}->>'nativeReviewInteractionId' = ${interactionId}`));
  return { runs, wakes };
}

/** Wakes the reviewer of a pending, still answerable completion review once more when its only review turn was lost. */
export async function repairLostNativeReviews(db: Db, scope: {
  companyId: string; issueId: string; onDeferredDeadline?: (at: number) => void;
}, now = new Date()) {
  const result = { repaired: 0 };
  // One narrow read for a task without a pending agent review; everything that decides is read again under the task's lock.
  const pending = await db.select({ id: issueThreadInteractions.id, reviewerId: issueThreadInteractions.addresseeAgentId,
    createdAt: issueThreadInteractions.createdAt }).from(issueThreadInteractions)
    .innerJoin(issues, and(eq(issues.companyId, issueThreadInteractions.companyId),
      eq(issues.id, issueThreadInteractions.issueId), eq(issues.status, "in_review")))
    .where(and(
      eq(issueThreadInteractions.companyId, scope.companyId), eq(issueThreadInteractions.issueId, scope.issueId),
      eq(issueThreadInteractions.status, "pending"), eq(issueThreadInteractions.kind, "request_confirmation"),
      isNotNull(issueThreadInteractions.addresseeAgentId), isNull(issueThreadInteractions.dismissedAt),
      sql`${issueThreadInteractions.payload}->'target'->>'key' = 'native_completion_review'`,
    ));
  for (const candidate of pending) {
    // One live or successful turn proves 'leave'. Try the indexed task key before opening every run
    // of this reviewer. A miss proves nothing: a run can carry the card without this issueId.
    const [turn] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      reviewRunCondition(scope.companyId, candidate.reviewerId!, candidate.id),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${scope.issueId}`,
      inArray(heartbeatRuns.status, [...LIVE_RUN_STATUSES, "succeeded"]),
    )).limit(1);
    if (turn) continue;
    if (decideLostNativeReview({ interactionId: candidate.id, interactionCreatedAt: candidate.createdAt, issueExecutionHeld: false, now,
      ...await readReviewDelivery(db, scope.companyId, candidate.reviewerId!, candidate.id) }).kind === "leave") continue;
    const publications: ActivityPublication[] = [];
    const receipt = (tx: Db, reviewerId: string, refused?: string) => logActivity(tx, { companyId: scope.companyId, actorType: "system",
      actorId: "heartbeat", agentId: reviewerId, action: REPAIRED_ACTION, entityType: "issue", entityId: scope.issueId,
      details: { interactionId: candidate.id, attempt: 2, maxAttempts: 2, ...(refused ? { refused } : {}) } }, publications);
    let reviewerId: string | null = null;
    const decision = await db.transaction(async transaction => {
      const tx = transaction as unknown as Db;
      const [issue] = await tx.select({ executionRunId: issues.executionRunId, executionLockedAt: issues.executionLockedAt }).from(issues).where(and(
        eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId), eq(issues.status, "in_review"))).for("update");
      const [interaction] = await tx.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.id, candidate.id),
        eq(issueThreadInteractions.companyId, scope.companyId), eq(issueThreadInteractions.issueId, scope.issueId),
        eq(issueThreadInteractions.status, "pending"), isNull(issueThreadInteractions.dismissedAt))).for("update");
      const decisionId = (interaction?.payload as { target?: { revisionId?: unknown } } | undefined)?.target?.revisionId;
      if (!issue || !interaction?.addresseeAgentId || typeof decisionId !== "string") return null;
      reviewerId = interaction.addresseeAgentId;
      const context = { nativeReviewInteractionId: interaction.id, nativeReviewDecisionId: decisionId };
      // A wake for a company that is not active, or for a reviewer that cannot be invoked (paused, say), is dropped at dispatch
      // (the dispatcher's own tests): the repair waits until both can run again, and nothing is written meanwhile.
      const [company] = await tx.select({ status: companies.status }).from(companies).where(eq(companies.id, scope.companyId));
      const [reviewer] = await tx.select({ id: agents.id, companyId: agents.companyId, name: agents.name, reportsTo: agents.reportsTo,
        status: agents.status }).from(agents).where(eq(agents.id, reviewerId));
      if (company?.status !== "active" || !(await evaluateAgentInvokabilityFromDb(tx, reviewer)).invokable) {
        return { kind: "wait" as const, until: now.getTime() + NATIVE_REVIEW_REPAIR_GRACE_MS };
      }
      // Only a card its reviewer could answer now. A card a later decision moved past is renewed when the worker next settles.
      if (!await getNativeReviewAssignment(tx, { companyId: scope.companyId, issueId: scope.issueId, agentId: reviewerId, contextSnapshot: context })) return null;
      const { runs, wakes } = await readReviewDelivery(tx, scope.companyId, reviewerId, interaction.id);
      // A run, or an execution lock with no run, holds the task: a repair wake now would only be parked behind it.
      const [activeIssueRun] = issue.executionRunId || issue.executionLockedAt ? [] : await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.issueId, scope.issueId),
        inArray(heartbeatRuns.status, ["queued", "running"]))).limit(1);
      const decided = decideLostNativeReview({ interactionId: interaction.id, interactionCreatedAt: interaction.createdAt, runs, wakes,
        issueExecutionHeld: Boolean(issue.executionRunId || issue.executionLockedAt || activeIssueRun),
        repairSpent: await nativeReviewRepairSpent(tx, scope, interaction), now });
      if (decided.kind !== "repair") return decided;
      // Fork: a reviewer whose model may not read the task after a refusal is not woken for it again, until that has changed. The task says why.
      const barred = runs.some(run => (run.resultJson as { configurationIncomplete?: { reason?: unknown } } | null)?.configurationIncomplete?.reason === REFUSED_MODEL_REASON);
      if (barred && !await reviewerMayStart(tx, { ...scope, reviewerId })) return { kind: "leave" as const };
      // A deferred wake nothing will release is closed, so the repair is the only wake left for this card.
      const stranded = wakes.filter(wake => wake.status === "deferred_issue_execution").map(wake => wake.id);
      if (stranded.length) await tx.update(agentWakeupRequests).set({ status: "skipped", finishedAt: now, updatedAt: now,
        error: "No run holds this task, so the deferred review wake was never released. The review is woken once more." })
        .where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
          inArray(agentWakeupRequests.id, stranded)));
      // The same origin as the card's first wake, so the worker's permission to ask this reviewer is checked again.
      await enqueueWake({ tx, companyId: scope.companyId, issueId: scope.issueId, agentId: reviewerId,
        originRunId: interaction.sourceRunId ?? undefined, reason: "native_completion_review",
        idempotencyKey: nativeReviewRepairKey(interaction.id), payload: context, contextSnapshot: { ...context, forceFreshSession: true } });
      await receipt(tx, reviewerId);
      return decided;
    }).catch(async (error: unknown) => {
      // A refused ask spends the repair too: it is recorded once and never tried again.
      if (!(error instanceof HttpError) || error.status !== 403 || !reviewerId) throw error;
      await receipt(db, reviewerId, "agent_interaction_denied");
      return null;
    });
    for (const publication of publications) publishActivity(publication);
    if (decision?.kind === "wait") scope.onDeferredDeadline?.(decision.until);
    if (decision?.kind === "repair") result.repaired += 1;
  }
  return result;
}
