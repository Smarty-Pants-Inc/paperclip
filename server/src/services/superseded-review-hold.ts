import { and, eq, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { heartbeatRuns, issueRecoveryActions } from "@paperclipai/db";
import { EXECUTION_RECONCILIATION_CAUSES } from "@paperclipai/shared";
import { persistActivity } from "./activity-log.js";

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
  const [source] = await tx.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, sourceRunId)));
  if (source?.status !== "cancelled" || source.errorCode !== "github_review_superseded") return false;
  const [hold] = await tx.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId),
    eq(issueRecoveryActions.sourceIssueId, issueId))).for("update");
  if (!hold || hold.status !== "resolved" || hold.ownerUserId
    || !(EXECUTION_RECONCILIATION_CAUSES as readonly string[]).includes(hold.cause)) return false;
  const evidence = hold.evidence as Record<string, unknown>;
  const automatic = evidence.automaticRecovery as Record<string, unknown> | undefined;
  if (evidence.runId !== sourceRunId || !automatic || automatic.replay !== "blocked" || automatic.runId !== sourceRunId
    || evidence.explicitUserContinuation || evidence.executionReconciliation || evidence.ownerGoneAttestation) return false;
  const supersededReview = { sourceRunId, followingRunId, settledAt: now.toISOString() };
  await tx.update(issueRecoveryActions).set({
    evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
      automaticRecovery: { ...automatic, replay: SUPERSEDED_REVIEW_REPLAY }, supersededReview })}::jsonb`,
    updatedAt: now,
  }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId)));
  await persistActivity(tx, {
    companyId, actorType: "system", actorId: "execution-recovery", action: "issue.execution_recovery_settled",
    entityType: "issue", entityId: issueId, runId: followingRunId,
    details: { recoveryActionId, outcome: "superseded", replay: "not_needed", ...supersededReview },
  });
  return true;
}

/** The hold a superseded review's source run keeps once its following work settled it: it still refuses a retry of
 * that run. */
export async function supersededReviewHoldFor(tx: Db, input: { companyId: string; issueId: string; sourceRunId: string }) {
  const [hold] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    sql`${issueRecoveryActions.evidence}->>'runId' = ${input.sourceRunId}`,
    sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = ${SUPERSEDED_REVIEW_REPLAY}`)).limit(1);
  return hold ?? null;
}
