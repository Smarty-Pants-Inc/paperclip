import { and, eq, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { heartbeatRuns, issueRecoveryActions } from "@paperclipai/db";
import { EXECUTION_RECONCILIATION_CAUSES } from "@paperclipai/shared";
import { persistActivity } from "./activity-log.js";
import { isHumanGate } from "./fresh-continuation-fallback.js";

/**
 * Whether a hold still owes work on the stopped run's files or a recheck: saved-work recovery that is not complete
 * (scheduled, running, awaiting evidence, or exhausted and waiting for the retained-hold fallback), a restore or
 * export obligation, a retained-source fallback check, a pending continuation, or a fresh-continuation recheck. Such a
 * hold is its owner's to settle; neither the gate's settlement nor its blocked projection may take it.
 */
export function holdOwesRecoveryWork(evidence: Record<string, unknown>): boolean {
  const object = (value: unknown) => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
  const save = object(evidence.systemRecovery);
  if (evidence.systemRecovery !== undefined && save.state !== "complete") return true;
  if (save.state !== "complete" && (evidence.workspaceRestoreFailure !== undefined || evidence.workspaceRestoreRecovery !== undefined
    || evidence.workspaceRecovery !== undefined || evidence.historicalWorkspaceSource !== undefined)) return true;
  return evidence.retainedSourceFallbackCheck !== undefined || evidence.freshContinuation !== undefined
    || evidence.continuationDelivery === "pending"
    || ["exact_recovery_pending", "backoff"].includes(String(object(evidence.freshContinuationCheck).kind));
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
  const [source] = await tx.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, sourceRunId)));
  if (source?.status !== "cancelled" || source.errorCode !== "github_review_superseded") return false;
  const [hold] = await tx.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId),
    eq(issueRecoveryActions.sourceIssueId, issueId))).for("update");
  // Exactly the settlement pass's own write for a superseded review (execution-recovery-resolution.ts): resolved as
  // cancelled, replay blocked for this run, outcome of its actions unknown. Never a person's hold or decision, and
  // never a hold that still owes recovery work: the native-workspace hold of the same run (resolved as blocked, with
  // its restore obligation and saved-work recovery) stays with workspace recovery.
  if (!hold || hold.status !== "resolved" || hold.outcome !== "cancelled" || isHumanGate(hold)
    || !(EXECUTION_RECONCILIATION_CAUSES as readonly string[]).includes(hold.cause)) return false;
  const evidence = hold.evidence as Record<string, unknown>;
  const automatic = evidence.automaticRecovery as Record<string, unknown> | undefined;
  if (evidence.runId !== sourceRunId || !automatic || automatic.replay !== "blocked" || automatic.actionOutcome !== "unknown"
    || typeof automatic.policy !== "string" || !automatic.policy.startsWith("preserve_without_replay_") || automatic.runId !== sourceRunId
    || evidence.explicitUserContinuation || evidence.executionReconciliation || evidence.ownerGoneAttestation
    || holdOwesRecoveryWork(evidence)) return false;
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
