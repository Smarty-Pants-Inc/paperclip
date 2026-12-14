import { and, eq, isNull, or, sql } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { conflict } from "../errors.js";
import { withHumanDirectedWork } from "./human-directed-work.js";
import { getNativeReviewAssignment } from "./native-runtime/native-review-participant.js";
import { parseIssueExecutionState } from "./issue-execution-policy.js";
import {
  resolveCoreTrustPreset,
  type ResolveCoreTrustPresetInput,
} from "./trust-preset-resolver.js";

function asRecord(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

/** The run is the task's current agent participant of a pending policy review or approval stage, woken for that exact
 * stage: the stage wake (status-decision-committer.ts and the issue route set this executionStage context) or the
 * product's own reviewer retry (recovery's execution_review_participant_recovery, which names the stage it retries). */
function isCurrentPolicyStageParticipant(issue: { status: string; executionState: unknown }, agentId: string,
  contextSnapshot: unknown) {
  const state = parseIssueExecutionState(issue.executionState);
  if (issue.status !== "in_review" || state?.status !== "pending"
    || (state.currentStageType !== "review" && state.currentStageType !== "approval")
    || state.currentParticipant?.type !== "agent" || state.currentParticipant.agentId !== agentId
    || typeof state.currentStageId !== "string") return false;
  const context = asRecord(contextSnapshot);
  const stage = asRecord(context.executionStage);
  const stageWake = stage.stageId === state.currentStageId && asRecord(stage.currentParticipant).agentId === agentId;
  const reviewerRetry = context.wakeReason === "execution_review_participant_recovery"
    && context.currentStageId === state.currentStageId;
  return stageWake || reviewerRetry;
}

/** Retain dispatch's effective boundary before exposing any execution capability. */
export async function resolveAndRetainRunTrustPreset(
  db: Db,
  input: Omit<ResolveCoreTrustPresetInput, "run"> & {
    agentId: string;
    runId: string;
  },
) {
  return db.transaction(async (tx) => {
    const scope = and(
      eq(heartbeatRuns.id, input.runId),
      eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId),
      eq(heartbeatRuns.status, "running"),
    );
    const [run] = await tx
      .select({ contextSnapshot: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns)
      .where(scope)
      .for("update");
    if (!run) throw conflict("Cannot retain policy for an inactive execution");

    // Use the durable run policy, not a caller's possibly stale launch snapshot.
    // Resuming or editing a live policy may tighten this boundary, never erase it.
    const existingPolicy = run.contextSnapshot?.executionPolicy;
    let trustPreset = resolveCoreTrustPreset({
      ...input,
      run: { companyId: input.companyId, executionPolicy: existingPolicy },
    });
    if (trustPreset.kind === "denied" && trustPreset.reason === "missing_low_trust_boundary_scope") {
      const issueId = run.contextSnapshot?.issueId;
      // Plain read, no row lock. This transaction already holds the run row, and
      // a person's Stop (applySupersession) and the queued review claim
      // (claimQueuedNativeReviewRun) lock the task row before the run row, so
      // locking the task here could deadlock a reviewer start with a Stop.
      // What this gives up: an executionRunId change another transaction has made
      // but not committed is no longer waited for. The grant is only the narrow
      // review boundary, and later reviewer actions check the execution lock
      // again (the runner tool authority and the verdict path).
      const [issue] = typeof issueId === "string" ? await tx.select({ id: issues.id, status: issues.status,
        executionState: issues.executionState, executionRunId: issues.executionRunId }).from(issues).where(and(
        eq(issues.id, issueId), eq(issues.companyId, input.companyId),
        or(eq(issues.executionRunId, input.runId), isNull(issues.executionRunId)),
      )) : [];
      // The task's own reviewer gets only this task's boundary: its native completion reviewer while it holds the
      // task's execution lock, or the current agent participant of its pending policy review or approval stage whose
      // own preset is low_trust_review, while no other run holds the task.
      const nativeReviewer = issue?.executionRunId === input.runId && await getNativeReviewAssignment(tx as unknown as Db, {
        companyId: input.companyId, issueId: issue.id, agentId: input.agentId,
        contextSnapshot: run.contextSnapshot,
      });
      const policyReviewer = issue && trustPreset.sourcePresets.agent === "low_trust_review"
        && isCurrentPolicyStageParticipant(issue, input.agentId, run.contextSnapshot);
      if (issue && (nativeReviewer || policyReviewer)) {
        const policy = asRecord(existingPolicy);
        const authorizationPolicy = asRecord(policy.authorizationPolicy);
        trustPreset = resolveCoreTrustPreset({
          ...input,
          run: { companyId: input.companyId, executionPolicy: {
            ...policy,
            authorizationPolicy: {
              ...authorizationPolicy,
              trustBoundary: {
                ...asRecord(authorizationPolicy.trustBoundary),
                mode: "low_trust_review",
                issueIds: asRecord(authorizationPolicy.trustBoundary).issueIds ?? [issue.id],
              },
            },
          } },
        });
      }
    }
    if (trustPreset.kind !== "low_trust_review") {
      return { trustPreset, executionPolicy: existingPolicy };
    }

    const executionPolicy = {
      ...asRecord(existingPolicy),
      trustPreset: trustPreset.preset,
      authorizationPolicy: {
        ...asRecord(asRecord(existingPolicy).authorizationPolicy),
        trustPreset: trustPreset.preset,
        trustBoundary: trustPreset.boundary,
      },
    };
    await tx
      .update(heartbeatRuns)
      .set({
        contextSnapshot: sql`jsonb_set(coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb), '{executionPolicy}', ${JSON.stringify(executionPolicy)}::jsonb, true)`,
        updatedAt: new Date(),
      })
      .where(scope);
    return { trustPreset: await withHumanDirectedWork(tx, trustPreset, {
      companyId: input.companyId, agentId: input.agentId,
      runId: input.runId,
    }), executionPolicy };
  });
}
