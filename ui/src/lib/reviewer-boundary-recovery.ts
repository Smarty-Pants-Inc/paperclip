type BoundaryRecoveryAction = {
  cause: string;
  fingerprint: string;
  ownerType: string;
  status: string;
  evidence?: Record<string, unknown> | null;
};

/**
 * The open recovery action that leads a review stage whose low-trust reviewer
 * has no boundary: the stage returns through Send for review once the boundary
 * is set, and a task Retry would not restore it. Shown while the task is blocked,
 * and while it is back in review with the action still open because the
 * reviewer's wake was not queued. Only for the refused stage, still current,
 * and while the latest attempt is that refusal (or the same refusal again);
 * otherwise null and the page keeps its usual controls.
 */
export function reviewerBoundaryRecoveryAction<A extends BoundaryRecoveryAction>(issue: {
  status: string;
  conversationAgentId?: string | null;
  activeRecoveryAction?: A | null;
  executionState?: { currentStageId?: string | null } | null;
  interruption?: { observedRunId?: string | null; retryWait?: { reason?: string | null } | null } | null;
}): A | null {
  const action = issue.activeRecoveryAction;
  const stageId = issue.executionState?.currentStageId;
  if (issue.conversationAgentId || (issue.status !== "blocked" && issue.status !== "in_review") || !action || !stageId) return null;
  if (action.cause !== "execution_review_participant_recovery" || action.ownerType !== "board"
    || !action.fingerprint.endsWith(`:missing_low_trust_boundary:${stageId}`)) return null;
  const observedRunId = issue.interruption?.observedRunId;
  if (observedRunId && action.evidence?.latestRunId !== observedRunId
    && issue.interruption?.retryWait?.reason !== "missing_low_trust_boundary_scope") return null;
  return action.status === "active" || action.status === "escalated" ? action : null;
}
