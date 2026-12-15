/**
 * A governance pause stop: the control plane cancelled the run because its
 * agent was paused (the direct pause route, or the agent lifecycle stop that a
 * budget, company or manual pause issues) or because a budget hard stop fenced it. The stop is
 * intentional, not a failure: the task keeps its status, and resuming
 * continues the work (budget-resume-continuation.ts). It never becomes a
 * reconciliation incident that has no control.
 */
export const AGENT_LIFECYCLE_STOP_REASON = "Agent lifecycle stop requested";
export const BUDGET_PAUSE_STOP_REASON = "Cancelled due to budget pause";
/** The direct pause route stops the agent's runs with this reason before the lifecycle worker runs. */
export const AGENT_PAUSE_STOP_REASON = "Cancelled due to agent pause";
/** A dispatch pass found the agent invokable, then a pause landed before claimQueuedRun read the agent again:
 * the claim cancels the queued run itself, before the pause's own stops reach it (heartbeat/queue.ts). */
export const AGENT_PAUSED_AT_CLAIM_STOP_REASON = "Cancelled because the agent is not invokable: paused";
/** A task (subtree) Pause cancels the tree's unclaimed wakes with this reason (routes/issue-tree-control.ts). */
export const TASK_PAUSE_WAKE_CANCEL_REASON = "Cancelled because an active subtree pause hold was created";
export const AGENT_TERMINATED_STOP_REASON =
  "Cancelled because the agent was terminated or became invalid-org-chain under a terminated manager";
export const COMPANY_ARCHIVED_STOP_REASON = "Cancelled because the company was archived";

const GOVERNANCE_PAUSE_STOP_REASONS: ReadonlySet<string> = new Set([
  AGENT_LIFECYCLE_STOP_REASON, BUDGET_PAUSE_STOP_REASON, AGENT_PAUSE_STOP_REASON, AGENT_PAUSED_AT_CLAIM_STOP_REASON]);

const record = (value: unknown): Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

export function isGovernancePauseStop(run: { status: string; resultJson?: Record<string, unknown> | null }): boolean {
  if (run.status !== "cancelled") return false;
  const cancellation = record(run.resultJson?.cancellation);
  if (record(cancellation.initiator).type !== "system" || cancellation.expected !== true
    || typeof cancellation.reason !== "string" || !GOVERNANCE_PAUSE_STOP_REASONS.has(cancellation.reason)) return false;
  // Termination and cleanup issue the same lifecycle stop reason. Only the
  // pausing path records pauseStop, so require it for that reason. The claim
  // records pauseStop only for a person's manual-only pause (claimPauseStop):
  // its cancel under another pause keeps its former handling.
  return cancellation.reason !== AGENT_LIFECYCLE_STOP_REASON && cancellation.reason !== AGENT_PAUSED_AT_CLAIM_STOP_REASON
    || Object.keys(record(run.resultJson?.pauseStop)).length > 0;
}

/** The pauseStop claimQueuedRun records when it cancels a run for a person's manual-only pause, in the shape the
 * lifecycle stop records (agent-lifecycle-driver.ts); null for any other pause. `cause` is the pause's cause
 * read from the same agent row the claim refused, so a Resume that lands before the release hook cannot erase it. */
export function claimPauseStop(cause: { holds: string[]; companyPauseReason: string | null }) {
  return cause.holds.length === 1 && cause.holds[0] === "manual" && cause.companyPauseReason == null
    ? { holds: ["manual"], companyPauseReason: null } : null;
}

/** A person's manual pause, and no other hold: the pause route's own stop, or the lifecycle stop
 * of a pause whose recorded holds are exactly `manual`. A budget or company pause continues the
 * runs it stopped through its own owner (budget-resume-continuation.ts, the saved-work sweep). */
export function isManualOnlyPauseStop(run: { status: string; resultJson?: Record<string, unknown> | null }): boolean {
  if (!isGovernancePauseStop(run)) return false;
  const reason = record(run.resultJson?.cancellation).reason;
  const stop = record(run.resultJson?.pauseStop);
  const manualOnly = Array.isArray(stop.holds) && stop.holds.length === 1 && stop.holds[0] === "manual"
    && stop.companyPauseReason == null;
  if (reason === AGENT_PAUSE_STOP_REASON) return !("holds" in stop) || manualOnly;
  return (reason === AGENT_LIFECYCLE_STOP_REASON || reason === AGENT_PAUSED_AT_CLAIM_STOP_REASON) && manualOnly;
}

export function isOrdinaryCompanyPauseStop(run: { status: string; errorCode?: string | null; resultJson?: Record<string, unknown> | null }): boolean {
  const cancellation = record(run.resultJson?.cancellation);
  const stop = record(run.resultJson?.pauseStop);
  return run.errorCode === "cancelled" && isGovernancePauseStop(run) && cancellation.reason === AGENT_LIFECYCLE_STOP_REASON
    && cancellation.source === "control_plane" && !("treeHoldResume" in (run.resultJson ?? {}))
    && Array.isArray(stop.holds) && stop.holds.length === 1 && stop.holds[0] === "company_paused"
    && stop.companyPauseReason === null;
}

const AGENT_TERMINATION_STOP_REASONS: ReadonlySet<string> = new Set([
  AGENT_LIFECYCLE_STOP_REASON, AGENT_TERMINATED_STOP_REASON, COMPANY_ARCHIVED_STOP_REASON]);

export function isAgentLifecycleStopRecord(resultJson: Record<string, unknown> | null | undefined): boolean {
  const cancellation = record(resultJson?.cancellation);
  return record(cancellation.initiator).type === "system" && cancellation.source === "control_plane"
    && cancellation.expected === true && typeof cancellation.reason === "string"
    && AGENT_TERMINATION_STOP_REASONS.has(cancellation.reason);
}
