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
export const AGENT_TERMINATED_STOP_REASON =
  "Cancelled because the agent was terminated or became invalid-org-chain under a terminated manager";
export const COMPANY_ARCHIVED_STOP_REASON = "Cancelled because the company was archived";
/** Fork: the company's Emergency STOP. What the person wrote can follow after a colon. */
export const EMERGENCY_STOP_REASON = "Cancelled by company Emergency STOP";

const GOVERNANCE_PAUSE_STOP_REASONS: ReadonlySet<string> = new Set([
  AGENT_LIFECYCLE_STOP_REASON, BUDGET_PAUSE_STOP_REASON, AGENT_PAUSE_STOP_REASON,
  // Fork: with another reason the task's release took the turn's row from the server that was still ending the agent. That
  // server then left his program running for a next owner.
  EMERGENCY_STOP_REASON]);

const record = (value: unknown): Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

export function isGovernancePauseStop(run: { status: string; resultJson?: Record<string, unknown> | null }): boolean {
  if (run.status !== "cancelled") return false;
  const cancellation = record(run.resultJson?.cancellation);
  if (record(cancellation.initiator).type !== "system" || cancellation.expected !== true || typeof cancellation.reason !== "string"
    || !GOVERNANCE_PAUSE_STOP_REASONS.has(cancellation.reason) && !cancellation.reason.startsWith(`${EMERGENCY_STOP_REASON}: `)) return false;
  // Termination and cleanup issue the same lifecycle stop reason. Only the
  // pausing path records pauseStop, so require it for that reason.
  return cancellation.reason !== AGENT_LIFECYCLE_STOP_REASON
    || Object.keys(record(run.resultJson?.pauseStop)).length > 0;
}

/** A Pause, or the company's STOP, cut this run short, and no person's own Stop did. The work is only put off: what a
 * person put into the turn waits for the Resume (steered-wake-release.ts), and the Resume may start it, though it is
 * older than the cut (explicit-native-continuation.ts). */
export function isRunCutByPause(run: { status: string; errorCode?: string | null; resultJson?: Record<string, unknown> | null }): boolean {
  return run.status === "cancelled" && run.resultJson?.personStop == null && !run.resultJson?.cancelledByActorType
    && (isGovernancePauseStop(run) || run.errorCode === "company_emergency_stop");
}

/** The company's STOP ended this run, whichever server carried it out. Its agent's own stop job leaves a stamp that says for what
 * the run was stopped. Without one, because the run ended before that job came, the reason that the press wrote says it. */
export function isCompanyEmergencyStop(run: { status: string; errorCode?: string | null; resultJson?: Record<string, unknown> | null }): boolean {
  return run.status === "cancelled" && (run.errorCode === "company_emergency_stop" || isGovernancePauseStop(run)
    && (run.resultJson?.pauseStop ? record(run.resultJson.pauseStop).companyPauseReason === "emergency_stop"
      : String(record(run.resultJson?.cancellation).reason).startsWith(EMERGENCY_STOP_REASON)));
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
  return reason === AGENT_LIFECYCLE_STOP_REASON && manualOnly;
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
