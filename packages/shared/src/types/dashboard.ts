export interface DashboardRunActivityDay {
  date: string;
  succeeded: number;
  /**
   * True failures for the day, excluding process-loss/restart kills that were
   * later recovered by a successful retry (those are surfaced in `recovered`).
   */
  failed: number;
  /**
   * Runs that terminated as failed, timed_out, or interrupted (shutdown) but
   * whose retry chain eventually succeeded — e.g. restart-killed runs and
   * shutdown interrupts that recovered. Kept out of `failed` so the headline
   * failure count reflects true, unrecovered failures.
   */
  recovered: number;
  other: number;
  /** `other` by run status: runs that wait, are at work, or were stopped. Missing from an older server. */
  otherByStatus?: Record<string, number>;
  total: number;
  /**
   * Per-error-code breakdown of the (true) `failed` count for the day, so a
   * spike can be attributed to an error class (e.g. `process_lost`,
   * `provider_quota`, `workspace_validation_failed`). Recovered runs are not
   * included here. Runs with no error code are bucketed under `unknown`.
   */
  failedByErrorCode: Record<string, number>;
}

export interface DashboardSummary {
  companyId: string;
  agents: {
    active: number;
    running: number;
    paused: number;
    error: number;
  };
  tasks: {
    open: number;
    inProgress: number;
    blocked: number;
    done: number;
  };
  costs: {
    monthSpendCents: number;
    monthBudgetCents: number;
    monthUtilizationPercent: number;
  };
  pendingApprovals: number;
  budgets: {
    activeIncidents: number;
    pendingApprovals: number;
    pausedAgents: number;
    pausedProjects: number;
  };
  runActivity: DashboardRunActivityDay[];
  // Fork: what is being worked on now, counted from run rows of this company only. Optional: an older server
  // does not send it.
  runs?: {
    /** Runs in status `running`, with a task or without one. The limit does not count all of them (see `limit`). */
    running: number;
    /** Those of them that belong to a task. */
    runningOnTasks: number;
    /** Agents with at least one of those runs. */
    agentsRunning: number;
    /** Runs in status `queued` that belong to a task. */
    waiting: number;
    /** The server's limit on runs at once, or null when none is set. Runs of members' own agents do not count toward it. */
    limit: number | null;
  };
}
