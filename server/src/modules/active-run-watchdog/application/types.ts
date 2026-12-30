import type { StalledTurnLimits } from "../domain/policy.js";
export type RunStatus = string;

export type RunSnapshot = {
  id: string;
  companyId: string;
  agentId: string;
  status: RunStatus;
  lastOutputAt: Date | null;
  lastOutputSeq: number | null;
  lastOutputStream: string | null;
  processStartedAt: Date | null;
  startedAt: Date | null;
  createdAt: Date | null;
  sourceIssueId: string | null;
  resultJson: unknown;
  wakeupRequestId: string | null;
  processPid: number | null;
  processGroupId: number | null;
  controllerBootId?: string | null;
};

export type SourceIssueSnapshot = {
  id: string;
  identifier: string | null;
  status: string;
  originKind: string | null;
  isRecoveryOriginKind: boolean;
};

export type EvaluationIssueSnapshot = {
  id: string;
  identifier: string | null;
  status: string;
  assigneeAgentId: string | null;
  companyId: string;
  originKind: string;
  originId: string | null;
  hiddenAt: Date | null;
};

export type TerminalEvidence = {
  kind: "activity";
  id: string;
  createdAt: Date;
  action: string;
};

export type RunOutputSilenceSummary = {
  lastOutputAt: Date | null;
  lastOutputSeq: number;
  lastOutputStream: "stdout" | "stderr" | null;
  silenceStartedAt: Date | null;
  silenceAgeMs: number | null;
  level: "not_applicable" | "ok" | "suspicious" | "critical" | "snoozed";
  suspicionThresholdMs: number;
  criticalThresholdMs: number;
  snoozedUntil: Date | null;
  evaluationIssueId: string | null;
  evaluationIssueIdentifier: string | null;
  evaluationIssueAssigneeAgentId: string | null;
};

export type ScanSilentActiveRunsResult = {
  scanned: number;
  created: number;
  existing: number;
  escalated: number;
  folded: number;
  snoozed: number;
  skipped: number;
  /** Fork: stalled turns this scan stopped (see StopStalledRun). */
  stopped: number;
  evaluationIssueIds: string[];
};

/**
 * Fork: the latest progress of a native run's open turn: the newest event the runner itself produced, leaving out
 * steered messages' acknowledgements (an outside action, not work), or the end of the run's last card on its task. The reader returns none for a run the stop never
 * applies to: not native, no provider work yet, or a result already proposed (finalization owns the run).
 */
export type RunProgressSnapshot = {
  lastProgressAt: Date;
  /** The open turn has a tool call that started and did not complete. */
  toolCallOpen: boolean;
  /** A stop of this turn is under way: when to look at it again, whatever the provider reports meanwhile. */
  stopCheckAt: Date | null;
};

/** Fork: stops a stalled turn. It decides again under the run's lock, so it can find that nothing is stalled. `retryAt`
 * asks for another look; without it the run is read again with every other run. */
export type StopStalledRun = (input: { companyId: string; runId: string; limits: StalledTurnLimits }) =>
  Promise<{ stopped: boolean; retryAt?: number }>;

export type RunProcessMetadata = {
  runId: string;
  adapterType: string;
  fallbackPid: number | null;
  fallbackProcessGroupId: number | null;
};

export type RunProcessCleanupOutcome =
  | {
      attempted: false;
      /** `after_fold`: a cross-process fold committed and sends the cleanup next; its receipt replaces this. */
      outcome: "skipped_non_local_adapter" | "no_process_metadata" | "not_running" | "after_fold";
      adapterType: string;
      pid?: number | null;
      processGroupId?: number | null;
    }
  | {
      attempted: true;
      outcome: "terminated" | "termination_sent_still_running";
      adapterType: string;
      pid: number | null;
      processGroupId: number | null;
    }
  | {
      attempted: true;
      outcome: "failed";
      adapterType: string;
      pid: number | null;
      processGroupId: number | null;
      error: string;
    };

export type FoldSourceResolvedRunInput = {
  run: RunSnapshot;
  sourceIssue: SourceIssueSnapshot;
  evidence: TerminalEvidence;
  existingEvaluation: EvaluationIssueSnapshot | null;
  silenceStartedAt: Date | null;
  silenceAgeMs: number | null;
  now: Date;
} & ({ cleanup: RunProcessCleanupOutcome; admission?: undefined } | { cleanup?: undefined; admission: FoldAdmission });

/**
 * With cross-process work the fold locks the run and, by the database clock,
 * finds this controller its owner, or the owner the scan saw unchanged with its
 * lease lapsed and no longer a live controller, and the run quiet for `quietMs`.
 * Only after that fold commits is `cleanup` run; its receipt is then recorded
 * on the folded run.
 */
export type FoldAdmission = {
  controllerBootId: string;
  expectedOwnerBootId: string | null;
  quietMs: number;
  adapterType: string;
  cleanup(): Promise<RunProcessCleanupOutcome>;
};

export type FoldOutcome =
  | { kind: "folded"; evaluationIssueId: string | null }
  | { kind: "stale"; retryAt?: number };

export type WatchdogDecisionActor =
  | { type: "board"; userId?: string | null; runId?: string | null }
  | { type: "agent"; agentId?: string | null; runId?: string | null }
  | { type: "none" };

export type RecordDecisionInput = {
  runId: string;
  actor: WatchdogDecisionActor;
  evaluationIssueId: string | null;
  decision: "snooze" | "continue" | "dismissed_false_positive";
  snoozedUntil: Date | null;
  reason: string | null;
  createdByAgentId: string | null;
  createdByUserId: string | null;
  createdByRunId: string | null;
};

export type WatchdogDecisionRecord = {
  id: string;
  companyId: string;
  runId: string;
  evaluationIssueId: string | null;
  decision: "snooze" | "continue" | "dismissed_false_positive";
  snoozedUntil: Date | null;
  reason: string | null;
  createdByAgentId: string | null;
  createdByUserId: string | null;
  createdByRunId: string | null;
  createdAt: Date;
};

export type WatchdogDecisionApplicationErrorCode =
  | "run_not_found"
  | "evaluation_issue_not_found"
  | "not_authorized"
  | "evaluation_issue_mismatch"
  | "evaluation_issue_required"
  | "creator_run_invalid";

export class WatchdogDecisionApplicationError extends Error {
  constructor(
    readonly code: WatchdogDecisionApplicationErrorCode,
    message: string,
  ) {
    super(message);
    this.name = "WatchdogDecisionApplicationError";
  }
}
