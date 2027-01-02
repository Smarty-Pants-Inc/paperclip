export interface ExecutionBlocker {
  /** Null when live execution authority itself blocks continuation. */
  recoveryActionId: string | null;
  runId: string | null;
  agentId: string | null;
  cause: string;
  nextAction: string;
  runStatus?: string | null;
  runError?: string | null;
  /** Candidate only: admission must still verify termination and all gates. */
  canContinue?: boolean;
  /** Explicit Retry candidate; the server rechecks stop proof and execution gates. */
  canRetry?: boolean;
  /** Required workspace files must be recovered before another provider turn. */
  workspaceRepairRequired?: boolean;
  canRecordWorkspaceRepair?: boolean;
  canReconstructWorkspace?: boolean;
  workspaceReconstructionPending?: boolean;
  workspaceRecoveryStatusVersion?: number;
  savedMessageCount?: number;
  workspaceRecovery?: {
    status: "queued" | "recovering" | "blocked" | "recovered";
    stage: "verifying_stop" | "restoring_files" | "saving_receipts";
    canRetry: boolean;
    message: string;
    /** While queued or recovering: when the recovery's retry window ends (ISO time). */
    waitUntil?: string;
    /** While queued or recovering: the retry window has already ended (no time is given then). */
    overdue?: true;
    /** While queued or recovering: the saved-work recovery generation the window belongs to (a person's later
     * request starts another, with its own window). */
    generationId?: string;
  };
}

/**
 * Where a queued, never-started run waits while its agent's concurrency limit
 * is full. Position follows the order the server starts the agent's queued runs.
 */
export interface ExecutionAgentQueue {
  agentId: string;
  agentName: string;
  /** The agent's concurrency limit (runtimeConfig.heartbeat.maxConcurrentRuns, as enforced). */
  maxConcurrentRuns: number;
  concurrencyConfigurable?: boolean;
  /** The agent's runs that are running now. */
  runningCount: number;
  /** 1-based place among the agent's queued runs; 1 starts when the next slot frees. */
  position: number;
  /** All of the agent's queued runs. */
  queuedCount: number;
}

/** Presentation of existing execution records, not a second task status machine. */
export interface ExecutionProjection {
  /** The board can Stop this run now: any queued or running run, or a failed native run whose retry is still pending. */
  canStop?: boolean;
  /** The newest receipt about the run's start: whether it waits for the last turn to be saved. Not saving doesn't say that a turn has begun. */
  turnStart?: { seq: number; saving: boolean; began?: boolean } | null;
  /** Where the run was last taken up with a new Runner: its last receipt before that, and when. What came before belongs to turns that are over. */
  attemptStart?: { seq?: number; at?: string } | null;
  /** Set while the files of this run's ended turn are being saved. Absent once that save ends, or its server is gone. */
  saving?: boolean;
  phase:
    | "working"
    | "waiting_for_provider"
    | "reconnecting"
    | "retry_scheduled"
    | "finishing"
    | "recovery_needed"
    | "waiting_for_access"
    | "waiting_for_answer"
    | "queued"
    | "completed"
    | "failed";
  label: string;
  cause: string | null;
  lastConfirmedActivityAt: string | null;
  retryAt: string | null;
  attempt: number;
  maxAttempts: number;
  recoveryOwner: "agent" | "board" | null;
  nextAction: string | null;
  permittedActions: Array<"inspect_run" | "inspect_recovery">;
  predecessorRunId: string | null;
  successorRunId: string | null;
  /** Set when phase is "queued" because the agent's concurrency limit is full (cause "agent_at_capacity"). */
  agentQueue?: ExecutionAgentQueue | null;
}

/** These incidents require an explicit reconciliation, never a generic Retry. */
export const EXECUTION_RECONCILIATION_CAUSES = [
  "uncertain_provider_action",
  "uncertain_external_action",
  "uncertain_control_plane_action",
  "completed_action_context_missing",
  "continuation_evidence_incomplete",
  "execution_finalization_deadline_exceeded",
  "execution_recovery_budget_exhausted",
  "provider_effect_inventory_unavailable",
  "provider_failure_meaning_unverified",
  "provider_ownership_unverified",
  "native_provider_terminal_failed",
  "native_governed_wait_settlement_pending",
  "native_event_replay_conflict",
  "native_session_cleanup_quarantined",
  "native_session_retry_exhausted",
  "native_restart_recovery_blocked",
  "native_continuation_requires_reconciliation",
  "native_provider_side_effect_pending",
  "legacy_execution_requires_reconciliation",
  // Fork: a stalled turn's stop holds its task (services/stalled-turn.fork.ts). Only a person's message goes on from it.
  "stalled_conversation_kept",
  "stalled_stop_unsettled",
] as const;
export function requiresExecutionReconciliation(
  cause: string | null | undefined,
): boolean {
  return EXECUTION_RECONCILIATION_CAUSES.some((value) => value === cause);
}

export interface ExecutionReconciliation {
  runId: string;
  providerStopped: true;
  /** Only the exact namespace-unverified Native ownership hold accepts these. */
  controllerStopped?: true;
  controllerAuthorityDigest?: string;
  actionOutcome: "completed" | "not_performed" | "mixed";
  outcomeEvidence: string;
  /** Operator evidence bound to this failed run; required after workspace restore failure. */
  workspaceRepairEvidence?: string;
  workspaceReconstruction?: {
    schema: "paperclip.workspace-reconstruction.v1";
    leaseId: string;
    resultId: string;
    descriptorSha256: string;
    missingWork: string;
    sources: Array<{ attachmentId: string; sha256: string; byteSize: number; filename: string | null }>;
    interveningExecutions?: Array<{ runId: string; recoveryActionId: string; evidenceSha256: string }>;
  };
  /**
   * The system continued from the last committed workspace save because the
   * retained source of this run could not be verified. Its unsaved files were
   * never applied; when readable they are attached to the task, unverified.
   */
  retainedSourceFallback?: {
    schema: "paperclip.retained-source-fallback.v1";
    outcome: "retained_source_unverifiable_continued_from_last_saved";
    workspaceId: string;
    abandonedEpoch: number;
    epoch: number;
    snapshotId: string | null;
    quarantine:
      | { state: "captured"; attachmentId: string; filename: string; sha256: string; byteSize: number }
      | { state: "unreadable"; reason: string };
  };
}
/** A task-level view of one interruption. Diagnostics keep the underlying runs
 * and recovery records; ordinary product surfaces render this projection. */
export interface TaskInterruptionPresentation {
  /** Current-session saved person input with no committed delivery owner. */
  unansweredCommentId?: string;
  /** Latest failed attempt at the unanswered input. Stable classified copy only;
   * never raw run/provider text. Present only on a failed, retryable projection. */
  failure?: { code: string; title: string; detail: string };
  providerFailure?: import("../provider-failure.generated.js").ProviderFailure;
  workspaceFailure?: { message: string };
  runtimeSecretFailure?: { body: string; nextAction: string };
  /**
   * The agent's run configuration (skills, instructions, connected tools, or
   * launch arguments) exceeded a deterministic runner or provider limit before
   * work started (`native_run_payload_too_large`). Plain-language copy only;
   * never raw internal IDs, file paths, or stack traces.
   */
  configurationLimitFailure?: {
    message: string;
    manageSkills?: boolean;
  };
  /**
   * A configured workspace setup command exited non-zero before the agent
   * started (`setup_failed`). Bounded and redacted: the step, the configured
   * command, its exit status and a short tail of its output.
   */
  setupFailure?: {
    step: "workspace_provision" | "workspace_seed" | "workspace_runtime_provision";
    command: string;
    exitCode: number | null;
    output: string | null;
    message: string;
  };
  /**
   * Fork: the run got no computer, or its workspace could not be set up. `waiting`: Paperclip tries again by itself. `stopped`: it stopped trying,
   * and a person decides. `blocked`: a person blocked the task meanwhile. Plain-language copy only. `state` stays "failed", because nothing is scheduled at a set time.
   */
  setupWait?: { state: "waiting" | "stopped" | "blocked"; title: string; message: string;
    /** The message for a person who cannot press Retry. */
    readerMessage?: string;
    /** Name the agent's environment as the place to look: a link for who may change it. */
    checkEnvironment?: true };
  /**
   * Fork: the store doesn't have the task's saved files, so nothing started and a person decides. Retry looks for them again and gives nothing up;
   * a Retry with `withoutSavedFiles` goes on without them, and `lost` says what that costs. `lookedAgainAt`: this start looked for them
   * after an earlier one of the task had, in vain as well. Plain-language copy only.
   */
  savedFilesMissing?: { title: string; message: string; lost: string; lookedAgainAt?: string };
  /** Fork: a press on Retry may begin a new conversation, and why. Only for one task that is read by itself. Plain-language copy only. */
  retryConversation?: { message: string };
  /** With `userAction: "choose_model"`: the configured model id the provider rejected. */
  rejectedModel?: string;
  /** This saved Agent Chat turn can be retried with a different model, not unchanged. */
  canRetryWithModel?: true;
  /** A persisted Retry admission wait, normalized to public text by the server. */
  retryWait?: { reason: string; message: string };
  /** Retry is refused by code under a board hold (a paused subtree, e.g. a custody hold); the same words as the API's 409. */
  retryRefusal?: { code: "task_retry_held" | "task_retry_saved_files_restored"; message: string };
  intentId: string | null;
  responsibility: "system" | "user";
  state: "working" | "retry_scheduled" | "failed" | "waiting_for_user" | "resolved";
  nextRetryAt: string | null;
  retryScheduledReason?: "hourly_backoff";
  canRetry: boolean;
  retryAction?: "move_forward";
  userAction: "approval" | "question" | "reconnect" | "provider_billing" | "assign_agent" | "choose_model" | "resume" | "budget" | "project_access"
    /** Board confirms that a previous server, which can no longer report, stopped its workspace copyback. */
    | "confirm_owner_stop"
    /** Board confirms that a run whose server restarted before it recorded the agent's process has stopped. */
    | "confirm_run_stopped" | "unblock" | null;
  /** Only the task's own project id is exposed. Other source projects stay unnamed. */
  projectAccess?: { agentId: string; projectId: string | null; ready: boolean };
  sourceRunIds: string[];
  observedRunId: string | null;
  /** Status of that exact attempt at projection time, independent of visible chat history. */
  observedRunStatus?: string;
  /** That exact attempt carries a person's Stop receipt: the person stopped it, so it is not a failure. */
  observedRunPersonStopped?: boolean;
  /** A Stop on a failed start withdrew its automatic retry. */
  stoppedContinuation?: { userId: string | null };
  /** That attempt fell and the server starts again by itself: a Stop of that attempt ends that start, although no run is live. */
  observedRunStartOwed?: true;
  /** Display only: automatic continuation of this company-stopped task, or its brief Resume window. */
  companyStopContinuation?: "planned" | { until: string };
  /** The saved-work recovery step that must finish before the task continues. */
  recoveryStep?: "checking_previous_run" | "saving_previous_files" | "finishing_recovery";
}
