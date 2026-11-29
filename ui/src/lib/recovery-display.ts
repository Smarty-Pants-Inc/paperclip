import type { HeartbeatRun, IssueRecoveryAction, IssueRecoveryActionKind, TaskInterruptionPresentation } from "@paperclipai/shared";
import { Eye, OctagonAlert, RefreshCw, TriangleAlert } from "lucide-react";
import {
  readRecoveryRetryLineage,
  type RecoveryLivenessContext,
  type RecoveryRetryLineage,
} from "./recovery-lineage";

const RETAINED_SANDBOX_REFUSAL = "native_controller_recovery_missing_evidence:retained_sandbox_binding";
export const RETAINED_SANDBOX_RECOVERY_STOPPED = "Automatic recovery stopped: this conversation's sandbox could not be resumed. Nothing is lost. A new message cannot continue here while the sandbox is refused. Retry starts a new conversation that is handed the earlier history; earlier messages stay above it.";

/** The bounded task run window omits this field; only the named run's detail
 * payload can classify it. A historical error string or generic no-replay hold
 * is not evidence that this conversation's retained sandbox was refused. */
export function retainedSandboxInterruption(
  presentation: TaskInterruptionPresentation | null | undefined,
  taskStatus: string | undefined,
  run: Pick<HeartbeatRun, "id" | "status" | "resultJson"> | undefined,
) {
  const refusal = run?.resultJson?.nativeExactResumeRefusal;
  if (taskStatus !== "blocked" || presentation?.responsibility !== "system" || presentation.state !== "failed"
    || !presentation.observedRunId || presentation.observedRunId !== run?.id || run.status !== "failed"
    || !refusal || typeof refusal !== "object" || Array.isArray(refusal)
    || (refusal as Record<string, unknown>).refusal !== RETAINED_SANDBOX_REFUSAL) return presentation;
  return { ...presentation, failure: { code: RETAINED_SANDBOX_REFUSAL,
    title: "Automatic recovery stopped", detail: RETAINED_SANDBOX_RECOVERY_STOPPED } };
}

export function isRetainedSandboxRecoveryStopped(presentation: TaskInterruptionPresentation | null | undefined) {
  return presentation?.responsibility === "system" && presentation.state === "failed"
    && presentation.failure?.code === RETAINED_SANDBOX_REFUSAL;
}

export type RecoveryDisplayState =
  | "needed"
  | "in_progress"
  | "observe_only"
  | "escalated"
  | "resolved";

export type ActiveRecoveryDisplayState = Exclude<RecoveryDisplayState, "resolved">;

export const RECOVERY_CHIP_DEFAULT_TONE: Record<
  ActiveRecoveryDisplayState,
  { className: string; icon: typeof TriangleAlert; label: string }
> = {
  needed: {
    className:
      "border-amber-500/60 bg-amber-500/15 text-amber-700 dark:text-amber-300",
    icon: TriangleAlert,
    label: "Recovery needed",
  },
  in_progress: {
    className:
      "border-sky-500/60 bg-sky-500/15 text-sky-700 dark:text-sky-300",
    icon: RefreshCw,
    label: "Recovery in progress",
  },
  observe_only: {
    className: "border-border bg-muted text-muted-foreground",
    icon: Eye,
    label: "Observing active run",
  },
  escalated: {
    className: "border-red-500/60 bg-red-500/15 text-red-700 dark:text-red-300",
    icon: OctagonAlert,
    label: "Recovery escalated",
  },
};

/**
 * Every surface derives its recovery tone from this one function, so a source issue and
 * the parent views that list it as a blocker never disagree about whether recovery is
 * quietly running or actually needs a human.
 */
export type RecoveryDisplayInput = Pick<
  IssueRecoveryAction,
  "status" | "kind" | "outcome"
> &
  Partial<
    Pick<
      IssueRecoveryAction,
      | "cause"
      | "ownerType"
      | "wakePolicy"
      | "evidence"
      | "attemptCount"
      | "maxAttempts"
      | "timeoutAt"
      | "nativeRunActivity"
    >
  >;

export function deriveRecoveryDisplayState(
  action: RecoveryDisplayInput,
  context?: RecoveryLivenessContext,
): RecoveryDisplayState {
  if (action.status === "resolved") return "resolved";
  if (action.status === "cancelled") return "resolved";
  // A bounded retry lineage still holding a durable path is work the server will do on its
  // own. Shouting "recovery needed" over it would ask a human to fix something nobody has to
  // fix yet, so the calm tone is reserved for a lane with an attempt genuinely still coming.
  // Once that attempt comes due unanswered, or the budget runs out, the warning is the honest
  // state — nothing is going to move this task without someone stepping in.
  const lineage = readRecoveryRetryLineage({
    wakePolicy: action.wakePolicy ?? null,
    evidence: action.evidence,
    attemptCount: action.attemptCount,
    maxAttempts: action.maxAttempts,
    timeoutAt: action.timeoutAt,
    nativeRunActivity: action.nativeRunActivity,
  }, context);
  // An explicit board retry may retain its old owner/budget while the exact
  // native run is already making progress. Actual activity wins over that
  // historical repair state, but a merely scheduled board retry does not.
  if (lineage?.lane === "native_run" && lineage.liveRunId) return "in_progress";
  if (action.status === "escalated") return "escalated";
  if (action.kind === "active_run_watchdog") {
    // Native finalization shares the watchdog kind, but resumes a failed
    // coordinator rather than observing a live agent turn. Preserve board
    // ownership and only describe recovery as active while its retry is live.
    if (action.ownerType === "board") return "needed";
    if (lineage) return lineage.hasDurablePath ? "in_progress" : "needed";
    if (action.cause?.startsWith("native_")) return "needed";
    return "observe_only";
  }
  if (lineage && lineage.lane !== "board" && lineage.hasDurablePath) return "in_progress";
  if (action.outcome === "delegated") return "in_progress";
  return "needed";
}

export function deriveActiveRecoveryDisplayState(
  action: RecoveryDisplayInput,
  context?: RecoveryLivenessContext,
): ActiveRecoveryDisplayState | null {
  // System repair is represented by the task's interruption projection.
  // Diagnostics may still inspect the full recovery record.
  if (action.ownerType === "system") return null;
  if (action.cause === "native_workspace_sync_out_unsafe_archive") return null;
  const state = deriveRecoveryDisplayState(action, context);
  return state === "resolved" ? null : state;
}

export function recoveryChipLabel(
  state: ActiveRecoveryDisplayState,
  kind: IssueRecoveryActionKind,
  lineage?: RecoveryRetryLineage | null,
): string {
  if (kind === "workspace_validation" && state === "needed") {
    return "Workspace recovery needed";
  }
  if (
    state === "in_progress" &&
    lineage &&
    lineage.maxAttempts !== null &&
    lineage.attempt > 0
  ) {
    return `Recovery in progress · ${Math.min(lineage.attempt, lineage.maxAttempts)}/${lineage.maxAttempts}`;
  }
  return RECOVERY_CHIP_DEFAULT_TONE[state].label;
}
