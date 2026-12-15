/** The error and reason types an agent stop reports. Kept free of service
 * imports so a route can classify a stop result without loading the run
 * control service and everything it imports. */
import { HttpError } from "../../errors.js";

/** Why a run did not take its Stop. Only these words, never an error's own text,
 * reach a caller or an activity record. */
export type RunStopFailureReason = "pending" | "turn_deferred" | "ownership_unverified" | "unconfirmed" | "failed";
export type RunStopFailure = { runId: string; agentId: string; reason: RunStopFailureReason; code?: string; error: unknown };
/** Work after a Stop that is not any run's Stop: cleanup after a run already
 * ended, starting the agent's next run, reading its runs, cancelling its wakes. */
export type StopCleanupFailure = { stage: "settlement" | "next_run" | "select_runs" | "wakeups"; agentId?: string; runId?: string; error: unknown };

export const httpErrorCode = (error: unknown) => {
  const code = error instanceof HttpError ? (error.details as { code?: unknown } | undefined)?.code : undefined;
  return typeof code === "string" ? code : undefined;
};

const REASON_WORDS: Record<RunStopFailureReason, string> = {
  pending: "Stop recorded; its owning controller has not acknowledged it yet",
  turn_deferred: "its turn handling was deferred; the Stop is not confirmed",
  ownership_unverified: "its runner ownership could not be verified",
  unconfirmed: "its termination was not confirmed",
  failed: "Stop failed",
};

/** An agent stop reached every selected run, but some runs did not take their
 * Stop, or work after the Stop failed. `unsettled` are runs not confirmed
 * stopped when this answers (a live turn handed to the run's controller, another
 * controller's legacy execution): they are named with the rest, but do not set the status. Its message and details carry only run
 * ids, typed reasons and stages; the errors themselves stay on `cause` for the
 * server log. When every run failure shares one 4xx status and code (each run's
 * 409 native_stop_pending, say), the error keeps them, so callers classify it as
 * before. */
export class RunsNotStoppedError extends HttpError {
  readonly runIds: string[];
  readonly runs: { runId: string; reason: RunStopFailureReason; code?: string }[];
  readonly cleanup: { stage: StopCleanupFailure["stage"]; agentId?: string; runId?: string }[];

  constructor(readonly failures: RunStopFailure[], readonly cleanupFailures: StopCleanupFailure[] = [],
    readonly unsettled: RunStopFailure[] = []) {
    const first = failures[0]?.error;
    const shared = !cleanupFailures.length && first instanceof HttpError && first.status < 500 && httpErrorCode(first) !== undefined
      && failures.every(({ error }) => error instanceof HttpError && error.status === first.status && httpErrorCode(error) === httpErrorCode(first));
    const named = [...failures, ...unsettled];
    const runIds = named.map(failure => failure.runId);
    const code = shared ? httpErrorCode(first)!
      : failures.length || cleanupFailures.some(failure => failure.stage === "select_runs") ? "runs_not_stopped" : "stop_cleanup_failed";
    const runText = named.map(failure => `${failure.runId} (${REASON_WORDS[failure.reason]})`).join(", ");
    const unread = cleanupFailures.filter(failure => failure.stage === "select_runs").map(failure => failure.agentId);
    const afterStop = cleanupFailures.some(failure => failure.stage !== "select_runs");
    const message = [
      named.length ? `Stop did not complete for ${named.length === 1 ? "run" : "runs"} ${runText}.` : "",
      unread.length ? `The runs of agent ${unread.join(", ")} could not be read, so they may still be running.` : "",
      afterStop ? (named.length || unread.length ? "Cleanup after the Stop also failed." : "The runs stopped, but cleanup after the Stop failed.") : "",
    ].filter(Boolean).join(" ");
    const runs = named.map(({ runId, reason, code: runCode }) => ({ runId, reason, ...(runCode ? { code: runCode } : {}) }));
    const cleanup = cleanupFailures.map(({ stage, agentId, runId }) => ({ stage, ...(agentId ? { agentId } : {}), ...(runId ? { runId } : {}) }));
    super(shared ? first.status : 500, message,
      { code, runIds, runs, ...(cleanup.length ? { cleanup } : {}), ...(runIds.length === 1 ? { runId: runIds[0] } : {}) });
    this.name = "RunsNotStoppedError";
    this.runIds = runIds;
    this.runs = runs;
    this.cleanup = cleanup;
    const errors = [...failures, ...cleanupFailures].map(failure => failure.error);
    this.cause = errors.length === 1 ? errors[0] : new AggregateError(errors);
  }
}
