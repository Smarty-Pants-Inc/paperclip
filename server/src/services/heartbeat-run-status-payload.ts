import type { heartbeatRuns } from "@paperclipai/db";
import { buildHeartbeatRunIssueComment } from "./heartbeat-run-summary.js";
import { stoppedFailedStart } from "./person-stop-result.js";

export function buildHeartbeatRunStatusLiveEventPayload(
  run: Pick<
    typeof heartbeatRuns.$inferSelect,
    | "id"
    | "agentId"
    | "status"
    | "invocationSource"
    | "triggerDetail"
    | "error"
    | "errorCode"
    | "startedAt"
    | "finishedAt"
    | "resultJson"
  > &
    Partial<Pick<typeof heartbeatRuns.$inferSelect, "contextSnapshot" | "issueId" | "nativeIssueId" | "nativePhase">>,
  options?: { autoRetryScheduled?: boolean },
) {
  // A page announces no failure for this field. Fork: also when a person's Stop ended the next try: the task waits for them.
  const autoRetryScheduled =
    options?.autoRetryScheduled === true || stoppedFailedStart(run) ||
    ((run.status === "failed" || run.status === "timed_out") &&
      (run.nativePhase === "retryable_failure" ||
        run.resultJson?.autoRetryScheduled === true ||
        typeof run.resultJson?.freshContinuationSupersededAt === "string"));

  return {
    runId: run.id,
    agentId: run.agentId,
    issueId:
      (typeof run.contextSnapshot?.issueId === "string" && run.contextSnapshot.issueId) ||
      run.nativeIssueId ||
      run.issueId ||
      null,
    status: run.status,
    invocationSource: run.invocationSource,
    triggerDetail: run.triggerDetail,
    error: run.error ?? null,
    errorCode: run.errorCode ?? null,
    contextSource:
      typeof run.contextSnapshot?.source === "string" &&
      run.contextSnapshot.source.trim()
        ? run.contextSnapshot.source.trim()
        : null,
    startedAt: run.startedAt ? new Date(run.startedAt).toISOString() : null,
    finishedAt: run.finishedAt ? new Date(run.finishedAt).toISOString() : null,
    finalText: [
      "succeeded",
      "interrupted",
      "failed",
      "cancelled",
      "timed_out",
    ].includes(run.status)
      ? buildHeartbeatRunIssueComment(run.resultJson ?? {})
      : null,
    ...(autoRetryScheduled ? { autoRetryScheduled: true } : {}),
  };
}
