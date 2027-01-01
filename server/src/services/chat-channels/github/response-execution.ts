import type { Db } from "@paperclipai/db";
import { githubLatestTaskResponseUrl, githubRunPublishedReviewCheck, githubRunReplyState } from "../../chat-run-publications.js";
import { baseThreadId, isMainPullThread } from "./response-target.js";
import { inboundWakePublicationText } from "../../chat-inbound-wakeup-publications.js";
import { closedRequestReason, FINISHED_RUN_STATUSES, outOfTriesGroup, readGitHubResponseRun, type GitHubResponseRunRead, type GitHubResponseRunState } from "./response-run-state.js";
export { responseRunColumns as githubResponseRunColumns } from "./response-run-state.js";

export type GitHubResponseExecutionInput = {
  companyId: string;
  endpointId: string;
  agentId: string;
  issueId: string;
  deliveryId: string;
  sourceMessageId: string | null;
  issueStatus: string;
  pausedNoticeVersionAt?: string;
  checkClosedPause?: boolean;
  deliveryCreatedAt: Date;
  /** The request's conversation thread, such as `github:owner/repo:12` or `github:owner/repo:12:rc:34`. */
  threadId: string;
};

const STATUS_TEXT = {
  handled: "This request has been handled. See the response in this conversation.",
  /** The review's only GitHub publication is its check (summary and inline output off). */
  handled_check: "This request has been handled. See the Paperclip Review check for the result.",
  paused: "Work is paused. Your request is saved. See the Paperclip task for details.",
  publish_failed: "This turn's reply could not be published. See the Paperclip task for details.",
  ended: "This turn ended without publishing a final response. See the Paperclip task for details.",
  stopped: "This turn stopped before completing. See the Paperclip task for details.",
  /** Fork: the request went through all its tries without a run. */
  not_started: inboundWakePublicationText("not_started"),
} as const;
/** The status of a request whose run published its review check (githubRunPublishedReviewCheck). */
export const GITHUB_HANDLED_CHECK_STATUS_TEXT = STATUS_TEXT.handled_check;
export const GITHUB_PAUSED_STATUS_TEXT = STATUS_TEXT.paused;

const finished = (status: string | undefined) => (FINISHED_RUN_STATUSES as readonly string[]).includes(status ?? "");

/** Whether the task is idle and this request settles from the earlier run that
 * woke for it, because the latest run belongs to another request. */
export function settlesFromRequestRun(state: GitHubResponseRunState, issueStatus: string) {
  return !!state.latestRun && finished(state.latestRun.status) && !state.ownsLatestRequest &&
    issueStatus !== "blocked" && !!state.finishedRequestRun;
}

export const GITHUB_CONTINUATION_WAIT_MS = 30 * 60_000;

export function awaitsAutomaticContinuation(
  latestRun: { continuesAutomatically: boolean; updatedAt: Date },
  continuesRequest: boolean,
  now = Date.now(),
) {
  return continuesRequest && latestRun.continuesAutomatically && now - latestRun.updatedAt.getTime() < GITHUB_CONTINUATION_WAIT_MS;
}

/** Whether a stored final may be a status notice. Receipts saved before
 * `statusNotice` existed are decided from the provider comment. */
export const mayHoldStatusNotice = (result: Record<string, unknown> | null | undefined) =>
  result?.final === true && result.statusNotice !== false;
/** Whether a run takes up a request that a status notice settled: it started
 * after that settlement and after the last run the request was parked for. */
export const takesUpSettledRequest = (result: Record<string, unknown> | null | undefined, runCreatedAt: Date | undefined) =>
  mayHoldStatusNotice(result) && !!runCreatedAt && runCreatedAt.getTime() > Date.parse(String(result?.versionAt)) &&
  !(runCreatedAt.getTime() <= Date.parse(String(result?.revisitParkedAt ?? "")));

/** The notice that points a request at the latest response its agent published
 * on the same pull request or issue after the request arrived, if any. */
export async function latestResponseNotice(db: Db,
  input: { companyId: string; endpointId: string; issueId: string; since: Date; threadId: string }) {
  const url = await githubLatestTaskResponseUrl(db, { companyId: input.companyId, endpointId: input.endpointId,
    issueId: input.issueId, since: input.since, baseThreadId: baseThreadId(input.threadId) });
  return url ? `See the [latest response](${url}).` : null;
}

/** `read` is this request's state from a batched page read, if the caller has it. */
export async function githubResponseExecution(db: Db, input: GitHubResponseExecutionInput, read?: GitHubResponseRunRead) {
  const state = read ?? await readGitHubResponseRun(db, input);
  if ("forbidden" in state) throw state.forbidden;
  const { latestRun, ownsLatestRequest, finishedRequestRun, latestContinuesRequestRun } = state;
  const requestRunning = ownsLatestRequest && latestRun?.status === "running";
  const terminal = latestRun && finished(latestRun.status);
  // Once the task is idle, a request whose own run finished earlier settles
  // from that run; otherwise its placeholder would wait for a run that never comes.
  const requestRun = settlesFromRequestRun(state, input.issueStatus) ? finishedRequestRun : null;
  const answersRequest = ownsLatestRequest || !!requestRun;
  // A later block for unrelated work cannot pause an already skipped request again.
  const closedReason = !answersRequest && (input.pausedNoticeVersionAt || input.checkClosedPause) ? await closedRequestReason(db, input) : null;
  const outOfTries = closedReason && closedReason !== "task_closed" ? await outOfTriesGroup(db, input) : null;
  const closedPause = closedReason
    ? (input.pausedNoticeVersionAt ? new Date(input.pausedNoticeVersionAt) : input.deliveryCreatedAt) : null;
  const run = closedPause ? null : requestRun ?? (terminal && (ownsLatestRequest || input.issueStatus === "blocked") ? latestRun : null);

  const reply = run && answersRequest ? await githubRunReplyState(db, {
    companyId: input.companyId, endpointId: input.endpointId, issueId: input.issueId, runId: run.id,
  }) : "none";
  // With summary and inline publication off, the review check this run
  // published for this request is its only GitHub publication.
  const reviewCheck = !!run && answersRequest && reply === "none" && await githubRunPublishedReviewCheck(db, {
    companyId: input.companyId, endpointId: input.endpointId, issueId: input.issueId, runId: run.id, deliveryId: input.deliveryId,
  });
  const paused = !closedPause && input.issueStatus === "blocked" && (run ? !answersRequest : latestRun?.status !== "running");
  const presentationPending = !!run && answersRequest && run.nativePresentationPending && reply === "none";
  const passiveResponseWait = !!run && answersRequest && run.passiveResponseWait && reply === "none";
  const unanswered = !!run && !presentationPending && reply === "none" && !reviewCheck && !paused;
  const latestResponse = unanswered ? await latestResponseNotice(db, { companyId: input.companyId,
    endpointId: input.endpointId, issueId: input.issueId, since: input.deliveryCreatedAt, threadId: input.threadId })
    : null;
  const taskFinished = ["done", "cancelled"].includes(input.issueStatus);
  // Precedence: a later published response is more useful to the reader than
  // any notice about this request's own run, including a refused reply.
  const awaitingContinuation = !!run && !!latestRun && !taskFinished &&
    awaitsAutomaticContinuation(latestRun, run.id === latestRun.id || (run.id === requestRun?.id && latestContinuesRequestRun));
  const outcome: keyof typeof STATUS_TEXT | "link" | "waiting" | null =
    presentationPending ? null
    : closedPause ? !outOfTries || outOfTries.removed ? "stopped" : "not_started"
    : !run ? paused ? "paused" : null
    : reply === "confirmed" ? "handled"
    : reviewCheck ? "handled_check"
    : paused ? "paused"
    : latestResponse ? "link"
    : awaitingContinuation || (run.passiveResponseWait && !isMainPullThread(input.threadId) && !taskFinished) ? "waiting"
    : run.responsePublicationFailed ? "publish_failed"
    : run.status === "succeeded" ? "ended" : "stopped";
  const body = outcome === null || outcome === "waiting" ? undefined
    : outcome === "link" ? latestResponse! : STATUS_TEXT[outcome];
  return {
    body, outcome, outOfTries, paused, closingPause: !!closedPause, reply, reviewCheck, running: requestRunning, presentationPending, passiveResponseWait, awaitingContinuation,
    continuationDeadline: outcome === "waiting" && awaitingContinuation && latestRun ? latestRun.updatedAt.getTime() + GITHUB_CONTINUATION_WAIT_MS : undefined,
    /** When the run this request settles from started: a status notice saved before it is about an earlier run. */
    runCreatedAt: run?.createdAt,
    // Close a pause at its own version. The failed run that caused it may postdate the delivery.
    versionAt: closedPause ?? (run ? new Date(Math.max(run.updatedAt.getTime(), input.deliveryCreatedAt.getTime()))
      : paused ? input.deliveryCreatedAt : undefined),
    version: JSON.stringify([latestRun?.id ?? null, latestRun?.status ?? null,
      latestRun?.updatedAt.toISOString() ?? null, ownsLatestRequest, input.issueStatus === "blocked", reply, requestRun?.id ?? null]),
  };
}
