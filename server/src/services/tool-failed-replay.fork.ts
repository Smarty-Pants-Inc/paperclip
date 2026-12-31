/**
 * Fork: what an agent gets when it sends the same write again in the same run after the first try failed.
 *
 * A write is keyed by run, tool and arguments, so an exact repeat finds the earlier call. When that call had failed, the
 * repeat used to answer "replayed" with its result, which is empty: the agent read `null`, no error, and nothing was done.
 *
 * - The earlier call certainly never ran: the repeat runs. That is only so when Paperclip never got as far as sending it,
 *   or when the server refused it before running it (an ended MCP session answers 404, and MCP forbids running that request).
 * - Anything else may have run (a mail, a payment, a GitHub entry): it is not sent again, and the agent reads the earlier error.
 */
export const REMOTE_SESSION_EXPIRED_MESSAGE = "Remote MCP session expired. Retry the action explicitly to start a new session.";
export const REMOTE_CALL_NOT_SENT_MESSAGE = "Remote MCP tool call failed before it was sent. Retry the action explicitly.";

/** Where a remote call stood when it failed. "opening_session" ends before the tool call is sent. */
export type RemoteCallPhase = "opening_session" | "sending_call" | "other";

const NEVER_CONNECTED_CODES = new Set(["ECONNREFUSED", "ENOTFOUND", "EAI_AGAIN", "EHOSTUNREACH", "ENETUNREACH", "UND_ERR_CONNECT_TIMEOUT"]);

function neverConnected(error: unknown, depth = 0): boolean {
  if (typeof error !== "object" || error === null || depth > 5) return false;
  const { code, cause } = error as { code?: unknown; cause?: unknown };
  if (typeof code === "string") return NEVER_CONNECTED_CODES.has(code);
  return neverConnected(cause, depth + 1);
}

/** True only when the tool call cannot have reached the server. */
export function remoteCallNeverSent(phase: RemoteCallPhase, error: unknown): boolean {
  return phase === "opening_session" || (phase === "sending_call" && neverConnected(error));
}

type EarlierCall = { status: string; approvalState: string; errorCode: string | null; errorMessage: string | null; resultSummary: unknown };

/** The provider refused these before running them, and the message asks for an explicit retry. */
const REFUSED_BEFORE_RUNNING = new Set(["oauth_refreshed_retry_required", "credentials_refreshed_retry_required"]);

export function earlierCallNeverRan(call: EarlierCall): boolean {
  if (call.status !== "failed" || call.approvalState !== "not_required") return false;
  if (call.errorCode && REFUSED_BEFORE_RUNNING.has(call.errorCode)) return true;
  return (call.errorCode === "mcp_remote_status" && call.errorMessage === REMOTE_SESSION_EXPIRED_MESSAGE)
    || (call.errorCode === "mcp_remote_fetch_failed" && call.errorMessage === REMOTE_CALL_NOT_SENT_MESSAGE);
}

export const FAILED_CALL_NOT_REPEATED = "failed_call_not_repeated";

/** What an exact repeat of a call that failed or never ended, and may have run, reads instead of an empty result. */
export function failedCallNotRepeatedMessage(call: EarlierCall): string | null {
  if (["authorized", "executing"].includes(call.status) && call.approvalState === "not_required" && call.resultSummary == null) {
    return "This exact call was already sent in this run and has no result yet: it is still running, or it was cut off. It was NOT sent again, because it may go through. Look whether it did. If it did not, send it with changed arguments, for example one word more in its text.";
  }
  if (!["failed", "timed_out", "rate_limited"].includes(call.status)) return null;
  return `This exact call already failed in this run and was NOT sent again, because it may have gone through. The earlier error: ${
    call.errorMessage ?? call.errorCode ?? "not recorded"} Look whether it went through. If it did not, send it with changed arguments, for example one word more in its text.`;
}
