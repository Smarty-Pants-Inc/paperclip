/**
 * Fork: what an agent gets when it sends the same write again in the same run after the first try failed.
 *
 * A write is keyed by run, tool and arguments, so an exact repeat finds the earlier call. When that call had failed, the
 * repeat used to answer "replayed" with its result, which is empty: the agent read `null`, no error, and nothing was done.
 *
 * - The earlier call certainly never ran: the repeat runs. That is only so when Paperclip never got as far as sending it
 *   (refused by a rule or the rate limit of its own included), or when the server refused it before running it (MCP answers 404 to an ended session,
 *   and forbids running that request).
 * - Slack writes have a record of their own (`chat_actions`), which knows what Slack refused: the repeat is told what it says.
 * - Anything else may have run (a mail, a payment, a GitHub entry): it is not sent again, and the agent reads the earlier error.
 */
import { and, eq, sql } from "drizzle-orm";
import { chatActions, type Db } from "@paperclipai/db";

export const REMOTE_SESSION_EXPIRED_MESSAGE = "Remote MCP session expired. Retry the action explicitly to start a new session.";
/**
 * Saved with a call only when the server's 404 proves that the session had ended before the call (`provesSessionEnded`). The sentence
 * above proves nothing: an earlier release wrote it, with "mcp_remote_status", for every 404 in a session.
 */
export const REMOTE_SESSION_ENDED_CODE = "mcp_remote_session_ended";
/** A 404 that does not name the session: an app may pass on its own "not found" after it did part of the work. */
export const REMOTE_NOT_FOUND_IN_SESSION_MESSAGE = "Remote MCP server returned HTTP 404 to a call in a session. The session may have ended, or the app did not find something.";
export const REMOTE_CALL_NOT_SENT_MESSAGE = "Remote MCP tool call failed before it was sent. Retry the action explicitly.";

/**
 * Where a remote call stood when it failed. "opening_session" ends before the tool call is sent.
 * A call that resumes an earlier one stays "other": that one was sent, so nothing may say it was not.
 */
export type RemoteCallPhase = "opening_session" | "sending_call" | "other";

/** The whole sentence, so an app's own "checkout session not found" does not count. */
const SESSION_ENDED = /^(?:not found:\s*)?(?:mcp )?(?:session(?: id)? (?:(?:was |is )?(?:not found|unknown|invalid|expired|terminated)|has been terminated|has expired|does not exist)|(?:invalid|unknown|expired|no such) session(?: id)?)\.?$/i;

/** Did the server say in its 404 that the session has ended? Only then is it certain that the call did not run. */
export function saysSessionEnded(body: string): boolean {
  let text: unknown = body;
  try {
    const parsed = JSON.parse(body) as { error?: { message?: unknown } | string; message?: unknown } | null;
    text = typeof parsed?.error === "object" ? parsed.error?.message : parsed?.error ?? parsed?.message;
  } catch { /* plain text */ }
  return typeof text === "string" && SESSION_ENDED.test(text.trim());
}

/**
 * Did the server refuse the call because its session had ended? Its 404 has to say so, and must not carry the call's own ID: the MCP
 * libraries refuse an unknown session before they read the call and answer with another ID, an app that has read it answers with its own.
 */
export function provesSessionEnded(body: string, requestId: string): boolean {
  return saysSessionEnded(body) && !body.includes(requestId);
}

/** What an agent reads after a 401 that made Paperclip renew the sign-in. */
export const adviceAfterRenewedSignIn = (readOnly: boolean) => readOnly
  ? "Retry the action explicitly; the original call was not replayed."
  : "The original call was not replayed. Look whether it went through. If it did not, send it with changed arguments.";

/** These codes are only given before a connection exists. */
const NEVER_CONNECTED_CODES = new Set(["ENOTFOUND", "EAI_AGAIN", "UND_ERR_CONNECT_TIMEOUT"]);

/** A code such as EHOSTUNREACH also comes from an open connection, after the call was sent: only `connect` proves it was not. */
function neverConnected(error: unknown, depth = 0): boolean {
  if (typeof error !== "object" || error === null || depth > 5) return false;
  const { code, syscall, cause, errors } = error as { code?: unknown; syscall?: unknown; cause?: unknown; errors?: unknown };
  // Node tries each address of a name and reports all failures together.
  if (Array.isArray(errors) && errors.length) return errors.every((one) => neverConnected(one, depth + 1));
  if (typeof code === "string") return syscall === "connect" || NEVER_CONNECTED_CODES.has(code);
  return neverConnected(cause, depth + 1);
}

/** True only when the tool call cannot have reached the server. */
export function remoteCallNeverSent(phase: RemoteCallPhase, error: unknown): boolean {
  return phase === "opening_session" || (phase === "sending_call" && neverConnected(error));
}

const SESSION_TIMEOUT = "This call was NOT sent: the app's session did not open. Send it again.";
const CONNECTION_TIMEOUT = "This call was NOT sent: the connection did not open. Send it again.";
const WRITE_TIMEOUT = "This call was sent and may have finished or may still be running. Check what happened before you send it again.";

export function remoteTimeoutMessage(ms: number, readOnly: boolean, phase: RemoteCallPhase, error: unknown): string {
  const advice = remoteCallNeverSent(phase, error)
    ? phase === "opening_session" ? SESSION_TIMEOUT : CONNECTION_TIMEOUT
    : readOnly ? "This call only reads, so you can send it again." : WRITE_TIMEOUT;
  return `No answer within ${ms / 1000} ${ms === 1000 ? "second" : "seconds"}. ${advice}`;
}

type EarlierCall = { status: string; policyDecision: string | null; approvalState: string; errorCode: string | null; errorMessage: string | null; resultSummary: unknown };

/**
 * A rule or the rate limit of Paperclip's own refused it, so it never left. `rate_limited` also stands for a provider's
 * "too many requests", and `denied` for an approval that did not come: only the policy decision tells them apart.
 */
export function refusedByOwnRule(call: EarlierCall): boolean {
  return (call.status === "rate_limited" && call.policyDecision === "rate_limited")
    || (call.status === "denied" && call.policyDecision === "deny");
}

// Match only the gateway's own timeout sentences. Old or unknown errors never authorize another write.
function timeoutAdvice(call: EarlierCall) {
  if (call.status !== "timed_out" || call.errorCode !== "tool_timeout") return null;
  return call.errorMessage?.match(/^No answer within \d+(?:\.\d+)? seconds?\. (.+)$/)?.[1];
}

export function earlierCallNeverRan(call: EarlierCall): boolean {
  if (call.approvalState !== "not_required") return false;
  if (refusedByOwnRule(call)) return true;
  if (call.status === "timed_out") {
    const advice = timeoutAdvice(call);
    return advice === SESSION_TIMEOUT || advice === CONNECTION_TIMEOUT;
  }
  if (call.status !== "failed") return false;
  // A 401 is no proof, also when the sign-in was renewed after it: an app can save first and refuse then.
  return call.errorCode === REMOTE_SESSION_ENDED_CODE
    || (call.errorCode === "mcp_remote_fetch_failed" && call.errorMessage === REMOTE_CALL_NOT_SENT_MESSAGE);
}

export const FAILED_CALL_NOT_REPEATED = "failed_call_not_repeated";

/**
 * What an exact repeat of a call that failed or never ended, and may have run, reads instead of an empty result.
 * `today` is what the rules say now: when the call needs an approval meanwhile, this row can't ask for one.
 */
export function failedCallNotRepeatedMessage(call: EarlierCall, today: { decision: string; explanation: string } | null = null): string | null {
  if (["authorized", "executing"].includes(call.status) && call.approvalState === "not_required" && call.resultSummary == null) {
    return "This exact call was already sent in this run and has no result yet: it is still running, or it was cut off. It was NOT sent again, because it may go through. Look whether it did. If it did not, send it with changed arguments, for example one word more in its text.";
  }
  if (refusedByOwnRule(call)) {
    const refused = `This call was refused by ${call.status === "denied" ? "a rule of Paperclip's own" : "Paperclip's own limit"} and was NOT sent.`;
    if (today?.decision === "require_approval") {
      return `${refused} Now it needs an approval: ${today.explanation} Send it with changed arguments, for example one word more in its text; then the approval is asked for.`;
    }
    const why = call.status === "denied" && today?.decision === "rate_limited" ? `Now Paperclip's own limit refuses it: ${today.explanation}`
      : `The earlier error: ${call.errorMessage ?? "not recorded."}`;
    return `${refused} ${why} Send exactly the same call again later.`;
  }
  if (call.status === "rate_limited") {
    return `This exact call was refused in this run with "too many requests" and was NOT sent again. The earlier error: ${
      call.errorMessage ?? "not recorded"} Wait as long as it says and look whether a part of it went through. Then send it with changed arguments, for example one word more in its text.`;
  }
  if (timeoutAdvice(call) === WRITE_TIMEOUT) {
    return `This exact call was NOT sent again. The earlier error: ${call.errorMessage} If it did not go through, retry with changed arguments.`;
  }
  if (!["failed", "timed_out"].includes(call.status)) return null;
  return `This exact call already failed in this run and was NOT sent again, because it may have gone through. The earlier error: ${
    call.errorMessage ?? call.errorCode ?? "not recorded"} Look whether it went through. If it did not, send it with changed arguments, for example one word more in its text.`;
}

/**
 * What an exact repeat of a Slack write reads: its own record says whether Slack refused it (certainly not sent) or whether
 * it may have arrived. A rate-limited one is run again by `claimSlackRateLimitRetry` once Slack's delay is over, not here.
 */
export async function slackWriteNotRepeated(db: Db, companyId: string, call: EarlierCall & { id: string }) {
  if (!["failed", "timed_out", "rate_limited"].includes(call.status)) return null;
  const [action] = await db.select({ id: chatActions.id, status: chatActions.status, result: chatActions.result }).from(chatActions)
    .where(and(eq(chatActions.companyId, companyId), eq(chatActions.kind, "slack_tool_write"), sql`${chatActions.payload}->>'invocationId' = ${call.id}`));
  if (!action) return null;
  const answer = (state: string, instruction: string) => ({ actionId: action.id, state, instruction });
  if (action.status === "processed") return answer("delivered", "This arrived in Slack. It was not sent again.");
  if (action.status !== "failed") {
    return answer(action.status, "This may have arrived in Slack and was NOT sent again. Ask slack_delivery with this actionId whether it did, before you send anything else.");
  }
  const { code, retryAt } = (action.result ?? {}) as { code?: unknown; retryAt?: unknown };
  if (code === "slack_rate_limited" && typeof retryAt === "string" && Date.parse(retryAt) > Date.now()) {
    return { ...answer("not_sent", `Slack's rate limit refused this, so it was NOT sent. Send exactly the same call again after ${retryAt}.`), retryAt };
  }
  return answer("not_sent", `Slack did not take this, so it was NOT sent. The earlier error: ${call.errorMessage ?? "not recorded"} Settle that first, then send it with a new idempotencyKey.`);
}
