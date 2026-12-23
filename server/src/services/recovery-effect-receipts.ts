import { and, desc, eq, sql, ne, or, inArray } from "drizzle-orm";
import { activityLog, heartbeatRuns, toolCallEvents, toolConnections, toolInvocations, type Db } from "@paperclipai/db";
import { getSecretProvider } from "../secrets/provider-registry.js";
import { recoveryRunAncestry } from "./recovery-run-ancestry.js";
import { classifyRemoteConnectionError, CONNECT_TIMEOUT_CODE } from "./remote-connection-failure.js";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

export const RUNNER_API_COMPLETED_ACTION = "runner.api_completed";
/** Written by middleware/runner-call-outcome.ts when a keyed request arrives, before its route runs. */
export const RUNNER_API_RECEIVED_ACTION = "runner.api_received";
/** Written when recovery settles a marked call as not sent; the middleware then refuses its call key. */
export const RUNNER_API_RELEASED_ACTION = "runner.api_released";

/** The refusal holds no stored value: no target, parameters or body. What lifts it matches settleUnknownApiReceipt. */
const unknownApiOutcome = (priorRunId: string, lifts: string) => ({ ok: false, status: null, error: "api_outcome_unknown",
  outcome: "unknown", priorRunId, guidance: "An earlier run on this task made this operation on the same target, or on one "
    + `that cannot be told apart from it, and it may already have applied. This call was not sent. Reading the current state does not lift this; ${lifts} `
    + "Independent work, reads and other operations remain available." });

async function settleUnknownApiReceipt(db: Db, input: { companyId: string; issueId: string },
  source: { id: string; finishedAt: Date | null }, callKey: string, receipt: Record<string, unknown>,
): Promise<"fenced" | "superseded" | "rejected" | { status: number }> {
  const [outcome] = await db.select({ details: activityLog.details }).from(activityLog).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.runId, source.id),
    eq(activityLog.action, RUNNER_API_COMPLETED_ACTION), sql`${activityLog.details}->>'callKey' = ${callKey}`,
  )).orderBy(desc(activityLog.createdAt)).limit(1);
  const status = record(outcome?.details).status;
  if (typeof status === "number" && status >= 200 && status < 300) return { status };
  if (typeof status === "number" && status >= 400 && status < 500 && status !== 408) return "rejected";
  if (!source.finishedAt) return "fenced";
  // A marked call is recorded as arrived before its route runs, and a request from a finished run never
  // reaches a route. A finished run with no arrival row therefore did not send the call: not sent, no fence.
  // The release is written in the caller's transaction, so it commits with the receipt that relies on it.
  if (receipt.arrival === "marked") {
    const marks = await db.select({ action: activityLog.action }).from(activityLog).where(and(
      eq(activityLog.companyId, input.companyId), eq(activityLog.runId, source.id),
      inArray(activityLog.action, [RUNNER_API_RECEIVED_ACTION, RUNNER_API_RELEASED_ACTION]),
      sql`${activityLog.details}->>'callKey' = ${callKey}`));
    if (!marks.length) await db.insert(activityLog).values({ companyId: input.companyId, actorId: "system", runId: source.id,
      action: RUNNER_API_RELEASED_ACTION, entityType: "heartbeat_run", entityId: source.id, details: { callKey } });
    if (!marks.length || marks.some(mark => mark.action === RUNNER_API_RELEASED_ACTION)) return "rejected";
  }
  const act = await newestPersonActOnTask(db, input);
  return act && act > source.finishedAt ? "superseded" : "fenced";
}

/** When a person last commented on or changed the task. One who did so after a run ended has taken over what that run left open. */
async function newestPersonActOnTask(db: Db, input: { companyId: string; issueId: string }): Promise<Date | null> {
  const [human] = await db.select({ at: activityLog.createdAt }).from(activityLog).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"),
    eq(activityLog.entityId, input.issueId), eq(activityLog.actorType, "user"),
    inArray(activityLog.action, ["issue.updated", "issue.comment_added"]),
  )).orderBy(desc(activityLog.createdAt)).limit(1);
  return human?.at ?? null;
}

// Keep this equal to GITHUB_DURABLE_PUBLICATION_TOOLS plus the repeatable begin_review preflight.
// Importing chat-github-tools here pulls the receipt checks into the tool gateway's dependency cycle.
const UNFENCED_GITHUB_CHAT_TOOLS = ["comment", "update_comment", "submit_review", "publish_artifact", "begin_review"];

// Failures of a socket that was never ready to carry a request. A reset or a timed-out read is none of them.
const NEVER_CONNECTED = ["connection_refused", "dns_failure", "tls_failure"];

/** What the gateway writes into its log when the server answers 404 to a call that carried a session id. */
export const MCP_SESSION_EXPIRED_MESSAGE = "Remote MCP session expired. Retry the action explicitly to start a new session.";

/**
 * Whether the log line of a failed tool call (`call_failed`) proves that nothing was carried out: the gateway stopped
 * before it sent the call, no connection was opened, or the server no longer knew the session. A server can carry a call out
 * and then answer with any other status, a 4xx included.
 */
function certainlyNotDone(sent: unknown, value: unknown): boolean {
  if (sent === false) return true;
  const execution = record(value);
  if (record(execution.request).dispatched === false) return true;
  // The answer to the call itself. Once there is one, a later error (a reply to the server's question) proves nothing.
  // MCP gives one answer a meaning: 404 to a request with a session id says that the session has ended, so there was nothing to call.
  const status = record(execution.response).httpStatus;
  if (typeof status === "number") return status === 404 && record(execution.error).message === MCP_SESSION_EXPIRED_MESSAGE;
  for (let error = record(execution.error), depth = 0; Object.keys(error).length && depth < 8; error = record(error.cause), depth += 1) {
    // The MCP handshake comes before the call.
    if (error.name === "McpHttpInitializationError" || error.code === CONNECT_TIMEOUT_CODE
      || NEVER_CONNECTED.includes(String(classifyRemoteConnectionError(error)))) return true;
  }
  return false;
}

/** Generic upstream tools have no common authoritative result-query protocol.
 * Preserve their uncertain mutation fence across recovery. Exact publication
 * protocols can reconcile through their existing owner instead. No transcript
 * assertion or new call/idempotency key clears an old uncertain operation.
 * What clears it: a log line that proves the call was not carried out, or a person who acted on the task after that run.
 * A tool's own hints (idempotent, additive) clear nothing, they are the other server's word. Whoever sets up a connection
 * can vouch for it (`config.repeatableWrites`): its writes are then never held back, and a deletion only when it is the same. */
export async function unresolvedRecoveryToolInvocation(db: Db, input: {
  companyId: string; issueId: string; runId: string; connectionId: string;
  toolName: string; risk: string; providerType?: string | null; upstreamToolName?: string | null;
  /** The call's `toolRequestIdentityHash`, as its row will hold it. */
  argumentsHash?: string | null;
}): Promise<string | null> {
  if (input.risk === "read") return null;
  if (input.providerType === "paperclip_github_chat"
    && UNFENCED_GITHUB_CHAT_TOOLS.includes(input.upstreamToolName ?? "")) return null;
  const ancestry = await recoveryRunAncestry({ db, companyId: input.companyId,
    issueId: input.issueId, sourceRunIds: [input.runId] });
  if (!ancestry.some(source => source.id !== input.runId)) return null;
  const [connection] = await db.select({ config: toolConnections.config }).from(toolConnections).where(and(
    eq(toolConnections.id, input.connectionId), eq(toolConnections.companyId, input.companyId)));
  const repeatable = connection?.config?.repeatableWrites === true;
  if (repeatable && input.risk !== "destructive") return null;
  const priors = await db.select({ id: toolInvocations.id, argumentsHash: toolInvocations.argumentsHash,
    finishedAt: heartbeatRuns.finishedAt }).from(toolInvocations)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, toolInvocations.runId),
      eq(heartbeatRuns.companyId, input.companyId)))
    .where(and(eq(toolInvocations.companyId, input.companyId), eq(toolInvocations.issueId, input.issueId),
      eq(toolInvocations.connectionId, input.connectionId), eq(toolInvocations.toolName, input.toolName),
      ne(toolInvocations.runId, input.runId),
      sql`${toolInvocations.riskLevel} is distinct from 'read'`,
      inArray(toolInvocations.status, ["executing", "failed", "timed_out"]),
      sql`${toolInvocations.startedAt} is not null`,
      sql`${heartbeatRuns.createdAt} < (select created_at from heartbeat_runs
        where id = ${input.runId} and company_id = ${input.companyId})`,
    )).orderBy(desc(toolInvocations.startedAt));
  const open = priors.filter(prior => !repeatable || !prior.argumentsHash || prior.argumentsHash === input.argumentsHash);
  if (!open.length) return null;
  const failures = await db.select({ invocationId: toolCallEvents.invocationId, sent: sql<unknown>`${toolCallEvents.metadata}->'sent'`,
    execution: sql<unknown>`${toolCallEvents.metadata}->'execution'` }).from(toolCallEvents).where(and(
    eq(toolCallEvents.companyId, input.companyId), eq(toolCallEvents.eventType, "call_failed"),
    inArray(toolCallEvents.invocationId, open.map(prior => prior.id))));
  const uncertain = open.filter(prior => {
    // A row can hold several attempts: each of them must prove it.
    const attempts = failures.filter(failure => failure.invocationId === prior.id);
    return !attempts.length || !attempts.every(attempt => certainlyNotDone(attempt.sent, attempt.execution));
  });
  if (!uncertain.length) return null;
  // Asked once for all of them, however many there are.
  const act = await newestPersonActOnTask(db, input);
  return uncertain.find(prior => !prior.finishedAt || !act || act <= prior.finishedAt)?.id ?? null;
}

/** Keep the mutation fence across provider/session replacement. Read operations
 * and unrelated operations remain available for authoritative reconciliation. */
export async function priorRecoveryApiReceipt(db: Db, input: {
  companyId: string; issueId: string; runId: string; operationId: string; digest: string;
  /** SHA-256 of the call's canonical target; absent unless every path parameter resolved to a UUID. */
  targetDigest?: string;
}): Promise<Record<string, unknown> | null> {
  // Start at the current run so persisted automatic retry edges inherit the
  // same protection as a deliberate Retry or explicit continuation receipt.
  const ancestry = new Set((await recoveryRunAncestry({ db, companyId: input.companyId,
    issueId: input.issueId, sourceRunIds: [input.runId] }))
    .map(source => source.id).filter(id => id !== input.runId));
  if (!ancestry.size) return null;
  const sources = await db.select({ id: heartbeatRuns.id, result: heartbeatRuns.resultJson,
    finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
      ${heartbeatRuns.contextSnapshot}->>'issueId') = ${input.issueId}`,
    ne(heartbeatRuns.id, input.runId),
    // A missing recovery edge (a promoted run has none) does not prove independence: earlier runs on the task
    // still fence, unless their target is proven distinct. Only the ancestry's exact successes are reused.
    or(inArray(heartbeatRuns.id, [...ancestry]),
      sql`${heartbeatRuns.createdAt} < (select created_at from heartbeat_runs where id = ${input.runId})`)));
  let completed: Record<string, unknown> | null = null;
  for (const source of sources) {
    for (const [callKey, value] of Object.entries(record(source.result?.apiToolReceipts))) {
      const receipt = record(value);
      if (receipt.operationId !== input.operationId) continue;
      // Only two canonical targets that differ prove a distinct target. Without both (an older receipt, an
      // unknown alias, a failed resolution) an uncertain receipt fences the whole operation.
      if (typeof receipt.targetDigest === "string" && input.targetDigest && receipt.targetDigest !== input.targetDigest) continue;
      const result = receipt.encryptedResult
        ? record(JSON.parse(await getSecretProvider("local_encrypted").resolveVersion({ material: record(receipt.encryptedResult), externalRef: null })))
        : record(receipt.result);
      if (receipt.state !== "completed" || result.outcome === "unknown" || result.error === "api_outcome_unknown") {
        const settlement = await settleUnknownApiReceipt(db, input, source, callKey, receipt);
        if (settlement === "fenced") return { state: "pending", result: unknownApiOutcome(source.id, "it lifts when the server records "
          + `that the earlier call succeeded or was refused, ${receipt.arrival === "marked" ? "when that run has ended with no record that the call reached the server, " : ""}`
          + "or when a board user comments on or changes this task after that run ended.") };
        if (typeof settlement === "object" && ancestry.has(source.id) && receipt.digest === input.digest) {
          completed = { digest: receipt.digest, operationId: receipt.operationId, state: "completed",
            result: { ok: true, status: settlement.status, operationId: receipt.operationId, outcome: "applied",
              guidance: "An earlier attempt of this exact call was applied. Read the current state for its result." } };
        }
        continue;
      }
      // A completed HTTP request is not necessarily a completed effect. A
      // definite client rejection may be retried after the user fixes its cause.
      // Preserve the transport owner's uncertainty classification above.
      if (result.ok === false && typeof result.status === "number" &&
          result.status >= 400 && result.status < 500 && result.status !== 408) continue;
      if (result.ok !== true) return { state: "pending", result: unknownApiOutcome(source.id,
        "the server's answer to the earlier call does not show whether it applied, so no later record lifts it.") };
      // Successful effects belong to their original intent, not every later
      // request on this task. Uncertain effects above retain their wider fence.
      if (ancestry.has(source.id) && receipt.digest === input.digest) completed = receipt;
    }
  }
  return completed;
}
