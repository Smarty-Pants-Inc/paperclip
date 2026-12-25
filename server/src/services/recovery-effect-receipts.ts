import { createHash } from "node:crypto";
import { and, asc, desc, eq, gt, sql, ne, or, inArray, notExists } from "drizzle-orm";
import { activityLog, documentRevisions, heartbeatRuns, issueComments, issueDocuments, issues, toolCallEvents, toolConnections, toolInvocations, type Db } from "@paperclipai/db";
import { issueDocumentKeySchema, normalizeIssueIdentifier } from "@paperclipai/shared";
import { mayContainInventedHostLink } from "@paperclipai/shared/agent-invented-host-links";
import { normalizeEscapedLineBreaks } from "@paperclipai/shared/validators/text";
import { redactCurrentUserText } from "../log-redaction.js";
import { getSecretProvider } from "../secrets/provider-registry.js";
import { heartbeatRunJsonKeys } from "./heartbeat/run-json-keys.js";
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
    + "Read the target first. If what you meant to write stands there, do not write it again. If it is missing, say so in your answer on this task, and write it anew once this lifts. "
    + "Independent work, reads and other operations remain available, and so is this operation on another target." });

export type RunnerApiTarget = { params: Record<string, string>; digest: string };
const CANONICAL_UUID = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/;

/** The target of a runner API call as its route reads it: companyId defaults to the bound company (as runnerApiUrl does), an
 * issue identifier resolves within it and a document's key is normalized (as the issues routes do). Null unless every other
 * path parameter is a UUID: such a target cannot be told apart from another. A receipt keeps only the digest. */
export async function runnerApiTarget(db: Db, companyId: string, operationId: string, pathParams: unknown): Promise<RunnerApiTarget | null> {
  const params: Record<string, string> = {};
  for (const [name, value] of Object.entries({ ...(operationId.includes("{companyId}") ? { companyId } : {}), ...record(pathParams) })) {
    if (typeof value !== "string") return null;
    if (name === "key" && operationId.includes("/issues/{id}/documents/{key}")) {
      const key = issueDocumentKeySchema.safeParse(value.trim().toLowerCase());
      if (!key.success) return null;
      params[name] = key.data;
      continue;
    }
    const identifier = operationId.includes(`/issues/{${name}}`) ? normalizeIssueIdentifier(value) : null;
    params[name] = (identifier && (await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId),
      eq(issues.identifier, identifier))))[0]?.id || value).toLowerCase();
    if (!CANONICAL_UUID.test(params[name])) return null;
  }
  const sorted = Object.fromEntries(Object.keys(params).sort().map(name => [name, params[name]!]));
  return { params: sorted, digest: createHash("sha256").update(JSON.stringify({ operationId, params: sorted })).digest("hex") };
}

/** No request of a run reaches a route after the run has ended, but a route that began before can outlast it. No limit
 * in the code bounds how long, so this is far beyond any: the caller itself gives up after 30 seconds. */
const NOTHING_UNDER_WAY_MS = 24 * 60 * 60 * 1000;

/** The calls whose effect the database shows: a row that names the run. */
const COMMENT_CALL = "POST /api/issues/{id}/comments";
const UPDATE_ISSUE_CALL = "PATCH /api/issues/{id}";
const DOCUMENT_CALL = "PUT /api/issues/{id}/documents/{key}";

/** A digest of the words of a call's comment, for its receipt: a comment that a run writes twice in the same words is one row.
 * The digest is of the words as they are stored. None for a link that the server may rewrite: such a call can't be compared. */
export function commentWordsDigest(operationId: string, body: unknown): string | undefined {
  const sent = operationId === COMMENT_CALL ? record(body).body : operationId === UPDATE_ISSUE_CALL ? record(body).comment : undefined;
  if (typeof sent !== "string") return undefined;
  const words = redactCurrentUserText(normalizeEscapedLineBreaks(sent));
  return mayContainInventedHostLink(words) ? undefined : createHash("sha256").update(words).digest("hex");
}

/**
 * Whether an uncertain call of an earlier run certainly had no effect on this call's target: it was aimed at another one,
 * or that run ended long ago and nothing it wrote stands on this one. What a run wrote keeps its run id when somebody edits
 * it, deletes the comment or saves a later revision; a deleted document takes its revisions with it, so then nothing is certain.
 */
async function hadNoEffectOnTarget(db: Db, input: { companyId: string; operationId: string; target?: RunnerApiTarget | null },
  source: { id: string; createdAt: Date; finishedAt: Date | null; result: Record<string, unknown> | null }, receipt: Record<string, unknown>): Promise<boolean> {
  if (!input.target) return false;
  let earlier = receipt.targetDigest;
  if (typeof earlier !== "string") {
    // A receipt from before targets were kept, or of a document. The run's own record of the call still names its parameters.
    const [called] = await db.select({ details: activityLog.details }).from(activityLog).where(and(
      eq(activityLog.companyId, input.companyId), eq(activityLog.runId, source.id), eq(activityLog.action, "runner.api_called"),
      sql`${activityLog.details}->>'operationId' = ${input.operationId}`,
      sql`${activityLog.details}->>'requestFingerprint' = ${String(receipt.digest)}`)).limit(1);
    earlier = called && (await runnerApiTarget(db, input.companyId, input.operationId, record(called.details).pathParams))?.digest;
  }
  if (earlier && earlier !== input.target.digest) return true;
  if (!source.finishedAt || Date.now() - source.finishedAt.getTime() < NOTHING_UNDER_WAY_MS) return false;
  const { id: issueId, key } = input.target.params;
  const history = and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId!));
  let written: Array<{ id: string | null }>;
  if (input.operationId === COMMENT_CALL) {
    // The run's final answer, which the server posts itself, is none of its calls. Once it is changed, or was
    // joined with a comment in the same words, it counts.
    written = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
      eq(issueComments.issueId, issueId!), eq(issueComments.createdByRunId, source.id),
      sql`(${issueComments.metadata}->>'authorizationReason' = 'allow_chat_run_presentation' and ${issueComments.updatedAt} = ${issueComments.createdAt}) is not true`));
    // Discarding a queued comment removes its row entirely. Its history entry still names the comment.
    const removed = await db.select({ id: sql<string | null>`${activityLog.details}->>'commentId'` }).from(activityLog).where(and(
      history, eq(activityLog.runId, source.id), eq(activityLog.action, "issue.comment_added"),
      notExists(db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
        eq(issueComments.issueId, issueId!), sql`${issueComments.id}::text = ${activityLog.details}->>'commentId'`)))));
    written.push(...removed);
  } else if (input.operationId === DOCUMENT_CALL) {
    // A save over a locked document goes to a new key: this one, cut to make room, and a number. A longer key may count too.
    const revisions = await db.select({ id: documentRevisions.id, documentId: documentRevisions.documentId, number: documentRevisions.revisionNumber }).from(documentRevisions)
      .innerJoin(issueDocuments, eq(issueDocuments.documentId, documentRevisions.documentId)).where(and(
        eq(issueDocuments.companyId, input.companyId), eq(issueDocuments.issueId, issueId!), eq(documentRevisions.createdByRunId, source.id),
        sql`starts_with(${issueDocuments.key}, ${key!.slice(0, 60).replace(/[-_]+$/, "")})`));
    // Deletion can commit before its history entry. Match each recorded save to the exact revision read above;
    // an earlier revision that the run got an answer for is not proof that the lost call wrote nothing.
    const entries = await db.select({ action: activityLog.action, documentId: sql<string>`${activityLog.details}->>'documentId'`,
      number: sql<string>`${activityLog.details}->>'revisionNumber'` }).from(activityLog).where(and(history, or(
        and(eq(activityLog.action, "issue.document_deleted"), gt(activityLog.createdAt, source.createdAt)),
        and(eq(activityLog.runId, source.id), inArray(activityLog.action, ["issue.document_created", "issue.document_updated"]),
          sql`(${activityLog.details}->>'key' = ${key} or ${activityLog.details}#>>'{redirectedFromLockedDocument,key}' = ${key})`),
      )));
    const present = new Set(revisions.map(row => `${row.documentId}:${row.number}`));
    if (entries.some(entry => entry.action === "issue.document_deleted" || !present.has(`${entry.documentId}:${entry.number}`))) return false;
    written = revisions;
  } else return false;
  // What the run got an answer for is not the call without one. But a call that repeats the words of the lost comment is answered with
  // the row that the lost one wrote. So a comment counts as another call's only when the words of the two calls are known to differ.
  const answered = new Set(Object.values(record(source.result?.apiToolReceipts)).map(record).flatMap(call => {
    const result = record(call.result);
    if (result.ok !== true) return [];
    const data = record(result.data);
    if (input.operationId === DOCUMENT_CALL) return [data.latestRevisionId];
    if (typeof call.wordsDigest !== "string" || typeof receipt.wordsDigest !== "string" || call.wordsDigest === receipt.wordsDigest) return [];
    // A DELETE also returns the comment, but it did not write it.
    if (call.operationId === COMMENT_CALL) return [data.id];
    return call.operationId === UPDATE_ISSUE_CALL ? [record(data.comment).id] : [];
  }));
  return written.every(row => row.id !== null && answered.has(row.id));
}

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

/**
 * Whether the log line of a failed tool call (`call_failed`) proves that nothing was carried out: the gateway stopped
 * before it sent the call, or no connection was opened. A server can carry a call out and then answer with any status, a lost
 * session (404) included, so an answer proves nothing.
 */
function certainlyNotDone(sent: unknown, value: unknown): boolean {
  if (sent === false) return true;
  const execution = record(value);
  if (record(execution.request).dispatched === false) return true;
  // The answer to the call itself. Once there is one, a later error (a reply to the server's question) proves nothing either.
  if (typeof record(execution.response).httpStatus === "number") return false;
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
  /** Absent when the call's target cannot be told apart from another. */
  target?: RunnerApiTarget | null;
}): Promise<Record<string, unknown> | null> {
  // Start at the current run so persisted automatic retry edges inherit the
  // same protection as a deliberate Retry or explicit continuation receipt.
  const ancestry = new Set((await recoveryRunAncestry({ db, companyId: input.companyId,
    issueId: input.issueId, sourceRunIds: [input.runId] }))
    .map(source => source.id).filter(id => id !== input.runId));
  if (!ancestry.size) return null;
  // Fork: the caller holds the task's, the run's and the agent's row meanwhile, and a task can have hundreds of runs: of what
  // they saved only the receipts of API calls are read. The oldest run comes first, so of several receipts for this exact
  // call the newest is the answer.
  const sources = await db.select({ id: heartbeatRuns.id, result: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["apiToolReceipts"]), createdAt: heartbeatRuns.createdAt,
    finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
      ${heartbeatRuns.contextSnapshot}->>'issueId') = ${input.issueId}`,
    ne(heartbeatRuns.id, input.runId),
    // A missing recovery edge (a promoted run has none) does not prove independence: earlier runs on the task
    // still fence, unless their target is proven distinct. Only the ancestry's exact successes are reused.
    or(inArray(heartbeatRuns.id, [...ancestry]),
      sql`${heartbeatRuns.createdAt} < (select created_at from heartbeat_runs where id = ${input.runId})`)))
    .orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
  let completed: Record<string, unknown> | null = null;
  for (const source of sources) {
    for (const [callKey, value] of Object.entries(record(source.result?.apiToolReceipts))) {
      const receipt = record(value);
      if (receipt.operationId !== input.operationId) continue;
      // Only two canonical targets that differ prove a distinct target. Without both (an older receipt, an unknown
      // alias, a failed resolution) an uncertain receipt fences the whole operation, unless hadNoEffectOnTarget proves more.
      if (typeof receipt.targetDigest === "string" && input.target && receipt.targetDigest !== input.target.digest) continue;
      const result = receipt.encryptedResult
        ? record(JSON.parse(await getSecretProvider("local_encrypted").resolveVersion({ material: record(receipt.encryptedResult), externalRef: null })))
        : record(receipt.result);
      if (receipt.state !== "completed" || result.outcome === "unknown" || result.error === "api_outcome_unknown") {
        const settlement = await settleUnknownApiReceipt(db, input, source, callKey, receipt);
        if (settlement === "fenced" && await hadNoEffectOnTarget(db, input, source, receipt)) continue;
        if (settlement === "fenced") return { state: "pending", result: unknownApiOutcome(source.id, "it lifts when the server records "
          + `that the earlier call succeeded or was refused, ${receipt.arrival === "marked" ? "when that run has ended with no record that the call reached the server, " : ""}`
          + `${[COMMENT_CALL, DOCUMENT_CALL].includes(input.operationId) ? "a day after that run ended if nothing it wrote stands on the target, " : ""}`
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
      if (result.ok !== true && await hadNoEffectOnTarget(db, input, source, receipt)) continue;
      if (result.ok !== true) return { state: "pending", result: unknownApiOutcome(source.id,
        "the server's answer to the earlier call does not show whether it applied, so no later record lifts it.") };
      // Successful effects belong to their original intent, not every later
      // request on this task. Uncertain effects above retain their wider fence.
      if (ancestry.has(source.id) && receipt.digest === input.digest) completed = receipt;
    }
  }
  return completed;
}
