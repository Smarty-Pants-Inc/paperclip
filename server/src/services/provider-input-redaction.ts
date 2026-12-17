import { and, eq, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { logActivity, type ActivityPublication } from "./activity-log.js";
import { redactRegisteredSecretValues, registeredSecretValuesForRuns } from "./run-secret-redaction.js";

/**
 * Ours: the masker for a person's input on its way to a provider: a wake's own comments, the messages a run's first turn
 * takes, a goal-comment steer and a question's answers. It masks, as one set and longest first, every value registered for the issue's runs and for the
 * live run, in BOTH registries (paperclipSecretRedactions, and paperclipOutputSecretRedactions: a run's resolved
 * environment secrets). It throws when that cannot be done: no run and no issue, a malformed registry (read strictly, never
 * as empty) or a failed decryption. Callers then send nothing and keep the input on its normal queued path, or fail the
 * preparation of a wake rather than send an unmasked copy.
 */
export async function providerInputRedactor(db: Db, input: {
  companyId: string;
  /** The live run the text goes to, when known. */
  runId?: string | null;
  /** The run's issue, when known; otherwise read from the run. */
  issueId?: string | null;
}): Promise<<T>(value: T) => T> {
  // Every read uses this one connection: a caller inside a transaction passes it, so no second pool connection waits
  // on the locks it holds.
  const executor = db;
  let issueId = input.issueId ?? null;
  if (input.runId) {
    const [run] = await executor.select({ contextSnapshot: heartbeatRuns.contextSnapshot, nativeIssueId: heartbeatRuns.nativeIssueId,
      issueId: heartbeatRuns.issueId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
    // A run that is not (or no longer) there leaves the issue's runs; with no issue either, nothing can be masked.
    if (!run && !issueId) throw new Error("provider_input_run_unavailable");
    const context = (run?.contextSnapshot ?? {}) as Record<string, unknown>;
    issueId ??= typeof context.issueId === "string" ? context.issueId
      : typeof context.taskId === "string" ? context.taskId : run?.nativeIssueId ?? run?.issueId ?? null;
  }
  if (!input.runId && !issueId) throw new Error("provider_input_scope_unavailable");
  // The issue's runs (as the issue redaction reads them, run-secret-redaction.ts valuesForIssue, plus runs that name the
  // issue only as their native issue or task), and the live run.
  const issueRuns = issueId ? await executor.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId),
    or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId),
      sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`, sql`${heartbeatRuns.contextSnapshot} ->> 'taskId' = ${issueId}`,
      sql`${heartbeatRuns.contextSnapshot} -> 'paperclipIssue' ->> 'id' = ${issueId}`),
  )) : [];
  const byRun = await registeredSecretValuesForRuns(db, input.companyId,
    [...(input.runId ? [input.runId] : []), ...issueRuns.map(row => row.id)]);
  const values = [...new Set([...byRun.values()].flat())].sort((left, right) => right.length - left.length);
  // Nothing registered: nothing to mask (the text is returned as it is).
  if (values.length === 0) return <T>(value: T): T => value;
  return <T>(value: T): T => maskProviderText(value, values);
}

/**
 * Keys whose string values are identifiers, protocol values or receipts, never a person's text: an id, a kind, a status,
 * a mode, a schema, a revision or digest, a time. They stay as they are even when a registered value contains one (the
 * redaction masks a whole string that lies inside a longer value).
 */
const PROTOCOL_KEY = /^(?:id|ids|identifier|kind|type|schema|status|mode|role|source|origin|priority|version|revision|sha256|digest|.*(?:Id|Ids|Kind|Type|Status|Mode|Schema|Revision|Version|Sha256|Digest|At))$/;

/**
 * Mask only text: every string except those at protocol keys (PROTOCOL_KEY), in place in a copy whose object keys and
 * shape are kept exactly (an answer keyed by its question's id keeps that key and its answer). The registry redaction's
 * own object handling (dropped registry keys, a reset credentialAccess) is for stored run data, not for provider input.
 */
function maskProviderText<T>(value: T, values: string[], key?: string): T {
  if (typeof value === "string") return key !== undefined && PROTOCOL_KEY.test(key) ? value : redactRegisteredSecretValues(value, values);
  if (Array.isArray(value)) return value.map(item => maskProviderText(item, values, key)) as T;
  if (value === null || typeof value !== "object" || value instanceof Date) return value;
  return Object.fromEntries(Object.entries(value).map(([entryKey, entry]) => [entryKey, maskProviderText(entry, values, entryKey)])) as T;
}

/**
 * The fields of a heartbeat context that reach the provider as a person's or the task's text: the wake (its comment
 * previews), the full wake comment (sent whole to a Pi chat when its preview was clipped), the issue, the case, and the
 * task markdown. Masked with providerInputRedactor in place; a field that is absent stays absent.
 */
export const PROVIDER_CONTEXT_TEXT_KEYS = [
  "paperclipWake", "paperclipWakeComment", "paperclipIssue", "paperclipCase", "paperclipTaskCommunicationGuidance",
  "paperclipTaskMarkdown", "paperclipTaskMarkdownCompact", "paperclipTaskMarkdownAssignment", "paperclipTaskMarkdownAssignmentCompact",
] as const;

export async function maskProviderContext(db: Db, scope: { companyId: string; runId?: string | null; issueId?: string | null },
  context: Record<string, unknown>) {
  const fields = Object.fromEntries(PROVIDER_CONTEXT_TEXT_KEYS.filter(key => context[key] !== undefined && context[key] !== null)
    .map(key => [key, context[key]]));
  if (Object.keys(fields).length === 0) return;
  const masked = (await providerInputRedactor(db, scope))(fields);
  for (const [key, value] of Object.entries(masked)) context[key] = value;
}

/**
 * After the run's environment resolved and its values were registered: mask the provider-bound context again, and the
 * wake copies the task context returned before that (the completion contract's requirements are built from them,
 * runtime-selection.ts). Returns the masked copies.
 */
export async function maskProviderInputAfterEnvironment<Locals extends Record<string, unknown>>(db: Db,
  scope: { companyId: string; runId?: string | null; issueId?: string | null }, context: Record<string, unknown>, locals: Locals) {
  await maskProviderContext(db, scope, context);
  return (await providerInputRedactor(db, scope))(locals);
}

/** The error a delivery records when a person's input could not be masked (an unreadable registry). */
export const PROVIDER_INPUT_UNMASKABLE = "provider_input_unmaskable";

/**
 * Tell the person, once per question, that their answer was saved but not sent: it could not be checked for the task's
 * secret values. Fixed text, written by code; it quotes nothing of the answer. Written in the caller's transaction (the
 * one that records the delivery's terminal failure), so the failure and the notice commit together; the caller publishes
 * the returned activity after its commit.
 */
export async function writeUnmaskableAnswerNotice(tx: Db, input: { companyId: string; issueId: string; interactionId: string },
  publications: ActivityPublication[]) {
  const key = `unmaskable-answer:${input.interactionId}`;
  const [existing] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), eq(issueComments.clientRequestId, key),
  )).limit(1);
  if (existing) return;
  const { issueService } = await import("./issues.js");
  const body = "Your answer was not sent to the agent: this task's record of secret values could not be read, so the " +
    "answer could not be checked for secrets before sending. It stays on its card. Send your answer again as a message " +
    "once an admin has repaired the record.";
  const notice = await issueService(tx).addComment(input.issueId, body, {}, {
    authorType: "system", clientRequestId: key,
    presentation: { kind: "system_notice", tone: "warning", title: "Answer not sent", detailsDefaultOpen: true, density: "compact" },
  }, tx);
  await logActivity(tx, {
    companyId: input.companyId, actorType: "system", actorId: "question-response-delivery", action: "issue.comment_added",
    entityType: "issue", entityId: input.issueId,
    details: { commentId: notice.id, source: PROVIDER_INPUT_UNMASKABLE, interactionId: input.interactionId },
  }, publications);
}

/** A short, bounded reason for a log line: an error's own message (a code here), never its cause or parameters. */
export function boundedErrorReason(error: unknown) {
  return error instanceof Error ? error.message.replace(/\s+/g, " ").slice(0, 160) : "unknown";
}
