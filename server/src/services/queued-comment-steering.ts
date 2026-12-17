import { and, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueAttachments, issueComments, issues, type Db } from "@paperclipai/db";
import { reconcileSteeredIdentity, storedSteeringAcknowledgement, type RunIdentityContext } from "./run-identity.js";
import { NativeSessionSteeringError, steerNativeSession } from "./native-runtime/native-session-executor.js";
import { redactRegisteredSecretValues, registeredSecretValuesForRuns } from "./run-secret-redaction.js";
import { readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";

export function steeringDeliveryIsUncertain(error: unknown, attempted: boolean): boolean {
  return attempted && (!(error instanceof NativeSessionSteeringError) || error.code === "steering_timeout");
}

/**
 * Ours: the copy of a message that is steered into a live turn, masked with every value registered for the run's issue
 * and for the run itself, in BOTH registries (paperclipSecretRedactions, and paperclipOutputSecretRedactions: the run's
 * resolved environment secrets), as one set, longest first. The stored message, its digest and its receipts keep the
 * person's words. A follow-up with files is not steered: steering carries only text, and its files reach the run only
 * through the normal wake's file handoff. Either refusal is certain (nothing was sent), so the caller keeps the message
 * on its normal queued path; a registry that is missing, malformed or cannot be decrypted refuses the same way.
 */
async function steerableCopy(db: Db, executor: Pick<Db, "select">, input: {
  companyId: string; runId: string; messageId: string; message: string;
}): Promise<string> {
  const unavailable = () => new NativeSessionSteeringError("steering_temporarily_unavailable",
    "Your message stays queued for this turn's next chance or the next turn.");
  let masked: unknown;
  try {
    const [withFile] = await executor.select({ id: issueAttachments.id }).from(issueAttachments)
      .where(and(eq(issueAttachments.companyId, input.companyId), eq(issueAttachments.issueCommentId, input.messageId))).limit(1);
    if (withFile) {
      throw new NativeSessionSteeringError("steering_unsupported", "A message with files is sent with the next turn, not into this one.");
    }
    const [run] = await executor.select({ contextSnapshot: heartbeatRuns.contextSnapshot, nativeIssueId: heartbeatRuns.nativeIssueId,
      issueId: heartbeatRuns.issueId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
    if (!run) throw unavailable();
    const context = (run.contextSnapshot ?? {}) as Record<string, unknown>;
    const issueId = typeof context.issueId === "string" ? context.issueId
      : typeof context.taskId === "string" ? context.taskId : run.nativeIssueId ?? run.issueId ?? null;
    // The issue's runs as the issue redaction reads them (run-secret-redaction.ts valuesForIssue), and the live run.
    const issueRuns = issueId ? await executor.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.companyId),
      or(eq(heartbeatRuns.issueId, issueId), sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`,
        sql`${heartbeatRuns.contextSnapshot} -> 'paperclipIssue' ->> 'id' = ${issueId}`),
    )) : [];
    // Both registries of every one of those runs; a malformed registry fails the read (it is never treated as empty).
    const byRun = await registeredSecretValuesForRuns(db, input.companyId, [input.runId, ...issueRuns.map(row => row.id)]);
    const values = [...new Set([...byRun.values()].flat())].sort((left, right) => right.length - left.length);
    masked = redactRegisteredSecretValues(input.message, values);
  } catch (error) {
    if (error instanceof NativeSessionSteeringError) throw error;
    // Never send an unmasked copy: the message stays queued and is retried or delivered with the next turn.
    throw unavailable();
  }
  if (typeof masked !== "string") throw unavailable();
  return masked;
}

/**
 * A chat message steered into a run's first turn joins a turn that was opened by earlier message(s) the run has not
 * replied to yet. The run's one reply is credited to what it received, and the chat then looks only at the newest
 * message, so a reply that answered only the steered one would leave the opening unanswered.
 * This note, appended to the steered text at the last hop, says that the opening is unanswered and asks for both
 * answers. It never copies the opening's text: the model already holds it, and a stored comment is not masked the
 * way the wake's own copy is. It is null for a task, for a run that already replied (its reply answered the
 * opening), and when nothing opened the turn.
 */
export async function steeredOpeningNote(executor: Pick<Db, "select">, input: {
  companyId: string; runId: string; messageId: string;
}): Promise<string | null> {
  const [run] = await executor.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
  const context = (run?.context ?? {}) as Record<string, unknown>;
  const issueId = typeof context.issueId === "string" ? context.issueId : typeof context.taskId === "string" ? context.taskId : null;
  if (!issueId) return null;
  const opening = [...new Set([
    ...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : []), context.wakeCommentId,
    ...(readFirstTurnQueuedInputReceipt({ id: input.runId, contextSnapshot: context })?.commentIds ?? []),
  ].filter((id): id is string => typeof id === "string" && id.length > 0 && id !== input.messageId))];
  if (!opening.length) return null;
  const [issue] = await executor.select({ conversationAgentId: issues.conversationAgentId, agentId: issues.assigneeAgentId })
    .from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, input.companyId)));
  if (!issue?.conversationAgentId) return null;
  const [replied] = await executor.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, issueId), isNull(issueComments.deletedAt),
    eq(issueComments.authorAgentId, issue.conversationAgentId),
    or(eq(issueComments.createdByRunId, input.runId), eq(issueComments.derivedCreatedByRunId, input.runId)),
    sql`btrim(${issueComments.body}) <> ''`,
    // A progress note (the report_progress receipt names it) is a status line, not a reply to the opening.
    sql`not exists (select 1 from ${heartbeatRuns} progress_run
      cross join lateral jsonb_each(case when jsonb_typeof(progress_run.result_json->'semanticToolReceipts') = 'object'
        then progress_run.result_json->'semanticToolReceipts' else '{}'::jsonb end) receipt
      where progress_run.id = ${input.runId} and progress_run.company_id = ${input.companyId}
        and receipt.value->>'operationId' = 'report_progress' and receipt.value#>>'{result,commentId}' = ${issueComments.id}::text)`)).limit(1);
  if (replied) return null;
  const earlier = await executor.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, opening),
    isNull(issueComments.deletedAt), isNull(issueComments.authorAgentId)));
  if (!earlier.length) return null;
  const many = earlier.length > 1;
  return `\n\n[Paperclip note, not from the person: this turn was opened by ${many ? `${earlier.length} earlier messages` : "an earlier message"} you have not replied to yet. Answer ${many ? "them" : "it"} too, in the same reply, together with the message above.]`;
}

export async function deliverSteeredMessage(db: Db, input: {
  executor?: Pick<Db, "select">;
  companyId: string;
  runId: string;
  messageId: string;
  message: string;
  identity: RunIdentityContext | null;
  expectedTurnId?: string;
  onAcknowledged?: () => Promise<void>;
}) {
  const stored = await storedSteeringAcknowledgement(input.executor ?? db, input.identity ?? {
    companyId: input.companyId, runId: input.runId, messageId: input.messageId,
  }, input.expectedTurnId);
  if (stored) return stored;
  // The note is a delivery detail: the stored comment, the command's digest and the receipts keep the person's words. The note quotes earlier messages, so it is masked with the rest of the copy.
  const note = await steeredOpeningNote(input.executor ?? db, input).catch(() => null);
  const message = await steerableCopy(db, input.executor ?? db, { ...input, message: note ? input.message + note : input.message });
  return await steerNativeSession({
    runId: input.runId, correlationId: input.messageId, message, expectedTurnId: input.expectedTurnId,
    onAcknowledged: input.onAcknowledged ?? (input.identity ? () => reconcileSteeredIdentity(db, input.identity!) : undefined),
  });
}
