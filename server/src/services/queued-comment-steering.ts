import { and, asc, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { reconcileSteeredIdentity, storedSteeringAcknowledgement, type RunIdentityContext } from "./run-identity.js";
import { NativeSessionSteeringError, steerNativeSession } from "./native-runtime/native-session-executor.js";
import { readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";

export function steeringDeliveryIsUncertain(error: unknown, attempted: boolean): boolean {
  return attempted && (!(error instanceof NativeSessionSteeringError) || error.code === "steering_timeout");
}

const NOTE_EXCERPT_CHARS = 240;
const NOTE_MAX_MESSAGES = 5;

/**
 * A chat message steered into a run's first turn joins a turn that was opened by earlier message(s) the run has not
 * replied to yet. The run's one reply is credited to what it received, and the chat then looks only at the newest
 * message, so a reply that answered only the steered one would leave the opening unanswered.
 * This note, appended to the steered text at the last hop, names the opening and asks for both answers. It is
 * null for a task, for a run that already replied (its reply answered the opening), and when nothing opened the turn.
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
    sql`btrim(${issueComments.body}) <> ''`)).limit(1);
  if (replied) return null;
  const earlier = await executor.select({ body: issueComments.body }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, opening),
    isNull(issueComments.deletedAt), isNull(issueComments.authorAgentId))).orderBy(asc(issueComments.createdAt));
  if (!earlier.length) return null;
  const quoted = earlier.slice(0, NOTE_MAX_MESSAGES).map(({ body }) => {
    const text = body.replace(/\s+/g, " ").trim();
    return `"${text.length > NOTE_EXCERPT_CHARS ? `${text.slice(0, NOTE_EXCERPT_CHARS)}…` : text}"`;
  }).join("; ");
  return `\n\n[Paperclip note, not from the person: this turn was opened by ${earlier.length === 1 ? "an earlier message" : `${earlier.length} earlier messages`} you have not replied to yet: ${quoted}. Answer ${earlier.length === 1 ? "it" : "them"} too, in the same reply, together with the message above.]`;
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
  // The note is a delivery detail: the stored comment, the command's digest and the receipts keep the person's words.
  const note = await steeredOpeningNote(input.executor ?? db, input).catch(() => null);
  return await steerNativeSession({
    runId: input.runId, correlationId: input.messageId, message: note ? input.message + note : input.message,
    expectedTurnId: input.expectedTurnId,
    onAcknowledged: input.onAcknowledged ?? (input.identity ? () => reconcileSteeredIdentity(db, input.identity!) : undefined),
  });
}
