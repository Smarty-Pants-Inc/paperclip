import { and, eq } from "drizzle-orm";
import { heartbeatRuns, issueAttachments, type Db } from "@paperclipai/db";
import { reconcileSteeredIdentity, storedSteeringAcknowledgement, type RunIdentityContext } from "./run-identity.js";
import { NativeSessionSteeringError, steerNativeSession } from "./native-runtime/native-session-executor.js";
import { createRunSecretRedactionRegistry } from "./run-secret-redaction.js";

export function steeringDeliveryIsUncertain(error: unknown, attempted: boolean): boolean {
  return attempted && (!(error instanceof NativeSessionSteeringError) || error.code === "steering_timeout");
}

/**
 * Ours: the copy of a message that is steered into a live turn, masked the way a wake's own copy of a comment is
 * (heartbeat/run-preparation.ts redactForIssue): every value registered for the run's issue, or for the run itself when
 * it has no issue. The stored message, its digest and its receipts keep the person's words. A follow-up with files is
 * not steered: steering carries only text, and its files reach the run only through the normal wake's file handoff.
 * Either refusal is certain (nothing was sent), so the caller keeps the message on its normal queued path.
 */
async function steerableCopy(db: Db, executor: Pick<Db, "select">, input: {
  companyId: string; runId: string; messageId: string; message: string;
}): Promise<string> {
  let masked: string;
  try {
    const [withFile] = await executor.select({ id: issueAttachments.id }).from(issueAttachments)
      .where(and(eq(issueAttachments.companyId, input.companyId), eq(issueAttachments.issueCommentId, input.messageId))).limit(1);
    if (withFile) {
      throw new NativeSessionSteeringError("steering_unsupported", "A message with files is sent with the next turn, not into this one.");
    }
    const [run] = await executor.select({ contextSnapshot: heartbeatRuns.contextSnapshot, nativeIssueId: heartbeatRuns.nativeIssueId })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
    const context = (run?.contextSnapshot ?? {}) as Record<string, unknown>;
    const issueId = typeof context.issueId === "string" ? context.issueId
      : typeof context.taskId === "string" ? context.taskId : run?.nativeIssueId ?? null;
    const registry = createRunSecretRedactionRegistry(db);
    masked = issueId
      ? await registry.redactForIssue(input.companyId, issueId, input.message)
      : (await registry.registeredValuesRedactorForRun(input.companyId, input.runId))(input.message);
  } catch (error) {
    if (error instanceof NativeSessionSteeringError) throw error;
    // Never send an unmasked copy: the message stays queued and is retried or delivered with the next turn.
    throw new NativeSessionSteeringError("steering_temporarily_unavailable", "Your message stays queued for this turn's next chance or the next turn.");
  }
  if (typeof masked !== "string") {
    throw new NativeSessionSteeringError("steering_temporarily_unavailable", "Your message stays queued for this turn's next chance or the next turn.");
  }
  return masked;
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
  const message = await steerableCopy(db, input.executor ?? db, input);
  return await steerNativeSession({
    runId: input.runId, correlationId: input.messageId, message, expectedTurnId: input.expectedTurnId,
    onAcknowledged: input.onAcknowledged ?? (input.identity ? () => reconcileSteeredIdentity(db, input.identity!) : undefined),
  });
}
