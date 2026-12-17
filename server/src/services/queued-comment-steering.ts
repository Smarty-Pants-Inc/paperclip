import { and, eq, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueAttachments, type Db } from "@paperclipai/db";
import { reconcileSteeredIdentity, storedSteeringAcknowledgement, type RunIdentityContext } from "./run-identity.js";
import { NativeSessionSteeringError, steerNativeSession } from "./native-runtime/native-session-executor.js";
import { redactRegisteredSecretValues, registeredSecretValuesForRuns } from "./run-secret-redaction.js";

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
