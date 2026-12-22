import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { and, desc, eq, inArray, or, sql } from "drizzle-orm";
import { agentTaskSessions, chatActions, heartbeatRuns, issues, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { HttpError } from "../../errors.js";
import { fenceAbandonedNativeHarnessUploads } from "./native-harness-backup-custody.fork.js";
import { NATIVE_HARNESS_PERSIST_MAX_MS } from "./native-harness-backup-storage.js";

/** A commitment to a single authorized source, not an alternative source of
 * authority. No paths, chat text or provider account identifiers go in a wake. */
export type ChatRestorePin = {
  pointerId: string;
  sourceRunId: string;
  nativeSessionId: string;
  runnerInstanceId: string;
  providerDigest: string;
  scopeDigest: string;
  backupId: string;
  manifestSha256: string;
  ackedSourceSeq: number;
};

export class NativeHarnessBackupRestoreRefusalError extends HttpError {
  constructor(readonly reason: "store_copy_missing" | "store_copy_unverified" | "storage_unavailable" = "store_copy_unverified",
    readonly slot: "current" | "previous" | "parent" | "store" = "store") {
    super(409, "The saved chat session could not be verified. Check the saved copy before retrying.",
      { code: "failed_chat_retry_backup_unavailable", reason, slot, retryable: true });
  }
}

export function requireChatRestore(proven: unknown): asserts proven {
  if (!proven) throw new NativeHarnessBackupRestoreRefusalError();
}

export function chatProviderDigest(sessionId: unknown, providerSessionId: unknown) {
  requireChatRestore(typeof sessionId === "string" && sessionId.length > 0 &&
    (providerSessionId == null || typeof providerSessionId === "string" && providerSessionId.length > 0));
  return createHash("sha256").update(JSON.stringify([sessionId, providerSessionId ?? null])).digest("hex");
}

type Binding = { companyId: string; issueId: string; agentId: string };

/** The caller holds the task lock. Match getTaskSession's identifier alias
 * and tie-break, including when Reset removed the source or a new writer won. */
export async function pinChatRestore(tx: Db, binding: Binding, source: Omit<ChatRestorePin, "pointerId" | "backupId" | "manifestSha256">) {
  const { companyId, issueId, agentId } = binding;
  const [pointer] = await tx.select({ id: agentTaskSessions.id, runId: agentTaskSessions.lastRunId,
    sessionId: sql<string>`${agentTaskSessions.sessionParamsJson}->>'sessionId'` })
    .from(agentTaskSessions).innerJoin(issues, and(eq(issues.companyId, companyId), eq(issues.id, issueId)))
    .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId),
      eq(agentTaskSessions.adapterType, "paperclip_runner"),
      or(eq(agentTaskSessions.taskKey, issueId), eq(agentTaskSessions.taskKey, issues.identifier)),
      sql`(${agentTaskSessions.sessionParamsJson} is not null or nullif(${agentTaskSessions.sessionDisplayId}, '') is not null)`))
    .orderBy(desc(agentTaskSessions.updatedAt), desc(sql`${agentTaskSessions.taskKey} = ${issueId}`))
    .limit(1).for("share", { of: agentTaskSessions, noWait: true });
  requireChatRestore(pointer && pointer.runId === source.sourceRunId && pointer.sessionId === source.nativeSessionId);
  // A save that is still uploading stops a Retry. One whose writer is gone is
  // named and skipped: the cursor check still refuses an older current copy.
  await fenceAbandonedNativeHarnessUploads(tx, { companyId, scopeDigest: source.scopeDigest }, NATIVE_HARNESS_PERSIST_MAX_MS);
  const rows = await tx.select({ id: nativeHarnessBackups.id, status: nativeHarnessBackups.status,
    runId: nativeHarnessBackups.runId, issueId: nativeHarnessBackups.issueId, manifestSha256: nativeHarnessBackups.manifestSha256 })
    .from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
      eq(nativeHarnessBackups.scopeDigest, source.scopeDigest), inArray(nativeHarnessBackups.status, ["current", "pending"])))
    .limit(2).for("share", { noWait: true });
  if (!rows.length) throw new NativeHarnessBackupRestoreRefusalError("store_copy_missing");
  const current = rows[0];
  requireChatRestore(rows.length === 1 && current?.status === "current" && current.issueId === issueId && current.runId === source.sourceRunId);
  return { ...source, pointerId: pointer.id, backupId: current.id, manifestSha256: current.manifestSha256 } satisfies ChatRestorePin;
}

export function chatRestorePin(context: Record<string, unknown> | null | undefined): ChatRestorePin | undefined {
  return (context?.chatFailedRunRetry as { restore?: ChatRestorePin } | undefined)?.restore;
}

/** Recheck the committed action and current task pointer before the first
 * provider turn. No archive reads here: this is inside the reservation. */
export async function assertChatRestoreReservation(tx: Db, run: typeof heartbeatRuns.$inferSelect) {
  const pin = chatRestorePin(run.contextSnapshot);
  if (!pin) return;
  requireChatRestore(run.wakeupRequestId && run.nativeIssueId && run.retryOfRunId === pin.sourceRunId &&
    run.nativeSessionId === pin.nativeSessionId && run.runnerInstanceId === pin.runnerInstanceId);
  const [action] = await tx.select({ payload: chatActions.payload }).from(chatActions).where(and(
    eq(chatActions.companyId, run.companyId), eq(chatActions.id, run.wakeupRequestId), eq(chatActions.kind, "failed_run_retry"),
    inArray(chatActions.status, ["issued", "processing", "processed"]))).for("share", { noWait: true });
  requireChatRestore(action && isDeepStrictEqual(action.payload.restore, pin));
  const current = await pinChatRestore(tx, { companyId: run.companyId, agentId: run.agentId, issueId: run.nativeIssueId }, pin);
  requireChatRestore(isDeepStrictEqual(current, pin));
}
