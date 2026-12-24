// Fork: what a start has learnt when it can't READ the saved conversation.
import { and, DrizzleQueryError, eq, isNull } from "drizzle-orm";
import { nativeRunFinalizations, type Db } from "@paperclipai/db";
import { HttpError } from "../../errors.js";
import { isStorageUnavailableError, recordedStorageFailureDiagnostics } from "../../storage/storage-unavailable.js";

const LOCAL_FILE_FAILED = /^(?:ENOSPC|EDQUOT|EROFS|EACCES|EPERM|EIO|EMFILE|ENFILE|ENOMEM)$/, DATABASE_FAILED = /^CONNECT(?:ION)?_/;
/** This server's own disk is full or fails, or it has no memory or no file handles left. Or its database failed. */
function ownTrouble(error: unknown): boolean {
  for (let cause = error, depth = 0; cause instanceof Error && depth < 6; cause = cause.cause, depth++) {
    const code = String((cause as { code?: unknown }).code);
    if (cause instanceof DrizzleQueryError || cause.name === "PostgresError" || LOCAL_FILE_FAILED.test(code) || DATABASE_FAILED.test(code)) return true;
  }
  return false;
}

/** `away`: the storage gave no answer, or too slowly, or this server couldn't take it in. `refused`: it answered, and refuses for now. Neither says anything against the save.
 * `gone`: everything else. There is no such file, or not the one that was saved, or nobody can open it, whatever the reason: every start
 * after this one would end the same way. So a reason that nobody has thought of yet ends in a new conversation, and not in a task that never answers. */
export function unreadSave(error: unknown): "away" | "refused" | "gone" {
  if (isStorageUnavailableError(error) || ownTrouble(error) || error instanceof Error && /^native_harness_storage_(?:download_stalled|restore_deadline_exceeded)$/.test(error.message)) return "away";
  return !(error instanceof HttpError) && recordedStorageFailureDiagnostics(error) ? "refused" : "gone";
}

/** Writes into the start that it found the save gone, before it ends. Whoever asks later whether the next start may take the same
 * conversation reads this, and not the words of the error (pre-turn-session.ts). */
export async function noteSaveLost(db: Db, run: { companyId: string; runId: string }): Promise<void> {
  await db.update(nativeRunFinalizations).set({ failureDetail: { savedConversationUnread: "lost" }, updatedAt: new Date() }).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.runId), eq(nativeRunFinalizations.phase, "observed"),
    eq(nativeRunFinalizations.attempt, 0), isNull(nativeRunFinalizations.resultId)));
}
