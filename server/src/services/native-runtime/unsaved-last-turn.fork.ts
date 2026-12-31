import { and, desc, eq, lt, or, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { PREDECESSOR_WAIT_ENDED } from "../native-local-process-stop.js";
import { isAbandonedPreparedRemoteWorkspace } from "../remote-workspace-abandoned-preparation.js";
import { hasVerifiedWorkspaceRepair } from "../workspace-recovery-receipt.js";
import { NATIVE_PROVIDER_STATE_UNSAVED_KEY } from "./native-session-resume.js";

/** Fork: what the person reads beside the "New session" line. Written as every reason is: it stands inside a sentence of the page. */
export const UNSAVED_LAST_TURN_REASON = "your last turn could not be saved, so this answer comes in a new conversation";
/** Fork: the same for the agent, so that it does not doubt what it reads. */
export const UNSAVED_LAST_TURN_HANDOFF = "Why this conversation is new: the last turn of the one before could not be saved. The person has been told so. "
  + "The task and its files are the same; the history below is what is left of that conversation.";


/** Fork: the same two where the turn's files are gone with it: its folder never left the sandbox, and the answer comes in another one. */
export const UNSAVED_LAST_TURN_FILES_REASON = "your last turn and its files could not be saved, so this answer comes in a new conversation";
const UNSAVED_LAST_TURN_FILES_HANDOFF = "Why this conversation is new: the last turn of the one before could not be saved, and neither could its files. The person has been told so. "
  + "The task is the same; the history below is what is left of that conversation. A file it names may be missing or older: look at what is there before you go on.";

/** What of the last turn could not be saved: the conversation, or its files as well. */
export type UnsavedLastTurn = "conversation" | "files";
export const unsavedLastTurnReason = (lost: UnsavedLastTurn) => lost === "files" ? UNSAVED_LAST_TURN_FILES_REASON : UNSAVED_LAST_TURN_REASON;
export const unsavedLastTurnHandoff = (lost: UnsavedLastTurn) => lost === "files" ? UNSAVED_LAST_TURN_FILES_HANDOFF : UNSAVED_LAST_TURN_HANDOFF;

// The export of the task's folder ended for good. A run that is still trying has another code.
const FOLDER_NEVER_SAVED = ["native_workspace_sync_out_retry_exhausted", "native_workspace_sync_out_unrecoverable"];
const STARTS = 20;

/**
 * What the last turn of this task before `before` could not save, or null. A start that ended before it opened a conversation changed
 * nothing of it, so the run before that one is asked.
 */
export async function lastTurnWasNotSaved(db: Db, input: { companyId: string; agentId: string; issueId: string; before: Date }): Promise<UnsavedLastTurn | null> {
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, conversation: heartbeatRuns.nativeSessionId,
    unsaved: sql<unknown>`${heartbeatRuns.runnerProfileJson} -> ${NATIVE_PROVIDER_STATE_UNSAVED_KEY}` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      or(eq(heartbeatRuns.issueId, input.issueId), eq(heartbeatRuns.nativeIssueId, input.issueId)), lt(heartbeatRuns.createdAt, input.before)))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(STARTS);
  for (const run of runs) {
    if (run.unsaved) return "conversation";
    const [waited] = await db.select({ outcome: sql<string | null>`${heartbeatRunEvents.payload} ->> 'outcome'` }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, PREDECESSOR_WAIT_ENDED))).limit(1);
    if (waited?.outcome === "not_saved") return "conversation";
    if (run.errorCode && FOLDER_NEVER_SAVED.includes(run.errorCode)) {
      const [whole] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, run.id)));
      // A folder that was given up needs no repair any more either, but its files are gone.
      return whole && (await isAbandonedPreparedRemoteWorkspace(db, whole) || !await hasVerifiedWorkspaceRepair(db, whole)) ? "files" : null;
    }
    if (run.status === "succeeded" || run.conversation) return null;
  }
  return null;
}
