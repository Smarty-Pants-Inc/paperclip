import { isUuidLike } from "@paperclipai/shared";
import { and, desc, eq, lt, or, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { PREDECESSOR_WAIT_ENDED } from "../native-local-process-stop.js";
import { isAbandonedPreparedRemoteWorkspace } from "../remote-workspace-abandoned-preparation.js";
import { hasVerifiedWorkspaceRepair } from "../workspace-recovery-receipt.js";
import { NATIVE_PROVIDER_STATE_INCOMPATIBLE, NATIVE_PROVIDER_STATE_UNSAVED_KEY } from "./native-session-resume.js";

/** Fork: what the person reads beside the "New session" line. Written as every reason is: it stands inside a sentence of the page. */
export const UNSAVED_LAST_TURN_REASON = "your last turn could not be saved, so this answer comes in a new conversation";
/** Fork: the same for the agent, so that it does not doubt what it reads. */
export const UNSAVED_LAST_TURN_HANDOFF = "Why this conversation is new: the last turn of the one before could not be saved. The person has been told so. "
  + "The task and its files are the same; the history below is what is left of that conversation.";
/** Fork: the server tried the saved conversation, could not go on in it, and began this one (SERVER_RESET_REASON for the person). */
export const NOT_CONTINUED_HANDOFF = "Why this conversation is new: the saved one could not be continued. The person has been told so. "
  + "The task and its files are the same; the history below is what is left of that conversation.";


/** Fork: the same two where the turn's files are gone with it: its folder never left the sandbox, and the answer comes in another one. */
export const UNSAVED_LAST_TURN_FILES_REASON = "your last turn and its files could not be saved, so this answer comes in a new conversation";
const UNSAVED_LAST_TURN_FILES_HANDOFF = "Why this conversation is new: the last turn of the one before could not be saved, and neither could its files. The person has been told so. "
  + "The task is the same; the history below is what is left of that conversation. A file it names may be missing or older: look at what is there before you go on.";

/** Fork: the files alone, for a run that may not know of the conversation before. They belong to the task, so this names no turn and no conversation. */
export const UNSAVED_FILES_HANDOFF = "Some of this task's files could not be saved. A file that the history names may be missing or older: look at what is there before you go on.";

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

/** The conversation is given up: its last turn is in no save and never will be. The next run begins a new one, whatever became of this one: it
 * may have no accepted result, or an older save of its own. Else such a run would be asked for ever. */
export async function giveUpConversation(db: Db, { companyId, issueId, runId }: { companyId: string; issueId: string; runId: string }): Promise<boolean> {
  const mark = { [NATIVE_PROVIDER_STATE_UNSAVED_KEY]: { code: NATIVE_PROVIDER_STATE_INCOMPATIBLE, reason: "saved_history_out_of_sight", recordedAt: new Date().toISOString() } };
  const rows = await db.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify(mark)}::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.nativeIssueId, issueId))).returning({ id: heartbeatRuns.id });
  return rows.length > 0;
}

/** A start that waited for this conversation holds it by a pin. When the conversation's last turn was found to be in no save meanwhile,
 * the start begins a new one, as the next message does, and says why. What waits for it comes along. */
export async function leaveUnsavedConversation(db: Db, run: { id: string; companyId: string; agentId: string; nativeSessionId: string | null }, context: Record<string, unknown>): Promise<boolean> {
  const pin = context.preTurnRetrySession as { receivingRunId?: unknown; lastRunId?: unknown } | null | undefined;
  if (!pin || pin.receivingRunId !== run.id || typeof pin.lastRunId !== "string" || !isUuidLike(pin.lastRunId) || run.nativeSessionId || context.requireSameSession) return false;
  const [unsaved] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.id, pin.lastRunId), sql`${heartbeatRuns.runnerProfileJson} ? ${NATIVE_PROVIDER_STATE_UNSAVED_KEY}`));
  if (!unsaved) return false;
  delete context.preTurnRetrySession;
  context.forceFreshSession = true;
  context.unsavedOwnerHandoffRunId = run.id;
  return true;
}
