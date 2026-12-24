import { and, desc, eq, lt, or, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { PREDECESSOR_WAIT_ENDED } from "../native-local-process-stop.js";
import { NATIVE_PROVIDER_STATE_UNSAVED_KEY } from "./native-session-resume.js";

/** Fork: what the person reads beside the "New session" line. Written as every reason is: it stands inside a sentence of the page. */
export const UNSAVED_LAST_TURN_REASON = "your last turn could not be saved, so this answer comes in a new conversation";
/** Fork: the same for the agent, so that it does not doubt what it reads. */
export const UNSAVED_LAST_TURN_HANDOFF = "Why this conversation is new: the last turn of the one before could not be saved. The person has been told so. "
  + "The task and its files are the same; the history below is what is left of that conversation.";
/** Fork: the server tried the saved conversation, could not go on in it, and began this one (SERVER_RESET_REASON for the person). */
export const NOT_CONTINUED_HANDOFF = "Why this conversation is new: the saved one could not be continued. The person has been told so. "
  + "The task and its files are the same; the history below is what is left of that conversation.";

/** Whether the run of this task before `before` ended because the last turn could not be saved, or is itself that turn. */
export async function lastTurnWasNotSaved(db: Db, input: { companyId: string; agentId: string; issueId: string; before: Date }): Promise<boolean> {
  const [run] = await db.select({ id: heartbeatRuns.id, unsaved: sql<unknown>`${heartbeatRuns.runnerProfileJson} -> ${NATIVE_PROVIDER_STATE_UNSAVED_KEY}` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      or(eq(heartbeatRuns.issueId, input.issueId), eq(heartbeatRuns.nativeIssueId, input.issueId)), lt(heartbeatRuns.createdAt, input.before)))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(1);
  if (!run) return false;
  if (run.unsaved) return true;
  const [waited] = await db.select({ outcome: sql<string | null>`${heartbeatRunEvents.payload} ->> 'outcome'` }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, PREDECESSOR_WAIT_ENDED))).limit(1);
  return waited?.outcome === "not_saved";
}
