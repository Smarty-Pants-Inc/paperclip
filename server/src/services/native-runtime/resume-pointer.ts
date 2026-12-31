import { and, eq, sql } from "drizzle-orm";
import { agentTaskSessions, type Db, type heartbeatRuns } from "@paperclipai/db";
import type { KeptPiCrash } from "./native-terminal-hold.js";

export type ResumePointer = Pick<typeof agentTaskSessions.$inferSelect, "id" | "adapterType" | "taskKey" | "lastRunId">;

/** Only after the cancelled opening and its fresh successor committed together. */
export class SessionResetContinued extends Error {}

/** Caller holds issue → run. SHARE conflicts with both Reset's DELETE and a change of
 * writer, through the reservation commit. The thread itself can outlive either one. */
export async function resumePointerState(tx: Pick<Db, "select">, run: typeof heartbeatRuns.$inferSelect,
  crash: KeptPiCrash | null) {
  const pin = run.runnerProfileJson?.nativeResumePointer as (ResumePointer & { sessionId: string }) | undefined;
  // Runs admitted before the pin may still name the conversation: a crash
  // carries the writer; a step back (including store recovery) can open an
  // older save. The pre-turn retry also checks its own writer and chain.
  const back = run.runnerProfileJson?.lastSavedTurn as { schema?: string } | undefined;
  const retry = run.contextSnapshot?.preTurnRetrySession as { receivingRunId?: string; sessionId?: string } | undefined;
  const kept = (back?.schema === "paperclip.last-saved-turn.v1" && !!run.runnerProfileJson?.sessionCheckpoint) ||
    (retry?.receivingRunId === run.id && retry.sessionId === run.nativeSessionId);
  const taskKey = pin?.taskKey ?? crash?.issueId ?? (kept ? run.nativeIssueId : null);
  if (!taskKey) return "unbound";
  const [row] = await tx.select({ id: agentTaskSessions.id, lastRunId: agentTaskSessions.lastRunId,
    sessionId: sql<string | null>`${agentTaskSessions.sessionParamsJson}->>'sessionId'` })
    .from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, run.companyId), eq(agentTaskSessions.agentId, run.agentId),
      eq(agentTaskSessions.adapterType, pin?.adapterType ?? "paperclip_runner"), eq(agentTaskSessions.taskKey, taskKey))).for("share");
  // A capabilities event can already have put an empty stub in place of the deleted row.
  if (!row || (!row.lastRunId && !row.sessionId && row.id !== pin?.id)) return "reset";
  if (row.sessionId !== run.nativeSessionId
    || (pin && (row.id !== pin.id || row.lastRunId !== pin.lastRunId || row.sessionId !== pin.sessionId))
    || (crash && (row.lastRunId !== crash.sourceRunId || row.sessionId !== crash.nativeSessionId))) return "changed";
  return "current";
}
