import { eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { stampReadTrackedRun } from "../../services/managed-ai-session-personal-use.js";

/**
 * Ours. A run as this release runs it on a Runner: stamped at its first claim (stampReadTrackedRun, as the claim does)
 * and running a native session of its own, whose id it returns with its agent for the session decision. A run that
 * already runs a session keeps it. For decisions whose cases are about something else than the session's lineage.
 */
export async function trackedNativeSession(db: Db, runId: string): Promise<{ agentId?: string; nativeSessionId?: string }> {
  const [run] = await db.update(heartbeatRuns)
    .set({ nativeSessionId: sql`coalesce(${heartbeatRuns.nativeSessionId}, gen_random_uuid())` })
    .where(eq(heartbeatRuns.id, runId))
    .returning({ companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, nativeSessionId: heartbeatRuns.nativeSessionId });
  if (!run?.nativeSessionId) return {};
  await stampReadTrackedRun(db, { companyId: run.companyId, runId });
  return { agentId: run.agentId, nativeSessionId: run.nativeSessionId };
}
