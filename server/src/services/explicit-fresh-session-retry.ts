import { and, eq } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";

type RetrySource = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "contextSnapshot" | "sessionIdAfter">;

/** A fresh-start choice is spent at startup, not at native session selection. */
export async function shouldKeepExplicitFreshSessionForRetry(db: Db, run: RetrySource): Promise<boolean> {
  if (run.contextSnapshot?.explicitFreshSession !== true || run.sessionIdAfter) return false;
  const [started] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.agentId, run.agentId),
    eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "session.started"),
  )).limit(1);
  return !started;
}
