// Fork: whether a session itself replaced the conversation that its stored copy holds.
import { and, desc, eq, isNotNull, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";

/**
 * A replacement opens a new provider conversation in the same native session. Until that one is first saved, the copy
 * of the conversation before it stays `current` in the store, and the next start downloads it again. It then says
 * nothing against the new conversation.
 *
 * The Runner's committed `session.started` receipt proves the replacement, on every controller: `current` is the last
 * conversation this session started, and it started after the copy was completed. A conversation without that receipt is
 * foreign, and one the session has replaced since is stale: both answers are no.
 */
export async function sessionReplacedConversation(db: Db, session: { companyId: string; agentId: string; nativeSessionId: string },
  copy: { completedAt: string }, current: Record<string, unknown>): Promise<boolean> {
  const [started] = await db.select({ at: heartbeatRunEvents.createdAt, conversation: sql<string | null>`coalesce(
      ${heartbeatRunEvents.payload}#>>'{prpEvent,payload,driverSessionId}', ${heartbeatRunEvents.payload}#>>'{prpEvent,payload,providerSessionId}')` })
    .from(heartbeatRunEvents).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId)).where(and(
      eq(heartbeatRunEvents.companyId, session.companyId), eq(heartbeatRuns.companyId, session.companyId),
      eq(heartbeatRuns.agentId, session.agentId), eq(heartbeatRuns.nativeSessionId, session.nativeSessionId),
      eq(heartbeatRunEvents.eventType, "session.started"), isNotNull(heartbeatRunEvents.sourceEventId)))
    .orderBy(desc(heartbeatRunEvents.createdAt), desc(heartbeatRunEvents.seq)).limit(1);
  return !!started?.conversation && started.conversation === current.providerSessionId && started.at > new Date(copy.completedAt);
}
