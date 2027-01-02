/**
 * Fork: the mark `config.repeatableWrites: true` on a connection, and what it lets the gateway do.
 *
 * A person vouches that a double entry does no harm there. So a write that failed or got no clear answer goes out again when the
 * agent asks for it again. The gateway never repeats one by itself: the same request, delivered twice, still goes out once.
 */
import { and, desc, eq, inArray, ne, sql } from "drizzle-orm";
import { activityLog, toolConnections, toolInvocations, type Db } from "@paperclipai/db";
import { refusedByOwnRule } from "./tool-failed-replay.fork.js";
import { hashToolValue } from "./tool-content-guards.js";

export const REPEATABLE_WRITES_SET = "tool_connection.repeatable_writes_set";
export const REPEATABLE_WRITES_REMOVED = "tool_connection.repeatable_writes_removed";
export const REPEATABLE_WRITES_RESTORED = "tool_connection.repeatable_writes_restored";

type Connection = Pick<typeof toolConnections.$inferSelect, "id" | "companyId" | "config">;
type Invocation = typeof toolInvocations.$inferSelect;

/**
 * Does the mark count? The setting alone proves nothing: before this check existed, whoever may configure a connection could
 * write it. The server's own line in the activity log, saved together with the mark, says that a person set it.
 */
export async function writesAreRepeatable(db: Pick<Db, "select">, connection: Connection | null | undefined): Promise<boolean> {
  if (connection?.config?.repeatableWrites !== true) return false;
  const [last] = await db.select({ action: activityLog.action }).from(activityLog).where(and(
    eq(activityLog.companyId, connection.companyId), eq(activityLog.entityType, "tool_connection"), eq(activityLog.entityId, connection.id),
    inArray(activityLog.action, [REPEATABLE_WRITES_SET, REPEATABLE_WRITES_REMOVED, REPEATABLE_WRITES_RESTORED]),
    // A plugin may write lines of any name.
    ne(activityLog.actorType, "plugin"),
  )).orderBy(desc(activityLog.createdAt)).limit(1);
  return last !== undefined && last.action !== REPEATABLE_WRITES_REMOVED;
}

/** So often one exact call may go out in a run. After that the agent reads that it failed and was not sent again. */
export const MOST_SENDS = 10;

/** The requests that have sent this call, by the hash of the id each came with. */
function requestsOf(call: Pick<Invocation, "policyExplanation">): string[] {
  const saved = call.policyExplanation?.agentRequests;
  return Array.isArray(saved) ? saved.filter((hash): hash is string => typeof hash === "string") : [];
}

/** Saved with a call when it starts: which request of the agent sends it. A full list stays as it is, and lets no more repeats through. */
export const withAgentRequest = (requestId: string) => sql<Record<string, unknown>>`case
  when jsonb_array_length(coalesce(${toolInvocations.policyExplanation}->'agentRequests', '[]'::jsonb)) >= ${MOST_SENDS}::int then ${toolInvocations.policyExplanation}
  else jsonb_set(coalesce(${toolInvocations.policyExplanation}, '{}'::jsonb), '{agentRequests}',
    coalesce(${toolInvocations.policyExplanation}->'agentRequests', '[]'::jsonb) || to_jsonb(${hashToolValue(requestId)}::text)) end`;

/** Ended without a success. A call that has not ended may still be running, and a call that went through is answered from its result. */
const ENDED_WITHOUT_SUCCESS = ["failed", "timed_out", "rate_limited", "denied"];

/**
 * One of two competing requests gets the call. Unmarked connections only retry unsent calls.
 * A marked write always needs a fresh request, even after a failure opening the session.
 */
export async function claimRepeatedWrite(db: Db, earlier: Invocation, requestId: string | undefined,
  policyDecision: Invocation["policyDecision"], { unsent, write }: { unsent: boolean; write: boolean }) {
  const refused = { claimed: false, call: earlier };
  if (!ENDED_WITHOUT_SUCCESS.includes(earlier.status) || earlier.approvalState !== "not_required") return refused;
  const requests = requestsOf(earlier);
  const fresh = Boolean(requestId && requests.length < MOST_SENDS && !requests.includes(hashToolValue(requestId))
    && (requests.length > 0 || refusedByOwnRule(earlier)));
  if (!unsent && !fresh) return refused;
  let marked = false;
  if (write && earlier.connectionId) {
    const [connection] = await db.select({ id: toolConnections.id, companyId: toolConnections.companyId, config: toolConnections.config })
      .from(toolConnections).where(and(eq(toolConnections.id, earlier.connectionId), eq(toolConnections.companyId, earlier.companyId)));
    marked = await writesAreRepeatable(db, connection);
  }
  if (!(marked ? fresh : unsent)) return refused;
  const [claimed] = await db.update(toolInvocations)
    .set({ status: "authorized", policyDecision, errorCode: null, errorMessage: null, completedAt: null, updatedAt: new Date() })
    .where(and(eq(toolInvocations.id, earlier.id), eq(toolInvocations.companyId, earlier.companyId), eq(toolInvocations.status, earlier.status),
      // Another request may have sent it since this one looked, and have ended the same way.
      sql`${toolInvocations.errorCode} is not distinct from ${earlier.errorCode}`,
      sql`${toolInvocations.errorMessage} is not distinct from ${earlier.errorMessage}`,
      sql`coalesce(${toolInvocations.policyExplanation}->'agentRequests', '[]'::jsonb) = ${JSON.stringify(requests)}::jsonb`)).returning();
  if (claimed) return { claimed: true, call: claimed };
  const [now] = await db.select().from(toolInvocations)
    .where(and(eq(toolInvocations.id, earlier.id), eq(toolInvocations.companyId, earlier.companyId)));
  return { claimed: false, call: now ?? earlier };
}
