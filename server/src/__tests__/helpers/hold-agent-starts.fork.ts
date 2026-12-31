import { sql } from "drizzle-orm";
import { onTestFinished } from "vitest";
import { createDb, type Db } from "@paperclipai/db";
import { agentDispatchLockKey, getRegisteredAgentDispatchDb, registerAgentDispatchDb } from "../../services/agent-start-lock.js";

const holding = new Map<string, () => Promise<void>>();
let before: Db | null = null;

/**
 * Keeps an agent's waiting runs in the line until the returned function is called, or the test ends.
 *
 * A busy agent did that for every run. It no longer does for what a person wrote on a task: that starts beyond the limit.
 * What still holds such a run is another server that is just looking at the agent, so this takes that server's place and
 * holds the agent's dispatch lock (services/agent-start-lock.ts) on a connection of its own. Only the start itself waits.
 * Saving, joining, promoting, refusing and stopping run as always, and so do the starts of every other agent.
 */
export async function holdAgentStarts(db: Db, agentId: string): Promise<() => Promise<void>> {
  const already = holding.get(agentId);
  if (already) return already;
  const { host, port, user, pass, database } = db.$client.options;
  const other = createDb(`postgres://${user}:${encodeURIComponent(String(pass))}@${host[0]}:${port[0]}/${database}`, { maxConnections: 1 });
  // Held by the session, not by an open transaction: some suites wait until nothing in the database is at work.
  await other.execute(sql`select pg_advisory_lock(hashtextextended(${agentDispatchLockKey(agentId)}, 0))`);
  if (holding.size === 0) before = getRegisteredAgentDispatchDb();
  registerAgentDispatchDb(db);
  const release = async () => {
    if (!holding.delete(agentId)) return;
    if (holding.size === 0) registerAgentDispatchDb(before);
    // The lock goes with its connection. The suite may have taken its database down already.
    await other.$client.end({ timeout: 1 }).catch(() => undefined);
  };
  holding.set(agentId, release);
  onTestFinished(release);
  return release;
}

/** Gives back the starts that `holdAgentStarts` holds, for a test that has only the agent at hand. */
export const releaseAgentStarts = async (agentId: string) => { await holding.get(agentId)?.(); };
