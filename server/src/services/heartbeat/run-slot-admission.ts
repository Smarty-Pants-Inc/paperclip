import { agents, heartbeatRuns, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, notInArray, sql } from "drizzle-orm";
import { serverRunLimit } from "../../server-run-capacity-config.js";
import { maxConcurrentRunsSql } from "./timer-policy.js";

export { serverRunLimit };

export class AgentRunSlotsFull extends Error {
  constructor(readonly agentId: string, readonly running: number, readonly limit: number) {
    super("The agent already runs as many runs at once as it allows.");
    this.name = "AgentRunSlotsFull";
  }
}

export class ServerRunSlotsFull extends Error {
  constructor(readonly running: number, readonly limit: number) {
    super("The server is at its queued run admission limit.");
    this.name = "ServerRunSlotsFull";
  }
}

export async function countServerRunningRuns(db: Pick<Db, "select">): Promise<number> {
  // Keep 'running' literal so the planner can use the live-run partial index.
  const [row] = await db.select({ count: sql<string>`count(*)` }).from(heartbeatRuns)
    .where(sql`${heartbeatRuns.status} = 'running'`);
  return Number(row.count);
}

type ClaimingRun = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "retryOfRunId" | "contextSnapshot">;

export async function assertAgentRunSlotFree(tx: Pick<Db, "select" | "execute">, run: ClaimingRun) {
  const previousRunId = (run.contextSnapshot as Record<string, unknown> | null)?.previousRunId;
  const replaced = [run.id, run.retryOfRunId, typeof previousRunId === "string" ? previousRunId : null]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id));
  const [running] = await tx.select({ count: sql<number>`count(*)::int` }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.status, "running"),
    notInArray(heartbeatRuns.id, replaced)));
  const [agent] = await tx.select({ limit: maxConcurrentRunsSql() }).from(agents)
    .where(and(eq(agents.id, run.agentId), eq(agents.companyId, run.companyId)));
  if (!agent) return;
  const count = Number(running?.count ?? 0);
  const limit = Number(agent.limit);
  if (count >= limit) throw new AgentRunSlotsFull(run.agentId, count, limit);

  const serverLimit = serverRunLimit();
  if (serverLimit === null) return;
  // The two-key namespace is separate from the per-agent bigint locks.
  await tx.execute(sql`select pg_advisory_xact_lock(hashtext('paperclip:server-run-slots'), 0)`);
  // A separate READ COMMITTED statement sees any claim that committed while we waited.
  const serverRunning = await countServerRunningRuns(tx);
  if (serverRunning >= serverLimit) throw new ServerRunSlotsFull(serverRunning, serverLimit);
}
