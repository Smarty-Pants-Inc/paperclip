import { agents, companies, heartbeatRuns, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, notInArray, sql } from "drizzle-orm";
import { maxConcurrentRunsSql } from "./timer-policy.js";

export class AgentRunSlotsFull extends Error {
  constructor(readonly agentId: string, readonly running: number, readonly limit: number) {
    super("The agent already runs as many runs at once as it allows.");
    this.name = "AgentRunSlotsFull";
  }
}

export class ServerRunSlotsFull extends Error {}

export function serverRunLimit(): number | null {
  const value = process.env.PAPERCLIP_SERVER_MAX_RUNNING_RUNS;
  if (value === undefined) return null;
  const limit = Number(value);
  if (/[^0-9]/.test(value) || !Number.isSafeInteger(limit) || limit < 1)
    throw new Error("PAPERCLIP_SERVER_MAX_RUNNING_RUNS must be a positive safe decimal integer or unset.");
  if (process.env.HEARTBEAT_SCHEDULER_ENABLED === "false")
    throw new Error("PAPERCLIP_SERVER_MAX_RUNNING_RUNS requires the heartbeat scheduler; enable it or unset the limit.");
  return limit;
}

export function serverRunHasRoomSql(limit: number) {
  // Use company/status probes and stop counting at the server limit.
  return sql<boolean>`(select count(*) < ${limit}::bigint from (
    select 1 from ${companies} cross join lateral (
      select 1 from ${heartbeatRuns}
      where ${heartbeatRuns.companyId} = ${companies.id} and ${heartbeatRuns.status} = 'running'
      limit ${limit}::bigint
    ) as company_running limit ${limit}::bigint
  ) as server_running)`;
}

export async function serverRunAtCapacity(db: Pick<Db, "execute">): Promise<boolean> {
  const limit = serverRunLimit();
  if (limit === null) return false;
  const [row] = await db.execute<{ at_capacity: boolean }>(sql`select not ${serverRunHasRoomSql(limit)} as at_capacity`);
  return row.at_capacity;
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
  if (serverRunLimit() === null) return;
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
  // A separate READ COMMITTED statement sees claims committed while we waited.
  if (await serverRunAtCapacity(tx)) throw new ServerRunSlotsFull("The server has no free run slots.");
}
