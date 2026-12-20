import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns } from "@paperclipai/db";
import { createHeartbeatAgentStatus } from "../services/heartbeat/agent-status.js";
import { meterDatabaseStatements } from "./helpers/database-statement-meter.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

describeEmbeddedPostgres("settledAgentWorkCondition live-run membership", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let statements: ReturnType<typeof meterDatabaseStatements>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("agent-status-live-runs-array-");
    db = createDb(temporary.connectionString);
    statements = meterDatabaseStatements(db, temporary.connectionString);
  }, 90_000);

  afterAll(async () => {
    statements?.uninstall();
    await db?.$client.end({ timeout: 1 }).catch(() => {});
    await temporary?.cleanup();
  });

  async function seedCompany() {
    const companyId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: `Live runs ${companyId}`,
      issuePrefix: `LR${companyId.replaceAll("-", "").slice(0, 8).toUpperCase()}`,
    });
    return companyId;
  }

  it("uses one reconciliation statement text for every non-empty live-run count and settles the same agents", async () => {
    const statuses = createHeartbeatAgentStatus(db);
    const old = new Date(Date.now() - 10 * 60_000);
    const observed: Array<{ count: number; sql: string; parameters: number }> = [];

    for (const count of [0, 1, 3, 7]) {
      const companyId = await seedCompany();
      const [stranded] = await db.insert(agents).values({
        companyId,
        name: "Stranded",
        adapterType: "process",
        status: "running",
        lifecycleState: "ready",
        updatedAt: old,
      }).returning();
      await db.insert(heartbeatRuns).values({
        companyId,
        agentId: stranded.id,
        status: "succeeded",
        startedAt: old,
        finishedAt: old,
        costAccountingPending: false,
      });
      const [carrier] = await db.insert(agents).values({
        companyId,
        name: "Carrier",
        adapterType: "process",
        status: "idle",
        lifecycleState: "ready",
        updatedAt: old,
      }).returning();
      const carrierRuns = await db.insert(heartbeatRuns).values(
        Array.from({ length: 7 }, () => ({
          companyId,
          agentId: carrier.id,
          status: "succeeded" as const,
          startedAt: old,
          finishedAt: old,
          costAccountingPending: false,
        })),
      ).returning({ id: heartbeatRuns.id });
      const liveRunIds = carrierRuns.slice(0, count).map((run) => run.id);

      statements.startLog();
      const reconciled = await statuses.reconcileStrandedAgentStatuses(() => new Set(liveRunIds), { companyId });
      const log = statements.stopLog();

      const reconciliationQueries = log.filter((entry) =>
        entry.sql.includes("agent_instruction_working_copies")
        && entry.sql.includes("FROM heartbeat_runs r"));
      expect(reconciliationQueries.length).toBeGreaterThan(0);
      const candidateQuery = reconciliationQueries.find((entry) =>
        /order by/i.test(entry.sql) && /\blimit\b/i.test(entry.sql));
      expect(candidateQuery).toBeDefined();
      observed.push({ count, sql: candidateQuery!.sql, parameters: candidateQuery!.parameters });

      expect(reconciled).toEqual([stranded.id]);
      const [settled] = await db.select({ status: agents.status }).from(agents).where(eq(agents.id, stranded.id));
      expect(settled?.status).toBe("idle");
    }

    const nonEmpty = observed.filter((entry) => entry.count > 0);
    expect(new Set(nonEmpty.map((entry) => entry.sql)).size).toBe(1);
    expect(new Set(nonEmpty.map((entry) => entry.parameters)).size).toBe(1);
    expect(nonEmpty[0]!.sql).toMatch(/r\.id = any\(\$\d+::uuid\[\]\)/i);
    expect(nonEmpty[0]!.sql).not.toMatch(/r\.id in \(/i);
  }, 90_000);

  it("keeps an agent unsettled while any run in its live-run array matches, and settles it when empty", async () => {
    const statuses = createHeartbeatAgentStatus(db);
    const old = new Date(Date.now() - 10 * 60_000);

    for (const count of [0, 1, 3, 7]) {
      const companyId = await seedCompany();
      const [held] = await db.insert(agents).values({
        companyId,
        name: "Held",
        adapterType: "process",
        status: "running",
        lifecycleState: "ready",
        updatedAt: old,
      }).returning();
      const [run] = await db.insert(heartbeatRuns).values({
        companyId,
        agentId: held.id,
        status: "succeeded",
        startedAt: old,
        finishedAt: old,
        costAccountingPending: false,
      }).returning({ id: heartbeatRuns.id });

      const liveRunIds = count === 0
        ? []
        : [...Array.from({ length: count - 1 }, () => randomUUID()), run.id];

      const reconciled = await statuses.reconcileStrandedAgentStatuses(() => new Set(liveRunIds), { companyId });
      expect(reconciled).toEqual(count === 0 ? [held.id] : []);
      const [current] = await db.select({ status: agents.status }).from(agents).where(eq(agents.id, held.id));
      expect(current?.status).toBe(count === 0 ? "idle" : "running");
    }
  }, 90_000);
});
