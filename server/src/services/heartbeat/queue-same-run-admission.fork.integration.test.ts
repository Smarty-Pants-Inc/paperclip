import type { Db } from "@paperclipai/db";
import { agents, authUsers, budgetRunAttempts, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies as callbacks } from "../../__tests__/helpers/heartbeat-queue.js";
import { budgetService } from "../budgets.js";
import { createHeartbeatQueue } from "./queue.js";

// Fork guard (same-run admission at an attempted-run cap): a capped agent's Send takes the last attempted-run slot. When the
// worker wait puts the SAME run back in line, admitting it again is the same attempt:
// it must launch, not be cancelled because its own earlier admission filled the cap.
// A different run at the cap is still refused. Real PostgreSQL, the real queue and
// budget service; only run execution is a stub.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("same-run admission at an attempted-run cap (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-queue-same-run-admission");
    db = createDb(database.connectionString, { maxConnections: 4 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
  });
  afterEach(() => vi.restoreAllMocks());

  it("launches a requeued run on its own last slot, and still refuses another run", async () => {
    const userId = "same-run-admission-owner";
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: "same-run-admission@paperclip.test",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    const [company] = await db.insert(companies).values({ name: "Cap", issuePrefix: "CAP", defaultResponsibleUserId: userId }).returning();
    await db.insert(companyMemberships).values({ companyId: company!.id, principalType: "user", principalId: userId,
      status: "active", membershipRole: "operator" });
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Capped", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {} }).returning();
    const budgets = budgetService(db);
    await budgets.upsertPolicy(company!.id, { scopeType: "agent", scopeId: agent!.id, metric: "attempted_runs",
      windowKind: "rolling_24h", amount: 1, hardStopEnabled: true }, "user-1");
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id, status: "queued",
      invocationSource: "on_demand", contextSnapshot: {} }).returning();

    const deps = callbacks(db);
    deps.getAgent.mockResolvedValue(agent!);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.budgets = budgets as unknown as typeof deps.budgets;
    const queue = createHeartbeatQueue(db, deps);
    const pass = async () => {
      await queue.startNextQueuedRunForAgent(agent!.id);
      await Promise.allSettled([...deps.activeRunExecutionPromises]);
    };

    // Send: the run takes the agent's only slot and launches.
    await pass();
    expect(deps.executeRun.mock.calls.map(([runId]) => runId)).toEqual([run!.id]);
    const attempts = async () => (await db.select().from(budgetRunAttempts).where(eq(budgetRunAttempts.companyId, company!.id)))
      .map((row) => `${row.heartbeatRunId}:${row.outcome}`);
    expect(await attempts()).toEqual([`${run!.id}:admitted`]);

    // The worker wait puts the same run back in line before it started.
    await db.update(heartbeatRuns).set({ status: "queued", startedAt: null }).where(eq(heartbeatRuns.id, run!.id));
    await pass();
    expect(deps.cancelRunInternal).not.toHaveBeenCalled();
    expect(deps.executeRun.mock.calls.map(([runId]) => runId)).toEqual([run!.id, run!.id]);
    expect(await attempts()).toEqual([`${run!.id}:admitted`]); // the same attempt, not a second one

    // Another run at the cap is still refused.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    const [other] = await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id, status: "queued",
      invocationSource: "on_demand", contextSnapshot: {} }).returning();
    await pass();
    expect(deps.executeRun.mock.calls.map(([runId]) => runId)).toEqual([run!.id, run!.id]);
    expect(deps.cancelRunInternal.mock.calls.map(([runId]) => runId)).toEqual([other!.id]);
  }, 120_000);
});
