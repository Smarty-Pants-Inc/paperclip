// test-budget:allow-standalone-db: fork-only caught RED; upstream lifecycle suite must stay unchanged
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { createAgentLifecycle } from "../../../services/agent-lifecycle.js";
import { appendHeartbeatRunEvent } from "../../../services/heartbeat-run-events.js";

// Permanently deleting a terminated agent must not erase its saved run history: the runs and their events are the
// record of what the agent did. The purge refuses, like it does for cost and case history, before anything is deleted.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("purging an agent with saved run history", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("agent-run-history-purge-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function terminatedAgent(withRun: boolean) {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Run history", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Past worker", status: "terminated", lifecycleState: "terminated" });
    if (!withRun) return { companyId, agentId };
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded" }).returning();
    await appendHeartbeatRunEvent(db, { companyId, agentId, runId: run!.id, eventType: "lifecycle", stream: "system", level: "info", message: "kept" });
    return { companyId, agentId, runId: run!.id };
  }

  it("refuses, and the runs, their events and the agent survive", async () => {
    const f = await terminatedAgent(true);
    await expect(createAgentLifecycle(db).purgeAgent(f.agentId)).rejects.toMatchObject({ status: 409,
      details: { code: "agent_run_history_retained" } });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId!))).toHaveLength(1);
    expect(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId!))).not.toHaveLength(0);
    expect(await db.select().from(agents).where(eq(agents.id, f.agentId))).toMatchObject([{ lifecycleState: "terminated" }]);
  });

  it("still purges a terminated agent that never ran", async () => {
    const f = await terminatedAgent(false);
    await createAgentLifecycle(db).purgeAgent(f.agentId);
    expect(await db.select().from(agents).where(eq(agents.id, f.agentId))).toHaveLength(0);
  });
});
