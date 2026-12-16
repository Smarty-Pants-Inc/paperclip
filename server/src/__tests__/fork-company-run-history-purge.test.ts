// test-budget:allow-standalone-db: fork-only caught RED; the upstream company-deletion suite must stay unchanged
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { deleteCompany } from "../services/company-deletion.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";

// Permanently deleting a company erased every run and run event it held. The runs and their events are the record
// of what the company's agents did, so the deletion refuses first, before the agents are terminated or anything is
// removed. A company that never ran still deletes.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("deleting a company with saved run history", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("company-run-history-purge-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  // An idle agent cannot finish termination in this setup, so a refusal that comes first is visible: the deletion
  // reaches the run-history code, never the agent termination that follows it.
  async function company(withRun: boolean, terminated = false) {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Company run history", issuePrefix: `K${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "process",
      ...(terminated ? { status: "terminated", lifecycleState: "terminated" as const } : { status: "idle" }) });
    if (!withRun) return { companyId, agentId };
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded" }).returning();
    await appendHeartbeatRunEvent(db, { companyId, agentId, runId: run!.id, eventType: "lifecycle", stream: "system", level: "info", message: "kept" });
    return { companyId, agentId, runId: run!.id };
  }

  it("refuses before changing anything: the company, its agent (still idle), the run and its event stay", async () => {
    const f = await company(true);
    await expect(deleteCompany(db, f.companyId)).rejects.toMatchObject({ status: 409, details: { code: "company_run_history_retained" } });
    expect(await db.select().from(companies).where(eq(companies.id, f.companyId))).toHaveLength(1);
    expect(await db.select({ status: agents.status, lifecycleState: agents.lifecycleState }).from(agents).where(eq(agents.id, f.agentId)))
      .toMatchObject([{ status: "idle" }]);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId!))).toHaveLength(1);
    expect(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId!))).not.toHaveLength(0);
  });

  it("still deletes a company that never ran", async () => {
    const f = await company(false, true);
    expect(await deleteCompany(db, f.companyId)).toMatchObject({ id: f.companyId });
    expect(await db.select().from(companies).where(eq(companies.id, f.companyId))).toHaveLength(0);
  });
});
