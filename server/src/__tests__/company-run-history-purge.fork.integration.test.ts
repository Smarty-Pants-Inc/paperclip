// test-budget:allow-standalone-db: fork-only caught RED; the upstream company-deletion suite must stay unchanged
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, chatEndpoints, companies, costEvents, createDb, heartbeatRunEvents, heartbeatRuns, toolApplications, toolConnections, type Db,
} from "@paperclipai/db";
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

  // A writer that has inserted a run and not yet committed holds a lock on the company row through the run's foreign key. The
  // deletion's claim waits for it, then sees the run and refuses: there is no window after the claim for a first run (see
  // fork-company-delete-first-run-fence.test.ts). Waiting is detected from the database.
  it("waits for a writer whose run is not committed yet, then refuses and keeps the run", async () => {
    const f = await company(false, true);
    const runId = randomUUID();
    let release!: () => void;
    const committed = new Promise<void>(resolve => { release = resolve; });
    const writer = db.transaction(async tx => {
      await tx.execute(sql`select id from agents where company_id = ${f.companyId} for update`);
      await tx.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "queued" });
      await committed;
    });
    // Let the writer take its lock before the deletion starts.
    for (;;) {
      const [held] = await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_locks l join pg_class c on c.oid = l.relation
        where c.relname = 'agents' and l.mode = 'RowShareLock' and l.granted and l.pid <> pg_backend_pid()`);
      if (held && held.n > 0) break;
      await new Promise(resolve => setImmediate(resolve));
    }
    const deletion = deleteCompany(db, f.companyId).then(() => null, (error: unknown) => error);
    for (;;) {
      const [waiting] = await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
        where wait_event_type = 'Lock' and datname = current_database()`);
      if (waiting && waiting.n > 0) break;
      await new Promise(resolve => setImmediate(resolve));
    }
    release();
    await writer;
    expect(await deletion).toMatchObject({ status: 409, details: { code: "company_run_history_retained" } });
    expect(await db.select().from(companies).where(eq(companies.id, f.companyId))).toHaveLength(1);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toHaveLength(1);
  });

  // The same for a writer that holds an unrelated row of the company, creates a run for an agent of another company and
  // commits only when released: the claim waits for it through the run's company foreign key, sees the run and refuses, and the
  // run is never swept. The sweeps' own fail-closed refusals stay as a last guard behind the claim.
  it("waits for a writer that holds another row of the company and commits a run, then refuses and keeps it", async () => {
    const f = await company(false, true);
    // The writer's run names an agent of another company, so that insert does not lock the agents being terminated.
    const other = await company(false, true);
    const [event] = await db.insert(costEvents).values({ companyId: f.companyId, agentId: f.agentId, usageKind: "decision", provider: "anthropic",
      model: "claude", costCents: 1, occurredAt: new Date() }).returning();
    const runId = randomUUID();
    let release!: () => void;
    const committed = new Promise<void>(resolve => { release = resolve; });
    const writer = db.transaction(async tx => {
      await tx.execute(sql`select id from cost_events where id = ${event!.id} for update`);
      await tx.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: other.agentId, status: "queued" });
      await committed;
    });
    for (;;) {
      const [held] = await db.execute<{ n: number }>(sql`select count(*)::int as n from heartbeat_runs where id = ${runId}`);
      const [locked] = await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_locks l join pg_class c on c.oid = l.relation
        where c.relname = 'cost_events' and l.mode = 'RowShareLock' and l.granted and l.pid <> pg_backend_pid()`);
      if (held && locked && locked.n > 0) break;
      await new Promise(resolve => setImmediate(resolve));
    }
    const deletion = deleteCompany(db, f.companyId).then(() => null, (error: unknown) => error);
    for (;;) {
      const [waiting] = await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
        where wait_event_type = 'Lock' and datname = current_database()`);
      if (waiting && waiting.n > 0) break;
      await new Promise(resolve => setImmediate(resolve));
    }
    release();
    await writer;
    expect(await deletion).toMatchObject({ status: 409, details: { code: "company_run_history_retained" } });
    expect(await db.select().from(companies).where(eq(companies.id, f.companyId))).toHaveLength(1);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toHaveLength(1);
  });

  // The refusal comes before anything else, the retirement of the company's Photon endpoints included. With an endpoint and no
  // retirement owner registered, the Photon step would answer `photon_retirement_pending`: the run-history refusal must win.
  it("refuses before the company's Photon endpoints are touched", async () => {
    const f = await company(true);
    const [app] = await db.insert(toolApplications).values({ companyId: f.companyId, name: "Photon", type: "chat" }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId: f.companyId, applicationId: app!.id, uid: randomUUID(), name: "Photon", transport: "chat_sdk", connectionPurpose: "channel",
    }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({
      companyId: f.companyId, connectionId: connection!.id, provider: "imessage-photon", publicId: randomUUID(), assignedAgentId: f.agentId,
    }).returning();
    await expect(deleteCompany(db, f.companyId)).rejects.toMatchObject({ status: 409, details: { code: "company_run_history_retained" } });
    expect(await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, endpoint!.id))).toEqual([endpoint]);
    expect(await db.select().from(toolConnections).where(eq(toolConnections.id, connection!.id))).toHaveLength(1);
  });

  it("still deletes a company that never ran", async () => {
    const f = await company(false, true);
    expect(await deleteCompany(db, f.companyId)).toMatchObject({ id: f.companyId });
    expect(await db.select().from(companies).where(eq(companies.id, f.companyId))).toHaveLength(0);
  });
});
