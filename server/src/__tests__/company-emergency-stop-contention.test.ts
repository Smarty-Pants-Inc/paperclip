import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agentWakeupRequests, agents, companies, createDb } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { emergencyResumeCompany, emergencyStopCompany } from "../services/company-emergency-stop.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("Emergency STOP while agents write", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>;
  const actor = { actorType: "user" as const, actorId: "stop-user", agentId: null, runId: null };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-stop-contention-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => { await database?.cleanup(); });

  async function company(prefix: string) {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: `Stop ${prefix}`, issuePrefix: prefix, status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", adapterType: "codex_local", status: "active" });
    const [wake] = await db.insert(agentWakeupRequests)
      .values({ companyId, agentId, source: "on_demand", status: "queued" }).returning({ id: agentWakeupRequests.id });
    return { companyId, wakeId: wake!.id };
  }

  /** Holds a row the STOP needs, then writes something of the same company: the ordinary write that made the STOP a deadlock victim. */
  async function writeAcrossTheStop(companyId: string, wakeId: string, stop: () => Promise<unknown>) {
    let holding!: () => void;
    const held = new Promise<void>(resolve => { holding = resolve; });
    const writer = db.transaction(async tx => {
      await tx.update(agentWakeupRequests).set({ updatedAt: new Date() }).where(eq(agentWakeupRequests.id, wakeId));
      holding();
      await new Promise(resolve => setTimeout(resolve, 400));
      await tx.insert(activityLog).values({ companyId, actorType: "system", actorId: "writer", action: "test.write", entityType: "company", entityId: companyId });
    });
    await held;
    const [stopped, written] = await Promise.allSettled([stop(), writer]);
    return { stopped, written };
  }

  it("stops the company although the database gave the first try up for another write", async () => {
    const { companyId, wakeId } = await company("SCA");
    const { stopped, written } = await writeAcrossTheStop(companyId, wakeId,
      () => emergencyStopCompany(db, companyId, { reason: "worst hour", actor }));
    expect(stopped).toMatchObject({ status: "fulfilled", value: { emergencyStopped: true, stopReason: "worst hour" } });
    expect(written.status).toBe("fulfilled");
    const [row] = await db.select({ status: companies.status, pauseReason: companies.pauseReason }).from(companies).where(eq(companies.id, companyId));
    expect(row).toEqual({ status: "paused", pauseReason: "emergency_stop" });
    const [wake] = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(wake?.status).toBe("cancelled");
    // One press is one entry, however many tries it took.
    const entries = await db.select({ id: activityLog.id }).from(activityLog).where(sql`${activityLog.companyId} = ${companyId} and ${activityLog.action} = 'company.emergency_stopped'`);
    expect(entries).toHaveLength(1);
    expect(await emergencyResumeCompany(db, companyId, { actor })).toMatchObject({ emergencyStopped: false });
  }, 30_000);
});
