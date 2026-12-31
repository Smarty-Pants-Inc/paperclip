import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agentWakeupRequests, agents, companies, createDb, heartbeatRuns } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { emergencyResumeCompany, emergencyStopCompany, getCompanyStopStatus } from "../services/company-emergency-stop.js";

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

  it("asks again for a turn whose cancellation the database gave up", async () => {
    const { companyId } = await company("SCC");
    const [agent] = await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, companyId));
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "running", contextSnapshot: {} });
    let asked = 0;
    await expect(emergencyStopCompany(db, companyId, { reason: null, actor }, { cancelRun: async id => {
      if (++asked === 1) throw Object.assign(new Error("deadlock detected"), { code: "40P01" });
      await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled" }).where(eq(heartbeatRuns.id, id));
    } })).resolves.toMatchObject({ emergencyStopped: true, activeRuns: 0 });
    expect(asked).toBe(2);
    const [run] = await db.select({ errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(run?.errorCode).toBe("cancelled");
  }, 30_000);

  it("isn't held up by writes that only refer to the company, and still ends the start one of them was making", async () => {
    const { companyId } = await company("SCB");
    const [agent] = await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, companyId));
    const runId = randomUUID(), cancelled: string[] = [];
    let written!: () => void;
    const inserted = new Promise<void>(resolve => { written = resolve; });
    // Admitted while the company was still at work, and not committed when the STOP is pressed.
    const start = db.transaction(async tx => {
      await tx.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "queued", contextSnapshot: {} });
      written();
      await new Promise(resolve => setTimeout(resolve, 1_500));
    });
    await inserted;
    const pressed = Date.now(), stop = emergencyStopCompany(db, companyId, { reason: null, actor }, { cancelRun: async id => {
      cancelled.push(id);
      await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, id));
    } });
    let stoppedAfter = 0;
    while (!stoppedAfter && Date.now() - pressed < 5_000) {
      const [row] = await db.select({ status: companies.status }).from(companies).where(eq(companies.id, companyId));
      if (row?.status === "paused") stoppedAfter = Date.now() - pressed;
      else await new Promise(resolve => setTimeout(resolve, 25));
    }
    expect(stoppedAfter).toBeGreaterThan(0);
    expect(stoppedAfter).toBeLessThan(1_200);
    await expect(stop).resolves.toMatchObject({ emergencyStopped: true, activeRuns: 0, queuedRuns: 0 });
    await start;
    expect(cancelled).toEqual([runId]);
  }, 30_000);

  it("keeps the page polling while a start is invisible even after the press returns", async () => {
    const { companyId } = await company("SCV");
    const [agent] = await db.select().from(agents).where(eq(agents.companyId, companyId));
    const runId = randomUUID();
    // The company FK lets the pause through but prevents the last check from proving the counts.
    const replies = await db.transaction(async tx => {
      await tx.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "queued", contextSnapshot: {} });
      const press = await emergencyStopCompany(db, companyId, { actor });
      const refresh = await getCompanyStopStatus(db, companyId);
      return [press, refresh];
    });
    await vi.waitFor(async () => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run?.status).toBe("cancelled");
    }, { timeout: 5_000 });
    for (const reply of replies) expect.soft(reply).toMatchObject({ emergencyStopped: true, verifiedStopped: false });
    expect((await getCompanyStopStatus(db, companyId)).verifiedStopped).toBe(true);
  }, 20_000);

  it("does not claim verification when the press returns before the final check starts", async () => {
    const { companyId, wakeId } = await company("SCW");
    const reply = await db.transaction(async tx => {
      await tx.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId)).for("update");
      return emergencyStopCompany(db, companyId, { actor });
    });
    await vi.waitFor(async () => {
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
      expect(wake?.status).toBe("cancelled");
    });
    expect(reply).toMatchObject({ emergencyStopped: true, verifiedStopped: false });
  }, 20_000);

  it("answers although others write without a gap, and still ends a start that was being written", async () => {
    const { companyId } = await company("SCD");
    const [agent] = await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, companyId));
    const runId = randomUUID(), cancelled: string[] = [], until = Date.now() + 20_000;
    let answered = false;
    const write = (work: (tx: Pick<typeof db, "insert">) => PromiseLike<unknown>) => db.transaction(async tx => {
      await work(tx);
      await new Promise(resolve => setTimeout(resolve, 300));
    });
    // Each write refers to the company and overlaps the next one, so there is no moment without one.
    const writers = Array.from({ length: 4 }, async (_, index) => {
      await new Promise(resolve => setTimeout(resolve, index * 75));
      while (!answered && Date.now() < until) await write(tx => tx.insert(activityLog)
        .values({ companyId, actorType: "system", actorId: "writer", action: "test.write", entityType: "company", entityId: companyId }));
    });
    await new Promise(resolve => setTimeout(resolve, 400));
    const start = write(tx => tx.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "queued", contextSnapshot: {} }));
    await new Promise(resolve => setTimeout(resolve, 100));
    const pressed = Date.now();
    await expect(emergencyStopCompany(db, companyId, { reason: null, actor }, { cancelRun: async id => {
      cancelled.push(id);
      await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, id));
    } })).resolves.toMatchObject({ emergencyStopped: true, activeRuns: 0 });
    // The press is answered after a few seconds at the latest; the last look goes on behind it.
    expect(Date.now() - pressed).toBeLessThan(6_000);
    await vi.waitFor(() => expect(cancelled).toEqual([runId]), { timeout: 9_000 });
    answered = true;
    await Promise.all([start, ...writers]);
  }, 40_000);

  it("leaves a turn alone that began after a Resume during its last look", async () => {
    const { companyId } = await company("SCG");
    const [agent] = await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, companyId));
    const runId = randomUUID(), cancelled: string[] = [];
    let finishWrite!: () => void, wrote!: () => void, looks = 0;
    const finish = new Promise<void>(resolve => { finishWrite = resolve; }), written = new Promise<void>(resolve => { wrote = resolve; });
    // A write that refers to the company and outlasts the STOP's wait, so that it looks without a lock.
    const writer = db.transaction(async tx => {
      await tx.insert(activityLog).values({ companyId, actorType: "system", actorId: "writer", action: "test.write", entityType: "company", entityId: companyId });
      wrote();
      await finish;
    });
    await written;
    const resumeAndWrite = async () => {
      finishWrite();
      await writer;
      await emergencyResumeCompany(db, companyId, { actor });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "queued", contextSnapshot: {} });
    };
    // Outside a transaction only the last look asks whether the STOP still stands, or for the turns at work by their id alone.
    // Whichever it asks first is answered, and then somebody resumes and writes.
    const slowed = new Proxy(db, { get(target, key) {
      if (key !== "select") return Reflect.get(target, key, target);
      return (fields: Record<string, unknown>) => {
        const builder = target.select(fields as { id: typeof heartbeatRuns.id });
        const names = Object.keys(fields ?? {}).join();
        const last = (names === "pauseReason,stoppedAt" || names === "id" && fields.id === heartbeatRuns.id) && finishable();
        return !last ? builder : { from: (table: typeof heartbeatRuns) => ({ where: async (condition: ReturnType<typeof eq>) => {
          const rows = await builder.from(table).where(condition);
          if (++looks === 1) await resumeAndWrite();
          return rows;
        } }) };
      };
    } });
    const pressed = Date.now(), finishable = () => Date.now() - pressed > 4_500;
    await emergencyStopCompany(slowed as typeof db, companyId, { reason: null, actor }, { cancelRun: async id => {
      cancelled.push(id);
      await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, id));
    } });
    // The press answers before the last look, which goes on behind it. Its last question comes after the Resume and the write.
    await expect.poll(() => looks, { timeout: 15_000 }).toBeGreaterThan(1);
    finishWrite();
    await new Promise(resolve => setTimeout(resolve, 500));
    expect(cancelled).toEqual([]);
    const [run] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(run?.status).toBe("queued");
  }, 40_000);

  it("leaves an agent alone whose company was resumed before he could be marked", async () => {
    const { companyId } = await company("SCF");
    const [agent] = await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, companyId));
    const running = (id: string) => db.insert(heartbeatRuns).values({ id, companyId, agentId: agent!.id, status: "running", contextSnapshot: {} });
    const before = randomUUID(), after = randomUUID();
    await db.update(agents).set({ lifecycleState: "ready" }).where(eq(agents.id, agent!.id));
    await running(before);
    // Somebody else holds the agent while the STOP goes through and is taken back.
    let letGo!: () => void, holding!: () => void;
    const release = new Promise<void>(resolve => { letGo = resolve; }), held = new Promise<void>(resolve => { holding = resolve; });
    const holder = db.transaction(async tx => {
      await tx.select().from(agents).where(eq(agents.id, agent!.id)).for("no key update");
      holding();
      await release;
    });
    await held;
    const stop = emergencyStopCompany(db, companyId, { reason: null, actor }, { cancelRun: async id => {
      await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, id));
    } });
    await expect.poll(async () => (await db.select({ status: companies.status }).from(companies).where(eq(companies.id, companyId)))[0]?.status,
      { timeout: 10_000, interval: 10 }).toBe("paused");
    await emergencyResumeCompany(db, companyId, { actor });
    await running(after);
    letGo();
    await Promise.all([holder, stop]);
    const [marked] = await db.select({ state: agents.lifecycleState, holds: agents.lifecycleHolds }).from(agents).where(eq(agents.id, agent!.id));
    expect(marked).toEqual({ state: "ready", holds: [] });
    const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect(Object.fromEntries(runs.map(({ id, status }) => [id, status]))).toEqual({ [before]: "cancelled", [after]: "running" });
  }, 40_000);

  it("stops the company at once while starts pour in that hold their request and then ask for the company", async () => {
    const { companyId } = await company("SCE");
    const [agent] = await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, companyId));
    const requests = await db.insert(agentWakeupRequests).values(Array.from({ length: 8 },
      () => ({ companyId, agentId: agent!.id, source: "on_demand" as const, status: "queued" }))).returning({ id: agentWakeupRequests.id });
    // As a dispatch does: its own request first, then a share of the company, which says whether the company is at work.
    let admitted = 0;
    const starts = requests.map(async ({ id }, index) => {
      await new Promise(resolve => setTimeout(resolve, index * 30));
      for (let open = true, until = Date.now() + 15_000; open && Date.now() < until;) {
        await db.transaction(async tx => {
          await tx.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)).for("update");
          await new Promise(resolve => setTimeout(resolve, 60));
          const [row] = await tx.select({ status: companies.status }).from(companies).where(eq(companies.id, companyId)).for("share");
          open = row?.status === "active";
          if (open) admitted += 1;
        }).catch(() => undefined); // One of the two can be given up by the database.
      }
    });
    await new Promise(resolve => setTimeout(resolve, 500));
    const pressed = Date.now(), stop = emergencyStopCompany(db, companyId, { reason: null, actor });
    let stoppedAfter = 0;
    while (!stoppedAfter && Date.now() - pressed < 15_000) {
      const [row] = await db.select({ status: companies.status }).from(companies).where(eq(companies.id, companyId));
      if (row?.status === "paused") stoppedAfter = Date.now() - pressed;
      else await new Promise(resolve => setTimeout(resolve, 20));
    }
    expect(admitted).toBeGreaterThan(8);
    expect(stoppedAfter).toBeGreaterThan(0);
    expect(stoppedAfter).toBeLessThan(900); // The database looks for a deadlock only after a second.
    await expect(stop).resolves.toMatchObject({ emergencyStopped: true });
    await Promise.all(starts);
    const left = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), ne(agentWakeupRequests.status, "cancelled")));
    expect(left).toEqual([]);
  }, 60_000);
});
