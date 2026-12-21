import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, heartbeatRuns, issues } from "@paperclipai/db";
import { conflict } from "../errors.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../services/delivery-work-notifications.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("queued run dispatch after a refused claim", () => {
  const ctx = useEmbeddedPostgres("queued-run-redrive-");
  const cleanups: Array<() => Promise<void>> = [];
  beforeEach(() => { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false"); });
  afterEach(async () => {
    try {
      for (const cleanup of cleanups.splice(0)) await cleanup();
      await ctx.db.execute(sql`truncate table ${companies} cascade`);
    } finally { vi.unstubAllEnvs(); }
  });

  async function queued() {
    const db = ctx.db;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Queued redrive");
    await db.insert(authUsers).values({ id: userId, name: "User", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), wakeupRequestId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Queued agent", role: "engineer",
      status: "idle", adapterType: "process", adapterConfig: { command: "true" },
      runtimeConfig: { heartbeat: { enabled: true, wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Queued work", status: "todo",
      assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(agentWakeupRequests).values({ id: wakeupRequestId, companyId, agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "queued",
      runId, requestedByActorType: "user", requestedByActorId: userId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId,
      invocationSource: "automation", triggerDetail: "system", status: "queued",
      wakeupRequestId, contextSnapshot: { issueId, wakeReason: "issue_commented" } });
    const state = async () => (await db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0];
    const monitor = () => {
      let signals = 0;
      const off = subscribeDeliveryWork(db, DELIVERY_QUEUES.queuedRunDispatch, () => { signals++; });
      cleanups.push(async () => off());
      return () => signals;
    };
    const start = async (heartbeat: ReturnType<typeof heartbeatService>) => {
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { errors.push(error); } });
      cleanups.push(async () => { await coordinator.stop(); await heartbeat.drainActiveRunExecutions(); });
      if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") {
        const starts = createRunStartHandover({ db, coordinator, canDispatch: () => true, crossProcessWork: true });
        registerRunStartHandover(starts);
        cleanups.unshift(async () => { await starts.stop(); registerRunStartHandover(null); });
        await starts.ready;
        await starts.begin();
        expect(starts.isReady()).toBe(true);
      }
      const worker = heartbeat.registerQueuedRunDispatchWork(coordinator, () => true);
      await worker.ready;
      if (errors.length) throw errors[0];
    };
    return { runId, state, monitor, start };
  }

  it.each([false, true])("a transient rejection starts the run without the liveness scan (shared: %s)", async shared => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared));
    if (shared) vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
    const f = await queued();
    let attempts = 0, starts = 0;
    const heartbeat = heartbeatService(ctx.db, {
      beforeChatControlRecoveryCheck: async ({ runId, stage }) => {
        if (runId === f.runId && stage === "claim" && ++attempts === 1) throw conflict("Claim temporarily refused");
      },
      beforeRunAttempt: async id => { if (id === f.runId) starts++; },
    });
    await f.start(heartbeat);
    expect(attempts).toBeGreaterThan(0);
    await waitForReal(() => expect(starts).toBe(1), { timeout: 4_000 });
    await heartbeat.drainActiveRunExecutions();
    expect(await f.state()).toMatchObject({ status: "succeeded", startedAt: expect.any(Date) });
    expect({ attempts, starts }).toEqual({ attempts: 2, starts: 1 });
  }, 20_000);

  it("reclaims a run released before starting, even without a shared controller", async () => {
    const f = await queued();
    let starts = 0, signals = () => 0;
    const heartbeat = heartbeatService(ctx.db, {
      beforeRunAttempt: async id => {
        if (id === f.runId && ++starts === 1) {
          signals = f.monitor();
          vi.stubEnv("PAPERCLIP_DATABASE_RESTORE_IN_PROGRESS", "true");
        }
      },
    });
    await f.start(heartbeat);
    await heartbeat.drainActiveRunExecutions();
    expect(starts).toBe(1);
    expect(await f.state()).toMatchObject({ status: "queued", startedAt: null });
    expect(signals()).toBeGreaterThan(0);
    vi.stubEnv("PAPERCLIP_DATABASE_RESTORE_IN_PROGRESS", "false");
    await waitForReal(() => expect(starts).toBe(2), { timeout: 4_000 });
    await heartbeat.drainActiveRunExecutions();
    expect(await f.state()).toMatchObject({ status: "succeeded", startedAt: expect.any(Date) });
  }, 20_000);

  it("a successful claim runs once even on a second drain", async () => {
    const f = await queued();
    let starts = 0, attempts = 0;
    const heartbeat = heartbeatService(ctx.db, {
      beforeChatControlRecoveryCheck: async ({ runId, stage }) => { if (runId === f.runId && stage === "claim") attempts++; },
      beforeRunAttempt: async id => { if (id === f.runId) starts++; },
    });
    await f.start(heartbeat);
    await heartbeat.drainActiveRunExecutions();
    await heartbeat.resumeQueuedRuns();
    expect({ attempts, starts }).toEqual({ attempts: 1, starts: 1 });
    expect(await f.state()).toMatchObject({ status: "succeeded", startedAt: expect.any(Date) });
  }, 20_000);

  it("a continuing refusal emits one dispatch signal, not a feedback loop", async () => {
    const f = await queued();
    let attempts = 0;
    const signals = f.monitor();
    const heartbeat = heartbeatService(ctx.db, {
      beforeChatControlRecoveryCheck: async ({ runId, stage }) => {
        if (runId === f.runId && stage === "claim") {
          attempts++;
          throw conflict("The claim is still refused");
        }
      },
    });
    await f.start(heartbeat);
    await waitForReal(() => expect(attempts).toBe(2), { timeout: 4_000 });
    await heartbeat.drainActiveRunExecutions();
    expect(signals()).toBe(1);
    expect(attempts).toBe(2);
    expect(await f.state()).toMatchObject({ status: "queued", startedAt: null });
  }, 20_000);
});
