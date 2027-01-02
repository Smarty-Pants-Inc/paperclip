import { randomUUID } from "node:crypto";
import { setTimeout as realTimeout } from "node:timers";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agents,
  agentWakeupRequests,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { conflict } from "../errors.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

async function waitFor(check: () => boolean, timeoutMs: number) {
  const deadline = Date.now() + timeoutMs;
  while (!check() && Date.now() < deadline) await new Promise<void>(resolve => realTimeout(resolve, 50));
  return check();
}

describe.skipIf(!support.supported)("queued run redrive after a refused claim", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const cleanups: Array<() => Promise<void>> = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("queued-run-redrive-");
    db = createDb(database.connectionString, { maxConnections: 6 });
  }, 120_000);

  beforeEach(() => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
  });

  afterEach(async () => {
    vi.unstubAllEnvs();
    for (const cleanup of cleanups.splice(0)) await cleanup();
    await db.execute(sql`truncate table ${companies} cascade`);
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
  }, 30_000);

  async function seedQueuedAutomationRun() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const userId = `queued-redrive-user-${randomUUID()}`;
    const wakeupRequestId = randomUUID();
    const runId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Queued redrive user",
      email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Queued redrive",
      issuePrefix: `QR${companyId.slice(0, 6).toUpperCase()}`, requireBoardApprovalForNewAgents: false,
      defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Queued redrive agent", role: "engineer",
      status: "idle", adapterType: "codex_local", adapterConfig: {},
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 60, wakeOnDemand: true, maxConcurrentRuns: 1 } },
      permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Queued run redrive task",
      status: "todo", assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(agentWakeupRequests).values({ id: wakeupRequestId, companyId, agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "queued",
      runId, requestedByActorType: "user", requestedByActorId: userId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId,
      invocationSource: "automation", triggerDetail: "system", status: "queued",
      wakeupRequestId, contextSnapshot: { issueId, wakeReason: "issue_commented" } });
    return { companyId, agentId, issueId, userId, runId };
  }

  it("redrives a queued run after its claim fails, without waiting for the liveness scan", async () => {
    const f = await seedQueuedAutomationRun();
    let failures = 0;
    let starts = 0;
    const heartbeat = heartbeatService(db, {
      beforeChatControlRecoveryCheck: async ({ runId, stage }) => {
        if (runId === f.runId && stage === "claim" && failures === 0) {
          failures += 1;
          throw conflict("The queued run claim is temporarily refused");
        }
      },
      beforeRunAttempt: async runId => {
        if (runId === f.runId) {
          starts += 1;
          throw new Error("stop after observing the redriven claim");
        }
      },
    });
    const coordinator = registerCoordinator();
    const worker = heartbeat.registerQueuedRunDispatchWork(coordinator, () => true);
    cleanups.push(async () => { await coordinator.stop(); await heartbeat.drainActiveRunExecutions(); });
    await worker.ready;
    expect(failures).toBe(1);

    const redriven = await waitFor(() => starts === 1, 4_000);
    expect(redriven, JSON.stringify({
      failures,
      starts,
      [heartbeatRuns.status.name]: (await db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0],
    })).toBe(true);
    expect(starts).toBe(1);
    const [run] = await db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run?.status).toBe("running");
    expect(run?.startedAt).not.toBeNull();
  }, 20_000);

  it("redrives a claim released without a start instead of waiting for the liveness scan", async () => {
    const f = await seedQueuedAutomationRun();
    let starts = 0;
    let released = false;
    const heartbeat = heartbeatService(db, {
      beforeRunAttempt: async runId => {
        if (runId !== f.runId) return;
        starts += 1;
        if (!released) {
          released = true;
          vi.stubEnv("PAPERCLIP_DATABASE_RESTORE_IN_PROGRESS", "true");
          return;
        }
        throw new Error("stop after observing the redriven claim");
      },
    });
    const coordinator = registerCoordinator();
    const worker = heartbeat.registerQueuedRunDispatchWork(coordinator, () => true);
    cleanups.push(async () => { await coordinator.stop(); await heartbeat.drainActiveRunExecutions(); });
    await worker.ready;
    expect(await waitFor(() => starts === 1, 4_000)).toBe(true);

    let releasedRun: { status: string; startedAt: Date | null } | null = null;
    for (let index = 0; index < 80 && !releasedRun; index++) {
      const [run] = await db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      if (run?.status === "queued" && run.startedAt === null) releasedRun = run;
      else await new Promise<void>(resolve => realTimeout(resolve, 50));
    }
    expect(releasedRun).toMatchObject({ status: "queued", startedAt: null });
    vi.stubEnv("PAPERCLIP_DATABASE_RESTORE_IN_PROGRESS", "false");

    const redriven = await waitFor(() => starts === 2, 4_000);
    expect(redriven, JSON.stringify({
      starts,
      [heartbeatRuns.status.name]: (await db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0],
    })).toBe(true);
    const [run] = await db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run?.status).toBe("running");
    expect(run?.startedAt).not.toBeNull();
  }, 20_000);

  it("keeps a successful claim starting once and does not redrive it", async () => {
    const f = await seedQueuedAutomationRun();
    let starts = 0;
    let claimChecks = 0;
    const heartbeat = heartbeatService(db, {
      beforeChatControlRecoveryCheck: async ({ runId, stage }) => {
        if (runId === f.runId && stage === "claim") claimChecks += 1;
      },
      beforeRunAttempt: async runId => {
        if (runId === f.runId) {
          starts += 1;
          throw new Error("stop after observing the successful claim");
        }
      },
    });
    const coordinator = registerCoordinator();
    const worker = heartbeat.registerQueuedRunDispatchWork(coordinator, () => true);
    cleanups.push(async () => { await coordinator.stop(); await heartbeat.drainActiveRunExecutions(); });
    await worker.ready;
    expect(await waitFor(() => starts === 1, 4_000)).toBe(true);
    await new Promise<void>(resolve => realTimeout(resolve, 1_500));
    expect(starts).toBe(1);
    expect(claimChecks).toBe(1);
    const [run] = await db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run?.status).toBe("running");
    expect(run?.startedAt).not.toBeNull();
  }, 20_000);

  it("makes one redrive for a failed claim and leaves further retries to the existing schedule", async () => {
    const f = await seedQueuedAutomationRun();
    let attempts = 0;
    const heartbeat = heartbeatService(db, {
      beforeChatControlRecoveryCheck: async ({ runId, stage }) => {
        if (runId === f.runId && stage === "claim") {
          attempts += 1;
          throw conflict("The queued run claim is still refused");
        }
      },
      beforeRunAttempt: async runId => {
        if (runId === f.runId) throw new Error("a refused claim must not start");
      },
    });
    const coordinator = registerCoordinator();
    const worker = heartbeat.registerQueuedRunDispatchWork(coordinator, () => true);
    cleanups.push(async () => { await coordinator.stop(); await heartbeat.drainActiveRunExecutions(); });
    await worker.ready;
    expect(attempts).toBe(1);
    expect(await waitFor(() => attempts === 2, 4_000)).toBe(true);
    await new Promise<void>(resolve => realTimeout(resolve, 2_000));
    expect(attempts).toBe(2);
    const [run] = await db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run).toMatchObject({ status: "queued", startedAt: null });
  }, 20_000);

  function registerCoordinator() {
    return createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: () => undefined });
  }
});
