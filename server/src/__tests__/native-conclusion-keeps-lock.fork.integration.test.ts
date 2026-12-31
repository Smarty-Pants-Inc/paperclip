// Fork: the server that ran a native run writes the run's conclusion after its end: the reply, the saved session, what its messages are
// owed. Another server's sweep of old task locks leaves the task alone meanwhile, but never for good.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, companies, controllerInstances, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { heartbeatService } from "../services/heartbeat.js";
import { activeRunExecutions } from "../services/live-run-executions.js";
import { settleIssueLock } from "../services/recovery/issue-lock-settlement.js";
import { NATIVE_CONCLUSION_LIMIT_MS } from "../services/recovery/native-conclusion.fork.js";
import { recoveryService } from "../services/recovery/service.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { describeEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a finished run's task while its server still writes the conclusion", () => {
  let db!: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("native-conclusion-"); db = createDb(database.connectionString); }, 30_000);
  beforeEach(() => vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true"));
  afterAll(async () => { vi.unstubAllEnvs(); await db?.$client.end({ timeout: 1 }); await database?.cleanup(); });

  /** A native run that ended `ago` ms ago on the server `boot`, and its task, whose lock it still holds. */
  async function finished({ ago = 0, boot = `other-${randomUUID()}`, instance = {} as Partial<typeof controllerInstances.$inferInsert> | null, status = "in_progress" } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: `T${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Robin", role: "engineer", status: "active", adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Dig the beds", status, assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", invocationSource: "on_demand", runtimeMode: "native", nativeIssueId: issueId,
      contextSnapshot: { issueId }, finishedAt: new Date(Date.now() - ago) });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "committed", controllerBootId: boot });
    if (instance) await db.insert(controllerInstances).values({ bootId: boot, processSpace: "elsewhere", pid: 1, leaseExpiresAt: new Date(Date.now() + 60_000), ...instance })
      .onConflictDoUpdate({ target: controllerInstances.bootId, set: { leaseExpiresAt: new Date(Date.now() + 60_000) } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    return { companyId, agentId, issueId, runId, boot };
  }
  const freed = async (issueId: string) => (await db.select({ run: issues.executionRunId }).from(issues).where(eq(issues.id, issueId)))[0]!.run === null;
  const sweep = async (f: { companyId: string; issueId: string }, executing: string[] | null = []) => {
    const again = vi.fn();
    await recoveryService(db, { enqueueWakeup: vi.fn(), ...(executing ? { liveRunExecutions: new Set(executing) } : {}) })
      .sweepStaleIssueLocks({ companyId: f.companyId, issueId: f.issueId, onDeferredDeadline: again });
    return { freed: await freed(f.issueId), again: again.mock.calls.map(([at]) => at as number) };
  };

  it("keeps the task while the run's server lives, and looks again when that server's lease ends", async () => {
    const f = await finished();
    const [saved] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand", status: "deferred_issue_execution",
      requestedByActorType: "user", updatedAt: new Date(), payload: { issueId: f.issueId } }).returning();
    const first = await sweep(f);
    expect(first.freed).toBe(false);
    expect(first.again).toHaveLength(1);
    expect(first.again[0]).toBeGreaterThan(Date.now() + 30_000);
    expect(first.again[0]).toBeLessThanOrEqual(Date.now() + 60_000);
    expect((await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, saved!.id)))[0]!.status).toBe("deferred_issue_execution");
    // The server dies: nobody renews its lease.
    await db.update(controllerInstances).set({ leaseExpiresAt: sql`now() - interval '1 second'` }).where(eq(controllerInstances.bootId, f.boot));
    expect(await sweep(f)).toEqual({ freed: true, again: [] });
  });

  it("keeps the task no longer than the limit after the run's end, however long the server lives", async () => {
    const f = await finished({ ago: NATIVE_CONCLUSION_LIMIT_MS - 20_000 });
    const first = await sweep(f);
    expect(first.freed).toBe(false);
    expect(first.again[0]).toBeLessThanOrEqual(Date.now() + 20_000);
    expect(await sweep(await finished({ ago: NATIVE_CONCLUSION_LIMIT_MS + 1_000 }))).toEqual({ freed: true, again: [] });
  });

  it.each([["has stopped", { stoppedAt: new Date() }], ["was fenced", { fencedAt: new Date() }], ["is being fenced", { fencedByEpoch: 1 }], ["never had a lease", null]] as const)(
    "frees the task at once when the run's server %s", async (_, instance) => {
    expect(await sweep(await finished({ instance }))).toEqual({ freed: true, again: [] });
  });

  // The executor is gone. Releasing a token lease clears its owner and expiry, but leaves
  // the holder stamp on the committed finalization. The holder's controller lease is separate.
  async function afterTakeover(kind: "native-finalizer" | "native-cleanup", bootId: string = randomUUID()) {
    const f = await finished({ instance: null });
    const leaseExpiresAt = new Date(Date.now() + 60_000);
    await db.insert(controllerInstances).values({ bootId, processSpace: "elsewhere", pid: 1, leaseExpiresAt })
      .onConflictDoUpdate({ target: controllerInstances.bootId, set: { leaseExpiresAt } });
    await db.update(nativeRunFinalizations).set({
      leaseHolder: { token: `${kind}:${randomUUID()}`, bootId, pid: 1, hostHash: "elsewhere", processStartedAt: null },
    }).where(eq(nativeRunFinalizations.runId, f.runId));
    return { ...f, bootId, deadline: leaseExpiresAt.getTime() };
  }

  // Heartbeat supplies this process's live executions. A local finalizer isn't one of them.
  async function sweepAsController({ companyId, issueId }: { companyId: string; issueId: string }) {
    const again: number[] = [];
    await heartbeatService(db).sweepStaleIssueLocks({ companyId, issueId, onDeferredDeadline: at => again.push(at) });
    const [lock] = await db.select({ executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId })
      .from(issues).where(eq(issues.id, issueId));
    return { ...lock, again };
  }

  it("keeps the task after a remote finalizer releases its token, until its controller lease expires", async () => {
    const f = await afterTakeover("native-finalizer");
    expect(await sweepAsController(f)).toEqual({ executionRunId: f.runId, checkoutRunId: f.runId, again: [f.deadline] });
    await db.update(controllerInstances).set({ leaseExpiresAt: sql`now() - interval '1 second'` }).where(eq(controllerInstances.bootId, f.bootId));
    expect(await sweepAsController(f)).toEqual({ executionRunId: null, checkoutRunId: null, again: [] });
  });

  it("keeps another server's task while this server finishes the run without executing it", async () => {
    const f = await afterTakeover("native-finalizer", currentControllerBootId());
    expect(await sweepAsController(f)).toEqual({ executionRunId: f.runId, checkoutRunId: f.runId, again: [f.deadline] });
  });

  it("frees the task when only a cleanup lease holder is live", async () => {
    const f = await afterTakeover("native-cleanup");
    expect(await sweepAsController(f)).toEqual({ executionRunId: null, checkoutRunId: null, again: [] });
  });

  it("frees the task of a terminal run without a finish time even when its executor is live", async () => {
    const f = await finished();
    await db.update(heartbeatRuns).set({ finishedAt: null }).where(eq(heartbeatRuns.id, f.runId));
    expect(await sweepAsController(f)).toEqual({ executionRunId: null, checkoutRunId: null, again: [] });
  });

  it("frees a closed task at once, as before", async () => {
    expect((await sweep(await finished({ status: "done" }))).freed).toBe(true);
  });

  it("a server frees the task of its own run only once it no longer executes that run", async () => {
    const f = await finished({ boot: currentControllerBootId() });
    expect((await sweep(f, [f.runId])).freed).toBe(false);
    // The settle of the ownership report looks at what this server executes, too.
    activeRunExecutions.add(f.runId);
    try {
      await settleIssueLock(db, { companyId: f.companyId, issueId: f.issueId, owner: { kind: "run", runId: f.runId } } as never, { now: new Date(), proof: {} as never });
      expect(await freed(f.issueId)).toBe(false);
    } finally { activeRunExecutions.delete(f.runId); }
    expect((await sweep(f)).freed).toBe(true);
  });
});
