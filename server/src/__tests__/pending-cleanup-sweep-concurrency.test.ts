import { randomUUID } from "node:crypto";
import { setTimeout as realDelay } from "node:timers/promises";
import { eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { writeEnvironmentCleanup } from "../services/environment-cleanup-notifications.js";
import { PENDING_CLEANUP_SWEEP_ATTEMPT_CAP } from "../services/environment-cleanup-state.js";
import { registerEnvironmentCleanupWork } from "../services/environment-cleanup-work.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../services/heartbeat.js";
import { remoteExecutionHasStopped } from "../services/remote-execution-termination.js";
import { stopWarmSandboxesPastWindow, warmSandboxWindowMetadata } from "../services/warm-sandbox-expiry.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

const MINUTE = 60_000;
const STOP_MS = 1_000;
const SANDBOXES = 6;

// The provider is the only stand-in. The sweep, its claims and the lease rows are real.
suite("the cleanup sweep stops many sandboxes at once", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "";
  let agentId = "";
  let environmentId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-cleanup-sweep-concurrency-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); environmentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "CSC",
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "paused",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(environments).values({ id: environmentId, name: "Fake Sandbox", driver: "sandbox",
      status: "active", config: { provider: "fake", image: "ubuntu:24.04", reuseLease: true } });
  }, 30_000);

  afterEach(async () => {
    await db.delete(environmentLeases);
    await db.delete(heartbeatRuns);
    await db.delete(issues);
  });

  afterAll(async () => {
    await temporary?.cleanup();
  });

  /** One finished run per task whose sandbox stayed warm and whose warm window has ended. */
  async function warmSandboxesPastWindow(count: number) {
    const ids: string[] = [];
    const now = Date.now();
    for (let index = 0; index < count; index++) {
      const id = randomUUID(), runId = randomUUID(), issueId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId, title: `Task ${index}` });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "on_demand",
        status: "succeeded", nextEventSeq: 1 });
      await db.insert(environmentLeases).values({ id, companyId, environmentId, issueId, heartbeatRunId: runId,
        status: "retained", cleanupStatus: "success", leasePolicy: "reuse_by_environment", provider: "fake",
        providerLeaseId: `sandbox://fake/${id}`, acquiredAt: new Date(now - 10 * MINUTE),
        lastUsedAt: new Date(now - 8 * MINUTE),
        metadata: { provider: "fake", reuseLease: true, ...warmSandboxWindowMetadata(5 * MINUTE) } });
      ids.push(id);
    }
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: count });
    return ids;
  }

  function slowProvider() {
    let active = 0;
    const stops: Array<{ providerLeaseId: string | null; startedAt: number }> = [];
    const record = { maxConcurrent: 0, stops };
    const teardown = async ({ lease }: { lease: { providerLeaseId: string | null } }) => {
      active += 1;
      record.maxConcurrent = Math.max(record.maxConcurrent, active);
      stops.push({ providerLeaseId: lease.providerLeaseId, startedAt: Date.now() });
      await new Promise(resolve => setTimeout(resolve, STOP_MS));
      active -= 1;
      return { providerLeaseId: lease.providerLeaseId, state: "stopped" };
    };
    return { record, runtime: { retryPendingSandboxTeardown: teardown } as unknown as HeartbeatEnvironmentRuntime };
  }

  const leaseRow = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;

  // Let PostgreSQL make progress without advancing the worker's clock or opening the provider gate.
  async function until(what: string, ready: () => boolean | Promise<boolean>) {
    const end = performance.now() + 5_000;
    while (!await ready()) {
      if (performance.now() >= end) throw new Error(what);
      await realDelay(10);
    }
  }

  function gate() {
    let open!: () => void;
    const wait = new Promise<void>(resolve => { open = resolve; });
    return { wait, open };
  }

  function gatedProvider(stop: (id: string) => Promise<void | false>) {
    const starts: string[] = [];
    let active = 0, peak = 0;
    const runtime = { retryPendingSandboxTeardown: async ({ lease }: { lease: { id: string; providerLeaseId: string } }) => {
      starts.push(lease.id);
      peak = Math.max(peak, ++active);
      try {
        if (await stop(lease.id) === false) return; // no receipt
        return { providerLeaseId: lease.providerLeaseId, state: "stopped" };
      } finally { active--; }
    } } as unknown as HeartbeatEnvironmentRuntime;
    return { starts, peak: () => peak, worker: () => heartbeatService(db, { environmentRuntime: runtime }) };
  }

  it("gets the next run's stop proof on time while another stop hangs, and joins that stop on shutdown", async () => {
    const [a, b] = await warmSandboxesPastWindow(2);
    const runB = (await leaseRow(b!)).heartbeatRunId!;
    const slow = gate(), errors: unknown[] = [];
    let withhold = true;
    const provider = gatedProvider(async id => {
      if (id === a && withhold) { await slow.wait; return false as const; }
    });
    const service = provider.worker();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    const spacing = 30_000, due = Date.now() + 1_000;
    let shutdown: Promise<void> | undefined;
    try {
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupRetryAfterMs: due })}::jsonb` })
        .where(eq(environmentLeases.id, b!));
      const cleanup = registerEnvironmentCleanupWork(db, coordinator, { minimumSpacingMs: spacing, canRun: () => true,
        sweepPending: async backoffMs => { await service.sweepPendingCleanupLeases({ backoffMs }); } });
      try {
        let ready = false;
        void cleanup.ready.then(() => { ready = true; });
        await until("the first pass never reached A", () => provider.starts.includes(a!));
        expect(await remoteExecutionHasStopped(db, companyId, runB)).toBe(false);
        await vi.advanceTimersByTimeAsync(spacing - 1);
        expect(provider.starts).toEqual([a]);
        await vi.advanceTimersByTimeAsync(1);
        await until("B still lacks its stop proof at the next sweep while A is held", () => remoteExecutionHasStopped(db, companyId, runB));
        expect(Date.now() - due).toBeLessThanOrEqual(spacing);
        expect(ready, "startup can continue before A answers").toBe(true);
        await vi.advanceTimersByTimeAsync(5 * MINUTE);
        await provider.worker().sweepPendingCleanupLeases();
        expect(provider.starts).toEqual([a, b]);
        expect(await leaseRow(a!)).toMatchObject({ status: "pending_cleanup", metadata: { pendingCleanupInFlight: true } });
        let joined = false;
        shutdown = coordinator.stop().then(() => { joined = true; });
        await leaseRow(a!);
        expect(joined, "shutdown must still own the unanswered stop").toBe(false);
        slow.open();
        await shutdown;
        expect(errors).toEqual([]);
        const unanswered = await leaseRow(a!);
        expect(unanswered).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed", metadata: { pendingCleanupInFlight: false } });
        expect(unanswered.metadata?.remoteExecutionTermination).toBeUndefined();
        withhold = false;
        vi.setSystemTime(Number(unanswered.metadata?.pendingCleanupRetryAfterMs) + 1);
        await provider.worker().sweepPendingCleanupLeases();
        expect(provider.starts).toEqual([a, b, a]);
        expect(await remoteExecutionHasStopped(db, companyId, unanswered.heartbeatRunId!)).toBe(true);
      } finally { cleanup.stop(); }
    } finally {
      slow.open();
      await (shutdown ?? coordinator.stop());
      vi.useRealTimers();
    }
  }, 30_000);

  // The run already asked for the stop (attempt id differs from the prepared
  // request id), got no receipt, and has a successor waiting for that sandbox.
  async function leaveStopUnconfirmed(id: string) {
    const { heartbeatRunId: runId, issueId } = await leaseRow(id);
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, invocationSource: "on_demand",
      status: "scheduled_retry", retryOfRunId: runId, scheduledRetryAt: new Date(Date.now() + MINUTE) });
    await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({ releasedAt: new Date(), updatedAt: new Date(),
      metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupAttemptId: randomUUID(), pendingCleanupRetryAfterMs: 0 })}::jsonb`,
    }).where(eq(environmentLeases.id, id)), { companyId, leaseId: id });
    return runId!;
  }

  it("asks at 5, 10, 20 and 40 seconds for a waiting turn during another sandbox's 350-second stop", async () => {
    const [a, b] = await warmSandboxesPastWindow(2);
    const slow = gate(), checks: number[] = [], errors: unknown[] = [];
    const provider = gatedProvider(async id => {
      if (id === a) return slow.wait;
      checks.push(Date.now());
      if (checks.length < 4) return false as const;
    });
    const service = provider.worker();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    const start = Date.now();
    try {
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupRetryAfterMs: start + 10 * MINUTE })}::jsonb` })
        .where(eq(environmentLeases.id, b!));
      let settled = 0;
      const cleanup = registerEnvironmentCleanupWork(db, coordinator, { canRun: () => true,
        sweepPending: async backoffMs => {
          const result = await service.sweepPendingCleanupLeases({ backoffMs });
          if (result.swept) settled++;
        } });
      try {
        await until("A never reached the provider", () => provider.starts.includes(a!));
        await vi.advanceTimersByTimeAsync(5 * MINUTE);
        const first = Date.now(), runB = await leaveStopUnconfirmed(b!);
        for (const [index, offset] of [5_000, 10_000, 20_000, 40_000].entries()) {
          await vi.advanceTimersByTimeAsync(first + offset - Date.now());
          await until(`B missed its check at +${offset} ms while A was held`, () => settled > index);
          expect(checks[index]).toBe(first + offset);
          const row = await leaseRow(b!);
          expect(row.metadata).toMatchObject({ pendingCleanupRetryAttempts: 0, pendingCleanupController: {
            countedAttempt: false, attemptId: row.metadata?.pendingCleanupAttemptId, ...(index < 3 ? { nextStopCheck: index + 2 } : {}),
          } });
          if (index === 3) expect(row.metadata?.pendingCleanupController).not.toHaveProperty("nextStopCheck");
          expect(await remoteExecutionHasStopped(db, companyId, runB)).toBe(index === 3);
        }
        await vi.advanceTimersByTimeAsync(start + 350_000 - Date.now());
        expect(provider.starts).toEqual([a, b, b, b, b]);
        expect((await leaseRow(a!)).metadata?.pendingCleanupInFlight).toBe(true);
        expect(errors).toEqual([]);
      } finally { cleanup.stop(); }
    } finally { slow.open(); await coordinator.stop(); vi.useRealTimers(); }
  }, 30_000);

  it("waits between passes when a quick deadline stays overdue behind eight live claims", async () => {
    const [a, b, ...peers] = await warmSandboxesPastWindow(9);
    const slow = gate(), passes: number[] = [], errors: unknown[] = [];
    const provider = gatedProvider(async id => { if (id === a) await slow.wait; });
    const service = provider.worker();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    const start = Date.now();
    try {
      const runB = await leaveStopUnconfirmed(b!);
      for (const id of peers) {
        const attemptId = randomUUID();
        await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
          pendingCleanupAttemptId: attemptId, pendingCleanupController: { attemptId, countedAttempt: false, nextStopCheck: 2 },
          pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: start + 15 * MINUTE,
        })}::jsonb` }).where(eq(environmentLeases.id, id));
      }
      let completed = 0;
      const acquire = vi.fn(async () => true);
      const cleanup = registerEnvironmentCleanupWork(db, coordinator, { canRun: () => true,
        instanceScanLease: { tryAcquire: acquire, nextCheckAt: () => null, deniedHolder: () => undefined },
        sweepPending: async backoffMs => {
          passes.push(Date.now() - start);
          await service.sweepPendingCleanupLeases({ backoffMs });
          completed++;
        } });
      try {
        await until("A never reached the provider", () => provider.starts.includes(a!));
        for (const due of [5_000, 10_000, 15_000]) {
          await vi.advanceTimersByTimeAsync(4_999);
          expect(passes).toHaveLength(due / 5_000);
          await vi.advanceTimersByTimeAsync(1);
          await until("the busy worker missed the quick deadline", () => completed >= due / 5_000);
          if (due < 15_000) {
            expect(provider.starts).toEqual([a]);
            expect((await leaseRow(b!)).metadata?.pendingCleanupRetryAttempts).toBe(0);
          }
          if (due === 10_000) await db.update(environmentLeases).set({ status: "released" }).where(eq(environmentLeases.id, peers[0]!));
        }
        await until("B did not use the free place", () => remoteExecutionHasStopped(db, companyId, runB));
        expect(passes).toEqual([0, 5_000, 10_000, 15_000]);
        expect(acquire).toHaveBeenCalledTimes(passes.length);
        expect(provider.starts).toEqual([a, b]);
        expect(errors).toEqual([]);
      } finally { cleanup.stop(); }
    } finally { slow.open(); await coordinator.stop(); vi.useRealTimers(); }
  }, 30_000);

  it("shares eight places across workers and lets the newest of ten fresh stops through in the first wave", async () => {
    const ids = await warmSandboxesPastWindow(10), quick = ids[9]!;
    for (const [index, id] of ids.entries()) await db.update(environmentLeases).set({ updatedAt: new Date(Date.now() - MINUTE + index) })
      .where(eq(environmentLeases.id, id));
    const slow = gate();
    const provider = gatedProvider(async id => { if (id !== quick) await slow.wait; });
    const first = provider.worker().sweepPendingCleanupLeases();
    let second: Promise<unknown> | undefined;
    try {
      await until("the first wave did not start", () => provider.starts.length >= 8);
      expect(provider.starts.slice(0, 8)).toContain(quick);
      await until("the quick stop did not free a place", () => provider.starts.length >= 9);
      let done = false;
      second = provider.worker().sweepPendingCleanupLeases().then(() => { done = true; });
      await until("another worker took a ninth place or waited on the full pool", () => done);
      expect(provider.starts).toHaveLength(9);
    } finally { slow.open(); await Promise.all([first, second]); }
    expect(provider.peak()).toBeLessThanOrEqual(8);
    expect(provider.starts.sort()).toEqual(ids.sort());
  }, 30_000);

  it("allows just one overdue capped retry across workers, without spending other attempts", async () => {
    const ids = await warmSandboxesPastWindow(9), cap = PENDING_CLEANUP_SWEEP_ATTEMPT_CAP;
    await db.update(environmentLeases).set({ updatedAt: new Date(Date.now() - 60 * MINUTE),
      metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupRetryAttempts: cap })}::jsonb` });
    const slow = gate();
    const provider = gatedProvider(async id => { if (ids.includes(id)) { await slow.wait; throw new Error("still busy"); } });
    const first = provider.worker().sweepPendingCleanupLeases();
    let second: Promise<unknown> | undefined;
    try {
      await until("no capped stop was tried", () => provider.starts.length > 0);
      const [quick] = await warmSandboxesPastWindow(1);
      second = provider.worker().sweepPendingCleanupLeases();
      await until("a fresh stop could not get past the capped retries", async () => (await leaseRow(quick!)).status === "released");
      const capped = await db.select().from(environmentLeases).where(inArray(environmentLeases.id, ids));
      expect(capped.filter(row => row.metadata?.pendingCleanupInFlight)).toHaveLength(1);
      expect(capped.filter(row => row.metadata?.pendingCleanupRetryAttempts === cap)).toHaveLength(8);
      expect(provider.starts).toEqual([expect.any(String), quick]);
    } finally { slow.open(); await Promise.all([first, second]); }
    const retried = await leaseRow(provider.starts[0]!);
    expect(retried.status).toBe("pending_cleanup");
    expect(Number(retried.metadata?.pendingCleanupRetryAfterMs)).toBeGreaterThan(Date.now() + 25 * MINUTE);
  }, 30_000);

  it("respects another server's capped claim and takes it over after its last renewal expires", async () => {
    const [lost, waiting, fresh] = await warmSandboxesPastWindow(3);
    const cap = PENDING_CLEANUP_SWEEP_ATTEMPT_CAP, attemptId = randomUUID(), expires = Date.now() + 15 * MINUTE;
    // No local promise or renewal exists on this server. Only the last committed claim survived.
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
      pendingCleanupAttemptId: attemptId, pendingCleanupController: { attemptId, countedAttempt: true },
      pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: expires, pendingCleanupRetryAttempts: cap + 1,
    })}::jsonb` }).where(eq(environmentLeases.id, lost!));
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupRetryAttempts: cap })}::jsonb` })
      .where(eq(environmentLeases.id, waiting!));
    const provider = gatedProvider(async () => {});
    await provider.worker().sweepPendingCleanupLeases();
    expect(provider.starts).toEqual([fresh]);
    expect((await leaseRow(lost!)).metadata?.pendingCleanupAttemptId).toBe(attemptId);
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      vi.setSystemTime(expires + 1);
      // Both are now due; the one that cannot take the single place stays due.
      await provider.worker().sweepPendingCleanupLeases();
      await provider.worker().sweepPendingCleanupLeases();
      expect(provider.starts.slice(1).sort()).toEqual([lost, waiting].sort());
      expect(await leaseRow(lost!)).toMatchObject({ status: "released", metadata: { pendingCleanupInFlight: false,
        pendingCleanupAttemptId: expect.not.stringMatching(attemptId), remoteExecutionTermination: { state: "stopped" } } });
    } finally { vi.useRealTimers(); }
  }, 30_000);

  it.each(["environment delete", "run retry"])("%s waits for its own receipt, not another stop", async kind => {
    const [a, b] = await warmSandboxesPastWindow(2);
    const runId = (await leaseRow(b!)).heartbeatRunId!, actorId = randomUUID();
    await db.update(environmentLeases).set({ environmentId: null }).where(eq(environmentLeases.id, a!));
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupRetryAfterMs: Date.now() + MINUTE })}::jsonb` })
      .where(eq(environmentLeases.id, b!));
    const other = gate(), own = gate();
    const provider = gatedProvider(id => id === a ? other.wait : own.wait);
    const first = provider.worker().sweepPendingCleanupLeases();
    let retry: Promise<unknown> | undefined, returned = false;
    try {
      await until("the other stop did not start", () => provider.starts.includes(a!));
      retry = provider.worker().sweepPendingCleanupLeases(kind === "run retry" ? { explicitRetry: { companyId, runId, actorId } }
        : { environmentRetry: { environmentId, actorId } }).then(() => { returned = true; });
      await until("the requested stop did not start", () => provider.starts.includes(b!));
      expect(returned).toBe(false);
      own.open();
      await until("the caller waited for an unrelated stop", () => returned);
      expect(await remoteExecutionHasStopped(db, companyId, runId)).toBe(true);
      expect(provider.starts).toEqual([a, b]);
    } finally { own.open(); other.open(); await Promise.all([first, retry]); }
  }, 30_000);

  it("stops every sandbox in about one stop's time, not one after another", async () => {
    const ids = await warmSandboxesPastWindow(SANDBOXES);
    const provider = slowProvider();

    const startedAt = Date.now();
    await heartbeatService(db, { environmentRuntime: provider.runtime }).sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE });
    const elapsed = Date.now() - startedAt;

    const rows = await db.select().from(environmentLeases).where(inArray(environmentLeases.id, ids));
    for (const row of rows) {
      expect(row).toMatchObject({ status: "released", cleanupStatus: "success" });
      expect(row.metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped" });
    }
    expect(provider.record.stops).toHaveLength(SANDBOXES);
    expect(provider.record.maxConcurrent).toBeGreaterThan(1);
    expect(elapsed, `${SANDBOXES} stops of ${STOP_MS} ms took ${elapsed} ms`).toBeLessThan(SANDBOXES * STOP_MS / 2);
  }, 60_000);

  it("stops each sandbox once when two sweeps overlap", async () => {
    const ids = await warmSandboxesPastWindow(SANDBOXES);
    const provider = slowProvider();
    const service = heartbeatService(db, { environmentRuntime: provider.runtime });

    await Promise.all([
      service.sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE }),
      heartbeatService(db, { environmentRuntime: provider.runtime }).sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE }),
    ]);

    const stopped = provider.record.stops.map(stop => stop.providerLeaseId).sort();
    expect(stopped).toEqual(ids.map(id => `sandbox://fake/${id}`).sort());
    for (const id of ids) {
      const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, id));
      expect(row).toMatchObject({ status: "released", cleanupStatus: "success" });
    }
  }, 60_000);

  // The agent's pause waits on its last sandbox; once the sweep stops it, the
  // pause must look again at once, not after its retry backoff (up to a minute).
  it("clears the pausing agent's retry wait once the sweep releases its run's lease", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), environmentId = randomUUID();
    const issueId = randomUUID(), runId = randomUUID(), leaseId = randomUUID();
    const retryAt = new Date(Date.now() + MINUTE).toISOString();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "CSW",
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "paused",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {},
      lifecycleState: "pausing", lifecycleHolds: ["manual"], pauseReason: "manual", lifecycleVersion: 3,
      lifecycleOperation: { id: randomUUID(), hostComplete: false, completedPluginIds: [], attempts: 2, retryAt,
        pendingReason: "environment_lease_unreleased", pendingPasses: 6 } as never });
    await db.insert(environments).values({ id: environmentId, name: `Fake Sandbox ${environmentId}`, driver: "sandbox",
      status: "active", config: { provider: "fake", image: "ubuntu:24.04", reuseLease: true } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Interrupted work" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "on_demand",
      status: "succeeded", nextEventSeq: 1 });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, issueId, heartbeatRunId: runId,
      status: "retained", cleanupStatus: "success", leasePolicy: "reuse_by_environment", provider: "fake",
      providerLeaseId: `sandbox://fake/${leaseId}`, acquiredAt: new Date(Date.now() - 10 * MINUTE),
      lastUsedAt: new Date(Date.now() - 8 * MINUTE),
      metadata: { provider: "fake", reuseLease: true, agentId, ...warmSandboxWindowMetadata(5 * MINUTE) } });
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });

    const runtime = { retryPendingSandboxTeardown: async ({ lease }: { lease: { providerLeaseId: string | null } }) =>
      ({ providerLeaseId: lease.providerLeaseId, state: "stopped" }) } as unknown as HeartbeatEnvironmentRuntime;
    await heartbeatService(db, { environmentRuntime: runtime }).sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE });

    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
    expect(lease).toMatchObject({ status: "released", cleanupStatus: "success" });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    expect(agent!.lifecycleState).toBe("pausing");
    expect(agent!.lifecycleOperation?.retryAt, "the pause looks again now, not after its backoff").toBeUndefined();
  }, 60_000);
});
