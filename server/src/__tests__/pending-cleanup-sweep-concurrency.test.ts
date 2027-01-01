import { randomUUID } from "node:crypto";
import { setTimeout as realDelay } from "node:timers/promises";
import { eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, companies, createDb, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { createFreshIssueRunStore, createWakeAdmissionWriter } from "../modules/wake-queue/adapters/postgres.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../services/delivery-work-notifications.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { notifyEnvironmentCleanup, writeEnvironmentCleanup } from "../services/environment-cleanup-notifications.js";
import { nextEnvironmentCleanupAt, PENDING_CLEANUP_SWEEP_ATTEMPT_CAP } from "../services/environment-cleanup-state.js";
import { registerEnvironmentCleanupWork } from "../services/environment-cleanup-work.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../services/heartbeat.js";
import { hasRemoteTerminationReceipt, remoteExecutionHasStopped } from "../services/remote-execution-termination.js";
import { stopWarmSandboxesPastWindow, warmSandboxWindowMetadata } from "../services/warm-sandbox-expiry.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

const MINUTE = 60_000;
const STOP_MS = 1_000;
const SANDBOXES = 6;

// Gate the provider and control scan admission; the sweep, its claims and the lease rows are real.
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
    vi.useRealTimers();
    // Explicit retries log the run they retried.
    await db.delete(activityLog);
    await db.delete(environmentLeases);
    await db.delete(heartbeatRuns);
    await db.delete(agentWakeupRequests);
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

  // Never fake timers used by PostgreSQL, the worker or these watchdogs.
  async function within<T>(what: string, work: Promise<T>, ms = 5_000) {
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([work, new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(what)), ms);
      })]);
    } finally { clearTimeout(timer); }
  }

  async function until(what: string, ready: () => boolean | Promise<boolean>) {
    const end = performance.now() + 5_000;
    while (!await within(what, Promise.resolve(ready()), end - performance.now())) {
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

  async function setRetryAfter(id: string, due: number) {
    await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
      metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupRetryAfterMs: due })}::jsonb`,
    }).where(eq(environmentLeases.id, id)), { companyId, leaseId: id });
  }

  it("gets the next run's stop proof on time while another stop hangs, and joins that stop on shutdown", async () => {
    const [a, b] = await warmSandboxesPastWindow(2);
    const runB = (await leaseRow(b!)).heartbeatRunId!;
    const slow = gate(), errors: unknown[] = [];
    const passes: number[] = [];
    let withhold = true, passForB = 0;
    const provider = gatedProvider(async id => {
      if (id === a && withhold) { await slow.wait; return false as const; }
      if (id === b) passForB = passes.length;
    });
    const service = provider.worker();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    await setRetryAfter(b!, Date.now() + MINUTE);
    const spacing = 250, start = Date.now();
    const cleanup = registerEnvironmentCleanupWork(db, coordinator, { minimumSpacingMs: spacing, canRun: () => true,
      sweepPending: backoffMs => {
        passes.push(Date.now());
        return service.sweepPendingCleanupLeases({ backoffMs });
      } });
    let shutdown: Promise<void> | undefined;
    try {
      await until("the first pass never reached A", () => provider.starts.includes(a!));
      expect(await remoteExecutionHasStopped(db, companyId, runB)).toBe(false);
      await setRetryAfter(b!, 0);
      await until("B still lacks its stop proof at the next sweep while A is held", () => remoteExecutionHasStopped(db, companyId, runB));
      expect(passForB, "B must get the very next pass").toBe(2);
      expect(passes[1]! - start, "the hint must not bypass ordinary spacing").toBeGreaterThanOrEqual(spacing);
      await within("startup waited for A", cleanup.ready);
      vi.useFakeTimers({ toFake: ["Date"], now: Date.now() + 5 * MINUTE });
      await within("a peer waited for A's live claim", provider.worker().sweepPendingCleanupLeases());
      expect(provider.starts).toEqual([a, b]);
      expect(await leaseRow(a!)).toMatchObject({ status: "pending_cleanup", metadata: { pendingCleanupInFlight: true } });
      let joined = false;
      shutdown = coordinator.stop().then(() => { joined = true; });
      await leaseRow(a!);
      expect(joined, "shutdown must still own the unanswered stop").toBe(false);
    } finally {
      cleanup.stop();
      slow.open();
      await within("shutdown did not join the released stops", shutdown ?? coordinator.stop());
    }
    expect(errors).toEqual([]);
    const unanswered = await leaseRow(a!);
    expect(unanswered).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed", metadata: { pendingCleanupInFlight: false } });
    expect(unanswered.metadata?.remoteExecutionTermination).toBeUndefined();
    withhold = false;
    vi.setSystemTime(Number(unanswered.metadata?.pendingCleanupRetryAfterMs) + 1);
    await within("the later worker did not settle A", provider.worker().sweepPendingCleanupLeases());
    expect(provider.starts).toEqual([a, b, a]);
    expect(await remoteExecutionHasStopped(db, companyId, unanswered.heartbeatRunId!)).toBe(true);
  }, 30_000);

  it("rechecks a refused scan lease while the previous stop is still unanswered", async () => {
    const [a, b] = await warmSandboxesPastWindow(2);
    const runB = (await leaseRow(b!)).heartbeatRunId!;
    await setRetryAfter(b!, Date.now() + MINUTE);
    const slow = gate(), errors: unknown[] = [];
    const provider = gatedProvider(async id => { if (id === a) await slow.wait; });
    const service = provider.worker();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    const checks: number[] = [], grantsUsed: number[] = [];
    let retryAt = 0;
    const cleanup = registerEnvironmentCleanupWork(db, coordinator, { canRun: () => true, minimumSpacingMs: 100,
      instanceScanLease: {
        async tryAcquire() {
          checks.push(Date.now());
          if (checks.length !== 2) return true;
          retryAt = Date.now() + 200;
          return false;
        },
        nextCheckAt: () => new Date(retryAt), deniedHolder: () => undefined,
      },
      sweepPending: backoffMs => {
        grantsUsed.push(checks.length);
        return service.sweepPendingCleanupLeases({ backoffMs });
      } });
    try {
      await until("the admitted scan did not reach A", () => provider.starts.includes(a!));
      await setRetryAfter(b!, 0);
      await until("the worker never asked for a second scan", () => checks.length >= 2);
      await db.transaction(tx => notifyEnvironmentCleanup(tx));
      await until("the worker never retried scan admission while A was held", () => checks.length >= 3);
      expect(checks[2]).toBeGreaterThanOrEqual(retryAt);
      await until("the readmitted sweep did not earn B's stop proof", () => remoteExecutionHasStopped(db, companyId, runB));
      expect(grantsUsed.slice(0, 2)).toEqual([1, 3]);
      expect(provider.starts).toEqual([a, b]);
    } finally {
      cleanup.stop();
      slow.open();
      await within("the readmitted worker did not shut down", coordinator.stop());
    }
    expect(errors).toEqual([]);
  }, 30_000);

  // The run already asked for the stop (attempt id differs from the prepared
  // request id), got no receipt, and has a successor waiting for that sandbox.
  async function leaveStopUnconfirmed(id: string, releasedAt = new Date()) {
    const { heartbeatRunId: runId, issueId } = await leaseRow(id);
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, invocationSource: "on_demand",
      status: "scheduled_retry", retryOfRunId: runId, scheduledRetryAt: new Date(Date.now() + MINUTE) });
    await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({ releasedAt, updatedAt: new Date(),
      metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupAttemptId: randomUUID(), pendingCleanupRetryAfterMs: 0 })}::jsonb`,
    }).where(eq(environmentLeases.id, id)), { companyId, leaseId: id });
    return runId!;
  }

  it.each(["message", "start"])("moves a sleeping cleanup alarm only for the stopped task's new %s", async kind => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const first = Date.now(), [id] = await warmSandboxesPastWindow(1);
    const issueId = (await leaseRow(id!)).issueId!, other = randomUUID();
    await db.insert(issues).values({ companyId, id: other, title: "Unrelated task" });
    // A run's own stop got no reply. No successor was waiting when cleanup read its deadline.
    await db.update(environmentLeases).set({ failureReason: "sandbox_stop_pending",
      metadata: sql`(${environmentLeases.metadata} #- '{sandboxStopAndRetain,warmWindowExpired}') ||
        ${JSON.stringify({ pendingCleanupAttemptId: randomUUID() })}::jsonb` }).where(eq(environmentLeases.id, id!));
    const save = (task: string, actor = "user") => db.transaction(async tx => {
      if (kind === "message") return createWakeAdmissionWriter(tx, companyId).insertNewDeferredWake({
        companyId, agentId, source: "on_demand", triggerDetail: "manual", payload: { issueId: task },
        requestedByActorType: actor, requestedByActorId: "writer", idempotencyKey: null });
      const [wake] = await tx.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", status: "queued" }).returning();
      await createFreshIssueRunStore(tx, companyId).insertQueuedRun({ agentId, scopeKind: "issue", issueId: task,
        invocationSource: "on_demand", triggerDetail: "manual", responsibleUserId: "writer", wakeupRequestId: wake!.id,
        retryOfRunId: null, contextSnapshot: { issueId: task }, sessionIdBefore: null, continuationAttempt: 0 });
    });
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    const cleanup = registerEnvironmentCleanupWork(db, coordinator, { canRun: () => true, sweepPending: async () => {} });
    const hint = vi.fn(), unsubscribe = subscribeDeliveryWork(db, DELIVERY_QUEUES.environmentCleanup, hint);
    try {
      await cleanup.ready;
      expect(coordinator.nextWakeAt()).toBe(first + 5 * MINUTE);
      vi.setSystemTime(first + 2_000);
      await save(other);
      if (kind === "message") await save(issueId, "agent");
      expect(hint).not.toHaveBeenCalled();
      await save(issueId);
      expect(await nextEnvironmentCleanupAt(db)).toBe(first + 5_000);
      // The worker gathers hints for a second before it looks, and this clock only moves by hand.
      vi.setSystemTime(first + 3_000);
      await until("cleanup kept its five-minute alarm", () => coordinator.nextWakeAt() === first + 5_000);
      expect(errors).toEqual([]);
    } finally { unsubscribe(); cleanup.stop(); await coordinator.stop(); }
  }, 15_000);

  it("asks for a stop five seconds after it was released, also when the worker had only just looked", async () => {
    const [id] = await warmSandboxesPastWindow(1);
    await setRetryAfter(id!, Date.now() + 10 * MINUTE);
    const asked: number[] = [], errors: unknown[] = [];
    const service = gatedProvider(async () => { asked.push(Date.now()); }).worker();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    const cleanup = registerEnvironmentCleanupWork(db, coordinator, { canRun: () => true,
      sweepPending: backoffMs => service.sweepPendingCleanupLeases({ backoffMs }) });
    try {
      // The release is stamped before the worker's look and committed after it: the look that is put off finds the check already due.
      const released = new Date();
      await cleanup.ready;
      await until("the worker did not settle", () => coordinator.nextWakeAt() !== null);
      await leaveStopUnconfirmed(id!, released);
      await within("the stop was not asked for", (async () => { while (!asked.length) await realDelay(20); })(), 12_000);
      expect(asked[0]! - released.getTime()).toBeGreaterThanOrEqual(5_000);
      expect(asked[0]! - released.getTime()).toBeLessThan(7_500);
    } finally { cleanup.stop(); await coordinator.stop(); }
    expect(errors).toEqual([]);
  }, 30_000);

  it("reads the next deadline once for a burst of hints while a stop is unanswered", async () => {
    const [id] = await warmSandboxesPastWindow(1);
    const slow = gate(), errors: unknown[] = [];
    let selects = 0;
    const counted = new Proxy(db, { get(target, key) {
      if (key === "select") selects++;
      const value = Reflect.get(target, key, target);
      return typeof value === "function" ? value.bind(target) : value;
    } });
    const provider = gatedProvider(() => slow.wait);
    const service = provider.worker();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    const cleanup = registerEnvironmentCleanupWork(counted, coordinator, { canRun: () => true,
      sweepPending: backoffMs => service.sweepPendingCleanupLeases({ backoffMs }) });
    try {
      await until("the provider was not reached", () => provider.starts.includes(id!));
      await realDelay(300);
      const before = selects;
      expect(before).toBeGreaterThan(0);
      for (let hint = 0; hint < 8; hint++) { await db.transaction(tx => notifyEnvironmentCleanup(tx)); await realDelay(60); }
      expect(selects - before, "hints within the gap wait for its end").toBe(0);
      await within("the hints were dropped", (async () => { while (selects === before) await realDelay(50); })(), 7_000);
      await realDelay(300);
      expect(selects - before, "one read for all of them").toBe(before);
    } finally {
      cleanup.stop();
      slow.open();
      await within("the stop did not settle on shutdown", coordinator.stop());
    }
    expect(errors).toEqual([]);
  }, 30_000);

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
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now(), first = start + 5 * MINUTE;
    await setRetryAfter(b!, start + 10 * MINUTE);
    let completed = 0;
    const cleanup = registerEnvironmentCleanupWork(db, coordinator, { canRun: () => true,
      sweepPending: async backoffMs => {
        await service.sweepPendingCleanupLeases({ backoffMs });
        completed++;
      } });
    try {
      await until("A never reached the provider", () => provider.starts.includes(a!));
      vi.setSystemTime(first);
      const runB = await leaveStopUnconfirmed(b!);
      await until("B's cleanup commit did not wake the busy worker", () => completed > 0);
      expect(provider.starts).toEqual([a]);
      for (const [index, offset] of [5_000, 10_000, 20_000, 40_000].entries()) {
        // Moving Date doesn't fire a real timer. Check the persisted deadline
        // against ordinary spacing, then wake the worker to observe the jump.
        expect(await nextEnvironmentCleanupAt(db, 5 * MINUTE, Date.now() + 30_000)).toBe(first + offset);
        vi.setSystemTime(first + offset);
        await db.transaction(tx => notifyEnvironmentCleanup(tx));
        await until(`B missed its check at +${offset} ms while A was held`, () => completed >= index + 2);
        expect(checks[index]).toBe(first + offset);
        const row = await leaseRow(b!);
        expect(row.metadata).toMatchObject({ pendingCleanupRetryAttempts: 0, pendingCleanupController: {
          countedAttempt: false, attemptId: row.metadata?.pendingCleanupAttemptId, nextStopCheck: index + 2,
        } });
        expect(await remoteExecutionHasStopped(db, companyId, runB)).toBe(index === 3);
      }
      vi.setSystemTime(start + 350_000);
      expect(provider.starts).toEqual([a, b, b, b, b]);
      expect((await leaseRow(a!)).metadata?.pendingCleanupInFlight).toBe(true);
    } finally {
      cleanup.stop();
      slow.open();
      await within("the long stop did not settle on shutdown", coordinator.stop());
    }
    expect(errors).toEqual([]);
  }, 30_000);

  it("waits between passes when a quick deadline stays overdue behind eight live claims", async () => {
    const [a, b, ...peers] = await warmSandboxesPastWindow(9);
    const slow = gate(), passes: number[] = [], errors: unknown[] = [];
    const provider = gatedProvider(async id => { if (id === a) await slow.wait; });
    const service = provider.worker();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    await setRetryAfter(b!, Date.now() + MINUTE);
    for (const id of peers) {
      const attemptId = randomUUID();
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
        pendingCleanupAttemptId: attemptId, pendingCleanupController: { attemptId, countedAttempt: false, nextStopCheck: 2 },
        pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() + 15 * MINUTE,
      })}::jsonb` }).where(eq(environmentLeases.id, id));
    }
    const spacing = 250, admissions: number[] = [], swept: number[] = [];
    const cleanup = registerEnvironmentCleanupWork(db, coordinator, { canRun: () => true, minimumSpacingMs: spacing,
      instanceScanLease: { tryAcquire: async () => { admissions.push(Date.now()); return true; },
        nextCheckAt: () => null, deniedHolder: () => undefined },
      sweepPending: async backoffMs => {
        passes.push(Date.now());
        const result = await service.sweepPendingCleanupLeases({ backoffMs });
        swept.push(result.swept);
      } });
    try {
      await until("A never reached the provider", () => provider.starts.includes(a!));
      const runB = await leaveStopUnconfirmed(b!, new Date(Date.now() - 5_000));
      for (const pass of [1, 2]) {
        await until(`the busy worker missed overdue pass ${pass}`, () => swept.length >= pass);
        expect(swept[pass - 1], "B must be due even though it cannot take a place").toBe(1);
        expect(provider.starts).toEqual([a]);
        expect((await leaseRow(b!)).metadata?.pendingCleanupRetryAttempts).toBe(0);
      }
      await db.update(environmentLeases).set({ status: "released" }).where(eq(environmentLeases.id, peers[0]!));
      await until("B did not use the free place", () => remoteExecutionHasStopped(db, companyId, runB));
      expect(passes).toHaveLength(4);
      expect(admissions).toHaveLength(passes.length);
      for (const [i, start] of passes.slice(1).entries()) {
        expect(start - admissions[i]!, "overdue checks must not spin").toBeGreaterThanOrEqual(spacing);
      }
      expect(provider.starts).toEqual([a, b]);
    } finally {
      cleanup.stop();
      slow.open();
      await within("the full-pool sweeps did not finish on shutdown", coordinator.stop());
    }
    expect(errors).toEqual([]);
  }, 30_000);

  it("shares eight places across workers and lets the newest of ten fresh stops through in the first wave", async () => {
    const ids = await warmSandboxesPastWindow(10), quick = ids[9]!;
    for (const [index, id] of ids.entries()) await db.update(environmentLeases).set({ updatedAt: new Date(Date.now() - MINUTE + index) })
      .where(eq(environmentLeases.id, id));
    const slow = gate(), newest = gate();
    const provider = gatedProvider(id => id === quick ? newest.wait : slow.wait);
    const first = provider.worker().sweepPendingCleanupLeases();
    let second: Promise<unknown> | undefined;
    try {
      await until("the first wave did not start", () => provider.starts.length >= 8);
      expect(provider.starts.slice(0, 8)).toContain(quick);
      newest.open();
      await until("the quick stop did not free a place", () => provider.starts.length >= 9);
      second = provider.worker().sweepPendingCleanupLeases();
      await within("another worker took a ninth place or waited on the full pool", second);
      expect(provider.starts).toHaveLength(9);
    } finally {
      newest.open(); slow.open();
      await within("the two sweeps did not finish after the eight places opened", Promise.all([first, second]));
    }
    expect(provider.peak()).toBe(8);
    expect(provider.starts.sort()).toEqual(ids.sort());
    const leases = await db.select().from(environmentLeases).where(inArray(environmentLeases.id, ids));
    expect(leases).toHaveLength(10);
    for (const lease of leases) expect(hasRemoteTerminationReceipt(lease)).toBe(true);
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
    } finally {
      slow.open();
      await within("the capped and fresh sweeps did not finish", Promise.all([first, second]));
    }
    const retried = await leaseRow(provider.starts[0]!);
    expect(retried.status).toBe("pending_cleanup");
    expect(Number(retried.metadata?.pendingCleanupRetryAfterMs)).toBeGreaterThan(Date.now() + 25 * MINUTE);
  }, 30_000);

  it("lets one more capped stop through after a minute, never a third", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    await warmSandboxesPastWindow(3);
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
      pendingCleanupRetryAttempts: PENDING_CLEANUP_SWEEP_ATTEMPT_CAP })}::jsonb` });
    const slow = gate(), provider = gatedProvider(() => slow.wait);
    const sweep = () => provider.worker().sweepPendingCleanupLeases();
    const first = sweep();
    let second: Promise<unknown> | undefined;
    try {
      await until("first stop not tried", () => provider.starts.length === 1);
      vi.setSystemTime(start + MINUTE - 1);
      await within("second stop entered early", sweep());
      expect(provider.starts).toHaveLength(1);
      vi.setSystemTime(start + MINUTE);
      second = sweep();
      await until("one hung retry blocked the second capped stop", () => provider.starts.length === 2);
      vi.setSystemTime(start + 2 * MINUTE);
      await within("third capped stop entered", sweep());
      expect(new Set(provider.starts).size).toBe(2);
    } finally { slow.open(); await Promise.all([first, second]); }
  }, 20_000);

  it("bounds manual waits for a busy capped place without claiming the waiting lease", async () => {
    const [a, b] = await warmSandboxesPastWindow(2);
    const runId = (await leaseRow(b!)).heartbeatRunId!;
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
      pendingCleanupRetryAttempts: PENDING_CLEANUP_SWEEP_ATTEMPT_CAP })}::jsonb` });
    await setRetryAfter(b!, Date.now() + MINUTE);
    const slow = gate(), provider = gatedProvider(id => id === a ? slow.wait : Promise.resolve());
    const service = provider.worker(), first = service.sweepPendingCleanupLeases();
    let retries: Promise<unknown> | undefined;
    try {
      await until("first stop not tried", () => provider.starts.includes(a!));
      retries = Promise.all(Array.from({ length: 35 }, () => service.sweepPendingCleanupLeases({
        explicitRetry: { companyId, runId, actorId: randomUUID() } })));
      await within("manual retries waited for an unrelated stop", retries);
      expect(provider.starts).toEqual([a]);
      expect((await leaseRow(b!)).metadata?.pendingCleanupRetryAttempts).toBe(PENDING_CLEANUP_SWEEP_ATTEMPT_CAP);
    } finally { slow.open(); await Promise.all([first, retries]); }
    await service.sweepPendingCleanupLeases({ explicitRetry: { companyId, runId, actorId: randomUUID() } });
    expect(await remoteExecutionHasStopped(db, companyId, runId)).toBe(true);
  }, 20_000);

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
    await within("the fresh stop waited for the foreign claim", provider.worker().sweepPendingCleanupLeases());
    expect(provider.starts).toEqual([fresh]);
    expect((await leaseRow(lost!)).metadata?.pendingCleanupAttemptId).toBe(attemptId);
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      vi.setSystemTime(expires + 1);
      // Both are now due; the one that cannot take the single place stays due.
      await within("the first capped stop did not finish after expiry", provider.worker().sweepPendingCleanupLeases());
      await within("the other capped stop did not finish after expiry", provider.worker().sweepPendingCleanupLeases());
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
    } finally {
      own.open(); other.open();
      await within(`${kind} and the other sweep did not finish`, Promise.all([first, retry]));
    }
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
