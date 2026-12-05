import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { nextEnvironmentCleanupAt } from "../services/environment-cleanup-state.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../services/heartbeat.js";
import {
  nextWarmSandboxStopAt,
  stopWarmSandboxesPastWindow,
  WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS,
  WARM_SANDBOX_IDLE_TIMEOUT_KEY,
  warmSandboxWindowMetadata,
} from "../services/warm-sandbox-expiry.js";
import { prepareSupersededWarmSandboxStop } from "../services/sandbox-stop-and-retain.js";
import * as perTurnKeepUp from "../services/per-turn-keepup.js";
import { hasConfirmedSandboxStopAndRetain } from "../services/sandbox-stop-and-retain.js";
const { PER_TURN_KEEPUP_KEY, PER_TURN_KEEPUP_TAKEN_KEY, perTurnKeepUpMinutesFor, perTurnKeepUpRecord,
  readPerTurnKeepUpSettings, takeKeptUpLease } = perTurnKeepUp;

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

suite("warm sandbox expiry", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "";
  let agentId = "";
  let environmentId = "";
  let issueId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-warm-sandbox-expiry-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); environmentId = randomUUID(); issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "WSE",
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(environments).values({ id: environmentId, name: "Fake Sandbox", driver: "sandbox",
      status: "active", config: { provider: "fake", image: "ubuntu:24.04", reuseLease: true } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Warm work" });
  }, 30_000);

  afterEach(async () => {
    await db.delete(environmentLeases);
    await db.delete(heartbeatRuns);
  });

  afterAll(async () => {
    await temporary?.cleanup();
  });

  async function run(status: string) {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, invocationSource: "on_demand", status, nextEventSeq: 1 });
    return id;
  }

  async function row(id: string) {
    const [found] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, id));
    return found!;
  }

  /** The end state of a warm run: its reusable lease is retained and the
   * sandbox kept running for the next turn. */
  async function warmRetained(input: { releasedAgoMs: number; windowMs?: number | null; runStatus?: string;
    providerLeaseId?: string }) {
    const id = randomUUID(), now = Date.now();
    const runId = await run(input.runStatus ?? "succeeded");
    await db.insert(environmentLeases).values({ id, companyId, environmentId, issueId, heartbeatRunId: runId,
      status: "retained", cleanupStatus: "success", leasePolicy: "reuse_by_environment", provider: "fake",
      providerLeaseId: input.providerLeaseId ?? `sandbox://fake/${id}`,
      acquiredAt: new Date(now - input.releasedAgoMs - MINUTE), lastUsedAt: new Date(now - input.releasedAgoMs),
      metadata: { provider: "fake", reuseLease: true,
        ...(input.windowMs === null ? {} : warmSandboxWindowMetadata(input.windowMs ?? 5 * MINUTE)) } });
    return id;
  }

  it("keeps a sandbox still inside its warm window, and wakes when the window ends", async () => {
    const leaseId = await warmRetained({ releasedAgoMs: 2 * MINUTE, windowMs: 5 * MINUTE });
    const before = await row(leaseId);

    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
    expect(await row(leaseId)).toEqual(before);

    const windowEnd = before.lastUsedAt.getTime() + 5 * MINUTE + WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS;
    expect(await nextWarmSandboxStopAt(db)).toBe(windowEnd);
    // The cleanup worker sleeps until exactly that deadline: no interval scan.
    expect(await nextEnvironmentCleanupAt(db)).toBe(windowEnd);
  });

  it("stops a sandbox once its warm window has passed and keeps it for the next turn", async () => {
    const leaseId = await warmRetained({ releasedAgoMs: 8 * MINUTE, windowMs: 5 * MINUTE });

    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
    const stopping = await row(leaseId);
    expect(stopping).toMatchObject({ status: "pending_cleanup", failureReason: "sandbox_stop_pending" });
    expect(stopping.metadata?.sandboxStopAndRetain).toMatchObject({ warmWindowExpired: true, leaseId });
    // Its first stop is due now, not after the retry backoff.
    expect(await nextEnvironmentCleanupAt(db)).toBeLessThanOrEqual(Date.now());
    expect(await nextWarmSandboxStopAt(db)).toBeNull();
  });

  it("leaves the host's idle close of the warm runner time to finish before stopping its sandbox", async () => {
    const closing = await warmRetained({ releasedAgoMs: 5 * MINUTE + 3_000, windowMs: 5 * MINUTE });
    const before = await row(closing);

    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
    expect(await row(closing)).toEqual(before);
    expect(await nextWarmSandboxStopAt(db)).toBeGreaterThanOrEqual(before.lastUsedAt.getTime() + 5 * MINUTE + 90_000);

    await db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 5 * MINUTE - WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS - 1_000) })
      .where(eq(environmentLeases.id, closing));
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
  });

  it("stops the sandbox at the provider through the cleanup sweep", async () => {
    const leaseId = await warmRetained({ releasedAgoMs: 8 * MINUTE, windowMs: 5 * MINUTE });
    const teardown = vi.fn(async ({ lease }: { lease: { providerLeaseId: string | null } }) =>
      ({ providerLeaseId: lease.providerLeaseId, state: "stopped" }));

    await heartbeatService(db, { environmentRuntime: { retryPendingSandboxTeardown: teardown } as unknown as HeartbeatEnvironmentRuntime })
      .sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE });

    expect(teardown).toHaveBeenCalledOnce();
    const stopped = await row(leaseId);
    // Stopped and kept: a reusable lease the next run on the task resumes.
    expect(stopped).toMatchObject({ status: "released", cleanupStatus: "success", leasePolicy: "reuse_by_environment" });
    expect(stopped.metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped" });
    expect(stopped.metadata?.sandboxStopAndRetain).toBeUndefined();
    expect(await nextEnvironmentCleanupAt(db)).toBeNull();
  });

  it("keeps a sandbox past its window while a live run holds it", async () => {
    const providerLeaseId = `sandbox://fake/${randomUUID()}`;
    const leaseId = await warmRetained({ releasedAgoMs: 8 * MINUTE, providerLeaseId });
    const liveRun = await run("running");
    await db.insert(environmentLeases).values({ companyId, environmentId, issueId, heartbeatRunId: liveRun,
      status: "active", leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId,
      metadata: { provider: "fake", reuseLease: true } });
    const before = await row(leaseId);

    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
    expect(await row(leaseId)).toEqual(before);
    // A held sandbox is no deadline; the live run's release wakes the worker.
    expect(await nextWarmSandboxStopAt(db)).toBeNull();
  });

  it("keeps a sandbox past its window while a run on the task is starting", async () => {
    const leaseId = await warmRetained({ releasedAgoMs: 8 * MINUTE });
    await run("running");
    const before = await row(leaseId);

    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
    expect(await row(leaseId)).toEqual(before);
  });

  it("keeps a sandbox whose own run has not ended", async () => {
    const leaseId = await warmRetained({ releasedAgoMs: 8 * MINUTE, runStatus: "running" });

    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
    expect((await row(leaseId)).status).toBe("retained");
  });

  it("leaves a plugin Runner task lease to its own cleanup", async () => {
    // Its release path does not use the stop-only contract, so expiry must not
    // hand it over: the plugin could free the allocation and the task's files.
    const leaseId = await warmRetained({ releasedAgoMs: 8 * MINUTE });
    await db.update(environmentLeases).set({ metadata: { driver: "plugin", pluginId: "fake-plugin",
      runnerTaskLease: true, [WARM_SANDBOX_IDLE_TIMEOUT_KEY]: 5 * MINUTE } }).where(eq(environmentLeases.id, leaseId));
    const before = await row(leaseId);

    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
    expect(await row(leaseId)).toEqual(before);
    expect(await nextWarmSandboxStopAt(db)).toBeNull();
  });

  it("reconciles a warm sandbox left running across a restart", async () => {
    // Retained before the warm window was recorded, 35 hours ago: past the
    // longest window any run can configure.
    const leaked = await warmRetained({ releasedAgoMs: 35 * HOUR, windowMs: null });
    // Retained an hour ago with no recorded window: it could still be warm.
    const recent = await warmRetained({ releasedAgoMs: HOUR, windowMs: null });

    // At boot the cleanup worker's first pass finds the leak due now.
    expect(await nextEnvironmentCleanupAt(db)).toBeLessThanOrEqual(Date.now());
    const teardown = vi.fn(async ({ lease }: { lease: { providerLeaseId: string | null } }) =>
      ({ providerLeaseId: lease.providerLeaseId, state: "stopped" }));
    await heartbeatService(db, { environmentRuntime: { retryPendingSandboxTeardown: teardown } as unknown as HeartbeatEnvironmentRuntime })
      .sweepPendingCleanupLeases({ backoffMs: 0 });

    expect(teardown).toHaveBeenCalledOnce();
    expect(await row(leaked)).toMatchObject({ status: "released", cleanupStatus: "success" });
    expect((await row(recent)).status).toBe("retained");
    const recentRow = await row(recent);
    expect(await nextWarmSandboxStopAt(db)).toBe(recentRow.lastUsedAt.getTime() + 24 * HOUR + WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS);
  });

  /** The end state of a per-turn run kept up by per-turn keep-up: retained,
   * its stop owed on the row with a due time and owner. */
  async function keptUp(input: { deferredAgoMs: number; minutes?: number; box?: string; task?: string }) {
    const id = randomUUID(), now = Date.now();
    const runId = await run("succeeded");
    const keepUp = perTurnKeepUpRecord({ runId, minutes: input.minutes ?? 30, now: new Date(now - input.deferredAgoMs) });
    await db.insert(environmentLeases).values({ id, companyId, environmentId, issueId: input.task ?? issueId, heartbeatRunId: runId,
      status: "retained", cleanupStatus: "success", leasePolicy: "reuse_by_environment", provider: "fake",
      providerLeaseId: input.box ?? `sandbox://fake/${id}`, acquiredAt: new Date(now - input.deferredAgoMs - MINUTE),
      lastUsedAt: new Date(now - input.deferredAgoMs),
      metadata: { provider: "fake", reuseLease: true, [PER_TURN_KEEPUP_KEY]: keepUp } });
    return { id, keepUp };
  }

  it("per-turn keep-up: owes the stop at the exact due time on the row, and keeps the box until then", async () => {
    const { id, keepUp } = await keptUp({ deferredAgoMs: 2 * MINUTE });
    const before = await row(id);
    expect(before.metadata?.[PER_TURN_KEEPUP_KEY]).toMatchObject({ stopOwed: true, owner: "server", keepUpMinutes: 30 });

    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
    expect(await row(id)).toEqual(before);
    // Due exactly N minutes after the deferral, not at the warm window.
    expect(await nextWarmSandboxStopAt(db)).toBe(keepUp.dueAtMs);
    expect(await nextEnvironmentCleanupAt(db)).toBe(keepUp.dueAtMs);
  });

  it("per-turn keep-up: runs the same stop at the due time through the cleanup sweep", async () => {
    const { id } = await keptUp({ deferredAgoMs: 31 * MINUTE });

    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
    const stopping = await row(id);
    expect(stopping).toMatchObject({ status: "pending_cleanup", failureReason: "sandbox_stop_pending" });
    expect(stopping.metadata?.sandboxStopAndRetain).toMatchObject({ warmWindowExpired: true, perTurnKeepUpDue: true, leaseId: id });
    expect(await nextEnvironmentCleanupAt(db)).toBeLessThanOrEqual(Date.now());

    const teardown = vi.fn(async ({ lease }: { lease: { providerLeaseId: string | null } }) =>
      ({ providerLeaseId: lease.providerLeaseId, state: "stopped" }));
    await heartbeatService(db, { environmentRuntime: { retryPendingSandboxTeardown: teardown } as unknown as HeartbeatEnvironmentRuntime })
      .sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE });
    expect(teardown).toHaveBeenCalledOnce();
    // Stopped and kept, exactly as an immediate per-turn stop leaves it.
    expect(await row(id)).toMatchObject({ status: "released", cleanupStatus: "success", leasePolicy: "reuse_by_environment" });
    expect((await row(id)).metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped" });
  });

  it("per-turn keep-up: after a restart an overdue stop runs in the first (boot) sweep", async () => {
    const overdue = await keptUp({ deferredAgoMs: 3 * HOUR });
    const fresh = await keptUp({ deferredAgoMs: MINUTE });

    // At boot the cleanup worker's first pass finds the overdue stop due now.
    expect(await nextEnvironmentCleanupAt(db)).toBeLessThanOrEqual(Date.now());
    const teardown = vi.fn(async ({ lease }: { lease: { providerLeaseId: string | null } }) =>
      ({ providerLeaseId: lease.providerLeaseId, state: "stopped" }));
    await heartbeatService(db, { environmentRuntime: { retryPendingSandboxTeardown: teardown } as unknown as HeartbeatEnvironmentRuntime })
      .sweepPendingCleanupLeases({ backoffMs: 0 });

    expect(teardown).toHaveBeenCalledOnce();
    expect(await row(overdue.id)).toMatchObject({ status: "released", cleanupStatus: "success" });
    expect((await row(fresh.id)).status).toBe("retained");
    expect(await nextWarmSandboxStopAt(db)).toBe(fresh.keepUp.dueAtMs);
  });

  it("per-turn keep-up: the next run takes the box atomically, and a due stop that read it first misses", async () => {
    const { id, keepUp } = await keptUp({ deferredAgoMs: 5 * MINUTE });
    const stale = await row(id);
    const nextRun = await run("running");

    const take = await takeKeptUpLease(db, stale, { runId: nextRun });
    expect(take).toMatchObject({ taken: true });
    const taken = await row(id);
    expect(taken.status).toBe("retained");
    expect(taken.metadata?.[PER_TURN_KEEPUP_KEY]).toBeUndefined();
    expect(taken.metadata?.[PER_TURN_KEEPUP_TAKEN_KEY]).toMatchObject({ runId: nextRun, dueAt: keepUp.dueAt });
    expect((taken.metadata?.[PER_TURN_KEEPUP_TAKEN_KEY] as { waitedMs: number }).waitedMs).toBeGreaterThanOrEqual(5 * MINUTE);
    // A second take of the same owed stop misses.
    expect(await takeKeptUpLease(db, stale, { runId: randomUUID() })).toEqual({ taken: false });
    // A due stop that read the row before the take loses its exact swap.
    expect(await prepareSupersededWarmSandboxStop(db, stale, { warmWindowExpired: true })).toBeNull();
    expect((await row(id)).status).toBe("retained");
    // While the next run is on the task nothing stops it; it still has an owed (fallback) stop.
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
    await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, nextRun));
    expect(await nextWarmSandboxStopAt(db)).toBe((taken.metadata?.[PER_TURN_KEEPUP_TAKEN_KEY] as { fallbackDueAtMs: number }).fallbackDueAtMs);
  });

  it("per-turn keep-up: a take after the due stop claimed the box misses", async () => {
    const { id } = await keptUp({ deferredAgoMs: 31 * MINUTE });
    const stale = await row(id);
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
    expect(await takeKeptUpLease(db, stale, { runId: randomUUID() })).toEqual({ taken: false });
    expect((await row(id)).status).toBe("pending_cleanup");
  });

  async function secondTask() {
    const id = randomUUID();
    await db.insert(issues).values({ id, companyId, title: "Side-by-side work" });
    return id;
  }

  it("per-turn keep-up (A): two kept-up rows on ONE box: at the last due the box is stopped once and both rows settle", async () => {
    const box = `sandbox://fake/shared-${randomUUID()}`;
    const first = await keptUp({ deferredAgoMs: 40 * MINUTE, box });
    const last = await keptUp({ deferredAgoMs: 31 * MINUTE, box, task: await secondTask() });

    // Only the row with the LAST due carries the box's stop.
    expect(await nextWarmSandboxStopAt(db)).toBe(last.keepUp.dueAtMs);
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
    expect((await row(last.id)).status).toBe("pending_cleanup");
    expect((await row(first.id)).status).toBe("retained");

    const teardown = vi.fn(async ({ lease }: { lease: { providerLeaseId: string | null } }) =>
      ({ providerLeaseId: lease.providerLeaseId, state: "stopped" }));
    await heartbeatService(db, { environmentRuntime: { retryPendingSandboxTeardown: teardown } as unknown as HeartbeatEnvironmentRuntime })
      .sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE });
    expect(teardown).toHaveBeenCalledOnce();
    for (const id of [first.id, last.id]) {
      const settled = await row(id);
      expect(settled).toMatchObject({ status: "released", cleanupStatus: "success" });
      expect(settled.metadata?.[PER_TURN_KEEPUP_KEY]).toBeUndefined();
      expect(settled.metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped", leaseId: id });
      expect(hasConfirmedSandboxStopAndRetain(settled)).toBe(true);
    }
    expect((await row(first.id)).metadata?.perTurnKeepUpSettled).toMatchObject({ byLeaseId: last.id, state: "stopped" });
    expect(await nextWarmSandboxStopAt(db)).toBeNull();
  });

  it("per-turn keep-up (A): a box is not stopped before its last owed row is due, nor while a run is live on it", async () => {
    const box = `sandbox://fake/shared-${randomUUID()}`;
    await keptUp({ deferredAgoMs: 40 * MINUTE, box });
    const notDue = await keptUp({ deferredAgoMs: 5 * MINUTE, box, task: await secondTask() });
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
    expect(await nextWarmSandboxStopAt(db)).toBe(notDue.keepUp.dueAtMs);

    const liveBox = `sandbox://fake/live-${randomUUID()}`;
    await keptUp({ deferredAgoMs: 40 * MINUTE, box: liveBox });
    const liveRun = await run("running");
    await db.insert(environmentLeases).values({ companyId, environmentId, issueId: await secondTask(), heartbeatRunId: liveRun,
      status: "active", leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId: liveBox, metadata: {} });
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });

    // A plain retained (warm) row without any keep-up record still holds its box.
    // (End the live run first: a running run on the task holds every row of it.)
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, liveRun));
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
    const warmBox = `sandbox://fake/warm-${randomUUID()}`;
    await keptUp({ deferredAgoMs: 40 * MINUTE, box: warmBox });
    await db.insert(environmentLeases).values({ companyId, environmentId, issueId: await secondTask(),
      heartbeatRunId: await run("succeeded"), status: "retained", cleanupStatus: "success", leasePolicy: "reuse_by_environment",
      provider: "fake", providerLeaseId: warmBox, lastUsedAt: new Date(), metadata: { provider: "fake", reuseLease: true } });
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 0 });
  });

  it.each([
    ["the owed row's due is last", { warmReleasedAgoMs: 10 * MINUTE, keptDeferredAgoMs: 4 * MINUTE, keptMinutes: 3 }, "kept"],
    ["the warm row's end is last", { warmReleasedAgoMs: 8 * MINUTE, keptDeferredAgoMs: 40 * MINUTE, keptMinutes: 30 }, "warm"],
  ] as const)("one box with a warm row past its end and a kept-up owed row is stopped once, both rows settled: %s",
    async (_name, input, carrier) => {
      const box = `sandbox://fake/mixed-${randomUUID()}`;
      const warm = await warmRetained({ releasedAgoMs: input.warmReleasedAgoMs, windowMs: 5 * MINUTE, providerLeaseId: box });
      const kept = await keptUp({ deferredAgoMs: input.keptDeferredAgoMs, minutes: input.keptMinutes, box, task: await secondTask() });

      expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
      expect((await row(carrier === "kept" ? kept.id : warm)).status).toBe("pending_cleanup");
      const teardown = vi.fn(async ({ lease }: { lease: { providerLeaseId: string | null } }) =>
        ({ providerLeaseId: lease.providerLeaseId, state: "stopped" }));
      await heartbeatService(db, { environmentRuntime: { retryPendingSandboxTeardown: teardown } as unknown as HeartbeatEnvironmentRuntime })
        .sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE });
      expect(teardown).toHaveBeenCalledOnce();
      for (const id of [warm, kept.id]) {
        const settled = await row(id);
        expect(settled).toMatchObject({ status: "released", cleanupStatus: "success" });
        expect(hasConfirmedSandboxStopAndRetain(settled)).toBe(true);
      }
      expect(await nextWarmSandboxStopAt(db)).toBeNull();
    });

  it("per-turn keep-up (B): a take misses while another row's stop of the same box is in flight", async () => {
    const box = `sandbox://fake/shared-${randomUUID()}`;
    const kept = await keptUp({ deferredAgoMs: 2 * MINUTE, box });
    const stoppingRun = await run("succeeded");
    await db.insert(environmentLeases).values({ companyId, environmentId, issueId: await secondTask(), heartbeatRunId: stoppingRun,
      status: "pending_cleanup", leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId: box,
      metadata: { sandboxStopAndRetain: { schema: "paperclip.sandbox-stop-and-retain.v1" } } });
    expect(await takeKeptUpLease(db, await row(kept.id), { runId: randomUUID() })).toEqual({ taken: false });
    expect(await perTurnKeepUp.waitForKeptUpStopToSettle(db, { leaseId: kept.id, companyId, timeoutMs: 50, pollMs: 10 }))
      .toEqual({ status: "retained", stopping: true });
  });

  it("per-turn keep-up (D1): a run that resumed a kept-up box after a missed take retires its own session's holder", async () => {
    const nextRun = await run("running");
    const box = `sandbox://fake/${randomUUID()}`;
    await db.insert(environmentLeases).values({ companyId, environmentId, issueId, heartbeatRunId: nextRun,
      status: "active", leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId: box,
      metadata: { perTurnKeepUpResumed: { runId: nextRun, road: "missed" } } });
    expect(await perTurnKeepUp.runTookKeptUpBox(db, { companyId, runId: nextRun, providerLeaseId: box })).toBe(true);
  });

  it("per-turn keep-up settings: 0, missing or invalid minutes and an empty list mean today's stop", () => {
    const envId = randomUUID();
    expect(perTurnKeepUpMinutesFor(envId, readPerTurnKeepUpSettings({}))).toBe(0);
    expect(perTurnKeepUpMinutesFor(envId, readPerTurnKeepUpSettings({ PAPERCLIP_PER_TURN_KEEPUP_MINUTES: "0",
      PAPERCLIP_PER_TURN_KEEPUP_ENVIRONMENT_IDS: envId }))).toBe(0);
    expect(perTurnKeepUpMinutesFor(envId, readPerTurnKeepUpSettings({ PAPERCLIP_PER_TURN_KEEPUP_MINUTES: "30" }))).toBe(0);
    expect(perTurnKeepUpMinutesFor(envId, readPerTurnKeepUpSettings({ PAPERCLIP_PER_TURN_KEEPUP_MINUTES: "-5",
      PAPERCLIP_PER_TURN_KEEPUP_ENVIRONMENT_IDS: envId }))).toBe(0);
    expect(perTurnKeepUpMinutesFor(envId, readPerTurnKeepUpSettings({ PAPERCLIP_PER_TURN_KEEPUP_MINUTES: "30",
      PAPERCLIP_PER_TURN_KEEPUP_ENVIRONMENT_IDS: ` other, ${envId} ` }))).toBe(30);
    expect(perTurnKeepUpMinutesFor(randomUUID(), readPerTurnKeepUpSettings({ PAPERCLIP_PER_TURN_KEEPUP_MINUTES: "30",
      PAPERCLIP_PER_TURN_KEEPUP_ENVIRONMENT_IDS: envId }))).toBe(0);
  });

  it("records the run's warm window on the lease only for a warm run", () => {
    expect(warmSandboxWindowMetadata(7 * MINUTE)).toEqual({ [WARM_SANDBOX_IDLE_TIMEOUT_KEY]: 7 * MINUTE });
    expect(warmSandboxWindowMetadata(undefined)).toEqual({});
    expect(warmSandboxWindowMetadata(0)).toEqual({});
  });
});
