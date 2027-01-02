import { AsyncLocalStorage } from "node:async_hooks";
import { hostname } from "node:os";
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, budgetEvaluationWork, budgetIncidents, budgetPolicies, budgetResumeClaims, companies, companyMemberships, completionContracts, costEvents, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, projects } from "@paperclipai/db";
import { DELIVERY_QUEUES as q, type DeliveryQueue } from "../services/delivery-work-notifications.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const shared = {
  registerExternalConversationSettlementWork: q.externalConversationSettlement,
  registerNativeRecoveryNoticeWork: q.nativeRecoveryNotices,
  registerNativeRunProjectionWork: q.nativeRunProjection,
  registerNativeStatusReassessmentWork: q.nativeStatusReassessment,
  registerNativeReviewResponseWork: q.nativeReviewResponse,
  registerNativePendingEffectWork: q.nativePendingEffects,
  registerAutomaticCompletionReviewWork: q.automaticCompletionReviews,
  registerObsoletePolicyReviewWork: q.obsoletePolicyReviews,
  registerCapturedInstructionCommitWork: q.instructionCommit,
  registerProviderLimitResumeWork: q.providerLimitResume,
} as const;
const retained = {
  registerNativeResultCommitWork: q.nativeResultCommit,
  registerNativeResponsePresentationWork: q.nativeResponsePresentation,
  registerCancelledWorkspacePreservationWork: q.cancelledWorkspacePreservation,
  registerNativeEnvironmentSettlementWork: q.nativeEnvironmentSettlement,
  registerNativeWorkspaceFinalizationWork: q.nativeWorkspaceFinalization,
  registerRetainedNativeSessionCleanupWork: q.retainedNativeSessionCleanup,
  registerUnsafeWorkspaceExportWork: q.unsafeWorkspaceExportRecovery,
  registerStoppedInstructionCollectionWork: q.instructionCollection,
  registerInstructionDirectoryCleanupWork: q.directoryCleanup,
  registerScheduledRetryCancellationWork: q.scheduledRetryCancellation,
  registerResidualRecoveryWork: q.activeExecutionRecovery,
  registerActiveRunSilenceWork: q.activeRunSilence,
  registerDeferredReceiptWork: q.deferredExecutionReceipts,
  registerIssueStateRecoveryWork: q.staleIssueLocks,
  registerRunDispatchWork: q.queuedRunDispatch,
} as const;
const setting = "PAPERCLIP_SERVER_SHARED_WORK";
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
const stops: (() => Promise<void>)[] = [];
beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("controller-shared-work-"); }, 60_000);
afterEach(async () => {
  const failures: unknown[] = [];
  for (const stop of stops.splice(0).reverse()) await stop().catch(error => failures.push(error));
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  expect(failures).toEqual([]);
});
afterAll(async () => { await database?.cleanup(); });

// Separate module graphs for process settings and separate pools/listeners for actual PostgreSQL commits.
async function controller(value?: string, crossProcess = true) {
  vi.resetModules();
  vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(crossProcess));
  vi.stubEnv(setting, value);
  const { logger } = await import("../middleware/logger.js");
  const warnings = vi.spyOn(logger, "warn");
  const { createDb, closeCheckpointDb, closeLivenessDb } = await import("@paperclipai/db");
  const { databaseWorkPending, publishDatabaseWorkSettled } = await import("@paperclipai/db/work-signals");
  const { idleWorkSnapshot, readTaskDrain, startTaskDrain, stopTaskDrain } = await import("../services/task-admission.js");
  const { startCrossProcessWork } = await import("../services/cross-process-work.js");
  const { createDeliveryWorkCoordinator } = await import("../services/delivery-work-coordinator.js");
  const { notifyDeliveryWork } = await import("../services/delivery-work-notifications.js");
  const { heartbeatService } = await import("../services/heartbeat.js");
  const { createRunStartHandover, registerRunStartHandover } = await import("../services/run-start-handover.js");
  const { registerScheduledWork } = await import("../services/scheduled-work.js");
  const db = createDb(database.connectionString);
  const errors: unknown[] = [];
  const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: crossProcess,
    canRun: () => true, onError: error => errors.push(error) });
  const disconnect = crossProcess ? await startCrossProcessWork(db, database.connectionString) : undefined;
  const heartbeat = heartbeatService(db);
  const source = new AsyncLocalStorage<DeliveryQueue>();
  const counts = new Map<DeliveryQueue, number>();
  db.$client.options.debug = () => {
    const queue = source.getStore();
    if (queue) counts.set(queue, (counts.get(queue) ?? 0) + 1);
  };
  const collected = new Set<DeliveryQueue>();
  const { registerScopedDeadlineWork } = await import("../services/scoped-deadline-work.js");
  const register = coordinator.register;
  coordinator.register = (queue, task) => {
    return register(queue, { ...task, onSettled: hints => { collected.add(queue); task.onSettled?.(hints); },
      run: signal => source.run(queue, () => task.run(signal)) });
  };
  const cleanup: (() => void)[] = [];
  stops.push(async () => {
    await coordinator.stop();
    for (const stop of cleanup) stop();
    await disconnect?.();
    await heartbeat.drainActiveRunExecutions();
    await closeCheckpointDb(db, 1);
    await closeLivenessDb(db, 1);
    await db.$client.end({ timeout: 1 });
    expect(errors).toEqual([]);
  });
  async function start(workers: typeof shared | typeof retained) {
    for (const name of Object.keys(workers) as (keyof typeof shared | keyof typeof retained)[]) {
      const handle = heartbeat[name](coordinator, () => true);
      if (name === "registerNativeResponsePresentationWork" || name === "registerNativeWorkspaceFinalizationWork"
        || name === "registerRetainedNativeSessionCleanupWork") cleanup.push(handle.stop);
      await handle.ready;
    }
  }
  const hint = (queue: DeliveryQueue) => db.transaction(tx => notifyDeliveryWork(tx, queue,
    JSON.stringify({ companyId: randomUUID(), issueId: randomUUID() })));
  const leases = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: e => errors.push(e) });
  async function admit() {
    const { registerControllerInstanceDb } = await import("../services/controller-instance-lease.js");
    registerControllerInstanceDb(db);
    const starts = createRunStartHandover({ db, coordinator: leases, canDispatch: () => !readTaskDrain(new Date()), crossProcessWork: true });
    registerRunStartHandover(starts);
    stops.push(async () => { await starts.stop(); registerRunStartHandover(null); await leases.stop(); stopTaskDrain(); });
    await starts.ready;
    await starts.begin();
    expect(starts.isReady()).toBe(true);
    return starts.readReadiness();
  }
  async function schedule() {
    let ticks = 0;
    const work = registerScheduledWork(coordinator, { retryMs: 1000, canRun: () => true,
      tickAgentTimers: (_signal, canContinue) => { ticks++; return heartbeat.tickAgentTimers(new Date(), canContinue); },
      nextAgentTimerAt: canContinue => heartbeat.nextAgentTimerAt(new Date(), canContinue),
      tickIssueMonitors: () => heartbeat.tickIssueMonitors(), nextIssueMonitorAt: () => heartbeat.nextIssueMonitorAt(),
      tickRoutines: async () => {}, nextRoutineRunAt: async () => null });
    await Promise.all([work.timers.ready, work.monitors.ready, work.routines.ready]);
    return ticks;
  }
  function probe(id: string) {
    return registerScopedDeadlineWork<{ id: string; companyId: string; dueAt: number }, string>(coordinator, {
      queue: q.nativeStatusReassessment, decodeScope: hint => hint === "*" ? undefined : hint, matches: () => true,
      load: async scope => scope ? [] : (await db.select({ id: companies.id }).from(companies).where(eq(companies.id, id)))
        .map(row => ({ ...row, companyId: row.id, dueAt: Date.now() })),
      check: async entry => {
        await db.update(companies).set({ name: sql`${companies.name} || '!'` })
          .where(sql`${companies.id} = ${entry.id} and ${companies.name} = 'gap'`);
        return null;
      },
    }, () => !readTaskDrain(new Date()));
  }
  function reader(reads: string[]) {
    return registerScopedDeadlineWork<{ id: string; companyId: string; dueAt: number }, string>(coordinator, {
      queue: q.strandedAssignments, initialHint: "changed", decodeScope: hint => hint === "*" ? undefined : hint, matches: () => true,
      load: async scope => { reads.push(scope ?? "*"); return []; }, check: async () => null,
    }, () => !readTaskDrain(new Date()));
  }
  async function budget() {
    const { registerBudgetEnforcementWork } = await import("../services/budget-enforcement-worker.js");
    const { deliverBudgetResumeContinuations } = await import("../services/budget-resume-continuation.js");
    const work = registerBudgetEnforcementWork(db, coordinator, { cancelWorkForScope: heartbeat.cancelBudgetScopeWork,
      deliverResumeContinuations: () => deliverBudgetResumeContinuations(db, { resumeTaskRetry: heartbeat.resumeTaskRetry }) });
    cleanup.push(() => { void work.stop(); });
    await work.ready;
  }
  const { publishLiveEvent } = await import("../services/live-events.js");
  return { db, heartbeat, start, hint, admit, reader, schedule, coordinator, counts, collected, idleWorkSnapshot, budget, publishLiveEvent,
    probe, crash: async () => { await leases.stop(); await coordinator.stop(); }, startTaskDrain, stopTaskDrain,
    databaseWorkPending, publishDatabaseWorkSettled, warnings };
}

const sharedQueues = Object.values(shared), retainedQueues = [...Object.values(retained), q.scheduledRetryDispatch];
describe("controllers sharing a database", () => {
  it("reads the shared rows on the default controller alone after a commit on the other one", async () => {
    const full = await controller();
    await full.admit();
    await full.start(shared);
    const carrier = await controller("1");
    await carrier.admit();
    await carrier.start(shared);
    await carrier.start(retained);
    expect([...full.counts.keys()].sort()).toEqual([...sharedQueues].sort());
    full.counts.clear();
    carrier.counts.clear();
    for (const [reader, queues] of [[full, sharedQueues], [carrier, retainedQueues]] as const) {
      for (const queue of queues) {
        await carrier.hint(queue);
        // A resting server with no run of its own looks every ten seconds.
        await vi.waitFor(() => expect(reader.counts.get(queue), queue).toBeGreaterThan(0), { timeout: 15_000 });
      }
    }
    process.stdout.write(`after commit ${JSON.stringify({ full: Object.fromEntries(full.counts), carrier: Object.fromEntries(carrier.counts) })}\n`);
    expect(sharedQueues.filter(queue => carrier.counts.has(queue))).toEqual([]);
    expect(sharedQueues.filter(queue => carrier.collected.has(queue))).toEqual([]);
    await expect(carrier.db.transaction(async tx => {
      const { notifyDeliveryWork } = await import("../services/delivery-work-notifications.js");
      await notifyDeliveryWork(tx, q.nativeStatusReassessment);
      throw new Error("failed status");
    })).rejects.toThrow("failed status");
    await vi.waitFor(() => expect(carrier.databaseWorkPending(carrier.db, q.nativeStatusReassessment)).toBe(false), { timeout: 5_000 });

    // An accepted-result event can signal just this one queue. Only its writer can reconcile a failed transaction.
    const { notifyNativeResponsePresentation } = await import("../services/native-response-presentation-notifications.js");
    await expect(carrier.db.transaction(async tx => {
      await notifyNativeResponsePresentation(tx, { companyId: randomUUID(), runId: randomUUID() });
      throw new Error("failed event write");
    })).rejects.toThrow("failed event write");
    expect(carrier.databaseWorkPending(carrier.db, q.nativeResponsePresentation)).toBe(true);
    await vi.waitFor(() => expect(carrier.databaseWorkPending(carrier.db, q.nativeResponsePresentation)).toBe(false), { timeout: 5_000 });
  }, 240_000);

  it("reads only on the oldest of three", async () => {
    const servers: Awaited<ReturnType<typeof controller>>[] = [];
    for (let i = 0; i < 3; i++) {
      const server = await controller("1");
      await server.admit();
      await server.start(shared);
      server.counts.clear();
      servers.push(server);
    }
    for (const queue of sharedQueues) {
      await servers[2]!.hint(queue);
      await vi.waitFor(() => expect(servers[0]!.counts.get(queue), queue).toBeGreaterThan(0), { timeout: 5000 });
    }
    await new Promise(resolve => setTimeout(resolve, 1100));
    expect(servers.map(s => s.counts.size)).toEqual([sharedQueues.length, 0, 0]);
  }, 60_000);

  it.each([true, false])("takes over a missed row once after drain=%s", async drain => {
    const id = randomUUID(), losers = [];
    const n = drain ? 1 : 2;
    for (let i = 0; i < n; i++) {
      const server = await controller(String(n));
      await server.admit();
      await server.probe(id).ready;
      expect(server.counts.has(q.nativeStatusReassessment)).toBe(true);
      losers.push(server);
    }
    const next = await controller(String(n));
    await next.admit();
    const worker = next.probe(id);
    await worker.ready;
    expect(worker.reconciliationSnapshot().reconciled).toBe(true);
    expect(next.counts.size).toBe(0);
    const at = Date.now();
    await next.db.insert(companies).values({ id, name: "gap", issuePrefix: drain ? "DRN" : "GAP" });
    if (drain) losers[0]!.startTaskDrain();
    else await Promise.all(losers.map(s => s.crash())); // Leave the leases intact; no release notification.
    await vi.waitFor(async () => expect((await next.db.select().from(companies).where(eq(companies.id, id)))[0]?.name)
      .toBe("gap!"), { timeout: drain ? 7_000 : 59_000 });
    process.stdout.write(`takeover after ${Date.now() - at} ms, drain=${drain}\n`);
    if (drain) {
      const old = losers[0]!;
      old.counts.clear();
      old.stopTaskDrain();
      await vi.waitFor(() => expect(old.counts.size).toBe(1), { timeout: 10_000 });
      await new Promise(resolve => setTimeout(resolve, 11_000));
      expect((await next.db.select().from(companies).where(eq(companies.id, id)))[0]?.name).toBe("gap!");
      next.collected.clear();
      await next.hint(q.nativeStatusReassessment);
      expect(next.collected.size).toBe(0);
    }
  }, 90_000);

  it("goes on stopping work over budget while it is emptied, unless another server is ready", async () => {
    const first = await controller("1");
    await first.admit();
    await first.budget();
    const next = await controller("1");
    await next.admit();
    await next.budget();
    const companyId = randomUUID();
    await next.db.insert(companies).values({ id: companyId, name: "Budgets", issuePrefix: "BUD" });
    // A charge over its budget that this server has saved.
    async function charge(from: typeof first) {
      const agentId = randomUUID();
      await from.db.insert(agents).values({ id: agentId, companyId, name: `Spender ${agentId}`, adapterType: "process" });
      await from.db.insert(budgetPolicies).values({ companyId, scopeType: "agent", scopeId: agentId, windowKind: "lifetime", amount: 100 });
      await from.db.insert(costEvents).values({ companyId, agentId, provider: "made-up", biller: "made-up", billingType: "metered_api",
        model: "made-up", costCents: 150, occurredAt: new Date() });
      await from.db.insert(budgetEvaluationWork).values({ companyId, agentId });
      await from.hint(q.budgetEnforcement);
      return agentId;
    }
    const stopped = (agentId: string) => vi.waitFor(async () => {
      const [policy] = await next.db.select().from(budgetPolicies).where(eq(budgetPolicies.scopeId, agentId));
      expect([policy!.enforcementVersion, policy!.enforcementDeliveredVersion]).toEqual([1, 1]);
      expect(await next.db.select().from(budgetIncidents).where(eq(budgetIncidents.scopeId, agentId))).toHaveLength(1);
    }, { timeout: 15_000 });
    const asks = (server: typeof first) => server.counts.get(q.budgetEnforcement) ?? 0;

    await new Promise(resolve => setTimeout(resolve, 2_000));
    for (const server of [first, next]) server.counts.clear();
    await stopped(await charge(next));
    expect([asks(first) > 0, asks(next)], "both are ready").toEqual([true, 0]);

    first.startTaskDrain();
    await vi.waitFor(() => expect(asks(next)).toBeGreaterThan(0), { timeout: 10_000 });
    await new Promise(resolve => setTimeout(resolve, 2_000));
    for (const server of [first, next]) server.counts.clear();
    await stopped(await charge(first));
    expect([asks(first), asks(next) > 0], "the older one is being emptied").toEqual([0, true]);

    next.startTaskDrain();
    await vi.waitFor(() => expect(asks(first)).toBeGreaterThan(0), { timeout: 25_000 });
    for (const server of [first, next]) server.counts.clear();
    await stopped(await charge(next));
    expect([asks(first) > 0, asks(next) > 0], "both are being emptied").toEqual([true, true]);
  }, 120_000);

  it("tells the carrying server of a Stop over budget that ended on a resting one", async () => {
    const carrier = await controller("1");
    await carrier.admit();
    await carrier.budget();
    const resting = await controller("1");
    await resting.admit();
    await resting.budget();
    const { db } = resting, companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
    const policyId = randomUUID(), incidentId = randomUUID(), ago = new Date(Date.now() - 60_000);
    await db.insert(companies).values({ id: companyId, name: "Resume", issuePrefix: "RES" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Work", status: "done", assigneeAgentId: agentId });
    await db.insert(budgetPolicies).values({ id: policyId, companyId, scopeType: "agent", scopeId: agentId, windowKind: "lifetime", amount: 1_000 });
    await db.insert(budgetIncidents).values({ id: incidentId, companyId, policyId, scopeType: "agent", scopeId: agentId, metric: "billed_cents",
      windowKind: "lifetime", windowStart: ago, windowEnd: new Date(), thresholdType: "hard", amountLimit: 100, amountObserved: 150, status: "resolved" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", contextSnapshot: { issueId }, startedAt: ago });
    await new Promise(resolve => setTimeout(resolve, 2_000));
    await db.insert(budgetResumeClaims).values({ runId, companyId, incidentId, actorUserId: "someone" });
    for (const server of [carrier, resting]) server.counts.clear();
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    resting.publishLiveEvent({ companyId, type: "heartbeat.run.status", payload: { runId, status: "cancelled" } });
    await vi.waitFor(async () => expect((await db.select().from(budgetResumeClaims).where(eq(budgetResumeClaims.runId, runId)))[0]!.state)
      .not.toBe("pending"), { timeout: 15_000 });
    expect(carrier.counts.get(q.budgetEnforcement)).toBeGreaterThan(0);
    expect(resting.counts.has(q.budgetEnforcement)).toBe(false);
  }, 60_000);

  it("starts with its ordinary first look and reads everything only as a carrier", async () => {
    const servers: { server: Awaited<ReturnType<typeof controller>>; reads: string[] }[] = [];
    for (let i = 0; i < 2; i++) {
      const server = await controller("1"), reads: string[] = [];
      await server.reader(reads).ready;
      expect(reads, "before its lease").toEqual(["changed"]);
      await server.admit();
      servers.push({ server, reads });
    }
    const [older, newer] = servers as [typeof servers[number], typeof servers[number]];
    await vi.waitFor(() => expect(older.reads).toEqual(["changed", "*"]), { timeout: 5_000 });
    await new Promise(resolve => setTimeout(resolve, 7_000));
    expect(newer.reads, "behind an older one").toEqual(["changed"]);
    older.server.startTaskDrain();
    await vi.waitFor(() => expect(newer.reads).toEqual(["changed", "*"]), { timeout: 7_000 });
    expect(older.reads).toEqual(["changed", "*"]);
  }, 60_000);

  it("does not start a scope collector, schedule a wake or take an idle hold for 100,000 hints", async () => {
    const oldest = await controller("1");
    await oldest.admit();
    const carrier = await controller("1");
    await carrier.admit();
    await carrier.start(shared);
    const issue = carrier.heartbeat.registerIssueStateRecoveryWork(carrier.coordinator, () => true);
    const receipts = carrier.heartbeat.registerDeferredReceiptWork(carrier.coordinator, () => true);
    await Promise.all([issue.ready, receipts.ready]);
    const parked = [...sharedQueues, q.strandedAssignments, q.resolvedDependencies, q.orphanBlockers, q.activeRecoveryActions,
      q.taskWatchdogs, q.taskRetryReceiptSettlement, q.nativeStatusWakeIntents];
    carrier.counts.clear();
    const before = carrier.idleWorkSnapshot();
    for (let i = 0; i < 100_000; i++) {
      carrier.publishDatabaseWorkSettled(carrier.db, parked[i % parked.length]!, JSON.stringify({ companyId: randomUUID() }));
    }
    process.stdout.write(`100000 hints ${JSON.stringify({ collectors: carrier.collected.size, next: carrier.coordinator.nextWakeAt(), idle: carrier.idleWorkSnapshot() })}\n`);
    expect(carrier.coordinator.nextWakeAt()).toBeNull();
    expect(carrier.collected.size).toBe(0);
    expect(carrier.counts.size).toBe(0);
    expect(carrier.idleWorkSnapshot()).toEqual({ ...before, active: 0 });
    const probes = [q.staleIssueLocks, q.assignedWorkInvariant, q.deferredExecutionReceipts];
    for (let i = 0; i < 100_000; i++) {
      carrier.publishDatabaseWorkSettled(carrier.db, probes[i % probes.length]!, JSON.stringify({ companyId: randomUUID() }));
    }
    await vi.waitFor(() => expect(carrier.counts.size).toBeGreaterThanOrEqual(2), { timeout: 15_000 });
    await new Promise(resolve => setTimeout(resolve, 1200));
    process.stdout.write(`local probes ${JSON.stringify(Object.fromEntries(carrier.counts))}\n`);
    expect([...carrier.counts.values()].every(n => n === 1)).toBe(true);
    expect(carrier.coordinator.nextWakeAt()).toBeNull();
    await carrier.coordinator.stop();
  });

  it("still runs a due agent timer once on the oldest ready controller", async () => {
    const oldest = await controller("1");
    await oldest.start(shared);
    const first = await oldest.admit();
    const peer = await controller("1");
    const next = await peer.admit();
    await peer.start(shared);
    expect(next.peers.map(row => row.bootId)).toContain(first.self!.bootId);
    const companyId = randomUUID();
    await oldest.db.insert(companies).values({ id: companyId, name: "Timers", issuePrefix: "TMR",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: randomUUID() });
    await oldest.db.insert(agents).values({ companyId, name: "Timer", status: "idle", lifecycleState: "ready",
      adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "console.log('timer')"], cwd: process.cwd() },
      lastHeartbeatAt: new Date(Date.now() - 1_200_000), runtimeConfig: { heartbeat: { enabled: true, intervalSec: 600 } } });
    expect(await peer.schedule()).toBe(0);
    expect(await oldest.schedule()).toBe(1);
    expect(oldest.counts.get(q.agentTimers)).toBeGreaterThan(0);
    oldest.counts.delete(q.issueMonitors);
    await peer.hint(q.issueMonitors);
    await vi.waitFor(() => expect(oldest.counts.get(q.issueMonitors)).toBeGreaterThan(0), { timeout: 5_000 });
    expect(await oldest.db.select({ source: heartbeatRuns.invocationSource }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.companyId, companyId))).toEqual([{ source: "timer" }]);
    expect(oldest.counts.has(q.nativeStatusReassessment)).toBe(true);
    expect(peer.counts.has(q.nativeStatusReassessment)).toBe(false);
  });

  it("checks only local locks and receipts, then ignores a recent saved pass on takeover", async () => {
    const first = await controller("1");
    await first.admit();
    const second = await controller("1");
    await second.admit();
    const { db, coordinator } = second;
    const { currentProcessSpaceHash } = await import("../services/controller-process-identity.js");
    const { PROCESS_IDENTITY_RECORDED, recordedLocalExecutionStopped } = await import("../services/native-local-process-stop.js");
    const { registerIssueRecoveryWork } = await import("../services/recovery/work.js");
    const { registerDeferredReceiptWork } = await import("../services/heartbeat/deferred-receipt-work.js");
    const companyId = randomUUID(), agentId = randomUUID(), old = new Date(Date.now() - 7_200_000);
    await db.insert(companies).values({ id: companyId, name: "Mixed", issuePrefix: "MIX" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Work", adapterType: "process", createdAt: old, updatedAt: old });
    const task = async (local: boolean) => {
      const issueId = randomUUID(), requestId = randomUUID();
      const processHostHash = local ? currentProcessSpaceHash() : "remote";
      await db.insert(issues).values({ id: issueId, companyId, assigneeAgentId: agentId, title: "Work", status: "in_progress", createdAt: old, updatedAt: old });
      const [running, stopped] = await db.insert(heartbeatRuns).values(["running", "cancelled"].map(status => ({
        companyId, agentId, status, contextSnapshot: { issueId }, processPid: 99_999_993, processGroupId: 99_999_993,
        processStartedAt: old, processHostHash, controllerProcess: { hostHash: processHostHash }, createdAt: old, updatedAt: old,
      }))).returning();
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: stopped!.id, seq: 1, eventType: PROCESS_IDENTITY_RECORDED,
        payload: { hostname: local ? hostname() : "another-host", targetKind: "local", processPid: stopped!.processPid,
          processGroupId: stopped!.processGroupId, processStartedAt: old.toISOString() }, createdAt: old });
      await db.update(issues).set({ executionRunId: running!.id, updatedAt: old }).where(eq(issues.id, issueId));
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "execution_recovery", cause: "process_lost",
        evidence: { runId: stopped!.id }, fingerprint: issueId, nextAction: "retry", createdAt: old, updatedAt: old });
      await db.insert(agentWakeupRequests).values({ companyId, agentId, id: requestId, source: "automation", requestedByActorType: "user",
        reason: "issue_execution_deferred", status: "deferred_issue_execution", payload: { issueId, executionWait: {} }, createdAt: old, updatedAt: old });
      return { issueId, requestId, stopped: stopped! };
    };
    const here = await task(true), there = await task(false);
    const waiting = randomUUID();
    await db.insert(issues).values({ id: waiting, companyId, title: "Quiet", assigneeAgentId: agentId, status: "todo", createdAt: old, updatedAt: old });
    await db.execute(sql`insert into issue_recovery_full_passes (company_id,queue,started_at) values (${companyId},${q.strandedAssignments},now())`);
    const locks: string[] = [], receipts: string[] = [], assignments: string[] = [];
    const suspects: string[] = [];
    const schedulingSuppressed = async () => false;
    const recovery = registerIssueRecoveryWork(db, coordinator, {
      schedulingSuppressed, stranded: async s => assignments.push(s.issueId), orphanBlockers: async () => {}, recoveryActions: async () => {},
      dependencies: async () => ({ enqueueFailed: 0 }), watchdogs: async () => ({ incomplete: 0 }), locks: async s => locks.push(s.issueId),
      assignedWork: { listSuspects: async scope => { if (scope.issueId) suspects.push(scope.issueId); return []; }, checkIssue: async () => {} },
    }, () => true);
    const deferred = registerDeferredReceiptWork(db, coordinator, {
      schedulingSuppressed, createNativeBatch: () => async () => {}, settleTaskChat: async () => {},
      resume: async s => { if (s.requestId) receipts.push(s.requestId); },
    }, () => true);
    await Promise.all([recovery.ready, deferred.ready]);
    expect(await recordedLocalExecutionStopped(db, here.stopped)).toBe(true);
    expect(await recordedLocalExecutionStopped(db, there.stopped)).toBe(false);
    expect({ locks, receipts, assignments, suspects }).toEqual({ locks: [here.issueId], receipts: [here.requestId], assignments: [], suspects: [here.issueId] });
    expect(recovery.watchdogs.reconciliationSnapshot().reconciled).toBe(true);
    second.counts.clear();
    for (const queue of [q.strandedAssignments, q.resolvedDependencies, q.orphanBlockers, q.activeRecoveryActions,
      q.taskWatchdogs, q.taskRetryReceiptSettlement, q.nativeStatusWakeIntents]) await second.hint(queue);
    await new Promise(resolve => setTimeout(resolve, 1100));
    expect(second.counts.size).toBe(0);
    first.startTaskDrain();
    await vi.waitFor(() => {
      expect(assignments).toContain(waiting);
      expect(receipts).toContain(there.requestId);
      expect(locks).toContain(there.issueId);
    }, { timeout: 7500 });
    await db.update(issues).set({ status: "done", executionRunId: null }).where(eq(issues.companyId, companyId));
    await db.update(heartbeatRuns).set({ status: "cancelled", processPid: null, processGroupId: null }).where(eq(heartbeatRuns.companyId, companyId));
    await db.update(agentWakeupRequests).set({ status: "cancelled" }).where(eq(agentWakeupRequests.companyId, companyId));
    await db.update(companies).set({ status: "archived" }).where(eq(companies.id, companyId));
  }, 60_000);

  it("lets a full peer recover a deferred message and an interrupted task with no next step", async () => {
    const peer = await controller();
    const oldest = await controller("1");
    await oldest.admit();
    const carrier = await controller("1");
    await carrier.admit();
    await carrier.start(shared);
    const { db } = carrier;
    const companyId = randomUUID(), person = randomUUID(), issueId = randomUUID(), other = randomUUID();
    const ago = new Date(Date.now() - 4 * 60 * 60_000);
    await db.insert(authUsers).values({ id: person, name: "Reader", email: `${person}@example.test`, createdAt: ago, updatedAt: ago });
    await db.insert(companies).values({ id: companyId, name: "Recovery", issuePrefix: "REC", defaultResponsibleUserId: person });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    const agentId = randomUUID(), otherAgent = randomUUID();
    await db.insert(agents).values([agentId, otherAgent].map(id => ({ id, companyId, name: `Worker ${id}`, adapterType: "process", status: "idle",
      runtimeConfig: { heartbeat: { enabled: true, wakeOnDemand: true } } })));
    await db.insert(issues).values([issueId, other].map(id => ({ id, companyId, title: "Work", assigneeAgentId: id === issueId ? agentId : otherAgent,
      responsibleUserId: person, status: id === issueId ? "done" : "in_progress", createdAt: ago, updatedAt: ago })));
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values([
      { id: runId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
        contextSnapshot: { issueId }, finishedAt: ago, createdAt: ago },
      { companyId, agentId: otherAgent, status: "interrupted", errorCode: "server_shutdown_interrupted", livenessState: "needs_followup",
        contextSnapshot: { issueId: other, taskId: other }, createdAt: ago, startedAt: ago, finishedAt: ago },
    ]);
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed" });
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, body: "One more thing", authorType: "user", authorUserId: person });
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId, commentId, mutation: "comment", _paperclipWakeContext: { issueId, taskId: issueId, commentId,
        wakeCommentId: commentId, wakeCommentIds: [commentId], wakeReason: "issue_commented", source: "issue.comment" } } });
    // Inspect the actual saved starts before any provider can take them.
    await peer.heartbeat.registerDeferredReceiptWork(peer.coordinator, () => true).ready;
    await peer.heartbeat.registerIssueStateRecoveryWork(peer.coordinator, () => true, { backstopMs: 0 }).ready;
    const { deliverReconciledExecutions } = await import("../services/execution-recovery-resolution.js");
    await deliverReconciledExecutions(peer.db, peer.heartbeat.wakeup);
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    const queued = runs.filter(run => run.status === "queued").map(run => run.contextSnapshot);
    expect(queued).toEqual(expect.arrayContaining([
      expect.objectContaining({ issueId, wakeCommentIds: [commentId] }), expect.objectContaining({ issueId: other }),
    ]));
    expect(queued).toHaveLength(2);
    expect(carrier.counts.size).toBe(0);
  });

  it("retries a failed copy-back at its saved deadline while resting", async () => {
    const first = await controller("1");
    await first.admit();
    const other = await controller("1");
    await other.admit();
    await other.start(shared);
    const { db, heartbeat, coordinator } = other;
    const companyId = randomUUID(), agentId = randomUUID(), projectId = randomUUID(), issueId = randomUUID();
    const runId = randomUUID(), resultId = randomUUID(), completionContractId = randomUUID(), executionWorkspaceId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Save", issuePrefix: "SAV" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", adapterType: "paperclip_runner", status: "running" });
    await db.insert(projects).values({ id: projectId, companyId, name: "Save", status: "active" });
    const binding = { pluginId: randomUUID(), projectId, executionWorkspaceId, projectWorkspaceId: randomUUID(),
      sourceRevision: "fixture-revision", workspaceRef: "provider:removed-plugin" };
    await db.insert(executionWorkspaces).values({ id: executionWorkspaceId, companyId, projectId, name: "Removed plugin",
      providerType: "plugin", providerRef: binding.workspaceRef, mode: "isolated_workspace", strategyType: "git_worktree",
      branchName: "task-branch", metadata: { workspaceProvider: binding } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Save", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(completionContracts).values({ id: completionContractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "test-v1", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { objective: "Save" }, canonicalSha256: `contract-${completionContractId}`, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
      completionContractId, runnerProfileJson: { nativeExecutionInput: { binding: { executionWorkspaceId } } } });
    await db.insert(nativeRunResults).values({ id: resultId, companyId, runId, issueId, completionContractId, serverFingerprint: `result-${resultId}`,
      schemaStatus: "accepted", resultJson: {}, canonicalSha256: `result-${resultId}` });
    await db.insert(nativeRunFinalizations).values({ companyId, runId, issueId, phase: "result_accepted", resultId });
    const worker = heartbeat.registerNativeWorkspaceFinalizationWork(coordinator, () => true);
    const read = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then(([row]) => row!);
    try {
      await worker.ready;
      const failed = await read();
      expect(failed.failureDetail).toMatchObject({ workspaceFinalizeAttempt: 1 });
      await vi.waitFor(async () => expect((await read()).failureDetail).toMatchObject({ workspaceFinalizeAttempt: 2 }),
        { timeout: 36_000, interval: 200 });
      expect(Date.now() - failed.nextAttemptAt!.getTime()).toBeLessThan(5000);
      expect(sharedQueues.filter(queue => other.counts.has(queue))).toEqual([]);
    } finally { worker.stop(); }
  }, 100_000);

  it.each([["on", true, 1], ["not-a-role", true, 1], ["0", true, 1], ["1.2", true, 1], ["1", false, 1], ["1", true, 0]] as const)(
    "keeps the queues for %s with cross-process work %s and warns only about the setting", async (value, crossProcess, count) => {
      const full = await controller(value, crossProcess);
      await full.start(shared);
      expect([...full.counts.keys()].sort()).toEqual([...sharedQueues].sort());
      const warnings = full.warnings.mock.calls.filter(call => JSON.stringify(call).includes(setting));
      expect(warnings).toHaveLength(count);
      if (count) expect(JSON.stringify(warnings)).not.toContain("not-a-role");
    });
});
