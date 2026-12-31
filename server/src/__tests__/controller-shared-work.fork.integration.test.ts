import { AsyncLocalStorage } from "node:async_hooks";
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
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
  return { db, heartbeat, start, hint, admit, schedule, coordinator, counts, collected, idleWorkSnapshot,
    probe, crash: leases.stop, startTaskDrain, stopTaskDrain,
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
        await vi.waitFor(() => expect(reader.counts.get(queue), queue).toBeGreaterThan(0), { timeout: 5_000 });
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
  }, 60_000);

  it("reads only on the oldest of three", async () => {
    const servers = [];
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

  it("does not start a scope collector, schedule a wake or take an idle hold for 100,000 hints", async () => {
    const oldest = await controller("1");
    await oldest.admit();
    const carrier = await controller("1");
    await carrier.admit();
    await carrier.start(shared);
    const before = carrier.idleWorkSnapshot();
    for (let i = 0; i < 100_000; i++) {
      carrier.publishDatabaseWorkSettled(carrier.db, sharedQueues[i % sharedQueues.length]!, JSON.stringify({ companyId: randomUUID() }));
    }
    process.stdout.write(`100000 hints ${JSON.stringify({ collectors: carrier.collected.size, next: carrier.coordinator.nextWakeAt(), idle: carrier.idleWorkSnapshot() })}\n`);
    expect(carrier.coordinator.nextWakeAt()).toBeNull();
    expect(carrier.collected.size).toBe(0);
    expect(carrier.counts.size).toBe(0);
    expect(carrier.idleWorkSnapshot()).toEqual({ ...before, active: 0 });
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

  it("finds an unheard message at its minute even during the carrier gap", async () => {
    const first = await controller("1");
    await first.admit();
    const second = await controller("1");
    await second.admit();
    await second.start(shared);
    const { db, heartbeat, coordinator } = second;
    const { registerPersonMessageAlarmWork, PERSON_MESSAGE_WAITING } = await import("../services/person-message-alarm.js");
    const { notifyDeliveryWork } = await import("../services/delivery-work-notifications.js");
    const person = randomUUID(), companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), id = randomUUID();
    const ago = new Date(Date.now() - 120_000);
    await db.insert(authUsers).values({ id: person, name: "Reader", email: `${person}@example.test`, createdAt: ago, updatedAt: ago });
    await db.insert(companies).values({ id: companyId, name: "Message", issuePrefix: "MSG", defaultResponsibleUserId: person });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "paperclip_runner",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Wait", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: person });
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running" });
    await registerPersonMessageAlarmWork(db, coordinator, { wakeup: heartbeat.wakeup, startForAnswer: async () => {} }, () => true).ready;
    await first.crash();
    await db.transaction(async tx => {
      await tx.insert(issueComments).values({ id, companyId, issueId, body: "Check this", authorType: "user", authorUserId: person,
        createdAt: new Date(Date.now() - 59_000) });
      await notifyDeliveryWork(tx, q.personMessages);
    });
    await vi.waitFor(async () => {
      const rows = await db.select().from(activityLog).where(eq(activityLog.action, PERSON_MESSAGE_WAITING));
      expect(rows.some(row => row.details?.messageId === id && row.details?.step === "acted")).toBe(true);
    }, { timeout: 5000 });
    expect(sharedQueues.filter(queue => second.counts.has(queue))).toEqual([]);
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
