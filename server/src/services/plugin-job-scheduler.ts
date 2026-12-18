import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { pluginJobs, pluginJobRuns, plugins, type Db } from "@paperclipai/db";
import { pluginJobStore, type PluginJobStore } from "./plugin-job-store.js";
import type { PluginWorkerManager } from "./plugin-worker-manager.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { registerDeadlineWork } from "./deadline-work.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { recordProcessWorkClaim, releaseProcessWorkClaim } from "./process-work-claims.js";
import { readSplitJobClaims, reconcilePluginJobClaims, settleStoppedSplitJob } from "./plugin-job-claims.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { parseCron, nextCronTick, validateCron } from "./cron.js";
import { trackIdleWork } from "./task-admission.js";
import { logger } from "../middleware/logger.js";
import {
  SINGLETON_LEADER_SCOPES,
  type SingletonLeaderScope,
  type WithSingletonLeadershipOptions,
} from "./singleton-leader-lease.js";
import type { PaperclipProcessRole } from "./plugin-worker-topology.js";
import {
  currentControllerBootId,
  currentControllerProcessStamp,
} from "./controller-process-identity.js";
import {
  CONTROLLER_LEASE_FENCE_GRACE_MS,
  CONTROLLER_LEASE_TTL_MS,
  proveControllerInstance,
} from "./controller-instance-lease.js";

const PLUGIN_JOB_OWNER_LOG_PREFIX = "[controller:";
const PLUGIN_JOB_OWNER_LOG_SUFFIX = "]";

function formatPluginJobOwnerTag(bootId: string): string {
  return `${PLUGIN_JOB_OWNER_LOG_PREFIX}${bootId}${PLUGIN_JOB_OWNER_LOG_SUFFIX}`;
}

function extractPluginJobOwnerBootId(logs: unknown): string | null {
  if (!Array.isArray(logs)) return null;
  for (const entry of logs) {
    if (
      typeof entry === "string"
      && entry.startsWith(PLUGIN_JOB_OWNER_LOG_PREFIX)
      && entry.endsWith(PLUGIN_JOB_OWNER_LOG_SUFFIX)
    ) {
      const bootId = entry.slice(PLUGIN_JOB_OWNER_LOG_PREFIX.length, -PLUGIN_JOB_OWNER_LOG_SUFFIX.length).trim();
      if (bootId.length > 0) return bootId;
    }
  }
  return null;
}

function postgresErrorCode(err: unknown): string | undefined {
  if (!err || typeof err !== "object") return undefined;
  const record = err as { code?: unknown; cause?: { code?: unknown } };
  if (typeof record.code === "string") return record.code;
  if (typeof record.cause?.code === "string") return record.cause.code;
  return undefined;
}

type Job = typeof pluginJobs.$inferSelect;
type Trigger = "schedule" | "manual" | "retry";
type Coordinator = ReturnType<typeof createDeliveryWorkCoordinator>;

export interface PluginJobSchedulerLeaderGuard {
  withSingletonLeadership<T>(
    scope: SingletonLeaderScope,
    fn: () => Promise<T>,
    options?: WithSingletonLeadershipOptions,
  ): Promise<
    | { acquired: true; value: T }
    | { acquired: false; reason?: string }
  >;
}

export interface PluginJobDispatchGuard {
  processRole?: PaperclipProcessRole;
  leaderGuard?: PluginJobSchedulerLeaderGuard;
  leaderScope?: SingletonLeaderScope;
}

export interface PluginJobSchedulerOptions {
  isBackgroundWorkEnabled?: () => boolean;
  db: Db;
  jobStore: PluginJobStore;
  workerManager: PluginWorkerManager;
  tickIntervalMs?: number;
  jobTimeoutMs?: number;
  settlementTimeoutMs?: number;
  maxConcurrentJobs?: number;
  /** Optional singleton leader guard gating new scheduled job dispatches. */
  leaderGuard?: PluginJobSchedulerLeaderGuard;
  /** Singleton leader scope name (defaults to `"plugin_scheduled_jobs"`). */
  leaderScope?: SingletonLeaderScope;
  /** Optional process role (`"all" | "web" | "worker"`). `"web"` skips new scheduled dispatches. */
  processRole?: PaperclipProcessRole;
}
export interface TriggerJobResult { runId: string; jobId: string }
export interface SchedulerDiagnostics {
  running: boolean;
  activeJobCount: number;
  activeJobIds: string[];
  tickCount: number;
  lastTickAt: string | null;
}
export interface PluginJobScheduler {
  start(coordinator: Coordinator): Promise<void>;
  stop(): Promise<void>;
  registerPlugin(pluginId: string): Promise<void>;
  detachPlugin?(pluginId: string, drainJobs?: boolean): void | Promise<void>;
  unregisterPlugin(pluginId: string): Promise<void>;
  triggerJob(jobId: string, trigger?: "manual" | "retry"): Promise<TriggerJobResult>;
  tick(signal?: AbortSignal): Promise<void>;
  diagnostics(): SchedulerDiagnostics;
  /**
   * Configures singleton leadership / process-role gating for new scheduled
   * job dispatches without blocking retries of this process's own in-memory
   * `pendingSettlements`.
   */
  setDispatchGuard?(guard: PluginJobDispatchGuard | null): void;
}

function nextCron(schedule: string, now: Date): Date | null {
  return schedule && !validateCron(schedule) ? nextCronTick(parseCron(schedule), now) : null;
}

// With cross-process work the database clock decides schedule times: hosts'
// clocks differ, and a statement's own time can precede a lock wait.
async function databaseNow(client: Pick<Db, "execute">): Promise<Date> {
  const [row] = await client.execute(sql`select clock_timestamp() as now`) as unknown as Array<{ now: Date | string }>;
  return new Date(row!.now);
}

export function createPluginJobScheduler(options: PluginJobSchedulerOptions): PluginJobScheduler {
  const { db, jobStore, workerManager, tickIntervalMs = 30_000,
    jobTimeoutMs = 5 * 60_000, settlementTimeoutMs = 30_000, maxConcurrentJobs = 10 } = options;
  const crossProcessJobs = crossProcessWorkEnabled();
  const log = logger.child({ service: "plugin-job-scheduler" });
  let dispatchGuard: PluginJobDispatchGuard | null =
    options.leaderGuard || options.processRole
      ? {
          leaderGuard: options.leaderGuard,
          leaderScope: options.leaderScope,
          processRole: options.processRole,
        }
      : null;
  const activeJobs = new Set<string>();
  const pendingSettlements = new Map<string, { persist: () => Promise<void>; running?: Promise<void> }>();
  const localJobDispatches = crossProcessJobs ? new Map<string, Set<Promise<void>>>() : null;

  function trackLocalJobDispatch(pluginId: string) {
    if (!localJobDispatches) return;
    const inProgress = localJobDispatches.get(pluginId) ?? new Set<Promise<void>>();
    localJobDispatches.set(pluginId, inProgress);
    let resolve!: () => void;
    const completion = new Promise<void>(done => { resolve = done; });
    inProgress.add(completion);
    return () => {
      inProgress.delete(completion);
      if (inProgress.size === 0) localJobDispatches.delete(pluginId);
      resolve();
    };
  }
  const inFlight = new Set<Promise<unknown>>();
  const subscriptions = new Map<string, () => void>();
  const unregistered = new Set<string>();
  let worker: ReturnType<typeof registerDeadlineWork> | undefined;
  let running = false;
  let next: number | null = null;
  let tickCount = 0;
  let lastTickAt: Date | null = null;
  let ticking: Promise<void> | undefined;
  const canRun = () => running && options.isBackgroundWorkEnabled?.() !== false;

  function track<T>(promise: Promise<T>): Promise<T> {
    const tracked = trackIdleWork(promise);
    inFlight.add(tracked);
    void tracked.then(() => inFlight.delete(tracked), () => inFlight.delete(tracked));
    return tracked;
  }

  // Another process can disable a plugin while this process still runs its
  // worker, so cross-process admission reads the persisted plugin status. It
  // locks the plugin row first (plugin, then job, then request): a status
  // change waits for this decision, and the decision reads the status it holds.
  async function persistedPluginStatus(client: Pick<Db, "select">, pluginId: string) {
    const [plugin] = await client.select({ status: plugins.status }).from(plugins).where(eq(plugins.id, pluginId)).for("share");
    return plugin?.status;
  }

  async function settle(jobId: string) {
    const entry = pendingSettlements.get(jobId);
    if (!entry) return;
    entry.running ??= entry.persist().finally(() => { entry.running = undefined; });
    await entry.running;
    if (pendingSettlements.get(jobId) === entry) pendingSettlements.delete(jobId);
  }

  async function execute(job: Job, runId: string, trigger: Trigger, claimId?: string) {
    const startedAt = Date.now();
    let error: string | undefined;
    try {
      if (!claimId) await jobStore.markRunning(runId);
      await workerManager.call(job.pluginId, "runJob", {
        job: { jobKey: job.jobKey, runId, trigger,
          scheduledAt: (trigger === "schedule" ? job.nextRunAt! : new Date()).toISOString() },
      }, jobTimeoutMs);
    } catch (err) {
      error = err instanceof Error ? err.message : String(err);
      log.error({ jobId: job.id, runId, err }, "plugin job failed");
    }
    const finishedAt = new Date();
    pendingSettlements.set(job.id, { persist: () => db.transaction(async tx => {
      await tx.execute(sql`select set_config('statement_timeout', ${String(settlementTimeoutMs)}, true)`);
      if (claimId && !await releaseProcessWorkClaim(tx as unknown as Db, { pluginJobRunId: runId }, claimId)) return;
      const store = pluginJobStore(tx);
      await store.completeRun(runId, {
        status: error === undefined ? "succeeded" : "failed", error,
        durationMs: finishedAt.getTime() - startedAt,
      });
      if (trigger === "schedule") {
        const [current] = await tx.select().from(pluginJobs).where(eq(pluginJobs.id, job.id)).for("update");
        if (current && current.schedule === job.schedule && current.nextRunAt?.getTime() === job.nextRunAt?.getTime()) {
          await store.updateRunTimestamps(job.id, finishedAt,
            nextCron(current.schedule, crossProcessJobs ? await databaseNow(tx) : finishedAt));
        }
      }
    }) });
    try { await settle(job.id); }
    finally { activeJobs.delete(job.id); worker?.wake(); }
  }

  async function dispatch(job: Job, trigger: Trigger, signal?: AbortSignal, requestId?: string): Promise<TriggerJobResult | null> {
    const automatic = trigger === "schedule" || requestId !== undefined;
    // Reserve synchronously at the one dispatch boundary. A refresh may have
    // yielded since filtering its snapshot; it cannot borrow a manual run's slot.
    if (activeJobs.has(job.id) || pendingSettlements.has(job.id)) {
      if (!automatic) throw new Error(`Job "${job.jobKey}" is already running`);
      return null;
    }
    if (automatic && activeJobs.size >= maxConcurrentJobs) return null;
    if (localJobDispatches && unregistered.has(job.pluginId)) return null;
    activeJobs.add(job.id);
    const claimId = crossProcessJobs ? randomUUID() : undefined;
    const finishDispatch = localJobDispatches ? trackLocalJobDispatch(job.pluginId) : undefined;
    try {
      const run = await db.transaction(async tx => {
        const pluginStatus = crossProcessJobs ? await persistedPluginStatus(tx, job.pluginId) : undefined;
        const [current] = await tx.select().from(pluginJobs).where(eq(pluginJobs.id, job.id)).for("update");
        if (!current || current.status !== "active" || signal?.aborted || !canRun() || unregistered.has(job.pluginId)
          || !workerManager.isRunning(job.pluginId)) return null;
        if (trigger === "schedule" && (current.schedule !== job.schedule
          || current.nextRunAt?.getTime() !== job.nextRunAt?.getTime())) return null;
        if (requestId !== undefined) {
          const [requested] = await tx.select({ id: pluginJobRuns.id }).from(pluginJobRuns).where(and(
            eq(pluginJobRuns.id, requestId), eq(pluginJobRuns.jobId, job.id), eq(pluginJobRuns.status, "pending"),
          )).for("update");
          if (!requested) return null;
          if (pluginStatus !== "ready") {
            await pluginJobStore(tx).completeRun(requested.id, { status: "cancelled", durationMs: null,
              error: `Plugin is not ready (status: ${pluginStatus ?? "missing"})` });
            return null;
          }
          await recordProcessWorkClaim(tx as unknown as Db, { pluginJobRunId: requested.id }, claimId);
          await pluginJobStore(tx).markRunning(requested.id);
          return requested;
        }
        if (claimId && pluginStatus !== "ready") return null;
        const [outstanding] = await tx.select({ id: pluginJobRuns.id }).from(pluginJobRuns).where(and(
          eq(pluginJobRuns.jobId, job.id), inArray(pluginJobRuns.status, ["pending", "queued", "running"]),
        )).limit(1);
        if (outstanding) return null;
        // Due by the database clock, read after the job lock; this host only proposed it.
        if (trigger === "schedule" && crossProcessJobs && current.nextRunAt! > await databaseNow(tx)) return null;
        const store = pluginJobStore(tx);
        const created = await store.createRun({
          jobId: job.id, pluginId: job.pluginId, trigger,
          ...(crossProcessJobs ? {} : { logs: [formatPluginJobOwnerTag(currentControllerProcessStamp().bootId)] }),
        });
        if (claimId) {
          await recordProcessWorkClaim(tx as unknown as Db, { pluginJobRunId: created.id }, claimId);
          await store.markRunning(created.id);
        }
        return created;
      });
      if (!run) {
        finishDispatch?.();
        activeJobs.delete(job.id);
        worker?.wake();
        if (!automatic) throw new Error(`Job "${job.jobKey}" is no longer available`);
        return null;
      }
      const completion = track(execute(job, run.id, trigger, claimId));
      if (finishDispatch) void completion.then(finishDispatch, finishDispatch);
      void completion.catch(err => { log.error({ err, jobId: job.id }, "plugin job settlement deferred"); worker?.wake(); });
      return { runId: run.id, jobId: job.id };
    } catch (err) { finishDispatch?.(); activeJobs.delete(job.id); throw err; }
  }

  async function enqueueTrigger(jobId: string, trigger: "manual" | "retry"): Promise<TriggerJobResult> {
    await reconcilePluginJobClaims(db, jobId);
    return db.transaction(async tx => {
      // A job's plugin never changes, so the plugin row can be locked before the job.
      const [owner] = await tx.select({ pluginId: pluginJobs.pluginId }).from(pluginJobs).where(eq(pluginJobs.id, jobId));
      const pluginStatus = owner ? await persistedPluginStatus(tx, owner.pluginId) : undefined;
      const [job] = await tx.select().from(pluginJobs).where(eq(pluginJobs.id, jobId)).for("update");
      if (!job) throw new Error(`Job not found: ${jobId}`);
      if (job.status !== "active") throw new Error(`Job "${job.jobKey}" is not active (status: ${job.status})`);
      if (pluginStatus !== "ready") throw new Error(`Plugin "${job.pluginId}" is not ready (status: ${pluginStatus ?? "missing"})`);
      const [outstanding] = await tx.select({ id: pluginJobRuns.id }).from(pluginJobRuns).where(and(
        eq(pluginJobRuns.jobId, jobId), inArray(pluginJobRuns.status, ["pending", "queued", "running"]),
      )).limit(1);
      if (outstanding) throw new Error(`Job "${job.jobKey}" already has a running execution`);
      const run = await pluginJobStore(tx).createRun({ jobId, pluginId: job.pluginId, trigger, status: "pending" });
      return { runId: run.id, jobId };
    });
  }

  async function dispatchRequested(jobs: Job[], signal?: AbortSignal) {
    if (!canRun() || signal?.aborted || activeJobs.size >= maxConcurrentJobs) return;
    const available = new Map(jobs.filter(job => !unregistered.has(job.pluginId) && workerManager.isRunning(job.pluginId)
      && !activeJobs.has(job.id) && !pendingSettlements.has(job.id)).map(job => [job.id, job]));
    if (available.size === 0) return;
    const requested = await db.select({ id: pluginJobRuns.id, jobId: pluginJobRuns.jobId, trigger: pluginJobRuns.trigger })
      .from(pluginJobRuns).where(and(eq(pluginJobRuns.status, "pending"), inArray(pluginJobRuns.trigger, ["manual", "retry"]),
        inArray(pluginJobRuns.jobId, [...available.keys()]))).orderBy(asc(pluginJobRuns.createdAt), asc(pluginJobRuns.id));
    for (const run of requested) {
      if (!canRun() || signal?.aborted || activeJobs.size >= maxConcurrentJobs) break;
      const job = available.get(run.jobId);
      if (job && (run.trigger === "manual" || run.trigger === "retry")) await dispatch(job, run.trigger, signal, run.id);
    }
  }

  async function readyPlugins(jobs: Job[]) {
    if (jobs.length === 0) return new Set<string>();
    const rows = await db.select({ id: plugins.id }).from(plugins).where(and(
      inArray(plugins.id, [...new Set(jobs.map(job => job.pluginId))]), eq(plugins.status, "ready")));
    return new Set(rows.map(row => row.id));
  }

  async function recoverStrandedRuns(
    blocked: Set<string>,
    signal?: AbortSignal,
  ): Promise<number | null> {
    const foreignOutstandingJobIds = [...blocked].filter(
      jobId => !activeJobs.has(jobId) && !pendingSettlements.has(jobId),
    );
    if (foreignOutstandingJobIds.length === 0) return null;

    const localBootId = currentControllerBootId();
    const failoverDelayMs = Math.min(
      tickIntervalMs,
      Math.max(1_000, CONTROLLER_LEASE_TTL_MS + CONTROLLER_LEASE_FENCE_GRACE_MS),
    );
    const unprovenOwnerTimeoutMs = Math.max(
      CONTROLLER_LEASE_TTL_MS + CONTROLLER_LEASE_FENCE_GRACE_MS,
      jobTimeoutMs + settlementTimeoutMs,
    );
    const staleRows = await db.select({
      id: pluginJobRuns.id,
      jobId: pluginJobRuns.jobId,
      logs: pluginJobRuns.logs,
      startedAt: pluginJobRuns.startedAt,
      createdAt: pluginJobRuns.createdAt,
      ageMs: sql<number>`extract(epoch from (now() - greatest(coalesce(${pluginJobRuns.startedAt}, ${pluginJobRuns.createdAt}), ${pluginJobRuns.createdAt}))) * 1000`,
    }).from(pluginJobRuns).where(and(
      inArray(pluginJobRuns.jobId, foreignOutstandingJobIds),
      inArray(pluginJobRuns.status, ["pending", "queued", "running"]),
    ));

    const splitClaims = await readSplitJobClaims(db, staleRows.map(run => run.id));
    let failoverRecheckAt: number | null = null;
    const stillLiveJobIds = new Set<string>();
    let abortedRecovery = false;
    for (const run of staleRows) {
      if (!canRun() || signal?.aborted) {
        abortedRecovery = true;
        break;
      }
      if (activeJobs.has(run.jobId) || pendingSettlements.has(run.jobId)) {
        stillLiveJobIds.add(run.jobId);
        continue;
      }
      const claim = splitClaims.get(run.id);
      const ownerBootId = claim?.bootId ?? extractPluginJobOwnerBootId(run.logs);
      const touchedAt = run.startedAt && run.startedAt > run.createdAt
        ? run.startedAt
        : run.createdAt;
      const ageMs = Number(run.ageMs);
      let ownerDead = false;
      let recheckAt: number | null = null;
      if (ownerBootId && (claim || ownerBootId !== localBootId)) {
        let proof: Awaited<ReturnType<typeof proveControllerInstance>> | "error";
        try {
          // A previous split owner has no log tag. Standalone cannot fence it using
          // its own lease clock or infer death from the age of the job.
          proof = await proveControllerInstance(db, ownerBootId, touchedAt, { readOnly: !!claim });
        } catch (err) {
          log.warn(
            { err, jobId: run.jobId, runId: run.id, ownerBootId },
            "failed to prove plugin job owner controller instance",
          );
          proof = "error";
        }
        if (proof === "stopped" || proof === "fenced") {
          ownerDead = true;
        } else if (!claim && (proof === null || proof === "expired")) {
          // An unrecorded or unfenced ("expired") owner is not proven dead
          // (for example when leases are disabled or a peer could not fence it).
          // Wait for the full execution + settlement window before reaping.
          ownerDead = Number.isFinite(ageMs) && ageMs >= unprovenOwnerTimeoutMs;
          if (!ownerDead) {
            const observedAgeMs = Number.isFinite(ageMs) ? Math.max(0, ageMs) : 0;
            const remainingMs = Math.max(1_000, Math.ceil(unprovenOwnerTimeoutMs - observedAgeMs));
            recheckAt = Date.now() + (proof === "expired" ? Math.min(failoverDelayMs, remainingMs) : remainingMs);
          }
        } else {
          recheckAt = Date.now() + failoverDelayMs;
        }
      } else {
        ownerDead = Number.isFinite(ageMs) && ageMs >= jobTimeoutMs + settlementTimeoutMs;
      }
      if (!ownerDead) {
        stillLiveJobIds.add(run.jobId);
        if (recheckAt !== null) {
          failoverRecheckAt = failoverRecheckAt === null ? recheckAt : Math.min(failoverRecheckAt, recheckAt);
        }
        continue;
      }
      let outcome: "recovered" | "already_settled" | "local_active" | "lock_contended";
      try {
        outcome = await db.transaction(async tx => {
          await tx.execute(sql`select set_config('statement_timeout', ${String(settlementTimeoutMs)}, true)`);
          const [current] = await tx
            .select()
            .from(pluginJobRuns)
            .where(eq(pluginJobRuns.id, run.id))
            .for("update", { noWait: true });
          if (!current || !["pending", "queued", "running"].includes(current.status)) {
            return "already_settled" as const;
          }
          if (activeJobs.has(current.jobId) || pendingSettlements.has(current.jobId)) {
            return "local_active" as const;
          }
          // A claim may have appeared, changed hands or settled since discovery.
          const locked = (await readSplitJobClaims(tx, [current.id], true)).get(current.id);
          if (locked?.id !== claim?.id || locked?.bootId !== claim?.bootId) return "lock_contended" as const;
          if (locked) {
            return await settleStoppedSplitJob(tx as unknown as Db, current, locked.id)
              ? "recovered" as const : "lock_contended" as const;
          }
          await pluginJobStore(tx).completeRun(current.id, {
            status: "failed",
            error: "Plugin job owner terminated before completion",
            durationMs: current.startedAt ? Math.max(0, Date.now() - current.startedAt.getTime()) : null,
          });
          return "recovered" as const;
        });
      } catch (err) {
        const code = postgresErrorCode(err);
        if (code === "55P03" || code === "57014") {
          log.warn(
            { err, jobId: run.jobId, runId: run.id, ownerBootId, code },
            "deferred stranded plugin job run recovery due to lock contention or timeout",
          );
          outcome = "lock_contended";
        } else {
          throw err;
        }
      }
      if (outcome === "local_active") {
        stillLiveJobIds.add(run.jobId);
      } else if (outcome === "lock_contended") {
        stillLiveJobIds.add(run.jobId);
        const retryAt = Date.now() + failoverDelayMs;
        failoverRecheckAt = failoverRecheckAt === null ? retryAt : Math.min(failoverRecheckAt, retryAt);
      } else if (outcome === "recovered") {
        log.warn(
          { jobId: run.jobId, runId: run.id, ownerBootId },
          "recovered stranded plugin job run from dead controller",
        );
      }
    }
    if (!abortedRecovery) {
      for (const jobId of foreignOutstandingJobIds) {
        if (!stillLiveJobIds.has(jobId)) {
          blocked.delete(jobId);
        }
      }
    }
    return failoverRecheckAt;
  }

  async function refresh(signal?: AbortSignal) {
    // Always retry local in-memory completion settlements first, even if this
    // process has lost singleton leadership or switched roles: the new leader
    // does not hold this process's in-memory settlement closures, so blocking
    // settlements here would leave finished runs stuck in 'running'.
    const settlements = await Promise.allSettled([...pendingSettlements.keys()].map(settle));
    const settlementFailure = settlements.find(
      (result): result is PromiseRejectedResult => result.status === "rejected",
    );

    if (dispatchGuard?.processRole === "web") {
      next = null;
      if (settlementFailure) throw settlementFailure.reason;
      return;
    }

    const scanAndDispatch = async (): Promise<PromiseRejectedResult | undefined> => {
      const jobs = await db.select().from(pluginJobs).where(eq(pluginJobs.status, "active"));
      const watchingClaims = crossProcessJobs && await reconcilePluginJobClaims(db);
      if (crossProcessJobs) await dispatchRequested(jobs, signal);
      const ready = crossProcessJobs ? await readyPlugins(jobs) : undefined;
      const runnable = jobs.filter(job => (!ready || ready.has(job.pluginId)) && !unregistered.has(job.pluginId) && workerManager.isRunning(job.pluginId)
        && !activeJobs.has(job.id) && !pendingSettlements.has(job.id) && job.schedule && !validateCron(job.schedule));
      const outstanding = runnable.length === 0 ? [] : await db.select({ jobId: pluginJobRuns.jobId })
        .from(pluginJobRuns).where(and(inArray(pluginJobRuns.jobId, runnable.map(job => job.id)),
          inArray(pluginJobRuns.status, ["pending", "queued", "running"])));
      const blocked = new Set(outstanding.map(run => run.jobId));
      const hostNow = Date.now();
      const now = crossProcessJobs ? await databaseNow(db) : new Date(hostNow);
      // This process's own clock only places its next wake.
      const wakeAt = (at: number) => at + hostNow - now.getTime();
      const dispatches: Promise<unknown>[] = [];
      // Only standalone scans for stranded work, including claims left by a mode change.
      next = crossProcessJobs
        ? (watchingClaims ? hostNow + tickIntervalMs : null)
        : await recoverStrandedRuns(blocked, signal);
      for (const job of runnable) {
        if (!canRun() || signal?.aborted) break;
        if (blocked.has(job.id) || activeJobs.has(job.id) || pendingSettlements.has(job.id)) continue;
        if (!job.nextRunAt) {
          const deadline = nextCron(job.schedule, now);
          if (!deadline) continue;
          job.nextRunAt = await db.transaction(async tx => {
            const [current] = await tx.select().from(pluginJobs).where(eq(pluginJobs.id, job.id)).for("update");
            if (!current || current.nextRunAt !== null || current.schedule !== job.schedule || current.status !== "active") return deadline;
            const first = crossProcessJobs ? nextCron(current.schedule, await databaseNow(tx)) ?? deadline : deadline;
            await pluginJobStore(tx).updateRunTimestamps(job.id, current.lastRunAt ?? new Date(0), first);
            return first;
          });
        }
        const at = job.nextRunAt.getTime();
        if (at <= now.getTime() && activeJobs.size < maxConcurrentJobs) {
          dispatches.push(dispatch(job, "schedule", signal));
        } else if (activeJobs.size < maxConcurrentJobs) {
          next = next === null ? wakeAt(at) : Math.min(next, wakeAt(at));
        }
      }
      const results = await Promise.allSettled(dispatches);
      return results.find(
        (result): result is PromiseRejectedResult => result.status === "rejected",
      );
    };

    let dispatchFailure: PromiseRejectedResult | undefined;
    const leaderGuard = dispatchGuard?.leaderGuard;
    if (leaderGuard) {
      const leaderScope = dispatchGuard?.leaderScope ?? SINGLETON_LEADER_SCOPES.pluginScheduledJobs;
      const guarded = await leaderGuard.withSingletonLeadership(
        leaderScope,
        scanAndDispatch,
        { requireElectedLeader: true },
      );
      if (!guarded.acquired) {
        // Temporary lock contention on an elected leader retains a retry
        // deadline so future scheduled ticks are never lost; genuine non-leader
        // states (`peer_is_leader`, `boot_stopped`, `boot_fenced`,
        // `role_ineligible`, `disarmed`) clear `next` so followers stay quiet.
        next = guarded.reason === "lock_contended" ? Date.now() + tickIntervalMs : null;
      } else {
        dispatchFailure = guarded.value;
      }
    } else {
      dispatchFailure = await scanAndDispatch();
    }

    if (settlementFailure) throw settlementFailure.reason;
    if (dispatchFailure) throw dispatchFailure.reason;
  }

  function tick(signal?: AbortSignal): Promise<void> {
    if (!canRun()) return Promise.resolve();
    if (ticking) return ticking;
    tickCount++; lastTickAt = new Date();
    ticking = refresh(signal).finally(() => { ticking = undefined; });
    return ticking;
  }

  function detachPlugin(pluginId: string) {
    unregistered.add(pluginId);
    subscriptions.get(pluginId)?.();
    subscriptions.delete(pluginId);
    worker?.wake();
  }

  return {
    async start(coordinator) {
      if (worker) { await worker.ready; return; }
      running = true;
      worker = registerDeadlineWork(coordinator, DELIVERY_QUEUES.pluginSchedules, {
        run: tick, next: async () => next, canRun, retryMs: tickIntervalMs,
        notificationCoalesceMs: crossProcessJobs ? 0 : tickIntervalMs,
      });
      await worker.ready;
    },
    async stop() {
      running = false;
      for (const unsubscribe of subscriptions.values()) unsubscribe();
      subscriptions.clear();
      await Promise.allSettled([ticking]);
      while (inFlight.size) await Promise.allSettled([...inFlight]);
      const results = await track(Promise.allSettled([...pendingSettlements.keys()].map(settle)));
      const failures = results.filter(result => result.status === "rejected");
      if (failures.length) throw new AggregateError(failures.map(result => result.reason), "Plugin job completion persistence failed during shutdown");
    },
    async registerPlugin(pluginId) {
      unregistered.delete(pluginId);
      subscriptions.get(pluginId)?.();
      const handle = workerManager.getWorker(pluginId);
      if (handle) {
        const wake = () => worker?.wake();
        handle.on("status", wake);
        subscriptions.set(pluginId, () => handle.off("status", wake));
      }
      worker?.wake();
    },
    detachPlugin(pluginId, drainJobs) {
      detachPlugin(pluginId);
      const inProgress = drainJobs ? localJobDispatches?.get(pluginId) : undefined;
      if (inProgress) return Promise.all(inProgress).then(() => undefined);
    },
    async unregisterPlugin(pluginId) {
      detachPlugin(pluginId);
      const runs = await db.select().from(pluginJobRuns).where(and(
        eq(pluginJobRuns.pluginId, pluginId), inArray(pluginJobRuns.status, ["pending", "queued", "running"]),
      ));
      for (const run of runs) {
        if (activeJobs.has(run.jobId) || pendingSettlements.has(run.jobId)) continue;
        await db.transaction(async tx => {
          const [current] = await tx.select().from(pluginJobRuns).where(eq(pluginJobRuns.id, run.id)).for("update");
          // A completion may have committed after the discovery read. Never
          // overwrite its result, or the result still retained for persistence.
          if (!current || (crossProcessJobs && current.status === "running") || !["running", "queued", "pending"].includes(current.status)
            || activeJobs.has(current.jobId) || pendingSettlements.has(current.jobId)) return;
          await pluginJobStore(tx).completeRun(current.id, { status: "cancelled", error: "Plugin unregistered",
            durationMs: current.startedAt ? Date.now() - current.startedAt.getTime() : null });
        });
      }
    },
    triggerJob(jobId, trigger = "manual") {
      if (crossProcessJobs) return track(enqueueTrigger(jobId, trigger));
      return track((async () => {
        if (dispatchGuard?.processRole === "web") {
          throw new Error("Plugin job scheduler is disabled on web_metadata_only process role");
        }
        if (!canRun()) throw new Error("Plugin job scheduler is not accepting work");
        const job = await jobStore.getJobById(jobId);
        if (!job) throw new Error(`Job not found: ${jobId}`);
        if (job.status !== "active") throw new Error(`Job "${job.jobKey}" is not active (status: ${job.status})`);
        if (activeJobs.has(jobId) || pendingSettlements.has(jobId)) throw new Error(`Job "${job.jobKey}" is already running`);
        const runs = await db.select({ id: pluginJobRuns.id }).from(pluginJobRuns).where(and(
          eq(pluginJobRuns.jobId, jobId), inArray(pluginJobRuns.status, ["pending", "queued", "running"]),
        )).limit(1);
        if (runs.length) throw new Error(`Job "${job.jobKey}" already has a running execution`);
        if (unregistered.has(job.pluginId) || !workerManager.isRunning(job.pluginId)) throw new Error(`Worker for plugin "${job.pluginId}" is not running`);
        const result = await dispatch(job, trigger);
        if (!result) throw new Error(`Job "${job.jobKey}" is no longer available`);
        return result;
      })());
    },
    tick,
    setDispatchGuard(guard) {
      dispatchGuard = guard;
    },
    diagnostics: () => ({ running, activeJobCount: activeJobs.size, activeJobIds: [...activeJobs], tickCount,
      lastTickAt: lastTickAt?.toISOString() ?? null }),
  };
}
