import type { Db } from "@paperclipai/db";
import { ENVIRONMENT_CLEANUP_RETRY_MS, nextEnvironmentCleanupAt, STOP_CHECK_DELAYS_MS } from "./environment-cleanup-state.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, type DeliveryQueue } from "./delivery-work-notifications.js";
import {
  flushDeferredEnvironmentCleanup, hasDeferredEnvironmentCleanup, subscribeDeferredEnvironmentCleanup,
} from "./environment-cleanup-notifications.js";
import type { createInstanceScanLease } from "./instance-scan-lease.js";
import { isIdleTaskDrainActive } from "./task-admission.js";

type InstanceScanLease = Pick<ReturnType<typeof createInstanceScanLease>, "tryAcquire" | "nextCheckAt" | "deniedHolder">
  & Partial<Pick<ReturnType<typeof createInstanceScanLease>, "subscribe">>;

// Shared by all passes, not a fresh allowance on each wake.
export const PENDING_CLEANUP_SWEEP_CONCURRENCY = 8;

export function registerEnvironmentCleanupWork(
  db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  input: {
    sweepPending: (backoffMs: number) => Promise<unknown>;
    instanceScanLease?: InstanceScanLease;
    flushLocalOrphanCleanups?: () => Promise<{ recovered: number; pending: number }>;
    historical?: { sweep: () => Promise<unknown>; hasPending: () => Promise<boolean> };
    canRun: () => boolean;
    minimumSpacingMs?: number;
  },
) {
  const spacing = input.minimumSpacingMs ?? 30_000;
  // Boot need not wait for a provider once we're listening for the next pass.
  let continueStartup!: () => void;
  const stillWorking = new Promise<void>(resolve => { continueStartup = resolve; });
  function register(queue: DeliveryQueue, run: () => Promise<unknown>, deadline: (earliest: number) => Promise<number | null>,
    minimumSpacing = spacing, lease?: InstanceScanLease) {
    let requested = 1, reconciled = 0, next: number | null = null, earliest = 0;
    let sweepComplete = false;
    // A burst of hints reads the deadline once. The read comes no later than the first check of a stop that was just asked for.
    let deadlineReadAt = 0, lastPassAt = 0;
    const deadlineReadGap = Math.min(STOP_CHECK_DELAYS_MS[0], minimumSpacing);
    let sharedDenied = false;
    let localPending = false;
    let idleDrainNonemptyGeneration: number | null = null;
    let interrupt: (() => void) | undefined;
    function request() { requested++; interrupt?.(); }

    // Only a waiting stop can shorten ordinary spacing. If it stays overdue
    // (e.g. all places taken), allow one pass per short gap, not one per wake.
    async function readDeadline(passStarted?: number) {
      deadlineReadAt = Date.now();
      const due = await deadline(earliest);
      if (due === null) return null;
      if (due < earliest && queue === DELIVERY_QUEUES.environmentCleanup) {
        const now = Date.now();
        // A read that was put off can find a first check already due. The short gap counts from the last pass, so that check comes at once.
        return due > now ? due : Math.min(earliest, passStarted === undefined
          ? Math.max(now, lastPassAt + STOP_CHECK_DELAYS_MS[0]) : passStarted + STOP_CHECK_DELAYS_MS[0]);
      }
      return Math.max(earliest, due);
    }

    async function admit(signal: AbortSignal) {
      if (signal.aborted || !input.canRun()) { requested++; next = null; return false; }
      if (!lease) return true;
      sharedDenied = !await lease.tryAcquire(() => { earliest = 0; sweepComplete = false; });
      if (sharedDenied) next = lease.nextCheckAt()?.getTime() ?? null;
      // Admission may wait on the database while drain or shutdown begins.
      if (signal.aborted || !input.canRun()) return false;
      if (!sharedDenied) return true;
      const flushed = await (input.flushLocalOrphanCleanups?.() ?? flushDeferredEnvironmentCleanup(db));
      localPending = flushed.pending > 0;
      return false;
    }

    // The coordinator won't dispatch again until we return. While a pass is
    // outstanding, handle its wakes here and keep every pass under its abort/join.
    async function runPending(signal: AbortSignal) {
      const active = new Set<Promise<void>>();
      let failure: { error: unknown } | undefined;
      function waitUntil(at: number | null) {
        if (!active.size || signal.aborted || (at !== null && at <= Date.now())) return;
        return new Promise<void>(resolve => {
          const timer = at === null ? undefined : setTimeout(finish, Math.min(2_147_483_647, at - Date.now()));
          timer?.unref?.();
          function finish() {
            clearTimeout(timer);
            signal.removeEventListener("abort", finish);
            interrupt = undefined;
            resolve();
          }
          interrupt = finish;
          signal.addEventListener("abort", finish, { once: true });
        });
      }
      const gap = Math.max(1, minimumSpacing);
      // A refusal is for one pass. Joining here would park this worker behind
      // the slow stop even after the scan lease or dispatch becomes available.
      async function admitNextPass() {
        while (active.size && !signal.aborted) {
          let retryAt: number | null = null;
          try {
            if (await admit(signal)) return true;
            if (sharedDenied) retryAt = next;
          } catch (error) { failure ??= { error }; }
          continueStartup();
          const now = Date.now();
          const at = retryAt !== null && retryAt > now ? retryAt : now + gap;
          // A cleanup hint doesn't end a denial or an admission backoff.
          while (active.size && !signal.aborted && Date.now() < at) await waitUntil(at);
        }
        return false;
      }
      try {
        do {
          const generation = requested, started = Date.now();
          earliest = started + gap;
          if (active.size < PENDING_CLEANUP_SWEEP_CONCURRENCY) {
            const pass = run().then(() => {}, error => { failure ??= { error }; request(); }).finally(() => {
              active.delete(pass);
              if (!active.size) interrupt?.();
            });
            active.add(pass);
          }
          let due: number | null = earliest, read: number | undefined;
          while (active.size && !signal.aborted && input.canRun()) {
            // Read before sleeping, and again if a commit changes the deadline
            // inside the spacing window. A hint alone cannot bypass spacing.
            // Fork: here, too, a burst of hints reads once, at the end of the gap.
            const observed = requested;
            if (read === undefined || (read !== observed && Date.now() >= deadlineReadAt + deadlineReadGap)) {
              due = await readDeadline(started).catch(error => {
                // Keep a retry even if we couldn't read the next deadline.
                failure ??= { error };
                return earliest;
              });
              read = observed;
            }
            const at = Math.min(earliest, due ?? earliest);
            if (observed === requested) await waitUntil(read === observed ? at : Math.min(at, deadlineReadAt + deadlineReadGap));
            if (!active.size || signal.aborted || !input.canRun()) break;
            if (Date.now() < at) continue;
            continueStartup();
            if (generation === requested) await waitUntil(due);
            break;
          }
        } while (await admitNextPass() && !signal.aborted);
      } finally {
        await Promise.all(active);
      }
      if (failure) throw failure.error;
    }

    const worker = coordinator.register(queue, {
      retryMs: spacing, coalesceMs: Math.min(1_000, minimumSpacing), pausePassiveMaintenance: true,
      onSettled: request,
      run: async signal => {
        if (!await admit(signal)) return;
        if (Date.now() < earliest) {
          const readAgainAt = deadlineReadAt + deadlineReadGap;
          if (sweepComplete && Date.now() < readAgainAt) { next = Math.min(next ?? earliest, earliest, readAgainAt); return; }
          const generation = requested;
          const due = sweepComplete ? await readDeadline() : earliest;
          if (due === null) { next = null; reconciled = generation; }
          else next = earliest = Math.min(earliest, due);
          return;
        }
        const generation = ++requested;
        sweepComplete = false;
        if (queue === DELIVERY_QUEUES.environmentCleanup) await runPending(signal);
        else { earliest = Date.now() + minimumSpacing; await run(); }
        if (signal.aborted || sharedDenied) return;
        lastPassAt = Date.now();
        next = await readDeadline();
        if (next !== null) earliest = Math.min(earliest, next);
        reconciled = generation;
        sweepComplete = true;
      },
      // A sibling's acquisition cannot turn this worker's denial into admission.
      // Keep shared notification generations for the next admitted pass.
      hasPending: async (runAllowed = true) => {
        if (sharedDenied) return localPending || hasDeferredEnvironmentCleanup(db);
        if (requested === reconciled) return false;
        const generation = requested;
        if (idleDrainNonemptyGeneration === generation) return true;
        if (runAllowed || lease || !isIdleTaskDrainActive() || !sweepComplete) return true;
        const due = await deadline(earliest);
        if (requested !== generation || reconciled === generation || !isIdleTaskDrainActive() || !sweepComplete) {
          return requested !== reconciled;
        }
        if (due !== null) {
          idleDrainNonemptyGeneration = generation;
          return true;
        }
        next = null;
        reconciled = generation;
        return false;
      },
      nextRunAt: () => next,
    });
    return { ready: worker.ready, wake: () => { request(); worker.wake(); } };
  }
  let initial = true;
  const pending = register(DELIVERY_QUEUES.environmentCleanup, async () => {
    const backoffMs = initial ? 0 : ENVIRONMENT_CLEANUP_RETRY_MS;
    initial = false;
    await input.sweepPending(backoffMs);
  }, earliest => nextEnvironmentCleanupAt(db, ENVIRONMENT_CLEANUP_RETRY_MS, earliest), spacing, input.instanceScanLease);
  const unsubscribe = subscribeDeferredEnvironmentCleanup(db, pending.wake);
  const stopScan = input.instanceScanLease?.subscribe?.(pending.wake);
  const historical = input.historical;
  if (historical) register(DELIVERY_QUEUES.historicalCleanup, historical.sweep,
    async () => await historical.hasPending() ? Date.now() + ENVIRONMENT_CLEANUP_RETRY_MS : null,
    Math.max(spacing, ENVIRONMENT_CLEANUP_RETRY_MS));
  // The coordinator tracks and joins historical work; provider checks must not
  // delay server readiness or starting the heartbeat scheduler.
  return { ready: Promise.race([pending.ready, stillWorking]), stop: () => { stopScan?.(); unsubscribe(); } };
}
