import type { Db } from "@paperclipai/db";
import { ENVIRONMENT_CLEANUP_RETRY_MS, nextEnvironmentCleanupAt, STOP_CHECK_DELAYS_MS } from "./environment-cleanup-state.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, type DeliveryQueue } from "./delivery-work-notifications.js";
import {
  flushDeferredEnvironmentCleanup, hasDeferredEnvironmentCleanup, subscribeDeferredEnvironmentCleanup,
} from "./environment-cleanup-notifications.js";
import type { createInstanceScanLease } from "./instance-scan-lease.js";
import { isIdleTaskDrainActive } from "./task-admission.js";

type InstanceScanLease = ReturnType<typeof createInstanceScanLease>;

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
  function register(queue: DeliveryQueue, run: () => Promise<unknown>, deadline: (earliest: number) => Promise<number | null>,
    minimumSpacing = spacing, lease?: InstanceScanLease) {
    let requested = 1, reconciled = 0, next: number | null = null, earliest = 0;
    let sweepComplete = false;
    let sharedDenied = false;
    let localPending = false;
    let idleDrainNonemptyGeneration: number | null = null;
    // Only a waiting stop can return a deadline inside the burst spacing. A
    // missed check can bring the next pass forward too, but must not spin.
    async function readDeadline() {
      const due = await deadline(earliest);
      if (due !== null && due < earliest && queue === DELIVERY_QUEUES.environmentCleanup) {
        const now = Date.now();
        earliest = Math.min(earliest, due > now ? due : now + STOP_CHECK_DELAYS_MS[0]);
      }
      return due;
    }
    const worker = coordinator.register(queue, {
      retryMs: spacing, pausePassiveMaintenance: true,
      onSettled: () => { requested++; },
      run: async signal => {
        if (!input.canRun()) { requested++; next = null; return; }
        if (lease) {
          sharedDenied = !await lease.tryAcquire();
          if (sharedDenied) next = lease.nextCheckAt()?.getTime() ?? null;
          // Admission may wait on the database while drain or shutdown begins.
          if (signal.aborted || !input.canRun()) return;
          if (sharedDenied) {
            const flushed = await (input.flushLocalOrphanCleanups?.() ?? flushDeferredEnvironmentCleanup(db));
            localPending = flushed.pending > 0;
            return;
          }
        }
        if (Date.now() < earliest) {
          const generation = requested;
          if (sweepComplete && await readDeadline() === null) { next = null; reconciled = generation; }
          else next = earliest;
          return;
        }
        const generation = ++requested;
        earliest = Date.now() + minimumSpacing;
        sweepComplete = false;
        await run();
        const due = await readDeadline();
        next = due === null ? null : Math.max(due, earliest);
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
    return { ready: worker.ready, wake: () => { requested++; worker.wake(); } };
  }
  let initial = true;
  const pending = register(DELIVERY_QUEUES.environmentCleanup, async () => {
    await input.sweepPending(initial ? 0 : ENVIRONMENT_CLEANUP_RETRY_MS);
    initial = false;
  }, earliest => nextEnvironmentCleanupAt(db, ENVIRONMENT_CLEANUP_RETRY_MS, earliest), spacing, input.instanceScanLease);
  const unsubscribe = subscribeDeferredEnvironmentCleanup(db, pending.wake);
  const historical = input.historical;
  if (historical) register(DELIVERY_QUEUES.historicalCleanup, historical.sweep,
    async () => await historical.hasPending() ? Date.now() + ENVIRONMENT_CLEANUP_RETRY_MS : null,
    Math.max(spacing, ENVIRONMENT_CLEANUP_RETRY_MS));
  // The coordinator tracks and joins historical work; provider checks must not
  // delay server readiness or starting the heartbeat scheduler.
  return { ready: pending.ready, stop: unsubscribe };
}
