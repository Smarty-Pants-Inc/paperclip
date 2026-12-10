import type { Db } from "@paperclipai/db";
import { ENVIRONMENT_CLEANUP_RETRY_MS, nextEnvironmentCleanupAt } from "./environment-cleanup-state.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, type DeliveryQueue } from "./delivery-work-notifications.js";
import { hasDeferredEnvironmentCleanup, subscribeDeferredEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { standsByForInstanceWork, wakeOnInstanceWorkTakeover } from "./scheduled-work.js";

export function registerEnvironmentCleanupWork(
  db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  input: {
    sweepPending: (backoffMs: number) => Promise<unknown>;
    historical?: { sweep: () => Promise<unknown>; hasPending: () => Promise<boolean> };
    canRun: () => boolean;
    minimumSpacingMs?: number;
  },
) {
  const spacing = input.minimumSpacingMs ?? 30_000;
  function register(queue: DeliveryQueue, run: () => Promise<unknown>, deadline: () => Promise<number | null>, minimumSpacing = spacing,
    standsBy = () => false) {
    let requested = 1, reconciled = 0, next: number | null = null, earliest = 0;
    let sweepComplete = false, hinted = false;
    const worker = coordinator.register(queue, {
      retryMs: spacing, pausePassiveMaintenance: true,
      onSettled: () => { requested++; },
      run: async () => {
        if (!input.canRun()) { requested++; next = null; return; }
        if (standsBy()) { next = null; reconciled = requested; return; }
        // A notification inside the spacing window waits for its end, where one deadline read decides.
        if (Date.now() < earliest) { next = earliest; hinted = true; return; }
        const generation = ++requested;
        const check = hinted && sweepComplete;
        hinted = false;
        if (check && await deadline() === null) { next = null; reconciled = generation; return; }
        earliest = Date.now() + minimumSpacing;
        sweepComplete = false;
        await run();
        const due = await deadline();
        next = due === null ? null : Math.max(due, earliest);
        reconciled = generation;
        sweepComplete = true;
      },
      hasPending: async () => requested !== reconciled,
      nextRunAt: () => next,
    });
    return { ready: worker.ready, wake: () => { requested++; worker.wake(); } };
  }
  let initial = true;
  const pending = register(DELIVERY_QUEUES.environmentCleanup, async () => {
    await input.sweepPending(initial ? 0 : ENVIRONMENT_CLEANUP_RETRY_MS);
    initial = false;
  }, () => nextEnvironmentCleanupAt(db), spacing,
  // Cross-process work: an older ready controller sweeps; this one keeps its first pass and its own buffer.
  () => standsByForInstanceWork() && !initial && !hasDeferredEnvironmentCleanup(db));
  const unsubscribe = subscribeDeferredEnvironmentCleanup(db, pending.wake);
  const unsubscribeTakeover = wakeOnInstanceWorkTakeover(pending.wake);
  const historical = input.historical;
  if (historical) register(DELIVERY_QUEUES.historicalCleanup, historical.sweep,
    async () => await historical.hasPending() ? Date.now() + ENVIRONMENT_CLEANUP_RETRY_MS : null,
    Math.max(spacing, ENVIRONMENT_CLEANUP_RETRY_MS));
  // The coordinator tracks and joins historical work; provider checks must not
  // delay server readiness or starting the heartbeat scheduler.
  return { ready: pending.ready, stop: () => { unsubscribe(); unsubscribeTakeover(); } };
}
