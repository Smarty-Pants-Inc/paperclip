import type { Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { executionControlSchedule, registerExecutionControlWork } from "./execution-control-work.js";
import type { EnvironmentRuntimeService } from "./environment-runtime.js";
import { adoptHistoricalWorkspaceRecoveries } from "./workspace-recovery-backfill.js";
import { reconcileRetainedWorkspaces, type PassiveSweep } from "./workspace-recovery.js";

export function registerWorkspaceRecoveryWork(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  runtime: EnvironmentRuntimeService, onRecovered: Parameters<typeof reconcileRetainedWorkspaces>[2],
  canRun: () => boolean = () => true) {
  const pending = new Set<Promise<void>>();
  let stopped = false;
  let scan: Promise<void> | undefined;
  let wakeWhileBusy = false;
  const passiveSweep: PassiveSweep = {};
  const schedule = executionControlSchedule(db);
  const worker = registerExecutionControlWork(coordinator, [{
    queue: DELIVERY_QUEUES.workspaceRecovery,
    // A stop receipt can arrive just after a scan. Coalesce wakes, but don't
    // hold that receipt for the full reconciliation interval. No idle timer.
    spacingMs: 2_000,
    onSettled: () => {
      passiveSweep.restart = true;
      passiveSweep.settledGeneration = (passiveSweep.settledGeneration ?? 0) + 1;
    },
    run: () => scan = (async () => {
      // A notification, deadline or continuation reached a full worker.
      // Replay it when a slot opens. A slot opening alone isn't new work.
      // A newly failed save is still taken over now: until then a person gets
      // a card for it, and the overdue start finds nothing it may begin.
      if (pending.size >= 2) { wakeWhileBusy = true; await adoptHistoricalWorkspaceRecoveries(db); return; }
      const sweep = passiveSweep, cursor = sweep.cursor;
      const work = await reconcileRetainedWorkspaces(db, runtime, onRecovered, true, continueSweep => {
        if (!stopped && continueSweep) worker.wake();
      }, sweep);
      if (sweep.restart && !sweep.complete && sweep.cursor !== cursor && !stopped) worker.wake();
      for (const job of work ?? []) {
        pending.add(job);
        const settled = () => {
          pending.delete(job);
          if (wakeWhileBusy && !stopped) { wakeWhileBusy = false; worker.wake(); }
        };
        void job.then(settled, settled);
      }
    })(),
    // Even the last two passive jobs may have a future save behind them.
    // Keep its deadline instead of waking to rediscover an unchanged page.
    next: () => wakeWhileBusy ? Promise.resolve(null) : schedule.workspaceRecovery(),
  }], () => !stopped && canRun());
  return { ready: worker.ready, async stop() {
    stopped = true;
    await scan?.catch(() => {});
    await Promise.all(pending);
  } };
}
