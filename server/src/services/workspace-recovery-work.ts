import type { Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { executionControlSchedule, registerExecutionControlWork } from "./execution-control-work.js";
import type { EnvironmentRuntimeService } from "./environment-runtime.js";
import { lookForLeftSandboxes, nextLeftSandboxLookAt } from "./left-sandbox.fork.js";
import { logger } from "../middleware/logger.js";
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
    onSettled: () => { passiveSweep.restart = true; if (pending.size >= 2) wakeWhileBusy = true; },
    run: () => scan = (async () => {
      // Fork: a sandbox that a task went on without may be there again.
      await lookForLeftSandboxes(db, runtime).catch(err => logger.warn({ err }, "Could not look for the sandboxes that tasks went on without"));
      const sweep = passiveSweep, cursor = sweep.cursor;
      const work = await reconcileRetainedWorkspaces(db, runtime, onRecovered, true, continueSweep => {
        if (!stopped && (continueSweep || wakeWhileBusy)) { wakeWhileBusy = false; worker.wake(); }
      }, sweep);
      if (sweep.restart && !sweep.complete && sweep.cursor !== cursor && !stopped) worker.wake();
      for (const job of work ?? []) {
        pending.add(job);
        const settled = () => { const full = pending.size >= 2; pending.delete(job); if (full && !stopped) worker.wake(); };
        void job.then(settled, settled);
      }
    })(),
    next: async () => {
      if (pending.size >= 2) return null;
      const [recovery, look] = await Promise.all([schedule.workspaceRecovery(), nextLeftSandboxLookAt(db)]);
      return recovery === null || look !== null && look < recovery ? look : recovery;
    },
  }], () => !stopped && canRun());
  return { ready: worker.ready, async stop() {
    stopped = true;
    await scan?.catch(() => {});
    await Promise.all(pending);
  } };
}
