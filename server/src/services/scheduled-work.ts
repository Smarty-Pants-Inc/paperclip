import { readTaskDrain } from "./task-admission.js";
import { registerDeadlineWork } from "./deadline-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { readRunControllerReadiness, subscribeRunControllerReadiness } from "./run-start-handover.js";

export function registerScheduledWork(
  coordinator: Pick<ReturnType<typeof createDeliveryWorkCoordinator>, "register">,
  options: {
    retryMs: number;
    tickAgentTimers: (signal: AbortSignal, canContinue: () => boolean) => Promise<unknown>;
    nextAgentTimerAt: (canContinue: () => boolean) => Promise<number | null>;
    tickIssueMonitors: (signal: AbortSignal) => Promise<unknown>;
    nextIssueMonitorAt: () => Promise<number | null>;
    tickRoutines: (signal: AbortSignal) => Promise<unknown>;
    nextRoutineRunAt: () => Promise<number | null>;
    canRun: () => boolean;
  },
) {
  const routines = registerDeadlineWork(coordinator, DELIVERY_QUEUES.routineSchedules, {
    run: options.tickRoutines,
    next: options.nextRoutineRunAt,
    canRun: options.canRun,
    retryMs: options.retryMs,
  });
  const monitors = registerDeadlineWork(coordinator, DELIVERY_QUEUES.issueMonitors, {
    run: options.tickIssueMonitors,
    next: options.nextIssueMonitorAt,
    canRun: () => options.canRun() && readTaskDrain(new Date()) === null,
    retryMs: options.retryMs,
    notificationCoalesceMs: options.retryMs,
  });
  const elect = crossProcessWorkEnabled();
  const mayRunTimers = () => !elect || isAgentTimerLeader();
  const canRunTimers = () => options.canRun() && readTaskDrain(new Date()) === null;
  const canContinueTimers = () => canRunTimers() && mayRunTimers();
  let unsubscribe: (() => void) | undefined;
  const timers = registerDeadlineWork(coordinator, DELIVERY_QUEUES.agentTimers, {
    run: async signal => {
      if (mayRunTimers()) await options.tickAgentTimers(signal, canContinueTimers);
    },
    next: () => mayRunTimers() ? options.nextAgentTimerAt(canContinueTimers) : Promise.resolve(null),
    canRun: canRunTimers,
    onStop: () => unsubscribe?.(),
    retryMs: options.retryMs,
    notificationCoalesceMs: options.retryMs,
    minimumSpacingMs: options.retryMs,
  });
  if (elect) {
    let elected = mayRunTimers();
    unsubscribe = subscribeRunControllerReadiness(() => {
      const next = mayRunTimers();
      if (next === elected) return;
      elected = next;
      timers.wake();
    });
  }
  return { routines, monitors, timers };
}

function isAgentTimerLeader(): boolean {
  const { self, peers } = readRunControllerReadiness();
  return self !== null && !peers.some(peer => peer.epoch < self.epoch
    || peer.epoch === self.epoch && peer.bootId < self.bootId);
}
