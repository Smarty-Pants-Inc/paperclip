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
    tickAgentTimers: (signal: AbortSignal, canContinue?: () => boolean) => Promise<unknown>;
    nextAgentTimerAt: (canContinue?: () => boolean) => Promise<number | null>;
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
  const timerTask = {
    run: options.tickAgentTimers,
    next: options.nextAgentTimerAt,
    canRun: () => options.canRun() && readTaskDrain(new Date()) === null,
    retryMs: options.retryMs,
    notificationCoalesceMs: options.retryMs,
    minimumSpacingMs: options.retryMs,
  };
  if (!crossProcessWorkEnabled()) {
    return { routines, monitors, timers: registerDeadlineWork(coordinator, DELIVERY_QUEUES.agentTimers, timerTask) };
  }
  const canContinue = () => timerTask.canRun() && timerLeadership() === "leader";
  let unsubscribe: (() => void) | undefined;
  const timers = registerDeadlineWork(coordinator, DELIVERY_QUEUES.agentTimers, {
    ...timerTask,
    run: async signal => {
      if (canContinue()) await options.tickAgentTimers(signal, canContinue);
    },
    next: async () => {
      const status = timerLeadership();
      if (status === "standby") return null;
      if (status === "unready") return Date.now() + options.retryMs;
      let interrupted = false;
      const deadline = await options.nextAgentTimerAt(() => {
        if (!canContinue()) interrupted = true;
        return !interrupted;
      });
      if (interrupted || timerLeadership() !== "leader") {
        return timerLeadership() === "standby" ? null : Date.now() + options.retryMs;
      }
      return deadline;
    },
    onStop: () => unsubscribe?.(),
  });
  let elected = timerLeadership() === "leader";
  unsubscribe = subscribeRunControllerReadiness(() => {
    const next = timerLeadership() === "leader";
    if (next !== elected) timers.wake();
    elected = next;
  });
  return { routines, monitors, timers };
}

/** Cross-process work: a ready controller stands by while an older ready one runs the instance-wide
 * scans, by the timer election below. A process that is not ready runs them itself. */
export function standsByForInstanceWork(): boolean {
  return crossProcessWorkEnabled() && timerLeadership() === "standby";
}

/** Wakes a worker when this process stops standing by, as when the older controller's lease lapses. */
export function wakeOnInstanceWorkTakeover(wake: () => void): () => void {
  if (!crossProcessWorkEnabled()) return () => {};
  let standing = standsByForInstanceWork();
  return subscribeRunControllerReadiness(() => {
    const next = standsByForInstanceWork();
    if (standing && !next) wake();
    standing = next;
  });
}

function timerLeadership() {
  const { self, peers } = readRunControllerReadiness();
  if (!self) return "unready";
  if (peers.some(peer => peer.epoch < self.epoch
    || peer.epoch === self.epoch && peer.bootId < self.bootId)) return "standby";
  return "leader";
}
