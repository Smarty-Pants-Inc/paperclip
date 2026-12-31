import { subscribeTaskDrainChanges, subscribeTaskDrainExpiry } from "../task-admission.js";
import type { QueuedRunAgentScope, RunDispatchScope } from "../run-dispatch-notifications.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerDeadlineWork } from "../deadline-work.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { createQueuedRunRedriveSchedule, queuedRunScopeKey, type UndispatchedQueuedRun } from "../queued-run-dispatch-liveness.js";
import { nextAutomaticRunWakeAt, takeDueAutomaticRunWakes } from "../recovery/automatic-run-brake.js";
import type { processRunDispatch } from "./process-run-dispatch.js";
import { logger } from "../../middleware/logger.js";

const MAX_IMMEDIATE_DISPATCHES = 8;

type DispatchOwner = {
  promoteDueScheduledRetries(): Promise<unknown>;
  nextScheduledRetryAt(): Promise<number | null>;
  resolveQueuedRunAgent?(companyId: string, runId: string): Promise<string | undefined>;
  resumeQueuedRunsAfterDrain(scope?: QueuedRunAgentScope): Promise<unknown>;
  listUndispatchedQueuedRuns?(scope?: QueuedRunAgentScope): Promise<UndispatchedQueuedRun[]>;
  schedulingSuppressed(): Promise<boolean>;
  localDispatch?: ReturnType<typeof processRunDispatch>;
};

export function registerScheduledRetryDispatchWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  owner: Pick<DispatchOwner, "promoteDueScheduledRetries" | "nextScheduledRetryAt" | "schedulingSuppressed">,
  canRun: () => boolean,
) {
  let suppressed = false;
  return registerDeadlineWork(coordinator, DELIVERY_QUEUES.scheduledRetryDispatch, {
    retryMs: 30_000,
    continuationMs: 1_000,
    notificationCoalesceMs: 1_000,
    canRun,
    run: async signal => {
      suppressed = await owner.schedulingSuppressed();
      if (!signal.aborted && !suppressed && canRun()) await owner.promoteDueScheduledRetries();
    },
    next: () => suppressed ? Promise.resolve(null) : owner.nextScheduledRetryAt(),
  });
}

export function registerRunDispatchWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  owner: DispatchOwner,
  canRun: () => boolean,
  earlyQueue?: ReturnType<typeof registerQueuedRunDispatchWork>,
) {
  const retries = registerScheduledRetryDispatchWork(coordinator, owner, canRun);
  const queue = earlyQueue ?? registerQueuedRunDispatchWork(coordinator, owner, canRun);
  return {
    retries,
    ready: Promise.all([retries.ready, queue.ready]),
    wake() { retries.wake(); queue.wake(); },
    async stop() { await Promise.all([retries.stop(), queue.stop()]); },
  };
}

export function registerQueuedRunDispatchWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  owner: Omit<DispatchOwner, "promoteDueScheduledRetries" | "nextScheduledRetryAt">,
  canRun: () => boolean,
) {
  const scoped = crossProcessWorkEnabled();
  const Hints = scoped ? BoundedDispatchHints : Set<string>;
  const scopes = new Hints(["*"]);
  const redrive = createQueuedRunRedriveSchedule();
  let dispatched: "all" | Set<string> = new Hints();
  let unsubscribeRefresh: (() => void) | undefined;
  const immediate = new Set<string>();
  const dispatchAtOnce = (hint: string) => {
    const scope = scoped && canRun() ? dispatchScope(hint) : undefined;
    if (!scope || !(scope.agentId || scope.runId) || immediate.has(hint) || immediate.size >= MAX_IMMEDIATE_DISPATCHES) return;
    immediate.add(hint);
    void (async () => {
      const agentId = scope.agentId ?? await owner.resolveQueuedRunAgent?.(scope.companyId, scope.runId!);
      if (agentId) await owner.resumeQueuedRunsAfterDrain({ companyId: scope.companyId, agentId });
    })().catch(err => logger.warn({ err, hint }, "Immediate queued-run dispatch failed; the batched pass retries it"))
      .finally(() => immediate.delete(hint));
  };
  const queue = registerDeadlineWork(coordinator, DELIVERY_QUEUES.queuedRunDispatch, {
    retryMs: 30_000,
    notificationCoalesceMs: 1_000,
    canRun,
    onSettled: hints => {
      for (const hint of hints ?? ["*"]) {
        scopes.add(hint);
        dispatchAtOnce(hint);
      }
    },
    onStop: () => { unsubscribeRefresh?.(); unsubscribeRefresh = undefined; },
    run: async signal => {
      if (owner.localDispatch) {
        for (const hint of owner.localDispatch.takeDueAffinityHints()) scopes.add(hint);
      }
      const dueWakes = takeDueAutomaticRunWakes();
      if (dueWakes.all) scopes.add("*");
      for (const companyId of dueWakes.companyIds) scopes.add(JSON.stringify({ companyId }));
      const requested = scopes.has("*") ? ["*"] : [...scopes];
      if (requested[0] === "*") scopes.clear();
      else for (const hint of requested) scopes.delete(hint);
      for (let index = 0; index < requested.length; index++) {
        if (signal.aborted || !canRun()) {
          for (const hint of requested.slice(index)) scopes.add(hint);
          return;
        }
        try {
          const hint = requested[index]!;
          let scope: RunDispatchScope | undefined;
          if (scoped) {
            scope = dispatchScope(hint);
            if (scope?.runId) {
              const agentId = await owner.resolveQueuedRunAgent?.(scope.companyId, scope.runId);
              if (!agentId) continue;
              scope = { companyId: scope.companyId, agentId };
            }
          } else {
            scope = hint === "*" ? undefined : JSON.parse(hint) as RunDispatchScope;
          }
          await owner.resumeQueuedRunsAfterDrain(scope);
          if (!scope) dispatched = "all";
          else if (dispatched !== "all") dispatched.add(scoped ? queuedRunScopeKey(scope) : scope.companyId);
        } catch (error) {
          for (const hint of requested.slice(index)) scopes.add(hint);
          throw error;
        }
      }
    },
    next: async () => {
      if (!owner.listUndispatchedQueuedRuns) return owner.localDispatch ? nextAffinityAt() : null;
      const list = owner.listUndispatchedQueuedRuns;
      const refreshed = dispatched === "all" || (scoped && dispatched.has("*")) ? "all" : dispatched;
      dispatched = new Hints();
      const keep = () => {
        if (refreshed === "all" || dispatched === "all") dispatched = "all";
        else for (const key of refreshed) dispatched.add(key);
      };
      let nextAt: number | null;
      try {
        if (await owner.schedulingSuppressed()) { keep(); return null; }
        if (scoped) {
          const runs = refreshed === "all" ? await list() : [];
          if (refreshed !== "all") {
            for (const hint of refreshed) {
              const rows = await list(JSON.parse(hint) as QueuedRunAgentScope);
              for (const row of rows) runs.push(row);
            }
          }
          const plan = redrive.refreshScoped(refreshed, runs);
          for (const hint of plan.hints) scopes.add(hint);
          nextAt = plan.nextAt;
        } else {
          const runs = refreshed === "all" ? await list()
            : (await Promise.all([...refreshed].map(companyId => list({ companyId })))).flat();
          const plan = redrive.refresh(refreshed, runs);
          for (const companyId of plan.companyIds) scopes.add(JSON.stringify({ companyId }));
          nextAt = plan.nextAt;
        }
      } catch (error) {
        keep();
        throw error;
      }
      const wakeAt = nextAutomaticRunWakeAt();
      nextAt = nextAt === null ? wakeAt : wakeAt === null ? nextAt : Math.min(nextAt, wakeAt);
      if (!owner.localDispatch) return nextAt;
      const affinityAt = nextAffinityAt();
      return nextAt === null ? affinityAt : affinityAt === null ? nextAt : Math.min(nextAt, affinityAt);
    },
  });
  function nextAffinityAt() {
    const next = owner.localDispatch?.nextAffinityAt() ?? null;
    if (next !== null && next <= Date.now()) {
      queue.wake();
      return null;
    }
    return next;
  }
  const refresh = () => {
    if (canRun() && !queue.reconciliationSnapshot().reconciled) queue.wake();
  };
  const unsubscribe = [subscribeTaskDrainChanges(refresh), subscribeTaskDrainExpiry(refresh)];
  if (owner.localDispatch) unsubscribe.push(owner.localDispatch.subscribeAffinityDeadlines(queue.wake));
  unsubscribeRefresh = () => { for (const stop of unsubscribe) stop(); };
  return { ready: queue.ready, stop: queue.stop, wake() { scopes.add("*"); queue.wake(); } };
}

const isUuid = (id: unknown): id is string => typeof id === "string" && /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i.test(id);

class BoundedDispatchHints extends Set<string> {
  override add(hint: string): this {
    if (this.has("*")) return this;
    if (hint === "*" || (this.size >= 128 && !this.has(hint))) {
      this.clear();
      return super.add("*");
    }
    return super.add(hint);
  }
}

function dispatchScope(hint: string): RunDispatchScope | undefined {
  if (hint === "*") return undefined;
  try {
    const scope = JSON.parse(hint) as RunDispatchScope | null;
    if (!scope || !isUuid(scope.companyId)) return undefined;
    if (isUuid(scope.agentId)) return { companyId: scope.companyId.toLowerCase(), agentId: scope.agentId.toLowerCase() };
    if (isUuid(scope.runId)) return { companyId: scope.companyId.toLowerCase(), runId: scope.runId.toLowerCase() };
    return { companyId: scope.companyId.toLowerCase() };
  } catch { return undefined; }
}
