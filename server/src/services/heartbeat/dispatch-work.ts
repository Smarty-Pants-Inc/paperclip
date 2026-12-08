import { subscribeTaskDrainChanges, subscribeTaskDrainExpiry } from "../task-admission.js";
import type { QueuedRunAgentScope, RunDispatchScope } from "../run-dispatch-notifications.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerDeadlineWork } from "../deadline-work.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { createQueuedRunRedriveSchedule, queuedRunScopeKey, type UndispatchedQueuedRun } from "../queued-run-dispatch-liveness.js";
import { nextAutomaticRunWakeAt, takeDueAutomaticRunWakes } from "../recovery/automatic-run-brake.js";
import type { processRunDispatch } from "./process-run-dispatch.js";

export function registerRunDispatchWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  owner: {
    promoteDueScheduledRetries(): Promise<unknown>;
    nextScheduledRetryAt(): Promise<number | null>;
    resolveQueuedRunAgent?(companyId: string, runId: string): Promise<string | undefined>;
    resumeQueuedRunsAfterDrain(scope?: QueuedRunAgentScope): Promise<unknown>;
    listUndispatchedQueuedRuns?(scope?: QueuedRunAgentScope): Promise<UndispatchedQueuedRun[]>;
    schedulingSuppressed(): Promise<boolean>;
    localDispatch?: ReturnType<typeof processRunDispatch>;
  },
  canRun: () => boolean,
) {
  let suppressed = false;
  const retries = registerDeadlineWork(coordinator, DELIVERY_QUEUES.scheduledRetryDispatch, {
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
  const scopes = new Set<string>(["*"]);
  const redrive = createQueuedRunRedriveSchedule();
  const scoped = crossProcessWorkEnabled();
  let dispatched: "all" | Map<string, QueuedRunAgentScope> = new Map();
  let unsubscribeRefresh: (() => void) | undefined;
  const queue = registerDeadlineWork(coordinator, DELIVERY_QUEUES.queuedRunDispatch, {
    retryMs: 30_000,
    notificationCoalesceMs: 1_000,
    canRun,
    onSettled: hints => { for (const hint of hints ?? ["*"]) scopes.add(hint); },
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
          const hint = dispatchScope(requested[index]!, scoped);
          let scope: QueuedRunAgentScope | undefined;
          if (hint) {
            const agentId = hint.agentId ?? (hint.runId ? await owner.resolveQueuedRunAgent?.(hint.companyId, hint.runId) : undefined);
            if (hint.runId && !agentId) continue;
            scope = agentId ? { companyId: hint.companyId, agentId } : { companyId: hint.companyId };
          }
          await owner.resumeQueuedRunsAfterDrain(scope);
          if (!scope) dispatched = "all";
          else if (dispatched !== "all") dispatched.set(queuedRunScopeKey(scope), scope);
        } catch (error) {
          for (const hint of requested.slice(index)) scopes.add(hint);
          throw error;
        }
      }
    },
    next: async () => {
      if (!owner.listUndispatchedQueuedRuns) return owner.localDispatch ? nextAffinityAt() : null;
      const list = owner.listUndispatchedQueuedRuns;
      const refreshed = dispatched;
      dispatched = new Map();
      const keep = () => {
        if (refreshed === "all" || dispatched === "all") dispatched = "all";
        else for (const [key, scope] of refreshed) dispatched.set(key, scope);
      };
      let nextAt: number | null;
      try {
        if (await owner.schedulingSuppressed()) { keep(); return null; }
        const runs = refreshed === "all" ? await list()
          : (await Promise.all([...refreshed.values()].map(scope => list(scope)))).flat();
        if (scoped) {
          const plan = redrive.refreshScoped(refreshed, runs);
          for (const hint of plan.hints) scopes.add(hint);
          nextAt = plan.nextAt;
        } else {
          const plan = redrive.refresh(refreshed === "all" ? "all" : new Set([...refreshed.values()].map(scope => scope.companyId)), runs);
          for (const companyId of plan.companyIds) scopes.add(queuedRunScopeKey({ companyId }));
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
  return {
    retries,
    ready: Promise.all([retries.ready, queue.ready]),
    wake() { scopes.add("*"); retries.wake(); queue.wake(); },
    async stop() { await Promise.all([retries.stop(), queue.stop()]); },
  };
}

const isUuid = (id: unknown): id is string => typeof id === "string" && /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i.test(id);

function dispatchScope(hint: string, scoped: boolean): RunDispatchScope | undefined {
  if (hint === "*") return undefined;
  if (!scoped) return { companyId: (JSON.parse(hint) as RunDispatchScope).companyId };
  try {
    const scope = JSON.parse(hint) as RunDispatchScope | null;
    if (!scope || !isUuid(scope.companyId)) return undefined;
    if (isUuid(scope.agentId)) return { companyId: scope.companyId.toLowerCase(), agentId: scope.agentId.toLowerCase() };
    if (isUuid(scope.runId)) return { companyId: scope.companyId.toLowerCase(), runId: scope.runId.toLowerCase() };
    return { companyId: scope.companyId.toLowerCase() };
  } catch { return undefined; }
}
