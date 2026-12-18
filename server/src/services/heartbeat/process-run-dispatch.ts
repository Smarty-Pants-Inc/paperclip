import { and, count, eq, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { agentTaskSessions, controllerInstances, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { publishDatabaseWorkSettled } from "@paperclipai/db/work-signals";
import { currentControllerBootId } from "../controller-process-identity.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { processMayOwnRuns } from "../server-process-role.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { deriveTaskKey } from "./run-preparation.js";
import { memberOwnAgentSql, readReservedRunIds } from "./run-slot-admission.js";
import { shouldResetTaskSessionForWake } from "./run-state.js";

export const WARM_RUN_DISPATCH_AFFINITY_MS = 5_000;
const MAX_PENDING_DISPATCH_SCOPES = 4_096;

type DispatchScope = { id: string; companyId: string; agentId: string };
type Run = typeof heartbeatRuns.$inferSelect;

function maxOwnedRunningRuns(): number | null {
  const raw = process.env.PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS;
  if (raw === undefined) return null;
  const max = Number(raw);
  if (!/^[1-9]\d*$/.test(raw) || !Number.isSafeInteger(max) || max > 2_147_483_647) {
    throw new Error("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS must be a positive integer or be left unset");
  }
  // A run refused for capacity waits for the queued-run dispatch worker, which only the scheduler registers.
  if (process.env.HEARTBEAT_SCHEDULER_ENABLED === "false" && processMayOwnRuns())
    throw new Error("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS requires the heartbeat scheduler; enable it or unset the limit.");
  return max;
}

const dispatchers = new WeakMap<Db, ReturnType<typeof createProcessRunDispatch>>();

export function processRunDispatch(db: Db) {
  if (!crossProcessWorkEnabled()) return undefined;
  let dispatcher = dispatchers.get(db);
  if (!dispatcher) {
    dispatcher = createProcessRunDispatch(db);
    dispatchers.set(db, dispatcher);
  }
  return dispatcher;
}

function createProcessRunDispatch(db: Db) {
  const cap = maxOwnedRunningRuns();
  const bootId = currentControllerBootId();
  const capacityRefusals = new Set<string>();
  const affinityDeadlines = new Map<string, { at: number; hint: string }>();
  const deadlineListeners = new Set<() => void>();
  let claims: Promise<unknown> = Promise.resolve();
  let settlements = 0;
  let capacityOverflow = false;

  function wakeScope(hint: string) {
    publishDatabaseWorkSettled(db, DELIVERY_QUEUES.queuedRunDispatch, hint);
  }

  async function atCapacity(limit: number) {
    const [row] = await db.select({ owned: count() }).from(heartbeatRuns)
      .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
        eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(heartbeatRuns.runtimeMode, "native")))
      // A member's own agent's runs do not count toward the limit (memberOwnAgentSql).
      .where(and(sql`${heartbeatRuns.status} = 'running'`,
        sql`not ${memberOwnAgentSql(heartbeatRuns.companyId, heartbeatRuns.agentId)}`, or(
        and(eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.controllerBootId, bootId)),
        and(eq(heartbeatRuns.runtimeMode, "native"), sql`coalesce(${nativeRunFinalizations.controllerBootId},
          ${heartbeatRuns.controllerProcess}->>'bootId') = ${bootId}`),
      )));
    return row.owned >= limit;
  }

  return {
    /** True when PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS limits this process's running runs. */
    capped: cap !== null,
    async claim<T>(scope: DispatchScope, canClaim: () => boolean, attempt: () => Promise<T>) {
      if (cap === null) return { full: false as const, result: canClaim() ? await attempt() : null };
      // A reserved run (reservedRunSql) passes whether or not there is room, so it does not wait behind other claims.
      if ((await readReservedRunIds(db, [scope.id])).has(scope.id))
        return { full: false as const, result: canClaim() ? await attempt() : null };
      const next = claims.then(async () => {
        if (!canClaim()) return { full: false as const, result: null };
        const generation = settlements;
        const hint = JSON.stringify({ companyId: scope.companyId, agentId: scope.agentId });
        if (await atCapacity(cap)) {
          if (settlements !== generation) wakeScope(hint);
          else if (capacityRefusals.size < MAX_PENDING_DISPATCH_SCOPES) capacityRefusals.add(hint);
          else if (!capacityRefusals.has(hint)) capacityOverflow = true;
          return { full: true as const, result: null };
        }
        capacityRefusals.delete(hint);
        return { full: false as const, result: canClaim() ? await attempt() : null };
      });
      claims = next.then(() => undefined, () => undefined);
      return next;
    },
    settled() {
      if (cap === null) return;
      settlements++;
      const scopes = capacityOverflow ? ["*"] : [...capacityRefusals];
      capacityOverflow = false;
      capacityRefusals.clear();
      for (const hint of scopes) wakeScope(hint);
    },
    async deferToWarmOwner(run: Run, adapterType: string) {
      if (deadlineListeners.size === 0 || run.startedAt ||
        shouldResetTaskSessionForWake(run.contextSnapshot)) return false;
      const taskKey = deriveTaskKey(run.contextSnapshot, null);
      if (!taskKey) return false;
      const [prior] = await db.select({ finishedAt: heartbeatRuns.finishedAt })
        .from(agentTaskSessions)
        .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, agentTaskSessions.lastRunId),
          eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId)))
        .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
          eq(nativeRunFinalizations.companyId, run.companyId)))
        .innerJoin(controllerInstances, eq(controllerInstances.bootId, nativeRunFinalizations.controllerBootId))
        .where(and(eq(agentTaskSessions.companyId, run.companyId), eq(agentTaskSessions.agentId, run.agentId),
          eq(agentTaskSessions.adapterType, adapterType), eq(agentTaskSessions.taskKey, taskKey),
          ne(heartbeatRuns.id, run.id), eq(heartbeatRuns.runtimeMode, "native"), isNotNull(heartbeatRuns.finishedAt),
          sql`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,session,lifecyclePolicy,mode}' = 'warm'`,
          ne(controllerInstances.bootId, bootId), isNotNull(controllerInstances.dispatchingAt),
          sql`${controllerInstances.dispatchLeaseExpiresAt} > now()`,
          isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt)))
        .limit(1);
      if (!prior?.finishedAt || deadlineListeners.size === 0) return false;
      const at = Math.max(run.createdAt.getTime(), prior.finishedAt.getTime()) + WARM_RUN_DISPATCH_AFFINITY_MS;
      if (at <= Date.now()) return false;
      if (!affinityDeadlines.has(run.id)) {
        affinityDeadlines.set(run.id, { at, hint: JSON.stringify({ companyId: run.companyId, runId: run.id }) });
        for (const listener of deadlineListeners) listener();
      }
      return true;
    },
    subscribeAffinityDeadlines(listener: () => void) {
      deadlineListeners.add(listener);
      return () => {
        deadlineListeners.delete(listener);
        if (deadlineListeners.size === 0) affinityDeadlines.clear();
      };
    },
    takeDueAffinityHints() {
      const now = Date.now();
      const hints: string[] = [];
      for (const [runId, { at, hint }] of affinityDeadlines) {
        if (at > now) continue;
        affinityDeadlines.delete(runId);
        hints.push(hint);
      }
      return hints;
    },
    nextAffinityAt() {
      let next = Infinity;
      for (const { at } of affinityDeadlines.values()) next = Math.min(at, next);
      return Number.isFinite(next) ? next : null;
    },
  };
}
