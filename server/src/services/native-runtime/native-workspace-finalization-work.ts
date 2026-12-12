import { and, asc, eq, gt, ne, notExists } from "drizzle-orm";
import { heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults, workspaceOperations, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { logger } from "../../middleware/logger.js";
import { onNativeWorkspaceFinalizationRelease, type NativeWorkspaceFinalizationScope } from "../native-workspace-finalization-notifications.js";
import { registerScopedDeadlineWork } from "../scoped-deadline-work.js";
import { measureRunPhase, withRunWorkspaceFinalizationTiming } from "../execution-preparation-timing.js";
import { nativeRunnerOwnershipNotHeldCondition } from "./native-runner-ownership.js";
import { foreignNativeFinalizationControllerHeld, nativeFinalizationControllerColumns } from "./live-native-finalization.js";
import { attemptNativeWorkspaceFinalization, recordNativeWorkspaceFinalizationFailure } from "./native-workspace-finalizer.js";

type Entry = { id: string; companyId: string; issueId: string; agentId: string; dueAt: number };
type AttemptInput = Parameters<typeof attemptNativeWorkspaceFinalization>[0];


const OWNERSHIP_RECHECK_MS = 30_000;

/**
 * A copy-back has no wall-clock bound and does not observe this worker stop, so
 * a stopping worker stops waiting for it instead of holding shutdown for the
 * rest of a sandbox export. The work goes on (see `check`). One still running at
 * exit is left exactly as a controller exit leaves it: its lock and receipt end
 * with this process, and the next owner settles it once it proves this boot gone.
 */
function untilWorkerStops<T>(work: Promise<T>, signal: AbortSignal | undefined, runId: string): Promise<T> {
  if (!signal) return work;
  let abandoned = false;
  return new Promise<T>((resolve, reject) => {
    const stop = () => {
      abandoned = true;
      logger.info({ runId }, "native workspace finalization worker stopped waiting for an attempt in flight");
      reject(new Error("Native workspace finalization stopped"));
    };
    if (signal.aborted) stop();
    else signal.addEventListener("abort", stop, { once: true });
    work.then(resolve, reject).finally(() => {
      signal.removeEventListener("abort", stop);
      if (abandoned) logger.info({ runId }, "native workspace finalization attempt ended after its worker stopped waiting");
    });
  });
}

export function nativeWorkspaceFinalizationWork(db: Db, options: {
  environmentRuntime?: AttemptInput["environmentRuntime"];
  pluginWorkerManager?: AttemptInput["pluginWorkerManager"];
  attempt?: typeof attemptNativeWorkspaceFinalization;
  onWorkspaceSettled(input: { runId: string; companyId: string; agentId: string; succeeded: boolean }): Promise<void>;
  /** Receives each attempt together with its settlement, so shutdown can wait for both before the database closes. */
  track?(work: Promise<unknown>): void;
}) {
  function candidates(scope?: NativeWorkspaceFinalizationScope, after?: string) {
    const projection = { id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      issueId: nativeRunFinalizations.issueId, nextAttemptAt: nativeRunFinalizations.nextAttemptAt,
      leaseOwner: nativeRunFinalizations.leaseOwner, leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt,
      updatedAt: nativeRunFinalizations.updatedAt };
    const selected: typeof projection & Partial<typeof nativeFinalizationControllerColumns> =
      crossProcessWorkEnabled() ? { ...projection, ...nativeFinalizationControllerColumns } : projection;
    return db.select(selected).from(nativeRunFinalizations)
      .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId),
        eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId)))
      .innerJoin(issues, and(eq(issues.id, nativeRunFinalizations.issueId), eq(issues.companyId, nativeRunFinalizations.companyId)))
      .innerJoin(nativeRunResults, and(eq(nativeRunResults.id, nativeRunFinalizations.resultId),
        eq(nativeRunResults.runId, nativeRunFinalizations.runId), eq(nativeRunResults.companyId, nativeRunFinalizations.companyId),
        eq(nativeRunResults.issueId, nativeRunFinalizations.issueId), eq(nativeRunResults.schemaStatus, "accepted")))
      .where(and(eq(heartbeatRuns.runtimeMode, "native"), nativeRunnerOwnershipNotHeldCondition(),
        ne(nativeRunFinalizations.phase, "terminal_failure"),
        notExists(db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
          eq(workspaceOperations.companyId, nativeRunFinalizations.companyId),
          eq(workspaceOperations.heartbeatRunId, nativeRunFinalizations.runId), eq(workspaceOperations.issueId, nativeRunFinalizations.issueId),
          eq(workspaceOperations.phase, "workspace_finalize"), eq(workspaceOperations.status, "succeeded"),
        ))),
        scope ? eq(nativeRunFinalizations.companyId, scope.companyId) : undefined,
        scope?.issueId ? eq(nativeRunFinalizations.issueId, scope.issueId) : undefined,
        scope?.runId ? eq(nativeRunFinalizations.runId, scope.runId) : undefined,
        after ? gt(nativeRunFinalizations.runId, after) : undefined,
      )).orderBy(asc(nativeRunFinalizations.runId)).limit(100);
  }
  function entry(row: Awaited<ReturnType<typeof candidates>>[number]): Entry {
    // Work without a saved retry is due now. Order it by when it became pending,
    // so copy-backs interrupted by a later restart cannot starve older retries.
    // The database clock may lead this process slightly; never defer such work.
    const pendingSince = Math.min(row.updatedAt.getTime(), Date.now());
    return { id: row.id, companyId: row.companyId, issueId: row.issueId, agentId: row.agentId,
      dueAt: Math.max(row.nextAttemptAt?.getTime() ?? pendingSince,
        row.leaseOwner ? row.leaseExpiresAt?.getTime() ?? 0 : 0) };
  }
  async function load(scope?: NativeWorkspaceFinalizationScope, signal?: AbortSignal, canRun = () => true): Promise<Entry[]> {
    const entries: Entry[] = [];
    let after: string | undefined;
    while (!signal?.aborted && canRun()) {
      const rows = await candidates(scope, after);
      entries.push(...rows.map(entry));
      if (rows.length < 100) return entries;
      after = rows[rows.length - 1].id;
    }
    throw new Error("Native workspace finalization discovery stopped");
  }
  function check(current: Entry, signal?: AbortSignal): Promise<Entry | null> {
    return withRunWorkspaceFinalizationTiming(current.id, () => checkWithinTrace(current, signal));
  }
  async function checkWithinTrace(current: Entry, signal?: AbortSignal): Promise<Entry | null> {
    if (signal?.aborted) throw new Error("Native workspace finalization stopped");
    const scope = { companyId: current.companyId, runId: current.id };
    const [row] = await candidates(scope);
    if (!row) return null;
    const due = entry(row);
    if (due.dueAt > Date.now()) return due;
    if ("controllerBootId" in row && await foreignNativeFinalizationControllerHeld(row)) {
      return { ...due, dueAt: Date.now() + OWNERSHIP_RECHECK_MS };
    }
    if (signal?.aborted) throw new Error("Native workspace finalization stopped");
    // The settlement follows the attempt itself, so one that ends while the worker still runs records
    // its outcome even if the worker stops during that record. An attempt that ends after its worker
    // stopped records no failure: the stop itself (an aborted upload, a closing pool) can be its cause,
    // and it must not use up the run's attempts. It is left as an exit leaves it, for the next owner.
    const work = measureRunPhase("execution.workspace_finalize", () => (options.attempt ?? attemptNativeWorkspaceFinalization)({
      db, runId: current.id, environmentRuntime: options.environmentRuntime, pluginWorkerManager: options.pluginWorkerManager,
    })).then(outcome => {
      if (signal?.aborted && failed(outcome)) {
        logger.info({ runId: current.id }, "native workspace finalization attempt failed after its worker stopped; left for the next owner");
        return null;
      }
      return settle(row, due, outcome);
    });
    options.track?.(work);
    return untilWorkerStops(work, signal, current.id);
  }
  function failed(outcome: Awaited<ReturnType<typeof attemptNativeWorkspaceFinalization>>): boolean {
    return outcome.kind !== "retry" && outcome.kind !== "waiting" && outcome.kind !== "inactive"
      && !(outcome.kind === "completed" && outcome.operation.status === "succeeded");
  }
  async function settle(row: Awaited<ReturnType<typeof candidates>>[number], due: Entry,
    outcome: Awaited<ReturnType<typeof attemptNativeWorkspaceFinalization>>): Promise<Entry | null> {
    const scope = { companyId: row.companyId, runId: row.id };
    if (outcome.kind === "retry") return { ...due, dueAt: outcome.retryAt.getTime() };
    if (outcome.kind === "waiting") {
      // A pending stop proof rechecks on its own; the board action stays visible meanwhile.
      if (outcome.reason === "busy" || outcome.reason === "platform_stop_pending" || outcome.reason === "local_stop_pending") {
        return { ...due, dueAt: Date.now() + OWNERSHIP_RECHECK_MS };
      }
      // This run is revisited only after a restart or a release notification.
      if (outcome.reason !== "owner_active") {
        logger.info({ runId: row.id, reason: outcome.reason }, "native workspace finalization paused until the run is notified again");
      }
      return null;
    }
    if (outcome.kind === "inactive" || (outcome.kind === "completed" && outcome.operation.status === "succeeded")) return null;
    const failure = await recordNativeWorkspaceFinalizationFailure(db, row.id, outcome.operation);
    if (failure.phase === "terminal_failure") {
      await options.onWorkspaceSettled({ runId: row.id, companyId: row.companyId, agentId: row.agentId, succeeded: false });
      return null;
    }
    const [remaining] = await candidates(scope);
    return remaining ? entry(remaining) : null;
  }
  function register(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean,
    canRecover: () => Promise<boolean> = async () => true) {
    const worker = registerScopedDeadlineWork(coordinator, {
      queue: DELIVERY_QUEUES.nativeWorkspaceFinalization,
      // A slow sandbox export can take many minutes. Independent tasks proceed
      // in parallel; runs that share a task keep their copy-backs serialized.
      // Retries saved while another copy-back is still exporting are admitted
      // on schedule instead of waiting for that export to finish.
      concurrentChecks: { limit: 4, key: (item: Entry) => `issue:${item.companyId}:${item.issueId}`, admitDueWhileActive: true },
      decodeScope: (hint: string): NativeWorkspaceFinalizationScope | undefined => hint === "*" ? undefined : JSON.parse(hint),
      matches: (item: Entry, scope?: NativeWorkspaceFinalizationScope) => !scope || item.companyId === scope.companyId
        && (!scope.issueId || item.issueId === scope.issueId) && (!scope.runId || item.id === scope.runId),
      load: async (scope, signal) => await canRecover() ? load(scope, signal, canRun) : [],
      check: async (item, signal) => {
        if (!canRun()) throw new Error("Native workspace finalization paused");
        if (!await canRecover()) return null;
        return check(item, signal);
      },
    }, canRun);
    const stop = onNativeWorkspaceFinalizationRelease(db, scope => worker.invalidate(JSON.stringify(scope)));
    return { ...worker, stop };
  }
  return { load, check, register };
}
