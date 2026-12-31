import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { isNativeRunnerOwnershipHeld, readNativeRemoteExecutionOwnership } from "./native-runner-ownership.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Coordinator = typeof nativeRunFinalizations.$inferSelect;

/** The same Stop fence as ordinary session admission, including an unconfirmed Stop. */
export function hasNativeStopOnRecord(run: Pick<Run, "resultJson">): boolean {
  const stop = run.resultJson?.nativeCancellation as { scope?: unknown; dispatchState?: unknown } | undefined;
  return ["run", "issue"].includes(String(stop?.scope)) && ["pending", "acknowledged"].includes(String(stop?.dispatchState));
}

/** A failed start can park a retry after Stop. Admission will never start it. This alone says nothing about liveness. */
export function isStoppedNativeRetry(run: Run, coordinator: Coordinator | undefined): coordinator is Coordinator {
  return run.runtimeMode === "native" && ["running", "failed"].includes(run.status) && hasNativeStopOnRecord(run)
    && !isNativeRunnerOwnershipHeld(run) && coordinator?.phase === "retryable_failure" && !coordinator.resultId;
}

/** A missing local PID proves nothing about a sandbox or a plugin task. Only restart recovery can inspect its saved session. */
export async function stoppedRetryNeedsRemoteRecovery(db: Db, run: Run): Promise<boolean> {
  if (!run.nativeIssueId || !hasNativeStopOnRecord(run)) return false;
  return (await readNativeRemoteExecutionOwnership(db, { run, issueId: run.nativeIssueId })).remoteProcess;
}

/** Read after locking the coordinator. Compare in Postgres, including the sub-millisecond part of a renewed lease. */
export async function stoppedRetryLeaseLive(tx: Db, coordinator: Coordinator): Promise<boolean> {
  if (!coordinator.leaseOwner || !coordinator.leaseExpiresAt) return false;
  const [lease] = await tx.select({ live: sql<boolean>`${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp()` })
    .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, coordinator.companyId),
      eq(nativeRunFinalizations.runId, coordinator.runId)));
  return lease?.live !== false;
}

/** Under task, coordinator and run locks, after excluding live owners, use the existing deadline's block, hold and card. */
export async function endStoppedNativeRetry(tx: Db, run: Run, coordinator: Coordinator): Promise<void> {
  if (coordinator.controlDeadlineAt) return;
  await tx.update(nativeRunFinalizations).set({ controlDeadlineAt: sql`clock_timestamp()` })
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id)));
  await notifyExecutionRunWork(tx, { companyId: run.companyId, runId: run.id });
}
