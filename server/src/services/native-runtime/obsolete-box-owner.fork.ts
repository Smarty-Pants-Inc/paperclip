import { and, desc, eq, inArray, isNotNull, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { nativeRunNeverLaunchedRunner } from "../environment-lease-release-deferral.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "../reusable-sandbox-kept-marker.js";
import { WARM_CLOSE_HOLD_MS } from "../warm-close-owed.js";
import { liveWarmSessionOwnerRetryAt, persistedWarmLifecyclePolicy } from "./native-restart-recovery.js";
import { sameRunClaimOwnerWait } from "./same-run-resume-disposition.js";

type Box = Pick<EnvironmentLease, "id" | "companyId" | "environmentId" | "heartbeatRunId" | "provider" | "providerLeaseId">;

/** The run whose session a box holds: the last one that started a Runner there. A run that only waited holds none. */
async function lastRunnerOnBox(db: Db, box: Box): Promise<string | null> {
  if (!box.providerLeaseId || !box.provider) return null;
  const rows = await db.select({ runId: environmentLeases.heartbeatRunId }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, box.companyId), eq(environmentLeases.provider, box.provider),
    eq(environmentLeases.providerLeaseId, box.providerLeaseId))).orderBy(desc(environmentLeases.createdAt), desc(environmentLeases.id));
  for (const { runId } of rows) if (runId && !await nativeRunNeverLaunchedRunner(db, runId, box.companyId)) return runId;
  return null;
}

/** Whether another live server still holds this run's session warm: until its recorded close, its exit, or its idle time. */
export async function anotherServerHoldsWarmSession(db: Db, companyId: string, runId: string): Promise<boolean> {
  const [last] = await db.select({ owner: nativeRunFinalizations, finishedAt: heartbeatRuns.finishedAt, profile: heartbeatRuns.runnerProfileJson })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId))).limit(1);
  const warm = persistedWarmLifecyclePolicy(last?.profile);
  return Boolean(last && warm
    && await liveWarmSessionOwnerRetryAt({ owner: last.owner, finishedAt: last.finishedAt, idleTimeoutMs: warm.idleTimeoutMs }));
}

/**
 * Fork: whether a box that no longer fits still has to stay, for the warm session in it. Another server's session is left to
 * that server. This server's own is closed first, which saves it; while that can't be done, the box stays as well.
 */
export async function obsoleteBoxHoldsWarmSession(db: Db, box: Box): Promise<"another server" | "this server" | false> {
  const runId = await lastRunnerOnBox(db, box);
  if (!runId || !box.providerLeaseId || !box.environmentId) return false;
  // Only that server can save the session, and only while the box is there. The next run asks it to.
  if (await anotherServerHoldsWarmSession(db, box.companyId, runId)) return "another server";
  const { closeWarmNativeSessionsForEnvironment } = await import("./native-session-executor.js");
  const own = await closeWarmNativeSessionsForEnvironment({ environmentId: box.environmentId, providerLeaseId: box.providerLeaseId,
    runId, reason: "sandbox no longer fits its environment", forceStopUnsettled: false, retryIdleCloseOnFailure: true, db })
    .catch(error => {
      logger.warn({ ...boundedErrorFields(error), leaseId: box.id }, "could not close the warm session of a sandbox that no longer fits");
      return { busy: 0, failed: 1 };
    });
  return own.busy > 0 || own.failed > 0 ? "this server" : false;
}

/**
 * Fork: whether a replaced box still has to stay for the last save of the warm session in it. The run that takes a new box
 * makes that save. When its new box is refused, nobody does but the cleanup, which would end the session with the box. The
 * same bound as for every other stop: a save that can't be made in that time doesn't keep the box running.
 */
export async function replacedBoxAwaitsSave(db: Db, box: Box & Pick<EnvironmentLease, "metadata">): Promise<boolean> {
  const marker = box.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY] as { recordedAt?: unknown } | undefined;
  const since = typeof marker?.recordedAt === "string" ? Date.parse(marker.recordedAt) : Number.NaN;
  return since + WARM_CLOSE_HOLD_MS > Date.now() && await obsoleteBoxHoldsWarmSession(db, box) !== false;
}

/**
 * Fork: whether this run's own box is still as it was made. The run took a new box, then waited for the server that held
 * the session, before anything was brought in or started. Its next try takes the same box as a first one ("created"), so
 * the saved session comes in under the same proofs; read as "resumed", the box would be asked for a session it never had.
 */
export async function ownBoxStillNew(db: Db, input: { companyId: string; runId: string | null; leaseId: string | null | undefined }): Promise<boolean> {
  const { companyId, runId, leaseId } = input;
  if (!runId || !leaseId) return false;
  const [lease] = await db.select({ providerLeaseId: environmentLeases.providerLeaseId, metadata: environmentLeases.metadata })
    .from(environmentLeases).where(and(eq(environmentLeases.id, leaseId), eq(environmentLeases.companyId, companyId),
      eq(environmentLeases.heartbeatRunId, runId))).limit(1);
  if (!lease?.providerLeaseId || (lease.metadata?.sandboxLeaseAcquisition as { outcome?: unknown } | undefined)?.outcome !== "created"
    // Written before a restore copies its first file.
    || lease.metadata?.nativeHarnessBackup) return false;
  const [run] = await db.select({ attempt: nativeRunFinalizations.attempt, recoveryHistory: nativeRunFinalizations.recoveryHistory,
    controllerBootId: nativeRunFinalizations.controllerBootId, controllerGeneration: nativeRunFinalizations.controllerGeneration,
    processPid: heartbeatRuns.processPid, processStartedAt: heartbeatRuns.processStartedAt })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId))).limit(1);
  if (!run || run.attempt !== 0 || run.processPid !== null || run.processStartedAt !== null || !sameRunClaimOwnerWait(run).waitingForOwner) return false;
  const [used] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId), sql`${environmentLeases.heartbeatRunId} is distinct from ${runId}`)).limit(1);
  const [started] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
    eq(heartbeatRunEvents.runId, runId), or(isNotNull(heartbeatRunEvents.sourceEventId),
      inArray(heartbeatRunEvents.eventType, [PROCESS_START_REQUESTED, PROCESS_IDENTITY_RECORDED])))).limit(1);
  return !used && !started;
}
