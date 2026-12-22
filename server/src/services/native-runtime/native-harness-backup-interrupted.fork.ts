import { and, desc, eq, gt, gte, inArray, isNotNull, isNull, notExists, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { HttpError } from "../../errors.js";
import { logger } from "../../middleware/logger.js";
import { logActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { NativeHarnessBackupSourceError, readNativeHarnessBackupSource } from "./native-harness-backup-source.js";
import { fail } from "./native-harness-object.js";
import { NATIVE_PROVIDER_DURABLE_EVENT_TYPES } from "./native-retired-backup-source.js";
import { lockNativeRunnerCheckpointOwner, type NativeRunnerCheckpointFenceOwner } from "./native-runner-checkpoint.js";
import { assertNativeSourceCheckpointConsumer } from "./native-source-recovery-ownership.js";

type Row = typeof nativeHarnessBackups.$inferSelect;
type Scope = { companyId: string; scopeDigest: string };
/** The run that restores now. Only it may publish: it is the session's next run. */
export type InterruptedSaveReader = Scope & { db: Db; currentRunId: string };

/**
 * The controller that made a runtime save, kept in the row's reference. Only a run's own save has it: a pre-copy,
 * a preserved source and an offline migration prove other things before they publish, and none of that is proven here.
 */
export function runtimeSaveOwner(owner: { kind?: string } | NativeRunnerCheckpointFenceOwner, preCopy: boolean) {
  if ("kind" in owner || preCopy) return {};
  const { runId, authorityRunId, bootId, generation } = owner as NativeRunnerCheckpointFenceOwner;
  return runId === authorityRunId ? { runtimeOwner: { bootId, generation } } : {};
}

/**
 * The newest unpublished save that is provably the session's last state. Its run finished, its result is committed, and
 * the controller that made the save is still the last one that owned the run. The current save, if any, is from an
 * earlier run, and no run of the session did provider work after this save was made.
 */
function lastRuntimeSave(db: Pick<Db, "select">, input: Scope, id?: string) {
  const published = alias(nativeHarnessBackups, "published_save"), publishedRun = alias(heartbeatRuns, "published_run");
  const laterRun = alias(heartbeatRuns, "later_run");
  return db.select({ save: nativeHarnessBackups, agentId: heartbeatRuns.agentId, bootId: nativeRunFinalizations.controllerBootId,
    generation: nativeRunFinalizations.controllerGeneration }).from(nativeHarnessBackups)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeHarnessBackups.runId), eq(heartbeatRuns.companyId, nativeHarnessBackups.companyId)))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.issueId, nativeHarnessBackups.issueId)))
    .where(and(eq(nativeHarnessBackups.companyId, input.companyId), eq(nativeHarnessBackups.scopeDigest, input.scopeDigest),
      eq(nativeHarnessBackups.status, "pending"), id ? eq(nativeHarnessBackups.id, id) : undefined,
      sql`${nativeHarnessBackups.reference}->'runtimeOwner' = jsonb_build_object('bootId', ${nativeRunFinalizations.controllerBootId},
        'generation', ${nativeRunFinalizations.controllerGeneration})`,
      isNotNull(heartbeatRuns.finishedAt), isNotNull(heartbeatRuns.nativeSessionId),
      eq(nativeRunFinalizations.phase, "committed"), isNotNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.leaseOwner),
      notExists(db.select({ id: published.id }).from(published).innerJoin(publishedRun, eq(publishedRun.id, published.runId))
        .where(and(eq(published.companyId, input.companyId), eq(published.scopeDigest, input.scopeDigest),
          eq(published.status, "current"), gte(publishedRun.createdAt, heartbeatRuns.createdAt)))),
      notExists(db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).innerJoin(laterRun, eq(laterRun.id, heartbeatRunEvents.runId))
        .where(and(eq(heartbeatRunEvents.companyId, input.companyId), eq(laterRun.companyId, input.companyId),
          eq(laterRun.nativeSessionId, heartbeatRuns.nativeSessionId),
          inArray(heartbeatRunEvents.eventType, [...NATIVE_PROVIDER_DURABLE_EVENT_TYPES]),
          gt(heartbeatRunEvents.createdAt, nativeHarnessBackups.createdAt))))))
    .orderBy(desc(heartbeatRuns.createdAt), desc(nativeHarnessBackups.createdAt)).limit(1);
}

/**
 * Publish the save under the locks and checks of an ordinary publication, in the same order: the coordinator of the run
 * that made it, the task, the session's lock, the row. One check differs on purpose. An ordinary writer is refused when
 * the task has moved on to another run. Here that other run is the caller, and it has not started its provider yet.
 */
async function publish(input: InterruptedSaveReader, found: { save: Row; agentId: string; bootId: string | null; generation: number },
  restoredRoot: string): Promise<void> {
  const { id, runId, issueId, manifestSha256 } = found.save;
  const state = (await readNativeHarnessBackupSource(restoredRoot))?.state;
  if (state?.runId !== runId || state.lifecycle !== "suspended") fail("interrupted_state_mismatch");
  const publications: ActivityPublication[] = [];
  await input.db.transaction(async tx => {
    const owner = { companyId: input.companyId, issueId, runId, authorityRunId: runId, bootId: found.bootId!, generation: found.generation,
      leaseOwner: null };
    await lockNativeRunnerCheckpointOwner(tx, owner);
    await assertNativeSourceCheckpointConsumer(tx, owner);
    const [task] = await tx.select({ executionRunId: issues.executionRunId }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), eq(issues.id, issueId))).for("share");
    const [reader] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.currentRunId),
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.status, "running"))).for("share");
    if (!reader || !task || task.executionRunId !== input.currentRunId) fail("interrupted_reader_mismatch");
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`${input.companyId}:${input.scopeDigest}`}, 0))`);
    const [still] = await lastRuntimeSave(tx, input, id).for("update", { of: nativeHarnessBackups });
    if (!still) fail("interrupted_save_mismatch");
    const updatedAt = new Date();
    await tx.update(nativeHarnessBackups).set({ status: "superseded", updatedAt }).where(and(eq(nativeHarnessBackups.companyId, input.companyId),
      eq(nativeHarnessBackups.scopeDigest, input.scopeDigest), eq(nativeHarnessBackups.status, "current")));
    await tx.update(nativeHarnessBackups).set({ status: "current", updatedAt }).where(eq(nativeHarnessBackups.id, id));
    await logActivity(tx as unknown as Db, { companyId: input.companyId, actorType: "system", actorId: "native-harness-recovery",
      action: "native_harness_backup_recovered", entityType: "heartbeat_run", entityId: runId, agentId: found.agentId, runId,
      details: { scopeDigest: input.scopeDigest, manifestSha256, backupId: id, restoredByRunId: input.currentRunId } }, publications);
  });
  for (const publication of publications) publishActivity(publication);
}

/** What says that this save cannot be used, as opposed to a storage outage, a Stop or a database error. */
function isUnusableSave(error: unknown): boolean {
  if (error instanceof HttpError) return error.status === 404;
  if (error instanceof NativeHarnessBackupSourceError) return true;
  return error instanceof Error && (/^native_harness_storage_\w+_mismatch$/.test(error.message)
    || ["native_runner_checkpoint_owner_lost", "native_runner_checkpoint_retired"].includes(error.message));
}

/**
 * A server that stops between a save's upload and its publication leaves a whole object behind a `pending` row, and
 * nothing published it later. The next run then restored the save before it. That one names an earlier run, so the
 * prior-owner check retired the conversation and a new one started.
 *
 * Restore that save instead, and publish it once it is read whole and unpacked. Return false when there is none or it
 * cannot be used: the restore then goes on with the current save, as before. An outage or a Stop still throws, because
 * the restore needs the same storage, and going on would drop a conversation that may be whole.
 */
export async function restoreInterruptedSave(input: InterruptedSaveReader & { signal?: AbortSignal },
  restore: (save: Row, beforePublish: (restoredRoot: string) => Promise<void>) => Promise<boolean>): Promise<boolean> {
  const [found] = await lastRuntimeSave(input.db, input);
  if (!found) return false;
  const log = { backupId: found.save.id, sourceRunId: found.save.runId, runId: input.currentRunId };
  try {
    await restore(found.save, restoredRoot => publish(input, found, restoredRoot));
  } catch (error) {
    if (input.signal?.aborted || !isUnusableSave(error)) throw error;
    logger.warn({ ...log, err: error }, "An interrupted session save cannot be used; the save before it stays current");
    return false;
  }
  logger.info(log, "Published a whole session save that a server stop had left unconfirmed");
  return true;
}
