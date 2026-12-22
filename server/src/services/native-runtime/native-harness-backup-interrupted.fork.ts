import { and, desc, eq, gt, gte, inArray, isNotNull, isNull, notExists, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { HttpError } from "../../errors.js";
import { logger } from "../../middleware/logger.js";
import type { StorageService } from "../../storage/types.js";
import { receiveObject, reference } from "./native-harness-object.js";
import { NATIVE_PROVIDER_DURABLE_EVENT_TYPES } from "./native-retired-backup-source.js";

type Scope = { companyId: string; scopeDigest: string };
type Reader = Pick<Db, "select">;

/**
 * The newest unpublished save that is provably the session's last state: its run finished, its result is committed
 * and no controller holds it; the current save, if any, is from an earlier run; and no run of the session did
 * provider work after this save was made.
 */
function lastUnpublishedSave(db: Reader, input: Scope, id?: string) {
  const published = alias(nativeHarnessBackups, "published_save"), publishedRun = alias(heartbeatRuns, "published_run");
  const laterRun = alias(heartbeatRuns, "later_run");
  return db.select({ save: nativeHarnessBackups }).from(nativeHarnessBackups)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeHarnessBackups.runId), eq(heartbeatRuns.companyId, nativeHarnessBackups.companyId)))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(nativeHarnessBackups.companyId, input.companyId), eq(nativeHarnessBackups.scopeDigest, input.scopeDigest),
      eq(nativeHarnessBackups.status, "pending"), id ? eq(nativeHarnessBackups.id, id) : undefined,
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
 * A server that stops between a save's upload and its publication leaves a whole object behind a `pending` row, and
 * nothing published it later. The next run then restored the save before it. That one names an earlier run, so the
 * prior-owner check retired the conversation and a new one started.
 *
 * Publish that save before a restore picks one. The stored object must pass the check an ordinary publication makes.
 * A missing or damaged object changes nothing, and the restore uses the current save. A storage outage still throws:
 * the restore needs the same storage, and going on would drop a conversation that may be whole.
 */
export async function publishInterruptedNativeHarnessBackup(input: Scope & { db: Db; storage: StorageService; signal?: AbortSignal }): Promise<void> {
  const [candidate] = await lastUnpublishedSave(input.db, input);
  if (!candidate) return;
  const { id, runId } = candidate.save, ref = reference(candidate.save);
  try {
    await receiveObject(await input.storage.getObject(ref.companyId, ref.objectKey, { signal: input.signal }), ref, undefined, input.signal);
  } catch (error) {
    const incomplete = error instanceof HttpError ? error.status === 404
      : error instanceof Error && /^native_harness_storage_(size|hash)_mismatch$/.test(error.message);
    if (!incomplete || input.signal?.aborted) throw error;
    logger.warn({ err: error, backupId: id, sourceRunId: runId }, "An interrupted session save is not whole; the save before it stays current");
    return;
  }
  const published = await input.db.transaction(async tx => {
    // The lock every publication for this session takes. Prove the save again under it.
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`${input.companyId}:${input.scopeDigest}`}, 0))`);
    const [still] = await lastUnpublishedSave(tx, input, id).for("update", { of: nativeHarnessBackups });
    if (!still) return false;
    const updatedAt = new Date();
    await tx.update(nativeHarnessBackups).set({ status: "superseded", updatedAt }).where(and(eq(nativeHarnessBackups.companyId, input.companyId),
      eq(nativeHarnessBackups.scopeDigest, input.scopeDigest), eq(nativeHarnessBackups.status, "current")));
    await tx.update(nativeHarnessBackups).set({ status: "current", updatedAt }).where(eq(nativeHarnessBackups.id, id));
    return true;
  });
  if (published) logger.info({ backupId: id, sourceRunId: runId }, "Published a whole session save that a server stop had left unconfirmed");
}
