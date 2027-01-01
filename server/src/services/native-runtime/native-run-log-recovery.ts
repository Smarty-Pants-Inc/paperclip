import { createHash } from "node:crypto";
import { retryThroughStorageOutage, waitOutStorageOutages } from "../../storage/storage-unavailable.js";
import { RunLogPieceError } from "../run-log-pieces.js";
import { isJournaledRunLogStore, isPieceStore, journalStoreSql, knownBytes, matchesLogStore } from "../run-log-journal-stores.js";
import { and, desc, eq, gt, inArray, isNull, sql } from "drizzle-orm";
import {
  heartbeatRuns,
  heartbeatRunEvents,
  nativeRunFinalizations,
  type Db,
} from "@paperclipai/db";
import type { CurrentUserRedactionOptions } from "../../log-redaction.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { ObjectJournalConflictError } from "../object-byte-journal.js";
import type { RunLogHandle, RunLogReadOptions, RunLogStore } from "../run-log-store.js";
import { RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";
import { instanceSettingsService } from "../instance-settings.js";
import { canonicalNativeRunLogRedactionForms, redactCanonicalNativeRunLogChunk } from "../heartbeat/run-log.js";
import { beginIdleTrackedWork } from "../task-admission.js";
import { agentIdentityService } from "../agent-identity.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import { attachRunOutputRedactor } from "../run-protected-text.js";
import { logger } from "../../middleware/logger.js";
import { createNativeRunLogExporter, nativeRunLogPrefixCursor, nativeRunLogSourceWhere } from "./native-run-log-export.js";

interface Recovery {
  work: Promise<void>;
  controller: AbortController;
  readers: number;
}
const recoveries = new WeakMap<Db, Map<string, Recovery>>();
/** The store's own page size, when a read names none. */
const DEFAULT_READ_BYTES = 256_000;
/**
 * Fork: a run page gives up on a request after 15 seconds. So a read waits less than that for its log to be completed. The work goes on
 * without a reader, and the next read has its result.
 */
const COMPLETION_WAIT_MS = 8_000;
const COMPLETION_MS = 2 * 60_000;
const MAX_PAUSE_MS = 600_000;
const REOPENED = "native_log_reopened";
const DEFERRED = "native_log_repair_deferred";

// A failed repair can cost a full prefix scan. Keep its pause with the run, not the reader or the process.
// Only open logs need this lookup. A new reopening starts a fresh budget, even after an earlier failure.
async function lastRepair(db: Db, companyId: string, runId: string) {
  const [event] = await db.select({ seq: heartbeatRunEvents.seq, at: heartbeatRunEvents.createdAt, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), isNull(heartbeatRunEvents.sourceEventId),
      inArray(heartbeatRunEvents.eventType, ["lifecycle", "run_log.repair_deferred"]),
      sql`${heartbeatRunEvents.payload}->>'reason' in (${REOPENED}, ${DEFERRED})`,
    )).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  const deferred = event?.payload?.reason === DEFERRED;
  const delay = event?.payload?.retryAfterMs;
  const ms = deferred && typeof delay === "number" && Number.isSafeInteger(delay) ? Math.min(MAX_PAUSE_MS, Math.max(0, delay)) : 0;
  return { seq: event?.seq, deferred, ms, paused: !!event && ms > 0 && event.at.getTime() + ms > Date.now() };
}

/**
 * An old head can still have cursor zero after a successful comparison. The reopening event precedes
 * that comparison, so it proves nothing on its own. Use it only with a verified, reclosed prefix at
 * the same byte count and source row. A failed attempt leaves the size null, even across restarts.
 * Undefined means no matching receipt; null is a matching seal that never had a digest.
 */
async function reopenedDigest(db: Db, companyId: string, agentId: string, runId: string, bytes: number, through: number) {
  const [receipt] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.agentId, agentId), eq(heartbeatRunEvents.runId, runId),
    gt(heartbeatRunEvents.seq, through), isNull(heartbeatRunEvents.sourceEventId),
    eq(heartbeatRunEvents.eventType, "lifecycle"), eq(heartbeatRunEvents.stream, "system"),
    sql`${heartbeatRunEvents.payload}->>'reason' = ${REOPENED}`,
  )).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  const seal = receipt?.payload;
  if (seal?.oldLogBytes !== bytes || seal.newestSourceSeq !== through) return undefined;
  const digest = seal.oldLogSha256;
  return digest === null || typeof digest === "string" ? digest : undefined;
}

type RepairState = Awaited<ReturnType<typeof lastRepair>>;
class RecoverySuperseded extends Error {}

function repairPauseMs(prior: RepairState, error: unknown, timedOut: boolean, prefixReadFailed: boolean) {
  if (timedOut || (error instanceof Error && (error.name === "TimeoutError" ||
    ["native_log_source_coverage_unproven", "native_run_log_source_integrity_error"].includes(error.message)))) return MAX_PAUSE_MS;
  if (error instanceof ObjectJournalConflictError) return 60_000;
  if (prefixReadFailed && !prior.deferred) return 0;
  return Math.min(MAX_PAUSE_MS, Math.max(30_000, prior.ms * 2));
}

/** An ended native run whose log no controller writes any more. */
const endedNativeRunLog = (companyId: string, agentId: string, runId: string, logRef: string) =>
  and(
    eq(heartbeatRuns.id, runId),
    eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, agentId),
    journalStoreSql,
    eq(heartbeatRuns.logRef, logRef),
    eq(heartbeatRuns.runtimeMode, "native"),
    inArray(heartbeatRuns.status, ["succeeded", "failed", "cancelled", "timed_out"]),
    sql`not exists (select 1 from ${nativeRunFinalizations} where ${and(
      eq(nativeRunFinalizations.runId, runId),
      eq(nativeRunFinalizations.companyId, companyId),
      gt(nativeRunFinalizations.leaseExpiresAt, new Date()),
    )})`,
  );
function awaitRecovery(recovery: Recovery, signal?: AbortSignal) {
  signal?.throwIfAborted();
  recovery.readers++;
  return new Promise<void>((resolve, reject) => {
    let finished = false;
    const finish = () => {
      if (finished) return false;
      finished = true;
      signal?.removeEventListener("abort", abort);
      recovery.readers--;
      return true;
    };
    const abort = () => {
      if (!finish()) return;
      if (!recovery.readers) recovery.controller.abort(signal!.reason);
      reject(signal!.reason);
    };
    signal?.addEventListener("abort", abort, { once: true });
    recovery.work.then(
      () => {
        if (finish()) resolve();
      },
      (error) => {
        if (finish()) reject(error);
      },
    );
  });
}

// A later release may have finished between our comparison and claim. A file alone
// has no trusted digest in this format; hash its immutable log before restoring the seal.
async function restoreFinished(
  db: Db, store: RunLogStore, handle: RunLogHandle, end: { bytes: number; sha256?: string },
  previous: number | null, signal?: AbortSignal,
) {
  const [companyId, agentId, runId] = handle.logRef.split("/") as [string, string, string];
  if (previous !== null && previous >= end.bytes) return previous;
  let digest = end.sha256;
  if (!digest) {
    const hash = createHash("sha256");
    for (let offset = 0; offset < end.bytes;) {
      const { content } = await store.read(handle, { offset, signal, recordedBytes: end.bytes, priority: "background" });
      const size = Buffer.byteLength(content);
      if (!size || offset + size > end.bytes) throw new RunLogPieceError("run_log_piece_missing");
      hash.update(content);
      offset += size;
    }
    digest = hash.digest("hex");
  }
  await db.update(heartbeatRuns).set({
    logBytes: end.bytes, logSha256: digest, lastOutputBytes: end.bytes || undefined,
  }).where(and(
    endedNativeRunLog(companyId, agentId, runId, handle.logRef), matchesLogStore(handle.store),
    sql`${knownBytes} <= ${end.bytes} and ${heartbeatRuns.logBytes} is not distinct from ${previous}::bigint`,
  ));
  return recordedSize(db, companyId, runId, previous);
}

/**
 * Fork: a closed log can lack events of its run: one that was committed while the log closed or after it, or all since a failure of the
 * export under an earlier release. So the read of a closed log's end compares its last event with the run's newest exportable row. If
 * the log is behind, the run's row gives up the size, and says what the row of an open log says. The recovery then adds the missing
 * events at the end. Returns the size in the row now: null for an open log.
 */
async function sizeAfterComparison(db: Db, store: RunLogStore, handle: RunLogHandle, logBytes: number, signal?: AbortSignal): Promise<number | null> {
  const { logRef } = handle;
  const [companyId, agentId, runId, extra] = logRef.split("/");
  if (!companyId || !agentId || !runId || extra !== undefined || !store.closedSourceCursor) return logBytes;
  const lastLogged = await store.closedSourceCursor({ store: handle.store, logRef }, logBytes, signal);
  // Segments require an exact close before comparing. For pieces, a mismatch itself requires repair.
  const pieces = isPieceStore(handle.store);
  if (!pieces && lastLogged === null) return logBytes;
  const newestSource = (client: Db) => client.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents)
    .where(nativeRunLogSourceWhere(companyId, runId)).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  const [newest] = await newestSource(db);
  if (lastLogged !== null && (!newest || newest.seq <= lastLogged)) return logBytes;
  const [run] = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, logStore: heartbeatRuns.logStore,
    logRef: heartbeatRuns.logRef, logBytes: heartbeatRuns.logBytes, logSha256: heartbeatRuns.logSha256,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)));
  if (!run) return logBytes;
  // Another read was first.
  if (run.logBytes !== logBytes) return run.logBytes;
  if (pieces && (!matchesLogStore(handle.store, run.logStore) || run.logRef !== logRef))
    throw new RunLogPieceError("run_log_piece_store");
  if (!pieces && newest && await reopenedDigest(db, companyId, agentId, runId, logBytes, newest.seq) === run.logSha256) return logBytes;
  if (pieces) {
    const budget = AbortSignal.timeout(COMPLETION_MS);
    const stop = signal ? AbortSignal.any([budget, signal]) : budget;
    const finished = await retryThroughStorageOutage(() => store.isFinalized!(handle, stop), stop);
    if (finished) {
      if (finished.bytes <= logBytes) return logBytes;
      return retryThroughStorageOutage(() => restoreFinished(db, store, handle, finished, logBytes, stop), stop);
    }
  }
  const reopened = await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    // Fence the same seal under the event allocator's lock. The append reserves the sequence and
    // gives up the seal in ONE update. A losing reader or a failed insert leaves neither change.
    const [locked] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      endedNativeRunLog(companyId, agentId, runId, logRef),
      matchesLogStore(handle.store), eq(heartbeatRuns.logBytes, logBytes),
      sql`${heartbeatRuns.logSha256} is not distinct from ${run.logSha256}`,
      sql`${heartbeatRuns.resultJson}->>${RUN_CONTENT_DELETED_MARKER} is null`,
    )).for("no key update");
    if (!locked) return false;
    const [latest] = await newestSource(tx);
    if (lastLogged !== null && (!latest || latest.seq <= lastLogged)) return false;
    // Another reader may have reopened and restored the very same seal before we took the lock.
    if (!pieces && latest && await reopenedDigest(tx, companyId, agentId, runId, logBytes, latest.seq) === run.logSha256) return false;
    await appendHeartbeatRunEvent(tx, {
      companyId, agentId, runId, eventType: "lifecycle", stream: "system", level: "info",
      message: "Reopened a short native run log",
      payload: { reason: REOPENED, oldLogBytes: logBytes, oldLogSha256: run.logSha256,
        lastLoggedSeq: lastLogged || null, newestSourceSeq: latest?.seq },
      runUpdate: { logBytes: null, logSha256: null, ...(pieces && logBytes && { lastOutputBytes: knownBytes }) },
    });
    return true;
  });
  return reopened ? null : recordedSize(db, companyId, runId, logBytes);
}

async function recordedSize(db: Db, companyId: string, runId: string, otherwise: number | null) {
  const [run] = await db.select({ logBytes: heartbeatRuns.logBytes }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  return run ? run.logBytes : otherwise;
}

/** Fork: completes an open log for a reader, who waits for a part of the time only. Returns the size in the run's row after that. */
async function completeForReader(db: Db, store: RunLogStore, logRef: string, signal?: AbortSignal) {
  // Once the log is open, a disconnect can end the wait but must not strand the repair.
  const completing = recoverSettledNativeRunLog(db, store, logRef, undefined, undefined, COMPLETION_MS).catch((error: unknown) => {
    // A takeover's fresh list can prove damage that a reader's rate-limited list does not yet show.
    if (error instanceof RunLogPieceError && error.code !== "run_log_piece_finalized") throw error;
    logger.warn({ runId: logRef.split("/").at(-1) }, "Native run log repair is incomplete; serving the published prefix");
  });
  signal?.throwIfAborted();
  const waited = AbortSignal.any([AbortSignal.timeout(COMPLETION_WAIT_MS), ...(signal ? [signal] : [])]);
  await Promise.race([completing, new Promise<void>(resolve => { waited.addEventListener("abort", () => resolve(), { once: true }); })]);
  signal?.throwIfAborted();
  const [companyId, , runId] = logRef.split("/");
  return recordedSize(db, companyId!, runId!, null);
}

export async function readRecoverableRunLog(
  db: Db,
  store: RunLogStore,
  handle: RunLogHandle,
  options?: RunLogReadOptions,
  known?: { runtimeMode?: string | null; status?: string; logBytes?: number | null },
) {
  options?.signal?.throwIfAborted();
  let size = known?.logBytes ?? null;
  if (isPieceStore(handle.store)) {
    const [companyId, , runId] = handle.logRef.split("/");
    const [row] = await db.select({ bytes: knownBytes.mapWith(Number), logBytes: heartbeatRuns.logBytes }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId!), eq(heartbeatRuns.id, runId!), matchesLogStore(handle.store)));
    if (!row) throw new RunLogPieceError("run_log_piece_store");
    options = { ...options, recordedBytes: Math.max(row.bytes, size ?? 0) };
    size = row.logBytes;
  }
  if (
    isJournaledRunLogStore(handle.store) &&
    known?.runtimeMode !== "legacy" &&
    known?.status !== "running"
  ) {
    // Missing events are at the end, so only a read that reaches the end of a closed log looks for them.
    if (size !== null && process.env.PAPERCLIP_REPAIR_CLOSED_RUN_LOGS !== "false" &&
        (options?.offset ?? 0) + (options?.limitBytes ?? DEFAULT_READ_BYTES) >= size)
      size = await sizeAfterComparison(db, store, handle, size, options?.signal).catch(() => {
        options?.signal?.throwIfAborted();
        logger.warn({ runId: handle.logRef.split("/").at(-1) }, "Could not compare a closed run log with its events");
        return size;
      });
    if (size === null) size = await completeForReader(db, store, handle.logRef, options?.signal);
  }
  return store.read(handle, { priority: "interactive", ...options, ...(size === null ? {} : { recordedBytes: Math.max(size, options?.recordedBytes ?? 0) }) });
}

export async function recoverSettledNativeRunLog(
  db: Db,
  store: RunLogStore,
  logRef: string,
  getRedactionOptions: () => Promise<CurrentUserRedactionOptions> = async () => ({
    enabled: (await instanceSettingsService(db).getGeneral()).censorUsernameInLogs,
  }),
  requestSignal?: AbortSignal,
  lifetimeMs = 30_000,
) {
  requestSignal?.throwIfAborted();
  const binding = /^([a-f0-9-]+)\/([a-f0-9-]+)\/([a-f0-9-]+)$/.exec(logRef);
  if (!binding) throw new Error("invalid_native_run_log_reference");
  let pending = recoveries.get(db);
  if (!pending) {
    pending = new Map();
    recoveries.set(db, pending);
  }
  const existing = pending.get(logRef);
  if (existing) return awaitRecovery(existing, requestSignal);
  const controller = new AbortController();
  const deadline = (ms: number) => AbortSignal.any([controller.signal, AbortSignal.timeout(ms)]);
  let signal = deadline(lifetimeMs);
  const finishWork = beginIdleTrackedWork();
  const runId = binding[3]!,
    companyId = binding[1]!;
  const eligible = () => and(endedNativeRunLog(companyId, binding[2]!, runId, logRef), isNull(heartbeatRuns.logBytes));
  let previous: RepairState | undefined;
  let repairing: RunLogHandle | undefined;
  let prefixReadFailed = false;
  const recover = (async () => {
    signal.throwIfAborted();
    const [run] = await db.select({ logStore: heartbeatRuns.logStore }).from(heartbeatRuns).where(eligible());
    signal.throwIfAborted();
    if (!run || !isJournaledRunLogStore(run.logStore)) return;
    const previousStore = run.logStore;
    if (isPieceStore(previousStore)) {
      signal = deadline(COMPLETION_MS);
      repairing = { store: previousStore, logRef };
    }
    previous = await lastRepair(db, companyId, runId);
    if (previous.paused) return;
    const [redaction, identityRedactor, secrets] = await Promise.all([
      getRedactionOptions(),
      agentIdentityService(db).createExistingLogRedactor(companyId, binding[2]!),
      createRunSecretRedactionRegistry(db).redactionValuesForRun(companyId, runId),
    ]);
    for (const value of secrets)
      identityRedactor.values.push(...createAgentIdentityRedactor(value).values);
    identityRedactor.values.sort((left, right) => right.length - left.length);
    attachRunOutputRedactor(runId, identityRedactor);
    const begin = () => store.begin({
      companyId,
      agentId: binding[2]!,
      runId,
      previousStore,
      settled: true,
      signal,
      assertWriterAuthority: async check => {
        signal.throwIfAborted();
        const [current] = await db
          .select({ logStore: heartbeatRuns.logStore, logBytes: heartbeatRuns.logBytes, lastOutputBytes: heartbeatRuns.lastOutputBytes })
          .from(heartbeatRuns)
          .where(and(eligible(), matchesLogStore(previousStore)));
        if (!current) throw new RecoverySuperseded("native_run_log_recovery_authority_lost");
        check?.(current);
      },
    });
    const handle = await (repairing ? waitOutStorageOutages(begin) : begin());
    let sequence = handle.initialSequence ?? 0;
    let lastSourceCursor = handle.initialSourceCursor ?? 0;
    const receipts: Promise<number>[] = [];
    let failure: unknown;
    try {
      if (handle.mayHaveLostLines) await db.transaction(async transaction => {
        const tx = transaction as unknown as Db, eventType = "run_log.possible_loss";
        const [open] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
          .where(and(eligible(), matchesLogStore(previousStore))).for("no key update");
        if (!open) throw new RecoverySuperseded("native_run_log_recovery_authority_lost");
        const [warning] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
          eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, eventType),
        )).limit(1);
        if (!warning) await appendHeartbeatRunEvent(tx, {
          companyId, runId, agentId: binding[2]!, eventType, stream: "system", level: "warn", message: "Output without an event row may be missing",
        });
      });
      lastSourceCursor = await nativeRunLogPrefixCursor({
        db, companyId, runId, handle, signal,
        store: {
          // A transient failure reading the prefix gets one immediate retry. A refused write never does.
          read: (target, options) => store.read(target, options).catch(error => { prefixReadFailed = true; throw error; }),
          recordVerifiedSourcePrefix: store.recordVerifiedSourcePrefix?.bind(store),
        },
        redactChunks: (chunk) => canonicalNativeRunLogRedactionForms(chunk, {
          redactIdentity: identityRedactor.redact, currentUser: redaction,
        }),
      });
      const exporter = createNativeRunLogExporter({
        db,
        companyId,
        runId,
        afterCursor: lastSourceCursor,
        signal,
        enqueue: async (sourceCursor, chunk) => {
          const receipt = await store.enqueue!(handle, {
            stream: "stdout",
            ts: new Date().toISOString(),
            seq: ++sequence,
            sourceCursor,
            preservesSourceCoverage: true,
            chunk: redactCanonicalNativeRunLogChunk(chunk, {
              redactIdentity: identityRedactor.redact, currentUser: redaction,
            }),
          });
          receipts.push(
            receipt.committed.catch((error) => {
              failure ??= error;
              return 0;
            }),
          );
          lastSourceCursor = sourceCursor;
        },
        flush: async () => {
          await store.flush!(handle);
          await Promise.all(receipts.splice(0));
          if (failure) throw failure;
        },
      });
      await exporter.recover();
    } catch (error) {
      failure ??= error;
    } finally {
      const summary = await (repairing
        ? waitOutStorageOutages(() => store.finalize(handle, { leaveOpen: !!failure }))
        : store.finalize(handle, { computeDigest: false }));
      if (summary.bytes === null) {
        prefixReadFailed = false; // A failed close is a write failure too.
        failure ??= new Error("native_run_log_recovery_incomplete");
      }
      if (!failure && summary.bytes !== null) {
        // The journal only appends. Restore the old digest only if verification added no bytes,
        // including when a different reader finished an earlier failed attempt.
        const oldDigest = !repairing && summary.bytes === handle.initialBytes && lastSourceCursor > 0
          ? await reopenedDigest(db, companyId, binding[2]!, runId, summary.bytes, lastSourceCursor)
          : undefined;
        signal.throwIfAborted();
        const updated = await db
          .update(heartbeatRuns)
          .set({
            logBytes: summary.bytes,
            logSha256: oldDigest ?? summary.sha256,
            lastOutputSeq: sequence,
            lastOutputBytes: isPieceStore(previousStore) && !summary.bytes ? undefined : summary.bytes,
          })
          .where(
            and(
              eligible(),
              matchesLogStore(previousStore),
              isPieceStore(previousStore) ? sql`${knownBytes} <= ${summary.bytes}` : undefined,
              sql`not exists (select 1 from ${heartbeatRunEvents} where ${and(
                nativeRunLogSourceWhere(companyId, runId),
                gt(heartbeatRunEvents.seq, lastSourceCursor),
              )})`,
            ),
          )
          .returning({ id: heartbeatRuns.id });
        if (!updated.length) throw new RecoverySuperseded("native_run_log_recovery_source_changed");
      }
    }
    if (failure) throw failure;
  })();
  const recovery: Recovery = {
    controller,
    readers: 0,
    work: recover.catch(async (error: unknown) => {
      // Charge once per attempt, not once per waiting reader. Never delay the winner or a newly closed log.
      if (error instanceof RunLogPieceError) {
        if (error.code === "run_log_piece_store") throw error;
        if (error.code === "run_log_piece_finalized") {
          const end = error.finished;
          if (end && repairing) {
            const handle = repairing;
            await retryThroughStorageOutage(() => restoreFinished(db, store, handle, end, null, signal), signal);
          }
          return;
        }
      }
      const prior = previous;
      if (prior && !controller.signal.aborted && !(error instanceof RecoverySuperseded)) {
        const retryAfterMs = repairPauseMs(prior, error, signal.aborted, prefixReadFailed);
        await db.transaction(async transaction => {
          const tx = transaction as unknown as Db;
          const [open] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eligible()).for("no key update");
          if (!open || (await lastRepair(tx, companyId, runId)).seq !== prior.seq) return;
          await appendHeartbeatRunEvent(tx, {
            companyId, agentId: binding[2]!, runId, eventType: "run_log.repair_deferred", stream: "system", level: "warn",
            message: "Native run log repair is incomplete", payload: { reason: DEFERRED, retryAfterMs },
          });
        }).catch(() => {
          // Failure to save the pause must not replace the original coverage or storage error.
          logger.warn({ runId }, "Could not record the native run log repair pause");
        });
      }
      throw error;
    }).finally(() => {
      pending.delete(logRef);
      finishWork();
    }),
  };
  pending.set(logRef, recovery);
  await awaitRecovery(recovery, requestSignal);
}
