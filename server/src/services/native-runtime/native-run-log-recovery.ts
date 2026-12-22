import { and, desc, eq, gt, inArray, isNull, sql } from "drizzle-orm";
import {
  heartbeatRuns,
  heartbeatRunEvents,
  nativeRunFinalizations,
  type Db,
} from "@paperclipai/db";
import type { CurrentUserRedactionOptions } from "../../log-redaction.js";
import type { RunLogHandle, RunLogReadOptions, RunLogStore } from "../run-log-store.js";
import { readArchivedRunLogExcerpts } from "../run-log-excerpts.js";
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
 * Fork: logs that do not match their rows. Each try to complete one reads it again, and its reader waits for that, with the same end.
 * So for a while this process serves such a log as it is.
 */
const unprovenLogs = new Map<string, number>();
const UNPROVEN_LOG_MS = 10 * 60_000;
const MAX_UNPROVEN_LOGS = 1_000;
/** An ended native run whose log no controller writes any more. */
const endedNativeRunLog = (companyId: string, agentId: string, runId: string, logRef: string) =>
  and(
    eq(heartbeatRuns.id, runId),
    eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, agentId),
    eq(heartbeatRuns.logStore, "s3_segments"),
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

/**
 * Fork: a closed log can lack events of its run: one that was committed while the log closed or after it, or all since a failure of the
 * export under an earlier release. So the read of a closed log's end compares its last event with the run's newest exportable row. If
 * the log is behind, the run's row gives up the size, and says what the row of an open log says. The recovery then adds the missing
 * events at the end. True: the log is open now, by this read or another one.
 */
async function reopenShortNativeRunLog(db: Db, store: RunLogStore, logRef: string, logBytes: number, signal?: AbortSignal) {
  const [companyId, agentId, runId, extra] = logRef.split("/");
  if (!companyId || !agentId || !runId || extra !== undefined || !store.closedSourceCursor) return false;
  const lastLogged = await store.closedSourceCursor({ store: "s3_segments", logRef }, logBytes, signal);
  // A log from before the logs kept this number does not say what its last event is.
  if (lastLogged === 0) return false;
  if (lastLogged !== null) {
    const [newest] = await db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents)
      .where(nativeRunLogSourceWhere(companyId, runId)).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
    if (!newest || newest.seq <= lastLogged) return false;
  }
  const [run] = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, logStore: heartbeatRuns.logStore,
    logRef: heartbeatRuns.logRef, logBytes: heartbeatRuns.logBytes, logSha256: heartbeatRuns.logSha256, logExcerptRef: heartbeatRuns.logExcerptRef,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)));
  if (!run) return false;
  if (run.logBytes === null) return true;
  if (run.logBytes !== logBytes) return false;
  // The run's excerpts can be a reference into the closed log, which only its recorded size makes readable. The row gets the text.
  const excerpts = await readArchivedRunLogExcerpts(run, { signal, store: {
    read: async (handle, options) => ({ ...await store.read(handle, { ...options, requireSealedBytes: undefined }), nextOffset: undefined }),
  } });
  const [reopened] = await db.update(heartbeatRuns)
    .set({ logBytes: null, logSha256: null, ...(excerpts ? { ...excerpts, logExcerptRef: null } : {}) })
    .where(and(
      endedNativeRunLog(companyId, agentId, runId, logRef),
      eq(heartbeatRuns.logBytes, logBytes),
      sql`${heartbeatRuns.logSha256} is not distinct from ${run.logSha256}`,
      sql`${heartbeatRuns.logExcerptRef} is not distinct from ${run.logExcerptRef === null ? null : JSON.stringify(run.logExcerptRef)}::jsonb`,
      sql`${heartbeatRuns.resultJson}->>${RUN_CONTENT_DELETED_MARKER} is null`,
    ))
    .returning({ id: heartbeatRuns.id });
  if (reopened) return true;
  // Another read can have been first. Then this one waits for the same recovery.
  const [now] = await db.select({ logBytes: heartbeatRuns.logBytes }).from(heartbeatRuns).where(endedNativeRunLog(companyId, agentId, runId, logRef));
  return now?.logBytes === null;
}

export async function readRecoverableRunLog(
  db: Db,
  store: RunLogStore,
  handle: RunLogHandle,
  options?: RunLogReadOptions,
  known?: { runtimeMode?: string | null; status?: string; logBytes?: number | null },
) {
  const recordedBytes = known?.logBytes ?? undefined;
  if (
    handle.store === "s3_segments" &&
    known?.runtimeMode !== "legacy" &&
    known?.status !== "running" &&
    !((unprovenLogs.get(handle.logRef) ?? 0) > Date.now()) &&
    // Fork: missing events are at the end, so only a read that reaches the end looks for them.
    (recordedBytes === undefined || ((options?.offset ?? 0) + (options?.limitBytes ?? DEFAULT_READ_BYTES) >= recordedBytes &&
      await reopenShortNativeRunLog(db, store, handle.logRef, recordedBytes, options?.signal).catch(() => {
        options?.signal?.throwIfAborted();
        logger.warn({ runId: handle.logRef.split("/").at(-1) }, "Could not compare a closed run log with its events");
        return false;
      })))
  )
    await recoverSettledNativeRunLog(db, store, handle.logRef, undefined, options?.signal).catch(
      (error: unknown) => {
        options?.signal?.throwIfAborted();
        if (error instanceof Error && error.message === "native_log_source_coverage_unproven") {
          if (unprovenLogs.size >= MAX_UNPROVEN_LOGS) unprovenLogs.clear();
          unprovenLogs.set(handle.logRef, Date.now() + UNPROVEN_LOG_MS);
        }
        logger.warn(
          { runId: handle.logRef.split("/").at(-1) },
          "Native run log repair is incomplete; serving the published prefix",
        );
      },
    );
  return store.read(handle, { priority: "interactive", ...options, ...(recordedBytes === undefined ? {} : { recordedBytes }) });
}

export async function recoverSettledNativeRunLog(
  db: Db,
  store: RunLogStore,
  logRef: string,
  getRedactionOptions: () => Promise<CurrentUserRedactionOptions> = async () => ({
    enabled: (await instanceSettingsService(db).getGeneral()).censorUsernameInLogs,
  }),
  requestSignal?: AbortSignal,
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
  const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(30_000)]);
  const finishWork = beginIdleTrackedWork();
  const runId = binding[3]!,
    companyId = binding[1]!;
  const eligible = () => and(endedNativeRunLog(companyId, binding[2]!, runId, logRef), isNull(heartbeatRuns.logBytes));
  const recover = (async () => {
    signal.throwIfAborted();
    const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eligible());
    signal.throwIfAborted();
    if (!run) return;
    const [redaction, identityRedactor, secrets] = await Promise.all([
      getRedactionOptions(),
      agentIdentityService(db).createExistingLogRedactor(companyId, binding[2]!),
      createRunSecretRedactionRegistry(db).redactionValuesForRun(companyId, runId),
    ]);
    for (const value of secrets)
      identityRedactor.values.push(...createAgentIdentityRedactor(value).values);
    identityRedactor.values.sort((left, right) => right.length - left.length);
    attachRunOutputRedactor(runId, identityRedactor);
    const handle = await store.begin({
      companyId,
      agentId: binding[2]!,
      runId,
      previousStore: "s3_segments",
      signal,
      assertWriterAuthority: async () => {
        signal.throwIfAborted();
        const [current] = await db
          .select({ id: heartbeatRuns.id })
          .from(heartbeatRuns)
          .where(eligible());
        if (!current) throw new Error("native_run_log_recovery_authority_lost");
      },
    });
    let sequence = handle.initialSequence ?? 0;
    let lastSourceCursor = handle.initialSourceCursor ?? 0;
    const receipts: Promise<number>[] = [];
    let failure: unknown;
    try {
      lastSourceCursor = await nativeRunLogPrefixCursor({
        db, companyId, runId, store, handle, signal,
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
      const summary = await store.finalize(handle, { computeDigest: false });
      if (summary.bytes === null) failure ??= new Error("native_run_log_recovery_incomplete");
      if (!failure && summary.bytes !== null) {
        signal.throwIfAborted();
        const updated = await db
          .update(heartbeatRuns)
          .set({
            logBytes: summary.bytes,
            logSha256: summary.sha256,
            lastOutputSeq: sequence,
            lastOutputBytes: summary.bytes,
          })
          .where(
            and(
              eligible(),
              sql`not exists (select 1 from ${heartbeatRunEvents} where ${and(
                nativeRunLogSourceWhere(companyId, runId),
                gt(heartbeatRunEvents.seq, lastSourceCursor),
              )})`,
            ),
          )
          .returning({ id: heartbeatRuns.id });
        if (!updated.length) throw new Error("native_run_log_recovery_source_changed");
      }
    }
    if (failure) throw failure;
  })();
  const recovery: Recovery = {
    controller,
    readers: 0,
    work: recover.finally(() => {
      pending.delete(logRef);
      finishWork();
    }),
  };
  pending.set(logRef, recovery);
  await awaitRecovery(recovery, requestSignal);
}
