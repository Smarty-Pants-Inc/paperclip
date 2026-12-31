import { RunLogRefusedError, type WriterAuthority } from "./run-log-authority.js";
import { RunLogPieceError } from "../run-log-pieces.js";
import { isJournaledRunLogStore, isPieceStore, matchesLogStore, knownBytes } from "../run-log-journal-stores.js";
import { notifyActiveRunSilence } from "../live-run-recovery-notifications.js";
import { retryThroughStorageOutage, storageOutageWaitFor } from "../../storage/storage-unavailable.js";
import { and, eq, sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import type { AdapterInvocationMeta, AdapterRuntimeEvent } from "../../adapters/index.js";
import { redactCurrentUserText, type CurrentUserRedactionOptions } from "../../log-redaction.js";
import type { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import { touchHeartbeatRunRuntimeStatus } from "../heartbeat-run-runtime-status.js";
import { publishLiveEvent } from "../live-events.js";
import { logger } from "../../middleware/logger.js";
import { isRunLogStoreType, type RunLogHandle, type RunLogStore } from "../run-log-store.js";
import { appendExcerpt, canonicalNativeRunLogRedactionForms, compactRunLogChunk, redactCanonicalNativeRunLogChunk } from "./run-log.js";
import { createNativeRunLogExporter, nativeRunLogPrefixCursor } from "../native-runtime/native-run-log-export.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";
import {
  isHeartbeatRunRuntimeStatusActive,
  publishHeartbeatRunRuntimeProgress,
  type createHeartbeatLifecycle,
} from "./run-lifecycle.js";

const MAX_LIVE_LOG_CHUNK_BYTES = 8 * 1024;
export const ACTIVE_RUN_OUTPUT_PROGRESS_FLUSH_INTERVAL_MS = 60 * 1000;
export const ACTIVE_RUN_LOG_RUNTIME_STATUS_REFRESH_INTERVAL_MS = 5 * 1000;
/**
 * Fork: after a failure to open it, the export of native events is tried again at the first event past this wait. The wait doubles
 * each time. Each try can read the whole saved log, so there are few, and one more at the end of the run.
 */
const NATIVE_LOG_RETRY_MS = 1_000;
const NATIVE_LOG_RETRIES = 6;
/** Fork: how much longer the end of a run may take to write events that its log still lacks. Past it, the log stays open. */
const NATIVE_LOG_COMPLETION_MS = 30_000;

type Run = typeof heartbeatRuns.$inferSelect;
type CanonicalNativeLog = { kind: "canonical_native"; sourceCursor: number };

export const runLogContentNotDeletedSql = sql`${heartbeatRuns.resultJson}->>${RUN_CONTENT_DELETED_MARKER} is null`;

/** Redactors of runs whose secrets could not be read at settlement: their output is withheld. */
export const runOutputWithheld = new WeakSet<object>();
export const WITHHELD_RUN_OUTPUT = "[output withheld: the run's secrets could not be read]";

export interface HeartbeatRunOutputInput {
  run: Run;
  runId: string;
  issueId: string | null;
  runLogStore: Pick<RunLogStore, "begin" | "append" | "enqueue" | "flush"> & Partial<Pick<RunLogStore, "read" | "recordVerifiedSourcePrefix" | "finalize">>;
  identityRedactor: Pick<ReturnType<typeof createAgentIdentityRedactor>, "chunk" | "redact">;
  secretKeys: Set<string>;
  appendRunEvent: ReturnType<typeof createHeartbeatLifecycle>["appendRunEvent"];
  appendRunEventBatch?: ReturnType<typeof createHeartbeatLifecycle>["appendRunEventBatch"];
  getCurrentUserRedactionOptions: () => Promise<CurrentUserRedactionOptions>;
  assertWriterAuthority?: WriterAuthority;
  runtimeLogSecretValues?: readonly string[];
  deferNativeLogRecovery?: boolean;
  signal?: AbortSignal;
}

/**
 * True only when the persisted run row proves no earlier attempt began its log.
 * The first begin() records logStore/logRef before any output can be appended
 * or mirrored to object storage; output sequence and final size are recorded
 * after that. A row with none of them has no durable log prefix to restore.
 */
type Placeholder = ReturnType<typeof sql.placeholder>;
const largerBytes = (bytes: number | Placeholder) => sql`greatest(${heartbeatRuns.lastOutputBytes}, ${bytes}::bigint)`;
const progressUpdateSql = (bytes: SQL | Placeholder) => new PgDialect().sqlToQuery(
  sql`update ${heartbeatRuns} set "last_output_at" = ${sql.placeholder("lastOutputAt")}, "last_output_seq" = ${sql.placeholder("lastOutputSeq")}, "last_output_stream" = ${sql.placeholder("lastOutputStream")}, "last_output_bytes" = ${bytes}, "updated_at" = ${sql.placeholder("updatedAt")} where ${heartbeatRuns.id} = ${sql.placeholder("id")}`,
).sql;
const HEARTBEAT_RUN_OUTPUT_PROGRESS_UPDATE_SQL = progressUpdateSql(sql.placeholder("lastOutputBytes"));
const PIECES_PROGRESS_UPDATE_SQL = progressUpdateSql(largerBytes(sql.placeholder("lastOutputBytes")));

export async function updateHeartbeatRunOutputProgress(
  tx: Parameters<Parameters<Db["transaction"]>[0]>[0],
  input: {
    runId: string;
    lastOutputAt: Date;
    lastOutputSeq: number;
    lastOutputStream: "stdout" | "stderr";
    lastOutputBytes: number;
    updatedAt: Date;
    /** Numbered pieces: a late write must not lower the size that the row already knows. */
    keepLargerBytes?: boolean;
  },
): Promise<void> {
  const raw = tx as unknown as {
    $client?: { unsafe?: (query: string, params?: unknown[]) => Promise<unknown> };
    session?: {
      client?: { unsafe?: (query: string, params?: unknown[]) => Promise<unknown> };
    };
  };
  const client = raw.$client ?? raw.session?.client;
  if (client && typeof client.unsafe === "function") {
    await client.unsafe(
      input.keepLargerBytes ? PIECES_PROGRESS_UPDATE_SQL : HEARTBEAT_RUN_OUTPUT_PROGRESS_UPDATE_SQL,
      [
        input.lastOutputAt.toISOString(),
        input.lastOutputSeq,
        input.lastOutputStream,
        input.lastOutputBytes,
        input.updatedAt.toISOString(),
        input.runId,
      ],
    );
    return;
  }
  await tx
    .update(heartbeatRuns)
    .set({
      lastOutputAt: input.lastOutputAt,
      lastOutputSeq: input.lastOutputSeq,
      lastOutputStream: input.lastOutputStream,
      lastOutputBytes: input.keepLargerBytes ? largerBytes(input.lastOutputBytes) : input.lastOutputBytes,
      updatedAt: input.updatedAt,
    })
    .where(eq(heartbeatRuns.id, input.runId));
}

export function isNewRunLog(
  run: Pick<Run, "logStore" | "logRef" | "logBytes" | "lastOutputSeq">,
): boolean {
  return (
    run.logStore == null &&
    run.logRef == null &&
    run.logBytes == null &&
    Number(run.lastOutputSeq ?? 0) === 0
  );
}

/** One recorder per execution attempt; the log store itself stays service-scoped. */
export function createHeartbeatRunOutput(db: Db, input: HeartbeatRunOutputInput) {
  const {
    run,
    runId,
    issueId,
    runLogStore,
    identityRedactor,
    secretKeys,
    appendRunEvent,
    appendRunEventBatch,
    getCurrentUserRedactionOptions,
  } = input;
  let handle: RunLogHandle | null = null;
  // Not read from the handle: the last progress write can come after closeDeferredAttempt() has let it go.
  let writesPieces = false;
  let stdoutExcerpt = "";
  let stderrExcerpt = "";
  let excerptedCursor = 0;
  let outputSeq = Number(run.lastOutputSeq ?? 0);
  let lastOutputFlushAt: Date | null = run.lastOutputAt ?? null;
  let lastLogRuntimeStatusTouchMs = 0;
  const outputProgressState: {
    pending: {
      at: Date;
      seq: number;
      stream: "stdout" | "stderr";
      bytes: number;
    } | null;
  } = { pending: null };
  let persistedLogBytes = Number(run.logBytes ?? 0);
  let progressWrite: Promise<void> | null = null;
  let recordingFailureReported = false;
  let deferredLogRecovery: Promise<void> | null = null;
  // Until begin() has opened the export, only a log without native events is known to be whole.
  let completeNativeLog = async () => !isJournaledRunLogStore(handle?.store) || run.runtimeMode !== "native";
  const flushOutputProgress = async (opts?: { force?: boolean }) => {
    if (progressWrite) {
      await progressWrite;
      if (opts?.force) return flushOutputProgress(opts);
      return;
    }
    const pendingOutputProgress = outputProgressState.pending;
    if (!pendingOutputProgress) return;
    const shouldFlush =
      opts?.force === true ||
      !lastOutputFlushAt ||
      pendingOutputProgress.at.getTime() - lastOutputFlushAt.getTime() >=
        ACTIVE_RUN_OUTPUT_PROGRESS_FLUSH_INTERVAL_MS;
    if (!shouldFlush) return;
    progressWrite = db.transaction(async tx => {
      await notifyActiveRunSilence(tx, { companyId: run.companyId, runId: run.id });
      await updateHeartbeatRunOutputProgress(tx, {
        runId: run.id,
        lastOutputAt: pendingOutputProgress.at,
        lastOutputSeq: pendingOutputProgress.seq,
        lastOutputStream: pendingOutputProgress.stream,
        lastOutputBytes: pendingOutputProgress.bytes,
        updatedAt: new Date(),
        keepLargerBytes: writesPieces,
      });
    })
      .then(() => {
        lastOutputFlushAt = pendingOutputProgress.at;
        if (outputProgressState.pending === pendingOutputProgress)
          outputProgressState.pending = null;
      })
      .finally(() => {
        progressWrite = null;
      });
    await progressWrite;
  };
  // Bind handlers to the run row persisted at execution start. Progress writes
  // above use only the immutable run ID from the initial row.
  async function begin(currentRun: Run) {
    const run = currentRun;
    if (run.resultJson?.[RUN_CONTENT_DELETED_MARKER] != null) throw new Error("run_log_content_deleted");
    if (run.logStore != null && !isRunLogStoreType(run.logStore))
      throw new Error("Run log backend is not supported");
    const previousStore = run.logStore ?? undefined;
    const reportRecordingFailure = async () => {
      if (recordingFailureReported) return;
      recordingFailureReported = true;
      logger.warn({ failure: "object_log_persistence_failed", runId }, "Run log persistence is incomplete: a run log write failed");
      await appendRunEvent(currentRun, {
        eventType: "lifecycle",
        stream: "system",
        level: "warn",
        message: "Run log persistence is incomplete",
        payload: { reason: "object_log_persistence_failed" },
      }).catch(() => undefined);
    };
    let writer!: RunLogHandle;
    // Overlap current-user redaction lookup with log-store begin and run-row persistence,
    // settling both before propagating any error so cleanup never races an in-flight write.
    const [logInitResult, redactionResult] = await Promise.allSettled([
      (async () => {
        writer = await storageOutageWaitFor("starting the run log", () => retryThroughStorageOutage(() => runLogStore.begin({
          companyId: run.companyId,
          agentId: run.agentId,
          runId,
          newRun: isNewRunLog(run),
          assertWriterAuthority: input.assertWriterAuthority,
          previousStore,
          recordedBytes: run.logBytes ?? undefined,
          issueId: run.issueId,
          sessionId: run.nativeSessionId ?? run.sessionIdBefore,
          signal: input.signal,
          publishAdmittedBytesPastAbort: true,
        }), input.signal));
        const pieces = isPieceStore(writer.store);
        writesPieces = pieces;
        // Record handle immediately so failRun() can finalize/close the writer even if
        // the subsequent heartbeat_runs update fails. Numbered pieces wait until the row names them.
        if (!pieces) handle = writer;
        outputSeq = writer.initialSequence ?? outputSeq;
        persistedLogBytes = writer.initialBytes ?? persistedLogBytes;
        const save = (client: Db, onlyIf?: SQL) => client
          .update(heartbeatRuns)
          .set({
            logStore: writer.store,
            ...(pieces && { lastOutputBytes: sql`coalesce(nullif(${knownBytes}, 0), ${heartbeatRuns.lastOutputBytes})` }),
            logRef: writer.logRef,
            ...(isJournaledRunLogStore(writer.store) ? { logBytes: null, logSha256: null } : {}),
            updatedAt: new Date(),
          })
          .where(onlyIf ? and(eq(heartbeatRuns.id, runId), onlyIf) : eq(heartbeatRuns.id, runId));
        // Every server passes this question. Without it, a numbered log is refused below.
        const askInsideWrite = input.assertWriterAuthority?.insideWrite;
        if (!askInsideWrite && !pieces) {
          await save(db);
          return writer;
        }
        // Never retry this transaction: the commit itself may have succeeded.
        try {
          if (!askInsideWrite) throw new RunLogRefusedError();
          await db.transaction(async tx => {
            await askInsideWrite(tx as unknown as Db, row => {
              if (row.logStore && !matchesLogStore(writer.store, row.logStore)) throw new RunLogRefusedError();
              if (writer.firstClaim && row.logStore) throw new RunLogPieceError("run_log_piece_already_bound");
              if (isJournaledRunLogStore(writer.store) && Math.max(row.logBytes ?? 0, row.lastOutputBytes ?? 0) > persistedLogBytes)
                throw pieces ? new RunLogPieceError("run_log_piece_missing") : new RunLogRefusedError("run_log_missing_bytes");
            });
            // The question above has found and locked this row, so only the deletion of its content can keep the write from it.
            if (!(await save(tx as unknown as Db, runLogContentNotDeletedSql).returning({ id: heartbeatRuns.id })).length)
              throw new RunLogRefusedError("run_log_content_deleted");
          });
        } catch (error) {
          // A write that failed is no refusal: the failed run closes its log. Numbered pieces stay open either way.
          if (!pieces && !(error instanceof RunLogRefusedError)) throw error;
          handle = null;
          await runLogStore.finalize?.(writer, { leaveOpen: true });
          if (writer.firstClaim && error instanceof RunLogPieceError && error.code === "run_log_piece_already_bound")
            return writer.firstClaim();
          throw error;
        }
        return writer;
      })(),
      getCurrentUserRedactionOptions(),
    ]);
    if (logInitResult.status === "rejected") throw logInitResult.reason;
    handle = logInitResult.value;
    if (redactionResult.status === "rejected") throw redactionResult.reason;
    const currentUserRedactionOptions = redactionResult.value;
    const appendIdentityRedactedLog = async (
      stream: "stdout" | "stderr",
      chunk: string,
      waitForCommit = true,
      source?: CanonicalNativeLog,
    ) => {
      const sourceCursor = source?.sourceCursor;
      const sanitizedChunk = source?.kind === "canonical_native"
        ? redactCanonicalNativeRunLogChunk(chunk, {
            redactIdentity: identityRedactor.redact,
            currentUser: currentUserRedactionOptions,
          })
        : compactRunLogChunk(redactCurrentUserText(chunk, currentUserRedactionOptions));
      // Fork: an event that the log refused can come again, and must not stand in the excerpt twice.
      if (sourceCursor === undefined || sourceCursor > excerptedCursor) {
        if (stream === "stdout") stdoutExcerpt = appendExcerpt(stdoutExcerpt, sanitizedChunk);
        if (stream === "stderr") stderrExcerpt = appendExcerpt(stderrExcerpt, sanitizedChunk);
        excerptedCursor = sourceCursor ?? excerptedCursor;
      }
      const ts = new Date().toISOString();

      outputSeq += 1;
      const chunkSeq = outputSeq;
      let committed: Promise<number> = Promise.resolve(0);
      if (handle) {
        let nativeLooking = chunk.includes('"paperclip.prp.event"');
        try { nativeLooking ||= JSON.parse(chunk)?.type === "paperclip.prp.event"; } catch { /* Diagnostics need not be JSON. */ }
        const event = {
          stream,
          chunk: sanitizedChunk,
          ts,
          seq: chunkSeq,
          sourceCursor,
          preservesSourceCoverage: source?.kind === "canonical_native" || !nativeLooking,
        };
        committed = runLogStore.enqueue
          ? (await runLogStore.enqueue(handle, event)).committed
          : runLogStore.append(handle, event);
      }
      const recorded = committed.then(async (appendedBytes) => {
        persistedLogBytes += appendedBytes;
        outputProgressState.pending = {
          at: new Date(ts),
          seq: chunkSeq,
          stream,
          bytes: persistedLogBytes,
        };
        await flushOutputProgress();

        // Streamed CLI output is real run activity: keep the in-memory
        // runtime status ("Working... / X ago") fresh between structured
        // events so sandbox runs with mid-run log streaming never show a
        // minutes-stale timestamp. Throttled to avoid churning the live
        // event stream on every 250ms tail chunk.
        const logActivityAt = new Date(ts);
        if (
          isHeartbeatRunRuntimeStatusActive(run.status) &&
          logActivityAt.getTime() - lastLogRuntimeStatusTouchMs >=
            ACTIVE_RUN_LOG_RUNTIME_STATUS_REFRESH_INTERVAL_MS
        ) {
          lastLogRuntimeStatusTouchMs = logActivityAt.getTime();
          const touchedStatus = touchHeartbeatRunRuntimeStatus({
            companyId: run.companyId,
            issueId,
            agentId: run.agentId,
            runId: run.id,
            at: logActivityAt,
          });
          if (touchedStatus) publishHeartbeatRunRuntimeProgress(touchedStatus);
        }

        const payloadChunk =
          sanitizedChunk.length > MAX_LIVE_LOG_CHUNK_BYTES
            ? sanitizedChunk.slice(sanitizedChunk.length - MAX_LIVE_LOG_CHUNK_BYTES)
            : sanitizedChunk;

        publishLiveEvent({
          companyId: run.companyId,
          type: "heartbeat.run.log",
          payload: {
            runId: run.id,
            agentId: run.agentId,
            issueId,
            ts,
            seq: chunkSeq,
            stream,
            chunk: payloadChunk,
            logRef: handle?.logRef,
            logStore: handle?.store,
            truncated: payloadChunk.length !== sanitizedChunk.length,
          },
        });
      });
      if (waitForCommit) await recorded;
      else void recorded.catch(reportRecordingFailure);
    };
    const onLog = (stream: "stdout" | "stderr", chunk: string) => {
      const external = isJournaledRunLogStore(handle?.store);
      const redacted = identityRedactor.chunk(stream, chunk);
      const recorded = appendIdentityRedactedLog(stream, redacted, !external);
      return external ? recorded.catch(async (err: unknown) => {
        // A retained runner's provider-ingress transport keeps reporting its state after the
        // opening run's object log was sealed: it reconnects and authenticates when the next run
        // attaches, and it closes when it is released. (Fork: a dial the provider refused is such a line too.) Keep every such transport line, and the
        // remote checkpoint line, on that run without reopening its log or masking other write failures.
        if (!(err instanceof Error && err.message === "Object run log writer is closed" && stream === "stderr" &&
          /^\[paperclip-runner\] (?:transport mode=(?:provider_ingress state=[a-z_]+|(?:provider_ingress|plugin_task) dial_refused)\b|remote checkpoint\b)/.test(redacted))) {
          return reportRecordingFailure();
        }
        const message = compactRunLogChunk(redactCurrentUserText(redacted, currentUserRedactionOptions)).trimEnd();
        logger.info({ runId, diagnostic: message }, "Retained runner transport diagnostic");
        await appendRunEvent(currentRun, { eventType: "lifecycle", stream: "system", level: "info", message })
          .catch(reportRecordingFailure);
      }) : recorded;
    };
    const nativeExport = new AbortController();
    const openNativeExporter = async () => {
      if (input.runtimeLogSecretValues?.length) {
        const registry = createRunSecretRedactionRegistry(db);
        for (const value of new Set(input.runtimeLogSecretValues))
          await registry.register(run.companyId, runId, value);
      }
      const afterCursor = await nativeRunLogPrefixCursor({
        db, companyId: run.companyId, runId, store: runLogStore, handle: handle!,
        // Verify the two supported historical username-masking settings. Keep
        // the full private-data projection here; compaction is proved separately.
        redactChunks: (chunk) => canonicalNativeRunLogRedactionForms(chunk, {
          redactIdentity: identityRedactor.redact, currentUser: currentUserRedactionOptions,
        }),
        signal: nativeExport.signal,
      });
      return createNativeRunLogExporter({
        db,
        companyId: run.companyId,
        runId,
        afterCursor,
        signal: nativeExport.signal,
        enqueue: (cursor, chunk) =>
          appendIdentityRedactedLog(
            "stdout",
            chunk,
            false,
            { kind: "canonical_native", sourceCursor: cursor },
          ),
        flush: () => runLogStore.flush!(handle!),
      });
    };
    let nativeExporter: ReturnType<typeof openNativeExporter> | undefined;
    let nativeExporterFailures = 0;
    let nativeExporterFailedAt: number | undefined;
    // Fork: one failure must not end the log for the rest of the run. The exporter opened later first writes the events that
    // the log lacks, from their committed rows.
    const getNativeExporter = (atRunEnd = false) => {
      const tryAgain = nativeExporterFailedAt !== undefined && (atRunEnd || (nativeExporterFailures <= NATIVE_LOG_RETRIES &&
        Date.now() >= nativeExporterFailedAt + NATIVE_LOG_RETRY_MS * 2 ** (nativeExporterFailures - 1)));
      if (nativeExporter && !tryAgain) return nativeExporter;
      nativeExporterFailedAt = undefined;
      const opening = nativeExporter = openNativeExporter();
      opening.catch(() => {
        nativeExporterFailures++;
        nativeExporterFailedAt = Date.now();
      });
      return opening;
    };
    completeNativeLog = async () => {
      if (!isJournaledRunLogStore(writer.store) || (run.runtimeMode !== "native" && !nativeExporter)) return true;
      let timer: NodeJS.Timeout | undefined;
      // Compares the log's last event with the run's newest exportable row, and writes what is missing. The close that follows
      // waits for admitted bytes itself, and leaves the log open when a write failed.
      const completing = getNativeExporter(true).then(exporter => exporter.recover());
      try {
        await Promise.race([completing, new Promise<never>((_resolve, reject) => {
          timer = setTimeout(() => {
            const late = new Error("native_run_log_completion_timeout");
            nativeExport.abort(late);
            reject(late);
          }, NATIVE_LOG_COMPLETION_MS);
        })]);
        return true;
      } catch {
        completing.catch(() => undefined);
        // Provider text is not safe even when it looks like a code.
        logger.warn({ failure: "native_run_log_export_failed", runId },
          "Run log persistence is incomplete: the log lacks committed events at the run's end and stays open");
        await appendRunEvent(currentRun, {
          eventType: "lifecycle",
          stream: "system",
          level: "warn",
          message: "Run log persistence is incomplete",
          payload: { reason: "native_log_short_at_run_end" },
        }).catch(() => undefined);
        return false;
      } finally {
        clearTimeout(timer);
      }
    };
    if (isJournaledRunLogStore(handle.store) && run.runtimeMode === "native") {
      const recovering = getNativeExporter().then(exporter => exporter.recover());
      if (input.deferNativeLogRecovery) deferredLogRecovery = recovering.catch(reportRecordingFailure);
      else await recovering;
    }
    // Output begins before runtime selection persists native mode. Keep the
    // source-aware callback available without querying native sources for
    // ordinary legacy output.
    const onPersistedNativeLog = isJournaledRunLogStore(handle.store)
      ? (cursor: number, chunk: string) =>
          getNativeExporter().then((exporter) => exporter.record(cursor, chunk)).catch(reportRecordingFailure)
      : undefined;
    const onAdapterMeta = async (meta: AdapterInvocationMeta) => {
      meta = identityRedactor.redact(meta);
      if (meta.env && secretKeys.size > 0) {
        for (const key of secretKeys) {
          if (key in meta.env) meta.env[key] = "***REDACTED***";
        }
      }
      await appendRunEvent(currentRun, {
        eventType: "adapter.invoke",
        stream: "system",
        level: "info",
        message: "adapter invocation",
        payload: meta as unknown as Record<string, unknown>,
      });
    };

    const normalizeAdapterEvent = (raw: AdapterRuntimeEvent) => {
      const event = identityRedactor.redact(raw);
      const eventType = event.eventType.trim();
      if (!eventType) return null;
      return {
        eventType: eventType.slice(0, 120),
        stream: event.stream,
        level: event.level,
        color: event.color,
        message: event.message,
        payload: event.payload,
      };
    };

    const onAdapterEvent = async (event: AdapterRuntimeEvent) => {
      const normalized = normalizeAdapterEvent(event);
      if (!normalized) return;
      await appendRunEvent(currentRun, normalized);
    };

    const onAdapterEventBatch = async (events: readonly AdapterRuntimeEvent[]) => {
      const normalized = events.flatMap((event) => {
        const entry = normalizeAdapterEvent(event);
        return entry ? [entry] : [];
      });
      if (normalized.length === 0) return;
      if (appendRunEventBatch && normalized.length > 1) {
        await appendRunEventBatch(currentRun, normalized);
        return;
      }
      for (const event of normalized) {
        await appendRunEvent(currentRun, event);
      }
    };

    return {
      currentUserRedactionOptions,
      appendIdentityRedactedLog,
      onLog,
      onPersistedNativeLog,
      onAdapterMeta,
      onAdapterEvent,
      onAdapterEventBatch,
    };
  }

  return {
    begin,
    get handle() {
      return handle;
    },
    outputProgressState,
    flushOutputProgress,
    settleDeferredLogRecovery: async () => { await deferredLogRecovery; },
    /**
     * Fork: call before the log is closed. False: the log still lacks committed events of the run, so it must stay open. Its size
     * and digest are then null in the run's row, and the next read of the ended run writes the rest (readRecoverableRunLog).
     */
    completeNativeLog: () => completeNativeLog(),
    // A preparation retry opens a new writer, even on the same run. Drain this attempt before
    // releasing its authority. A refused hand-back can still enter failRun; don't close twice.
    async closeDeferredAttempt(store: Pick<RunLogStore, "finalize">) {
      const writer = handle;
      if (!writer) return;
      try {
        await deferredLogRecovery;
      } finally {
        handle = null;
        await store.finalize(writer, { computeDigest: false });
      }
      await flushOutputProgress({ force: true });
    },
    // Finalization awaits I/O and can receive more output before persisting excerpts.
    // Redact again on read: a secret registered after a chunk was appended
    // (a tool's result) is hidden before the excerpt is persisted.
    get stdoutExcerpt() {
      return runOutputWithheld.has(identityRedactor) ? WITHHELD_RUN_OUTPUT : identityRedactor.redact(stdoutExcerpt);
    },
    get stderrExcerpt() {
      return runOutputWithheld.has(identityRedactor) ? WITHHELD_RUN_OUTPUT : identityRedactor.redact(stderrExcerpt);
    },
  };
}
