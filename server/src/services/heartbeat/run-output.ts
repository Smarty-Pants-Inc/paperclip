import { randomUUID } from "node:crypto";
import { RunLogNotSaved } from "./setup-failure-write.fork.js";
import { notifyActiveRunSilence } from "../live-run-recovery-notifications.js";
import { retryThroughStorageOutage, storageOutageWaitFor } from "../../storage/storage-unavailable.js";
import { eq, sql } from "drizzle-orm";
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
/** Fork: how much of the lines that the log refused is held back for the run's events (saveUnsavedLines). */
const MAX_UNSAVED_LINE_CHARS = 1024 * 1024;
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
  runLogStore: Pick<RunLogStore, "begin" | "append" | "enqueue" | "flush"> & Partial<Pick<RunLogStore, "read" | "recordVerifiedSourcePrefix">>;
  identityRedactor: Pick<ReturnType<typeof createAgentIdentityRedactor>, "chunk" | "redact">;
  secretKeys: Set<string>;
  appendRunEvent: ReturnType<typeof createHeartbeatLifecycle>["appendRunEvent"];
  appendRunEventBatch?: ReturnType<typeof createHeartbeatLifecycle>["appendRunEventBatch"];
  getCurrentUserRedactionOptions: () => Promise<CurrentUserRedactionOptions>;
  assertWriterAuthority?: () => Promise<void>;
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
const HEARTBEAT_RUN_OUTPUT_PROGRESS_UPDATE_SQL = new PgDialect().sqlToQuery(
  sql`update ${heartbeatRuns} set "last_output_at" = ${sql.placeholder("lastOutputAt")}, "last_output_seq" = ${sql.placeholder("lastOutputSeq")}, "last_output_stream" = ${sql.placeholder("lastOutputStream")}, "last_output_bytes" = ${sql.placeholder("lastOutputBytes")}, "updated_at" = ${sql.placeholder("updatedAt")} where ${heartbeatRuns.id} = ${sql.placeholder("id")}`,
).sql;

export async function updateHeartbeatRunOutputProgress(
  tx: Parameters<Parameters<Db["transaction"]>[0]>[0],
  input: {
    runId: string;
    lastOutputAt: Date;
    lastOutputSeq: number;
    lastOutputStream: "stdout" | "stderr";
    lastOutputBytes: number;
    updatedAt: Date;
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
      HEARTBEAT_RUN_OUTPUT_PROGRESS_UPDATE_SQL,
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
      lastOutputBytes: input.lastOutputBytes,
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
  // Fork: what no native event holds, so that no later attempt can write it again. Each entry leaves once the log has it.
  type Line = Parameters<typeof appendRunEvent>[1];
  const unsaved = new Set<{ lines: Line[]; ts: string; saved: Promise<boolean> }>();
  let refusedChars = 0;
  const holdUntilSaved = (ts: string, lines: Line[], write: Promise<unknown>) => {
    const entry = { lines, ts, saved: write.then(() => true, () => false) };
    unsaved.add(entry);
    void entry.saved.then(saved => {
      if (!saved) refusedChars += JSON.stringify(lines).length;
      if (saved || refusedChars > MAX_UNSAVED_LINE_CHARS) unsaved.delete(entry);
    });
  };
  // Keep each attempt's lines together. Repeating a rolled-back write cannot duplicate them.
  const refused: { stream: Line["stream"]; chunk: Line["message"]; ts: string }[] = [];
  let batch: string | undefined;
  const saveUnsavedLines = async (canWriteResult = false, runEnds = false) => {
    for (const entry of [...unsaved]) {
      if (!await entry.saved) for (const line of entry.lines) {
        const masked = identityRedactor.redact(line);
        try {
          await appendRunEvent(run, { ...masked, message: masked.message?.trimEnd() });
        } catch (error) {
          if (!canWriteResult) throw error;
          batch ??= randomUUID();
          refused.push({ stream: masked.stream, chunk: masked.message, ts: entry.ts });
        }
      }
      unsaved.delete(entry);
    }
    if (refusedChars <= MAX_UNSAVED_LINE_CHARS) return;
    if (!runEnds) throw new RunLogNotSaved("run_log_lines_not_saved");
    // No later attempt can bring back the lines past the cap, and the finished work must not be lost with them. The run says so.
    refusedChars = 0;
    unsaved.add({ ts: new Date().toISOString(), saved: Promise.resolve(false), lines: [{ eventType: "lifecycle", stream: "system", level: "warn",
      message: "Run log is incomplete: the store refused more lines than the run can keep", payload: { reason: "log_lines_dropped" } }] });
    await saveUnsavedLines(canWriteResult);
  };
  // Until begin() has opened the export, only a log without native events is known to be whole.
  let completeNativeLog = async () => handle?.store !== "s3_segments" || run.runtimeMode !== "native";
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
          signal: input.signal,
          publishAdmittedBytesPastAbort: true,
        }), input.signal));
        // Record handle immediately so failRun() can finalize/close the writer even if
        // the subsequent heartbeat_runs update fails.
        handle = writer;
        outputSeq = writer.initialSequence ?? outputSeq;
        persistedLogBytes = writer.initialBytes ?? persistedLogBytes;
        await db
          .update(heartbeatRuns)
          .set({
            logStore: writer.store,
            logRef: writer.logRef,
            ...(writer.store === "s3_segments" ? { logBytes: null, logSha256: null } : {}),
            updatedAt: new Date(),
          })
          .where(eq(heartbeatRuns.id, runId));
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
        const admission = runLogStore.enqueue?.(handle, event);
        const append = admission ? null : runLogStore.append(handle, event);
        // A type of its own: a line is content, which a person can have deleted, and no step of the run's life.
        if (!source) holdUntilSaved(ts, [{ eventType: "run_log.line", stream, level: "info", message: sanitizedChunk,
          payload: { reason: "log_line_not_in_log", ts } }], append ?? admission!.then(({ committed }) => committed));
        committed = append ?? (await admission!).committed;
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
      const external = handle?.store === "s3_segments";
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
      if (writer.store !== "s3_segments" || (run.runtimeMode !== "native" && !nativeExporter)) return true;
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
    if (handle.store === "s3_segments" && run.runtimeMode === "native") {
      const recovering = getNativeExporter().then(exporter => exporter.recover());
      if (input.deferNativeLogRecovery) deferredLogRecovery = recovering.catch(reportRecordingFailure);
      else await recovering;
    }
    // Output begins before runtime selection persists native mode. Keep the
    // source-aware callback available without querying native sources for
    // ordinary legacy output.
    const onPersistedNativeLog = handle.store === "s3_segments"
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
    // Finalize settles the writer's outstanding appends. The last attempt owes the same lines as a hand-back, but never waits for more.
    saveFinalLines: () => saveUnsavedLines(true, true),
    get refusedLogLines() { return batch ? { [batch]: refused } : undefined; },
    /** Fork: save what this attempt has written, before another server may take the run. The log stays open for this attempt: if the
     * run ends here after all, its failure closes the log as every other one. */
    async saveBeforeHandBack(store: Pick<RunLogStore, "flush">, canWriteResult = false) {
      if (handle) await store.flush?.(handle).catch(() => {
        logger.warn({ runId }, "failed to save the run log before hand-back; saving refused lines on the run");
      });
      await saveUnsavedLines(canWriteResult);
      await flushOutputProgress({ force: true }).catch(() => undefined);
    },
    // A preparation retry opens a new writer, even on the same run. Drain this attempt before
    // releasing its authority. A refused hand-back can still enter failRun; don't close twice.
    async closeDeferredAttempt(store: Pick<RunLogStore, "finalize">, leaveOpen = false) {
      const writer = handle;
      if (!writer) return;
      try {
        await deferredLogRecovery;
      } finally {
        handle = null;
        await store.finalize(writer, { computeDigest: false, ...(leaveOpen ? { leaveOpen } : {}) });
      }
      await saveUnsavedLines(!leaveOpen);
      await flushOutputProgress({ force: true }).catch(() => logger.warn({ runId }, "failed to record the last output position"));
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
