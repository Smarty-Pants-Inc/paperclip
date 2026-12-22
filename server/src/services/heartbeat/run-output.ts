import { notifyActiveRunSilence } from "../live-run-recovery-notifications.js";
import { retryThroughStorageOutage, storageOutageWaitFor } from "../../storage/storage-unavailable.js";
import { and, eq, exists, gt, isNotNull, sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import type { AdapterInvocationMeta, AdapterRuntimeEvent } from "../../adapters/index.js";
import { redactCurrentUserText, type CurrentUserRedactionOptions } from "../../log-redaction.js";
import type { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import { touchHeartbeatRunRuntimeStatus } from "../heartbeat-run-runtime-status.js";
import { publishLiveEvent } from "../live-events.js";
import { logger } from "../../middleware/logger.js";
import { isRunLogStoreType, type RunLogFinalizeSummary, type RunLogHandle, type RunLogPublishedSpanBatch, type RunLogSpanEntry, type RunLogStore } from "../run-log-store.js";
import { appendExcerpt, canonicalNativeRunLogRedactionForms, compactRunLogChunk, redactCanonicalNativeRunLogChunk, sanitizeStructuredRunEventContent } from "./run-log.js";
import { publishRunSpanBatches, runSpanIndexForWriter } from "./run-span-index.js";
import { createNativeRunLogExporter, nativeRunLogPrefixCursor, nativeRunLogSourceWhere, runLogFailureCode } from "../native-runtime/native-run-log-export.js";
import { NATIVE_RUN_SPAN_EVENT_TYPE, NATIVE_RUN_SPAN_SCHEMA } from "../native-runtime/native-run-trace.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";
import {
  isHeartbeatRunRuntimeStatusActive,
  publishHeartbeatRunRuntimeProgress,
  readRuntimeStatusIssueIdCandidate,
  type createHeartbeatLifecycle,
} from "./run-lifecycle.js";

const MAX_LIVE_LOG_CHUNK_BYTES = 8 * 1024;
const MAX_SPAN_EVENTS_PER_RECORD = 32;
const SPAN_RECORD_BYTE_LIMIT = 256 * 1024;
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

export function runLogExcerptsInS3Enabled() {
  return process.env.PAPERCLIP_RUN_LOG_EXCERPTS_IN_S3 === "true";
}

type RunLogExcerpts = { stdoutExcerpt: string; stderrExcerpt: string };

export function buildRunLogExcerptSettlement(input: {
  run: Pick<Run, "id" | "companyId" | "agentId" | "scopeKind" | "issueId">;
  handle: RunLogHandle | null;
  excerptAttemptId?: string;
  excerpts: RunLogExcerpts;
  sealedExcerpts?: RunLogExcerpts;
  logSummary?: RunLogFinalizeSummary | null;
  succeeded: boolean;
}): {
  fields: {
    stdoutExcerpt: string | null;
    stderrExcerpt: string | null;
    logExcerptRef?: NonNullable<RunLogFinalizeSummary["excerptRef"]> | null;
  };
  writeCondition?: SQL;
} {
  const { run, handle, excerptAttemptId, excerpts, sealedExcerpts, logSummary, succeeded } = input;
  const fields = { stdoutExcerpt: excerpts.stdoutExcerpt, stderrExcerpt: excerpts.stderrExcerpt };
  if (handle?.store !== "s3_segments" || !excerptAttemptId) {
    return { fields, writeCondition: undefined };
  }
  const canonicalLogRef = `${run.companyId}/${run.agentId}/${run.id}`;
  const writeCondition = and(
    eq(heartbeatRuns.id, run.id),
    eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.agentId, run.agentId),
    eq(heartbeatRuns.scopeKind, run.scopeKind),
    sql`${heartbeatRuns.issueId} is not distinct from ${run.issueId}::uuid`,
    eq(heartbeatRuns.logStore, "s3_segments"),
    eq(heartbeatRuns.logRef, canonicalLogRef),
    eq(heartbeatRuns.logRef, handle.logRef),
    sql`${heartbeatRuns.logExcerptRef} = ${JSON.stringify({ attemptId: excerptAttemptId })}::jsonb`,
    runLogContentNotDeletedSql,
  );
  const proof = logSummary?.excerptRef;
  if (succeeded && sealedExcerpts && proof && proof.attemptId === excerptAttemptId && proof.attemptId === handle.attemptId &&
      logSummary?.sha256 && typeof logSummary.bytes === "number" &&
      Number.isSafeInteger(proof.offset) && proof.offset >= 0 && proof.offset < logSummary.bytes &&
      sealedExcerpts.stdoutExcerpt === excerpts.stdoutExcerpt && sealedExcerpts.stderrExcerpt === excerpts.stderrExcerpt) {
    return { fields: { stdoutExcerpt: null, stderrExcerpt: null, logExcerptRef: proof }, writeCondition };
  }
  return { fields: { ...fields, logExcerptRef: null }, writeCondition };
}

function isJournaledNativeSpan(event: AdapterRuntimeEvent): boolean {
  return event.eventType === NATIVE_RUN_SPAN_EVENT_TYPE &&
    event.payload?.schema === NATIVE_RUN_SPAN_SCHEMA &&
    event.payload.outcome === "ok" &&
    typeof event.payload.span === "string" &&
    event.payload.span !== "runner.process.launch";
}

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
  let excerptAttemptId: string | undefined;
  let stdoutExcerpt = "";
  let stderrExcerpt = "";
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
  let completeNativeLog = async () => handle?.store !== "s3_segments" || run.runtimeMode !== "native";
  let reopenShortNativeLog = async () => {};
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
    const excerptOptIn = runLogExcerptsInS3Enabled();
    if (run.logStore != null && !isRunLogStoreType(run.logStore))
      throw new Error("Run log backend is not supported");
    const previousStore = run.logStore ?? undefined;
    const spanOptIn = process.env.PAPERCLIP_RUN_LOG_SPANS_IN_S3 === "true";
    const reportRecordingFailure = async (err?: unknown) => {
      if (recordingFailureReported) return;
      recordingFailureReported = true;
      logger.warn({ err, runId }, "Run log persistence is incomplete: a run log write failed");
      await appendRunEvent(currentRun, {
        eventType: "lifecycle",
        stream: "system",
        level: "warn",
        message: "Run log persistence is incomplete",
        payload: { reason: "object_log_persistence_failed" },
      }).catch(() => undefined);
    };
    const onSpanBatchesPublished = async (batches: readonly RunLogPublishedSpanBatch[]) => {
      try {
        let seq = await publishRunSpanBatches(db, run, writer, batches);
        const eventIssueId = readRuntimeStatusIssueIdCandidate(run) ?? null;
        let publishFailure: { err: unknown; seq: number } | undefined;
        for (const { ts, spanEvents } of batches) {
          for (const { message, payload } of spanEvents) {
            try {
              publishLiveEvent({
                companyId: run.companyId,
                type: "heartbeat.run.event",
                payload: {
                  runId: run.id,
                  agentId: run.agentId,
                  issueId: eventIssueId,
                  seq,
                  eventType: NATIVE_RUN_SPAN_EVENT_TYPE,
                  stream: "system",
                  level: "info",
                  color: null,
                  message,
                  currentToolName: null,
                  lastAssistantSnippet: null,
                  lastEventAt: ts,
                  transcriptBody: false,
                  payload,
                },
              });
            } catch (err) {
              publishFailure ??= { err, seq };
            }
            seq++;
          }
        }
        if (publishFailure) logger.warn({ ...publishFailure, runId }, "Committed run span live publication failed");
      } catch (err) {
        await reportRecordingFailure(err);
      }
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
          ...(spanOptIn ? { onSpanBatchesPublished } : {}),
        }), input.signal));
        // Record handle immediately so failRun() can finalize/close the writer even if
        // the subsequent heartbeat_runs update fails.
        handle = writer;
        outputSeq = writer.initialSequence ?? outputSeq;
        persistedLogBytes = writer.initialBytes ?? persistedLogBytes;
        const spanJournalOn = spanOptIn && writer.store === "s3_segments";
        const archiveAttemptId = excerptOptIn && writer.store === "s3_segments" ? writer.attemptId : undefined;
        const spanIndexForWriter = runSpanIndexForWriter(writer.store === "s3_segments" ? writer.attemptId ?? null : null);
        const logStart = db
          .update(heartbeatRuns)
          .set({
            logStore: writer.store,
            logRef: writer.logRef,
            ...(writer.store === "s3_segments" ? { logBytes: null, logSha256: null } : {}),
            ...(archiveAttemptId || run.logExcerptRef != null ? {
              logExcerptRef: archiveAttemptId ? { attemptId: archiveAttemptId } : null,
            } : {}),
            ...(spanJournalOn || run.logSpanIndex != null ? {
              logSpanIndex: spanJournalOn
                ? spanIndexForWriter
                : sql`case when ${heartbeatRuns.logSpanIndex} is not null then ${spanIndexForWriter} else null end`,
            } : {}),
            updatedAt: new Date(),
          })
          .where(archiveAttemptId ? and(
            eq(heartbeatRuns.id, runId),
            eq(heartbeatRuns.companyId, run.companyId),
            eq(heartbeatRuns.agentId, run.agentId),
            runLogContentNotDeletedSql,
          ) : eq(heartbeatRuns.id, runId));
        if (archiveAttemptId) {
          // This writer owns the excerpt reference only once the row stores its marker.
          const marked = await logStart.returning({ id: heartbeatRuns.id });
          excerptAttemptId = marked.length === 1 ? archiveAttemptId : undefined;
        } else {
          await logStart;
        }
        return writer;
      })(),
      getCurrentUserRedactionOptions(),
    ]);
    if (logInitResult.status === "rejected") throw logInitResult.reason;
    handle = logInitResult.value;
    if (redactionResult.status === "rejected") throw redactionResult.reason;
    const currentUserRedactionOptions = redactionResult.value;
    const spanJournalEnabled = spanOptIn && writer.store === "s3_segments";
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
      const excerpted = () => {
        if (stream === "stdout") stdoutExcerpt = appendExcerpt(stdoutExcerpt, sanitizedChunk);
        if (stream === "stderr") stderrExcerpt = appendExcerpt(stderrExcerpt, sanitizedChunk);
      };
      // Fork: an event that the log refuses can be exported again later, and must not stand in the excerpt twice.
      if (!source) excerpted();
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
      if (source) excerpted();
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
          return reportRecordingFailure(err);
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
    let lastLoggedEvent: number | undefined;
    completeNativeLog = async () => {
      if (writer.store !== "s3_segments" || (run.runtimeMode !== "native" && !nativeExporter)) return true;
      let timer: NodeJS.Timeout | undefined;
      // Compares the log's last event with the run's newest exportable row, and writes what is missing. The close that follows
      // waits for admitted bytes itself, and leaves the log open when a write failed.
      const completing = getNativeExporter(true).then(async exporter => {
        await exporter.recover();
        return exporter.lastEvent();
      });
      try {
        lastLoggedEvent = await Promise.race([completing, new Promise<never>((_resolve, reject) => {
          timer = setTimeout(() => {
            const late = new Error("native_run_log_completion_timeout");
            nativeExport.abort(late);
            reject(late);
          }, NATIVE_LOG_COMPLETION_MS);
        })]);
        return true;
      } catch (err) {
        completing.catch(() => undefined);
        logger.warn({ failure: runLogFailureCode(err), runId },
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
    reopenShortNativeLog = async () => {
      if (lastLoggedEvent === undefined) return;
      await db.update(heartbeatRuns).set({
        logBytes: null, logSha256: null,
        // A reference to the closed log's end cannot be read without its size, so the row gets the text itself.
        ...(excerptAttemptId ? { stdoutExcerpt: storedExcerpt(stdoutExcerpt), stderrExcerpt: storedExcerpt(stderrExcerpt), logExcerptRef: null } : {}),
      }).where(and(
        eq(heartbeatRuns.id, runId),
        eq(heartbeatRuns.companyId, run.companyId),
        eq(heartbeatRuns.logRef, writer.logRef),
        isNotNull(heartbeatRuns.logBytes),
        runLogContentNotDeletedSql,
        exists(db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents)
          .where(and(nativeRunLogSourceWhere(run.companyId, runId), gt(heartbeatRunEvents.seq, lastLoggedEvent)))),
      )).catch((err: unknown) => {
        logger.warn({ failure: runLogFailureCode(err), runId }, "Could not check a closed run log for a late event");
      });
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
          getNativeExporter().then((exporter) => exporter.record(cursor, chunk)).catch(async (err: unknown) => {
            await reportRecordingFailure(err);
            // The event can have been committed while the log closed, or after it.
            await reopenShortNativeLog();
          })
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
      // With the S3 span journal on, journaled native spans go to the run journal instead of event rows.
      const journaled: AdapterRuntimeEvent[] = [];
      const normalized = events.flatMap((event) => {
        const entry = normalizeAdapterEvent(event);
        if (!entry) return [];
        if (spanJournalEnabled && isJournaledNativeSpan(event)) {
          journaled.push(entry);
          return [];
        }
        return [entry];
      });
      try {
        if (normalized.length === 0) return;
        if (appendRunEventBatch && normalized.length > 1) {
          await appendRunEventBatch(currentRun, normalized);
          return;
        }
        for (const event of normalized) {
          await appendRunEvent(currentRun, event);
        }
      } finally {
        if (journaled.length > 0) await enqueueSpanEvents(journaled);
      }
    };
    const enqueueSpanEvents = async (events: readonly AdapterRuntimeEvent[]) => {
      const ts = new Date().toISOString();
      const envelope = { stream: "system", chunk: "", ts } as const;
      const envelopeBytes = Buffer.byteLength(JSON.stringify({ ...envelope, attemptId: writer.attemptId, spanEvents: [] })) + 1;
      let bytes = envelopeBytes;
      let spanEvents: RunLogSpanEntry[] = [];
      const admit = async () => {
        if (spanEvents.length === 0) return;
        try {
          if (!runLogStore.enqueue) throw new Error("run_span_enqueue_unavailable");
          const { committed } = await runLogStore.enqueue(writer, { ...envelope, spanEvents, preservesSourceCoverage: true });
          void committed.catch(reportRecordingFailure);
        } catch (err) {
          void reportRecordingFailure(err);
        }
        spanEvents = [];
        bytes = envelopeBytes;
      };
      for (const event of events) {
        const { message, payload } = sanitizeStructuredRunEventContent(event, currentUserRedactionOptions);
        if (!payload) {
          await appendRunEvent(currentRun, event);
          continue;
        }
        const entry = { message: message ?? null, payload };
        const entryBytes = Buffer.byteLength(JSON.stringify(entry));
        if (envelopeBytes + entryBytes >= SPAN_RECORD_BYTE_LIMIT) {
          await appendRunEvent(currentRun, event);
          continue;
        }
        if (spanEvents.length === MAX_SPAN_EVENTS_PER_RECORD || bytes + entryBytes + 1 >= SPAN_RECORD_BYTE_LIMIT) await admit();
        bytes += entryBytes + (spanEvents.length > 0 ? 1 : 0);
        spanEvents.push(entry);
      }
      await admit();
    };
    const onSpanEvent = spanJournalEnabled ? async (event: AdapterRuntimeEvent) => {
      if (!isJournaledNativeSpan(event)) return onAdapterEvent(event);
      const normalized = normalizeAdapterEvent(event);
      if (normalized) await enqueueSpanEvents([normalized]);
    } : undefined;

    return {
      currentUserRedactionOptions,
      appendIdentityRedactedLog,
      onLog,
      onPersistedNativeLog,
      onAdapterMeta,
      onAdapterEvent,
      onSpanEvent,
      onAdapterEventBatch,
    };
  }

  // Redact again on read: a secret registered after a chunk was appended
  // (a tool's result) is hidden before the excerpt is persisted.
  const storedExcerpt = (excerpt: string) =>
    runOutputWithheld.has(identityRedactor) ? WITHHELD_RUN_OUTPUT : identityRedactor.redact(excerpt);

  return {
    begin,
    get handle() {
      return handle;
    },
    get excerptAttemptId() {
      return excerptAttemptId;
    },
    outputProgressState,
    flushOutputProgress,
    settleDeferredLogRecovery: async () => { await deferredLogRecovery; },
    /**
     * Fork: call before the log is closed. False: the log still lacks committed events of the run, so it must stay open. Its size
     * and digest are then null in the run's row, and the next read of the ended run writes the rest (readRecoverableRunLog).
     */
    completeNativeLog: () => completeNativeLog(),
    /**
     * Fork: call after the run's row got the closed log's size. If an event was committed since the log was completed, the row gives
     * the size up again, so that the next read of the log adds the event.
     */
    reopenShortNativeLog: () => reopenShortNativeLog(),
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
    get stdoutExcerpt() {
      return storedExcerpt(stdoutExcerpt);
    },
    get stderrExcerpt() {
      return storedExcerpt(stderrExcerpt);
    },
  };
}
