import { beginIdleTrackedWork } from "./task-admission.js";
import { isUtf8 } from "node:buffer";
import { createHash, randomUUID } from "node:crypto";
import type { StorageProvider } from "../storage/types.js";
import { ROW_BACKED_LOG_KINDS, type RunLogStore, type RunLogHandle, type RunLogBeginInput, type RunLogFinalizeSummary, type RunLogPublishedSpanBatch } from "./run-log-store.js";
import { createObjectByteJournal, ObjectJournalSourcePrefixProofUnavailableError, acquireObjectJournalUpload, trackObjectJournalWriter,
  type ObjectJournalIOPriority, type ObjectJournalWriter } from "./object-byte-journal.js";
import { MAX_RUN_LOG_EXCERPT_READ_BYTES, projectRunLogExcerpts } from "./run-log-excerpts.js";
import { MAX_RUN_LOG_RECORD_BYTES } from "./run-log-record-limits.js";
import { notFound } from "../errors.js";

const MAX_SEGMENT_BYTES = 1024 * 1024;
// A short timer may be skipped only for a small batch of committed rows.
const MAX_WAITING_BYTES = 256 * 1024;
const MAX_PENDING_BYTES = MAX_RUN_LOG_RECORD_BYTES;
const MAX_PROCESS_BYTES = 64 * MAX_SEGMENT_BYTES;
// Leave room for input arriving during uploads. A journal append shares one deadline across all its segments.
const BACKGROUND_CUT_BYTES = 2 * MAX_SEGMENT_BYTES;
const BACKGROUND_HIGH_WATER = MAX_PROCESS_BYTES / 2;
const MAX_READ_BYTES = 4 * MAX_SEGMENT_BYTES;
const ALIGN_WINDOW_BYTES = 32_000;
// Most records are short, so the first alignment window rides along with the
// body read. Longer records continue with ALIGN_WINDOW_BYTES windows.
const ALIGN_FIRST_LOOKBACK_BYTES = 4096;

function decodeReadBytes(bytes: Buffer, requireSealedBytes: number | undefined): string {
  if (requireSealedBytes !== undefined && !isUtf8(bytes)) throw new Error("Invalid UTF-8 in sealed run log range");
  return bytes.toString("utf8");
}

export interface ObjectRunLogStoreOptions {
  provider: StorageProvider;
  keyPrefix: string;
  flushMs?: number;
  /**
   * Fork: how long records that recovery can write again from their committed rows may wait, while nobody watches the run
   * (RunLogBeginInput.background). Unset: every record waits at most `flushMs`.
   */
  backgroundFlushMs?: number;
  segmentBytes?: number;

  assertWriterAuthority: (input: RunLogBeginInput) => Promise<void>;
}
interface PendingAppend {
  bytes: Buffer;
  sequence: number;
  sourceCursor: number;
  hasSpanEvents: boolean;
  resolve: (bytes: number) => void;
  reject: (error: unknown) => void;
}
interface WriterState {
  journal: ReturnType<typeof createObjectByteJournal>;
  writer: ObjectJournalWriter;
  pending: PendingAppend[];
  pendingBytes: number;
  publishingSpanBytes: number;
  publishingSpanBatches?: Promise<void>;
  onSpanBatchesPublished?: RunLogBeginInput["onSpanBatchesPublished"];
  timer?: NodeJS.Timeout;
  timerDue: number;
  /** When the oldest pending record was admitted. */
  waitingSince?: number;
  /** After the first missed short tick, segment cuts no longer line up with the regular writer's. */
  coalescing?: "held" | "joined";
  /** Switch clocks only from rest, never part-way through a busy upload. */
  startedIdle?: boolean;
  /** The later of the last admission and the end of the last upload. */
  lastActivity?: number;
  /** At least one admission in the batch needs the short clock. */
  shortPending: boolean;
  /** Release the waiting batch after the active upload, even if process pressure has since subsided. */
  releasePending?: boolean;
  background?: RunLogBeginInput["background"];
  stopWatching?: () => void;
  flushing?: Promise<void>;
  lastAdmitted?: Promise<number>;
  closed: boolean;
  admitting: Set<Promise<unknown>>;
  failure?: unknown;
  signal?: AbortSignal;
  publishPastAbort?: boolean;
  releaseUploadDemand: () => void;
  sourcePrefixVerified: boolean;
  coverageEligible: boolean;
  admittedSourceCursor: number;
}

export function createObjectRunLogStore(options: ObjectRunLogStoreOptions): RunLogStore {
  const flushMs = options.flushMs ?? 1000;
  const { backgroundFlushMs } = options;
  const segmentBytes = options.segmentBytes ?? MAX_SEGMENT_BYTES;
  // Per handle: the execution that owns it opts in (RunLogBeginInput.publishAdmittedBytesPastAbort); a repair keeps upstream's cancellation.
  const publicationSignal = (state: { signal?: AbortSignal; publishPastAbort?: boolean }) => state.publishPastAbort ? undefined : state.signal;
  if (
    !Number.isSafeInteger(flushMs) ||
    flushMs < 1 ||
    flushMs > 30_000 ||
    (backgroundFlushMs !== undefined &&
      (!Number.isSafeInteger(backgroundFlushMs) || backgroundFlushMs < flushMs || backgroundFlushMs > 30_000)) ||
    !Number.isSafeInteger(segmentBytes) ||
    segmentBytes < 1024 ||
    segmentBytes > MAX_SEGMENT_BYTES
  )
    throw new Error("Invalid object log batching limits");
  const writers = new Map<RunLogHandle, WriterState>();
  let totalPendingBytes = 0;
  let admissionBytes = 0;
  let admissions = 0;
  const capacityWaiters = new Set<() => void>();
  const capacityChanged = () => {
    for (const wake of capacityWaiters) wake();
    capacityWaiters.clear();
  };
  function journal(logRef: string, readPriority?: ObjectJournalIOPriority) {
    if (!/^[a-zA-Z0-9._-]+\/[a-zA-Z0-9._-]+\/[a-zA-Z0-9._-]+$/.test(logRef))
      throw new Error("Invalid object log reference");
    return createObjectByteJournal({
      provider: options.provider,
      prefix: `${options.keyPrefix}/segments-v1/${logRef}`,
      readPriority,
    });
  }
  const unwatched = (state: WriterState) => backgroundFlushMs !== undefined && totalPendingBytes < BACKGROUND_HIGH_WATER
    && !state.signal?.aborted && state.background?.mayWait() === true;
  const mayWait = (state: WriterState) => !state.shortPending && unwatched(state);
  function schedule(state: WriterState) {
    if (state.closed || state.failure || state.flushing || !state.pending.length)
      return;
    // pendingBytes includes the active upload. Only measure a postponed batch here, once the
    // upload has finished, or every arrival above the cut queues another flush behind it.
    if (state.coalescing) {
      const cut = unwatched(state) ? BACKGROUND_CUT_BYTES : segmentBytes;
      if (state.releasePending || state.pendingBytes - state.publishingSpanBytes >= cut) {
        void flush(state).catch(() => undefined);
        return;
      }
    }
    const now = Date.now();
    const delayed = state.coalescing && mayWait(state);
    const deadline = (state.waitingSince ?? now) + (backgroundFlushMs ?? flushMs);
    // After switching clocks keep a burst together until a short interval of silence.
    // Neither new output nor a diagnostic can push back the oldest record's deadline.
    const quiet = (state.lastActivity ?? now) + flushMs;
    const due = !delayed ? now + flushMs
      : Math.min(deadline, state.pendingBytes >= MAX_WAITING_BYTES ? quiet : Infinity);
    if (state.timer) {
      if (state.timerDue <= due) return;
      clearTimeout(state.timer);
    }
    state.timerDue = due;
    state.timer = setTimeout(() => {
      state.timer = undefined;
      const at = Date.now();
      if (mayWait(state) && at < deadline) {
        const small = state.pendingBytes < MAX_WAITING_BYTES;
        if (!state.coalescing && state.startedIdle && small) state.coalescing = "held";
        if (state.coalescing && (small || (state.lastActivity ?? 0) + flushMs > at)) {
          schedule(state);
          return;
        }
      }
      void flush(state).catch(() => undefined);
    }, Math.max(0, due - now));
  }
  function publishSpanBatches(state: WriterState, batch: PendingAppend[], offset: number): number {
    const publish = state.onSpanBatchesPublished;
    if (!publish) return 0;
    const spans: { offset: number; bytes: Buffer }[] = [];
    let spanBytes = 0;
    for (const item of batch) {
      if (item.hasSpanEvents) {
        spans.push({ offset, bytes: item.bytes });
        spanBytes += item.bytes.length;
      }
      offset += item.bytes.length;
    }
    if (!spans.length) return 0;
    state.publishingSpanBytes += spanBytes;
    const finishIdle = beginIdleTrackedWork();
    const publishing = (state.publishingSpanBatches ?? Promise.resolve())
      .then(() => publish(spans.map(({ offset, bytes }) => {
        const { ts, spanEvents } = JSON.parse(bytes.toString("utf8")) as Pick<RunLogPublishedSpanBatch, "ts" | "spanEvents">;
        return { offset, length: bytes.length, count: spanEvents.length, ts, spanEvents };
      })))
      .catch(() => { process.emitWarning("Run log span batch publication callback failed."); })
      .finally(() => {
        state.publishingSpanBytes -= spanBytes;
        state.pendingBytes -= spanBytes;
        totalPendingBytes -= spanBytes;
        if (state.publishingSpanBatches === publishing) state.publishingSpanBatches = undefined;
        capacityChanged();
        finishIdle();
      });
    state.publishingSpanBatches = publishing;
    return spanBytes;
  }
  async function flush(state: WriterState): Promise<void> {
    if (state.timer) {
      clearTimeout(state.timer);
      state.timer = undefined;
    }
    if (state.flushing) {
      await state.flushing;
      return flush(state);
    }
    if (state.failure) throw state.failure;
    if (!state.pending.length) return;
    const batch = state.pending.splice(0);
    state.waitingSince = undefined;
    state.shortPending = false;
    state.releasePending = false;
    const bytes = Buffer.concat(batch.map((p) => p.bytes));
    const offset = state.writer.head.end;
    state.flushing = (async () => {
      let release: (() => void) | undefined;
      let published = false;
      try {
        release = await acquireObjectJournalUpload(publicationSignal(state));
        state.writer = await state.journal.append(
          state.writer,
          bytes,
          publicationSignal(state),
          batch.reduce(
            (cursor, item) => Math.max(cursor, item.sequence),
            state.writer.head.sequence,
          ),
          batch.reduce(
            (cursor, item) => Math.max(cursor, item.sourceCursor),
            state.writer.head.sourceCursor,
          ),
        );
        if (state.sourcePrefixVerified) {
          try {
            state.writer = await state.journal.recordVerifiedSourcePrefix(
              state.writer, state.writer.head.sourceCursor, publicationSignal(state),
            );
          } catch (error) {
            if (!(error instanceof ObjectJournalSourcePrefixProofUnavailableError)) throw error;
            // The byte/index/head append is already committed. Lose only the
            // optional provenance optimization; later appends remain deliverable.
            state.writer = error.writer;
            state.sourcePrefixVerified = false;
            state.coverageEligible = false;
          }
        }
        published = true;
        for (const item of batch) item.resolve(item.bytes.length);
      } catch (error) {
        state.failure = error;
        const waiting = state.pending.splice(0);
        const waitingBytes = waiting.reduce((sum, item) => sum + item.bytes.length, 0);
        state.pendingBytes -= waitingBytes;
        totalPendingBytes -= waitingBytes;
        for (const item of [...batch, ...waiting]) item.reject(error);
        throw error;
      } finally {
        release?.();
        const spanBytes = published ? publishSpanBatches(state, batch, offset) : 0;
        state.pendingBytes -= bytes.length - spanBytes;
        totalPendingBytes -= bytes.length - spanBytes;
        capacityChanged();
        state.flushing = undefined;
        // The regular writer also starts a new short interval *after* the upload.
        state.lastActivity = Date.now();
        schedule(state);
      }
    })();
    await state.flushing;
  }
  async function enqueue(handle: RunLogHandle, event: Parameters<RunLogStore["append"]>[1]) {
    const state = writers.get(handle);
    if (!state || state.closed) throw new Error("Object run log writer is closed");
    const admission = admit(state, handle, event);
    state.admitting.add(admission);
    try { return await admission; }
    finally { state.admitting.delete(admission); }
  }
  async function admit(state: WriterState, handle: RunLogHandle, event: Parameters<RunLogStore["append"]>[1]) {
    state.signal?.throwIfAborted();
    if (state.failure) throw state.failure;
    const { spanEvents } = event;
    if (spanEvents !== undefined) {
      if (typeof state.onSpanBatchesPublished !== "function")
        throw new Error("Object run log span batches require a publication callback");
      if (event.stream !== "system" || event.chunk !== "" || !Array.isArray(spanEvents) || !spanEvents.length)
        throw new Error("Invalid object run log span batch");
    }
    const bytes = Buffer.from(
      `${JSON.stringify({
        ts: event.ts,
        attemptId: handle.attemptId,
        stream: event.stream,
        chunk: event.chunk,
        ...(event.seq === undefined ? {} : { seq: event.seq }),
        ...(spanEvents === undefined ? {} : { spanEvents: [...spanEvents] }),
      })}\n`,
    );
    if (bytes.length > MAX_PENDING_BYTES)
      throw new Error("Object run log record exceeds pending-byte limit");
    let waiting = false;
    try {
      while (
        state.pendingBytes + bytes.length > MAX_PENDING_BYTES ||
        totalPendingBytes + bytes.length > MAX_PROCESS_BYTES
      ) {
        if (state.failure) throw state.failure;
        if (!waiting) {
          if (admissions >= 32 || admissionBytes + bytes.length > MAX_PENDING_BYTES)
            throw new Error("Object run log admission capacity exceeded");
          waiting = true;
          admissions++;
          admissionBytes += bytes.length;
        }
        for (const writer of writers.values())
          if (writer.pending.length) void flush(writer).catch(() => undefined);
        await new Promise<void>((resolve, reject) => {
          const wake = () => {
            state.signal?.removeEventListener("abort", abort);
            resolve();
          };
          const abort = () => {
            capacityWaiters.delete(wake);
            reject(state.signal!.reason);
          };
          state.signal?.addEventListener("abort", abort, { once: true });
          capacityWaiters.add(wake);
        });
      }
      state.signal?.throwIfAborted();
      if (state.failure) throw state.failure;
      if (event.preservesSourceCoverage !== true || event.sourceCursor !== undefined &&
        (!Number.isSafeInteger(event.sourceCursor) || event.sourceCursor <= state.admittedSourceCursor)) {
        state.sourcePrefixVerified = false;
        state.coverageEligible = false;
      }
      state.admittedSourceCursor = Math.max(state.admittedSourceCursor, event.sourceCursor ?? 0);
      const now = Date.now();
      // A diagnostic starts a short deadline of its own. Don't let it, or the long
      // deadline after a gap, force a cut through the next burst with a carried prefix.
      const rowBacked = event.kind !== undefined && ROW_BACKED_LOG_KINDS.has(event.kind) && event.sourceCursor !== undefined;
      if (state.coalescing && state.pending.length && !state.flushing && mayWait(state)) {
        const freshBurst = now - state.lastActivity! >= flushMs;
        const nearDeadline = now + flushMs > state.waitingSince! + backgroundFlushMs!;
        // Don't start a third segment for the crossing record: its extra PUTs can
        // consume the append deadline on a slow store. It starts the next batch instead.
        const crossesCut = state.pendingBytes - state.publishingSpanBytes + bytes.length > BACKGROUND_CUT_BYTES;
        if (crossesCut || (state.startedIdle && freshBurst && (!rowBacked || nearDeadline))) {
          void flush(state).catch(() => undefined);
        }
      }
      state.pendingBytes += bytes.length;
      totalPendingBytes += bytes.length;
      if (!state.pending.length) {
        state.startedIdle = !state.flushing;
        // If nothing joined the held batch, it had the same boundary as a regular
        // write. Once it is complete, the two clocks agree again.
        if (state.startedIdle && state.coalescing === "held") state.coalescing = undefined;
      }
      if (state.coalescing === "held") state.coalescing = "joined";
      state.waitingSince ??= now;
      state.lastActivity = now;
      // Don't turn an admission that promised the short clock into a long wait
      // when a watch expires or the pressure subsides.
      const waits = rowBacked && mayWait(state);
      if (!waits) state.shortPending = true;
      const finishIdle = beginIdleTrackedWork();
      const committed = new Promise<number>((resolve, reject) =>
        state.pending.push({
          bytes,
          sourceCursor: event.sourceCursor ?? state.writer.head.sourceCursor,
          sequence: event.seq ?? state.writer.head.sequence,
          hasSpanEvents: spanEvents !== undefined,
          resolve,
          reject,
        }),
      ).finally(finishIdle);
      state.lastAdmitted = committed;
      // Before a short tick is skipped, use exactly the same cuts as the regular writer, uploads included.
      if (!state.coalescing && state.pendingBytes - state.publishingSpanBytes >= segmentBytes) void flush(state).catch(() => undefined);
      else schedule(state);
      // Release already postponed writes on the crossing, not just the writer that
      // crossed it. Fresh batches keep their ordinary short tick under pressure.
      if (backgroundFlushMs !== undefined && totalPendingBytes >= BACKGROUND_HIGH_WATER &&
          totalPendingBytes - bytes.length < BACKGROUND_HIGH_WATER) {
        for (const writer of writers.values()) {
          if (!writer.coalescing || !writer.pending.length) continue;
          writer.releasePending = true;
          schedule(writer);
        }
      }
      return { committed, waits };
    } finally {
      if (waiting) {
        admissions--;
        admissionBytes -= bytes.length;
      }
    }
  }
  return {
    async begin(input) {
      const logRef = `${input.companyId}/${input.agentId}/${input.runId}`;
      const store = journal(logRef);
      const writer = await store.claim({
        assertAuthority: () => options.assertWriterAuthority(input),
        newRun: input.newRun,
        signal: input.signal,
      });
      const sourcePrefixVerified = writer.head.generation > 1 && await store.hasVerifiedSourcePrefix(writer.head, input.signal);
      const handle: RunLogHandle = {
        store: "s3_segments",
        logRef,
        attemptId: randomUUID(),
        initialBytes: writer.head.end,
        initialSequence: writer.head.sequence,
        initialSourceCursor: writer.head.sourceCursor,
        initialSourcePrefixVerified: sourcePrefixVerified,
      };
      const state: WriterState = {
        journal: store,
        writer,
        pending: [],
        pendingBytes: 0,
        timerDue: 0,
        shortPending: false,
        background: input.background,
        publishingSpanBytes: 0,
        onSpanBatchesPublished: input.onSpanBatchesPublished,
        closed: false,
        admitting: new Set(),
        signal: input.signal,
        publishPastAbort: input.publishAdmittedBytesPastAbort === true,
        releaseUploadDemand: trackObjectJournalWriter(),
        sourcePrefixVerified,
        coverageEligible: true,
        admittedSourceCursor: writer.head.sourceCursor,
      };
      writers.set(handle, state);
      if (backgroundFlushMs !== undefined && input.background) {
        handle.earlyLive = true;
        // Somebody starts to watch, or the run is stopped: what is waiting goes out now.
        const writeNow = () => { void flush(state).catch(() => undefined); };
        const unsubscribe = input.background.onWatched(reason => {
          // A watch covers the prefix admitted so far, including an active upload.
          // Waiting for flush itself can hold the marker behind an endless stream.
          const written = Promise.resolve(state.lastAdmitted).then(() => undefined);
          void written.catch(() => undefined);
          writeNow();
          if (reason === "watch") input.onWatchFlush?.(written);
        });
        input.signal?.addEventListener("abort", writeNow, { once: true });
        state.stopWatching = () => { unsubscribe(); input.signal?.removeEventListener("abort", writeNow); };
      }
      return handle;
    },
    enqueue,
    async append(handle, event) {
      return (await enqueue(handle, event)).committed;
    },
    async flush(handle) {
      const state = writers.get(handle);
      if (!state) throw new Error("Object run log writer not found");
      await flush(state);
    },
    async recordVerifiedSourcePrefix(handle, sourceCursor) {
      const state = writers.get(handle);
      if (!state || state.closed) throw new Error("Object run log writer is closed");
      if (!state.coverageEligible) throw new Error("native_log_source_prefix_changed");
      await flush(state);
      if (!state.coverageEligible) throw new Error("native_log_source_prefix_changed");
      // Serialize metadata publication with byte flushes, including diagnostics
      // admitted while the one-time source proof is being recorded.
      state.flushing = (async () => {
        try {
          let proofUnavailable = false;
          try {
            state.writer = await state.journal.recordVerifiedSourcePrefix(state.writer, sourceCursor, state.signal);
          } catch (error) {
            if (!(error instanceof ObjectJournalSourcePrefixProofUnavailableError)) throw error;
            state.writer = error.writer;
            proofUnavailable = true;
          }
          if (!state.coverageEligible) throw new Error("native_log_source_prefix_changed");
          state.sourcePrefixVerified = !proofUnavailable;
          if (proofUnavailable) state.coverageEligible = false;
          state.admittedSourceCursor = Math.max(state.admittedSourceCursor, sourceCursor);
          handle.initialSourcePrefixVerified = state.sourcePrefixVerified;
          handle.initialSourceCursor = sourceCursor;
          handle.initialBytes = state.writer.head.end;
          handle.initialSequence = state.writer.head.sequence;
        } finally {
          state.flushing = undefined;
          state.lastActivity = Date.now();
          schedule(state);
        }
      })();
      await state.flushing;
    },
    async finalize(handle, finalizeOptions) {
      const state = writers.get(handle);
      if (!state) throw new Error("Object run log writer not found");
      state.closed = true;
      capacityChanged();
      try {
        try {
          await flush(state);
          await Promise.allSettled([...state.admitting]);
          await flush(state);
        } finally {
          await state.publishingSpanBatches;
        }
        state.writer = await state.journal.close(state.writer, publicationSignal(state));
        const bytes = state.writer.head.end;
        if (finalizeOptions?.computeDigest === false)
          return { bytes, sha256: null, compressed: false };
        const { attemptId } = handle;
        const excerpts = finalizeOptions?.excerpts;
        const tailStart = Math.max(0, bytes - MAX_RUN_LOG_EXCERPT_READ_BYTES);
        const tail = attemptId && excerpts && (excerpts.stdoutExcerpt || excerpts.stderrExcerpt) && bytes > 0
          ? Buffer.alloc(bytes - tailStart) : undefined;
        let startsAtRecord = tailStart === 0;
        const hash = createHash("sha256");
        for (let start = 0; start < bytes; start += MAX_READ_BYTES) {
          const chunk = await state.journal.readRange(state.writer.head, start, MAX_READ_BYTES, publicationSignal(state));
          hash.update(chunk);
          if (tail) {
            const end = start + chunk.length;
            if (start < tailStart && tailStart <= end) startsAtRecord = chunk[tailStart - start - 1] === 10;
            if (end > tailStart) chunk.copy(tail, Math.max(0, start - tailStart), Math.max(0, tailStart - start));
          }
        }
        const summary: RunLogFinalizeSummary = { bytes, sha256: hash.digest("hex"), compressed: false };
        if (tail && attemptId && excerpts) {
          const boundary = startsAtRecord ? 0 : tail.indexOf(10) + 1;
          if (startsAtRecord || boundary > 0) {
            const aligned = tail.subarray(boundary);
            const projected = isUtf8(aligned) ? projectRunLogExcerpts(aligned.toString("utf8"), attemptId) : null;
            if (projected && projected.stdoutExcerpt === excerpts.stdoutExcerpt && projected.stderrExcerpt === excerpts.stderrExcerpt) {
              summary.excerptRef = {
                attemptId, offset: tailStart + boundary, sha256: createHash("sha256").update(aligned).digest("hex"),
              };
            }
          }
        }
        return summary;
      } catch {
        process.emitWarning(
          "Run log persistence is incomplete; final size and digest are unknown.",
        );
        return { bytes: null, sha256: null, compressed: false };
      } finally {
        state.stopWatching?.();
        writers.delete(handle);
        state.releaseUploadDemand();
      }
    },
    async read(handle, opts = {}) {
      if (handle.store !== "s3_segments" && handle.store !== "s3_archive") throw new Error("Invalid object run log backend");
      const { requireSealedBytes } = opts;
      const store = journal(handle.logRef, opts.priority ?? "interactive"),
        snapshot = await store.head(opts.signal) ?? (requireSealedBytes === undefined ? writers.get(handle)?.writer : undefined);
      if (!snapshot || snapshot.head.deleted ||
          (requireSealedBytes !== undefined && (!snapshot.head.closed || snapshot.head.end !== requireSealedBytes))) {
        throw notFound("Run log not found");
      }
      const offset = Math.max(0, opts.offset ?? 0),
        limit = opts.limitBytes ?? 256_000;
      if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_READ_BYTES)
        throw new Error("Invalid object log read limit");
      const bodyLimit = Math.min(MAX_READ_BYTES, limit + 3);
      // Read the alignment window and the body in one range, so a tail read
      // walks the index once instead of once for each part.
      const lookback = opts.alignStartToRecord && offset > 0
        ? Math.min(offset, ALIGN_FIRST_LOOKBACK_BYTES, MAX_READ_BYTES - bodyLimit)
        : 0;
      const window = await store.readRange(
        snapshot.head,
        offset - lookback,
        lookback + bodyLimit,
        opts.signal,
      );
      const lookbackBytes = window.subarray(0, lookback);
      const fetched = window.subarray(lookback);
      let end = Math.min(limit, fetched.length);
      while (end < fetched.length && (fetched[end]! & 0xc0) === 0x80) end++;
      if (
        end === fetched.length &&
        offset + end < snapshot.head.end &&
        fetched.length === MAX_READ_BYTES
      ) {
        let lead = end - 1;
        while (lead >= 0 && (fetched[lead]! & 0xc0) === 0x80) lead--;
        const first = fetched[lead] ?? 0;
        const width = first >= 0xf0 ? 4 : first >= 0xe0 ? 3 : first >= 0xc0 ? 2 : 1;
        if (end - lead < width) end = lead;
      }
      const bytes = fetched.subarray(0, end);
      const nextOffset =
        offset + bytes.length < snapshot.head.end ? offset + bytes.length : undefined;
      if (!opts.alignStartToRecord || offset === 0 || bytes.length === 0)
        return { content: decodeReadBytes(bytes, requireSealedBytes), nextOffset };
      const parts = [bytes];
      let before = offset;
      if (lookback > 0) {
        const boundary = lookbackBytes.lastIndexOf(10);
        parts.unshift(lookbackBytes.subarray(boundary + 1));
        before = boundary >= 0 ? 0 : offset - lookback;
        if (before > 0 && parts.reduce((n, part) => n + part.length, 0) > MAX_PENDING_BYTES)
          throw new Error("Object log record exceeds read alignment limit");
      }

      while (before > 0) {
        const start = Math.max(0, before - ALIGN_WINDOW_BYTES);
        const prefix = await store.readRange(snapshot.head, start, before - start, opts.signal);
        const boundary = prefix.lastIndexOf(10);
        parts.unshift(prefix.subarray(boundary + 1));
        if (boundary >= 0) break;
        before = start;
        if (parts.reduce((n, part) => n + part.length, 0) > MAX_PENDING_BYTES)
          throw new Error("Object log record exceeds read alignment limit");
      }
      return {
        content: decodeReadBytes(Buffer.concat(parts), requireSealedBytes),
        nextOffset: nextOffset ?? offset + bytes.length,
      };
    },
    async remove(handle, signal) {
      if (handle.store !== "s3_segments" && handle.store !== "s3_archive") throw new Error("Invalid object run log backend");
      await journal(handle.logRef, "background").remove(signal);
    },
    async flushInflightMirrors() {
      await Promise.all([...writers.values()].map(async state => {
        try {
          await flush(state);
        } finally {
          await state.publishingSpanBatches;
        }
      }));
    },
  };
}
