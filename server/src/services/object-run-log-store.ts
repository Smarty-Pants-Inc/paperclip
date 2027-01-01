import { beginIdleTrackedWork } from "./task-admission.js";
import { createHash, randomUUID } from "node:crypto";
import type { StorageProvider } from "../storage/types.js";
import type { RunLogStore, RunLogHandle, RunLogBeginInput } from "./run-log-store.js";
import { isPieceStore, type JournaledRunLogStoreType } from "./run-log-journal-stores.js";
import { createObjectByteJournal, ObjectJournalConflictError, ObjectJournalSourcePrefixProofUnavailableError, acquireObjectJournalUpload, trackObjectJournalWriter,
  type ObjectJournalIOPriority } from "./object-byte-journal.js";
import { createRunLogPieces, type RunLogPiecesOptions } from "./run-log-pieces.js";
import { MAX_RUN_LOG_RECORD_BYTES } from "./run-log-record-limits.js";
import { notFound } from "../errors.js";

const MAX_SEGMENT_BYTES = 1024 * 1024;
const MAX_PENDING_BYTES = MAX_RUN_LOG_RECORD_BYTES;
const MAX_READ_BYTES = 4 * MAX_SEGMENT_BYTES;

// Segments and numbered pieces can be live at once. Charge both forms to the same
// process budget, including calls waiting for admission and asynchronous span publication.
let totalPendingBytes = 0;
let admissionBytes = 0;
let admissions = 0;
const capacityWaiters = new Set<() => void>();
const flushPending = new Map<RunLogHandle, () => void>();
function capacityChanged() {
  for (const wake of capacityWaiters) wake();
  capacityWaiters.clear();
}

const ALIGN_WINDOW_BYTES = 32_000;
// Most records are short, so the first alignment window rides along with the
// body read. Longer records continue with ALIGN_WINDOW_BYTES windows.
const ALIGN_FIRST_LOOKBACK_BYTES = 4096;
interface BatchingOptions {
  flushMs?: number;
  segmentBytes?: number;

  assertWriterAuthority: (input: RunLogBeginInput) => Promise<void>;
}
export interface ObjectRunLogStoreOptions extends BatchingOptions {
  provider: StorageProvider;
  keyPrefix: string;
}

interface JournalHead {
  generation: number;
  end: number;
  sequence: number;
  sourceCursor: number;
  closed: boolean;
  deleted: boolean;
  firstClaim?: () => Promise<never>;
  mayHaveLostLines?: boolean;
}
/** One run's log as the object store holds it. `object-byte-journal.ts` and `run-log-pieces.ts` are the two forms. */
interface RunLogJournal<Head extends JournalHead, Writer extends { head: Head }> {
  head(signal?: AbortSignal, recordedEnd?: number): Promise<Writer | null>;
  claim(input: { assertAuthority: () => Promise<void>; newRun?: boolean; signal?: AbortSignal }): Promise<Writer>;
  append(writer: Writer, bytes: Buffer, signal?: AbortSignal, sequence?: number, sourceCursor?: number): Promise<Writer>;
  close(writer: Writer, signal?: AbortSignal): Promise<Writer>;
  readRange(snapshot: Head, start: number, limit: number, signal?: AbortSignal): Promise<Buffer>;
  isFinalized?(signal?: AbortSignal): Promise<false | { bytes: number; sha256?: string }>;
  hasVerifiedSourcePrefix(snapshot: Head, signal?: AbortSignal): Promise<boolean>;
  recordVerifiedSourcePrefix(writer: Writer, sourceCursor: number, signal?: AbortSignal, onHeadPublished?: (writer: Writer) => void): Promise<Writer>;
  remove(signal?: AbortSignal): Promise<void>;
}
interface JournalForm<Head extends JournalHead, Writer extends { head: Head }> {
  store: JournaledRunLogStoreType;
  /** The stores this form can read. */
  reads: readonly RunLogHandle["store"][];
  journal(logRef: string, readPriority?: ObjectJournalIOPriority, opened?: RunLogBeginInput): RunLogJournal<Head, Writer>;
}
interface PendingAppend {
  bytes: Buffer;
  sequence: number;
  sourceCursor: number;
  resolve: (bytes: number) => void;
  reject: (error: unknown) => void;
}
interface WriterState<Head extends JournalHead, Writer extends { head: Head }> {
  journal: RunLogJournal<Head, Writer>;
  writer: Writer;
  claimed?: Head;
  pending: PendingAppend[];
  pendingBytes: number;
  timer?: NodeJS.Timeout;
  flushing?: Promise<void>;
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

const LOG_REF = /^[a-zA-Z0-9._-]+\/[a-zA-Z0-9._-]+\/[a-zA-Z0-9._-]+$/;

export function createObjectRunLogStore(options: ObjectRunLogStoreOptions): RunLogStore {
  return createJournalRunLogStore(options, {
    store: "s3_segments",
    reads: ["s3_segments", "s3_archive"],
    journal: (logRef, readPriority) => createObjectByteJournal({
      provider: options.provider,
      prefix: `${options.keyPrefix}/segments-v1/${logRef}`,
      readPriority,
    }),
  });
}

/** Run logs as numbered pieces. The reference in the run's row names the agent as before; the objects' names do not. */
export function createPieceRunLogStore(options: BatchingOptions & RunLogPiecesOptions): RunLogStore {
  return createJournalRunLogStore(options, {
    store: options.store,
    reads: [options.store],
    journal: (logRef, readPriority, opened) => {
      const [companyId, agentId, runId] = logRef.split("/") as [string, string, string];
      return createRunLogPieces({ ...options, companyId, runId, readPriority, check: opened?.assertWriterAuthority, settled: opened?.settled, recordedBytes: opened?.recordedBytes,
        owner: { agentId, issueId: opened?.issueId ?? null, sessionId: opened?.sessionId ?? null } });
    },
  });
}

function createJournalRunLogStore<Head extends JournalHead, Writer extends { head: Head }>(
  options: BatchingOptions, form: JournalForm<Head, Writer>,
): RunLogStore {
  type State = WriterState<Head, Writer>;
  const flushMs = options.flushMs ?? 1000;
  const segmentBytes = options.segmentBytes ?? MAX_SEGMENT_BYTES;
  // Per handle: the execution that owns it opts in (RunLogBeginInput.publishAdmittedBytesPastAbort); a repair keeps upstream's cancellation.
  const publicationSignal = (state: { signal?: AbortSignal; publishPastAbort?: boolean }) => state.publishPastAbort ? undefined : state.signal;
  if (
    !Number.isSafeInteger(flushMs) ||
    flushMs < 1 ||
    flushMs > 30_000 ||
    !Number.isSafeInteger(segmentBytes) ||
    segmentBytes < 1024 ||
    segmentBytes > MAX_SEGMENT_BYTES
  )
    throw new Error("Invalid object log batching limits");
  const writers = new Map<RunLogHandle, State>();
  function journal(logRef: string, readPriority?: ObjectJournalIOPriority, opened?: RunLogBeginInput) {
    if (!LOG_REF.test(logRef)) throw new Error("Invalid object log reference");
    return form.journal(logRef, readPriority, opened);
  }
  function schedule(state: State) {
    if (state.closed || state.failure || state.timer || state.flushing || !state.pending.length)
      return;
    state.timer = setTimeout(() => {
      state.timer = undefined;
      void flush(state).catch(() => undefined);
    }, flushMs);
  }
  /**
   * Only another writer owning the journal, a stored proof that differs from this log's, or the writer's own caller
   * revoking it (its signal, where it governs publication) fails the writer over a proof.
   */
  const proofFailureIsFatal = (error: unknown, signal: AbortSignal | undefined) => error instanceof ObjectJournalConflictError
    || (error instanceof Error && error.message === "object_journal_source_prefix_proof_invalid") || signal?.aborted === true;
  /**
   * The proof recorded after a committed batch only spares the next writer of the run a full re-read of its log. One that
   * cannot be recorded (a hung head read, a refused proof write) costs the proof for the rest of this handle, never the
   * committed batch, the bytes queued behind it or later output.
   */
  async function recordProofAfterCommit(state: State) {
    const signal = publicationSignal(state);
    try {
      state.writer = await state.journal.recordVerifiedSourcePrefix(state.writer, state.writer.head.sourceCursor, signal);
    } catch (error) {
      if (proofFailureIsFatal(error, signal)) throw error;
      if (error instanceof ObjectJournalSourcePrefixProofUnavailableError) state.writer = error.writer;
      state.sourcePrefixVerified = false;
      state.coverageEligible = false;
    }
  }
  async function flush(state: State): Promise<void> {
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
    const bytes = Buffer.concat(batch.map((p) => p.bytes));
    state.flushing = (async () => {
      let release: (() => void) | undefined;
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
        if (state.sourcePrefixVerified) await recordProofAfterCommit(state);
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
        state.pendingBytes -= bytes.length;
        totalPendingBytes -= bytes.length;
        capacityChanged();
        state.flushing = undefined;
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
  async function admit(state: State, handle: RunLogHandle, event: Parameters<RunLogStore["append"]>[1]) {
    state.signal?.throwIfAborted();
    if (state.failure) throw state.failure;
    const bytes = Buffer.from(
      `${JSON.stringify({
        ts: event.ts,
        attemptId: handle.attemptId,
        stream: event.stream,
        chunk: event.chunk,
        ...(event.seq === undefined ? {} : { seq: event.seq }),
      })}\n`,
    );
    if (bytes.length > MAX_PENDING_BYTES)
      throw new Error("Object run log record exceeds pending-byte limit");
    let waiting = false;
    try {
      while (
        state.pendingBytes + bytes.length > MAX_PENDING_BYTES ||
        totalPendingBytes + bytes.length > 64 * MAX_SEGMENT_BYTES
      ) {
        if (state.failure) throw state.failure;
        if (!waiting) {
          if (admissions >= 32 || admissionBytes + bytes.length > MAX_PENDING_BYTES)
            throw new Error("Object run log admission capacity exceeded");
          waiting = true;
          admissions++;
          admissionBytes += bytes.length;
        }
        for (const request of flushPending.values()) request();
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
      state.pendingBytes += bytes.length;
      totalPendingBytes += bytes.length;
      const finishIdle = beginIdleTrackedWork();
      const committed = new Promise<number>((resolve, reject) =>
        state.pending.push({
          bytes,
          sourceCursor: event.sourceCursor ?? state.writer.head.sourceCursor,
          sequence: event.seq ?? state.writer.head.sequence,
          resolve,
          reject,
        }),
      ).finally(finishIdle);
      if (state.pendingBytes >= segmentBytes) void flush(state).catch(() => undefined);
      else schedule(state);
      return { committed };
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
      const store = journal(logRef, undefined, input);
      const writer = await store.claim({
        assertAuthority: () => options.assertWriterAuthority(input),
        newRun: isPieceStore(form.store) && input.previousStore ? false : input.newRun,
        signal: input.signal,
      });
      const sourcePrefixVerified = writer.head.generation > 1 && await store.hasVerifiedSourcePrefix(writer.head, input.signal);
      const handle: RunLogHandle = {
        store: form.store,
        ...(isPieceStore(form.store) && { firstClaim: writer.head.firstClaim, mayHaveLostLines: writer.head.mayHaveLostLines }),
        logRef,
        attemptId: randomUUID(),
        initialBytes: writer.head.end,
        initialSequence: writer.head.sequence,
        initialSourceCursor: writer.head.sourceCursor,
        initialSourcePrefixVerified: sourcePrefixVerified,
      };
      const state: State = {
        journal: store,
        writer,
        claimed: isPieceStore(form.store) ? writer.head : undefined,
        pending: [],
        pendingBytes: 0,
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
      flushPending.set(handle, () => {
        if (state.pending.length) void flush(state).catch(() => undefined);
      });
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
      // Ours: a flush can start again while the one above settles (its timer, or admission pressure). Wait for each, so this
      // head write never runs beside a byte flush on the same head; nothing below awaits before it takes the flush slot.
      while (state.flushing) await state.flushing.catch(() => undefined);
      if (state.failure) throw state.failure;
      if (!state.coverageEligible) throw new Error("native_log_source_prefix_changed");
      // Serialize metadata publication with byte flushes, including diagnostics
      // admitted while the one-time source proof is being recorded. A failure
      // here is the caller's alone: flushes waiting behind it still publish.
      let failure: { error: unknown } | undefined;
      state.flushing = (async () => {
        try {
          let proofUnavailable = false;
          try {
            // The cursor's head write is this writer's own: its new head is kept even when the proof after it fails.
            state.writer = await state.journal.recordVerifiedSourcePrefix(state.writer, sourceCursor, state.signal,
              (published) => { state.writer = published; });
          } catch (error) {
            if (proofFailureIsFatal(error, state.signal)) throw error;
            if (error instanceof ObjectJournalSourcePrefixProofUnavailableError) state.writer = error.writer;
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
        } catch (error) {
          failure = { error };
        } finally {
          state.flushing = undefined;
          schedule(state);
        }
      })();
      await state.flushing;
      if (failure) throw failure.error;
    },
    async finalize(handle, finalizeOptions) {
      const state = writers.get(handle);
      if (!state) throw new Error("Object run log writer not found");
      state.closed = true;
      capacityChanged();
      try {
        await flush(state);
        await Promise.allSettled([...state.admitting]);
        await flush(state);
        if (finalizeOptions?.leaveOpen) return { bytes: null, sha256: null, compressed: false };
        state.writer = await state.journal.close(state.writer, publicationSignal(state));
        if (isPieceStore(handle.store)) handle.finalSourceCursor = state.writer.head.sourceCursor;
        if (finalizeOptions?.computeDigest === false)
          return { bytes: state.writer.head.end, sha256: null, compressed: false };
        const hash = createHash("sha256");
        for (let start = 0; start < state.writer.head.end; start += MAX_READ_BYTES) {
          hash.update(
            await state.journal.readRange(state.writer.head, start, MAX_READ_BYTES, publicationSignal(state)),
          );
        }
        return { bytes: state.writer.head.end, sha256: hash.digest("hex"), compressed: false };
      } catch {
        process.emitWarning(
          "Run log persistence is incomplete; final size and digest are unknown.",
        );
        return { bytes: null, sha256: null, compressed: false };
      } finally {
        flushPending.delete(handle);
        writers.delete(handle);
        state.releaseUploadDemand();
      }
    },
    async isFinalized(handle, signal) {
      return journal(handle.logRef, "interactive").isFinalized?.(signal) ?? false;
    },
    async closedSourceCursor(handle, bytes, signal) {
      const head = (await journal(handle.logRef, "interactive").head(signal, bytes))?.head;
      return head?.closed && !head.deleted && head.end === bytes ? head.sourceCursor : null;
    },
    async read(handle, opts = {}) {
      if (!form.reads.includes(handle.store)) throw new Error("Invalid object run log backend");
      const store = journal(handle.logRef, opts.priority ?? "interactive");
      // Prefix comparison is tied to this claim. Concurrent diagnostics can advance the live tail.
      const claimed = opts.priority === "background" && isPieceStore(form.store) ? writers.get(handle)?.claimed : undefined;
      const snapshot = claimed ? { head: claimed } : await store.head(opts.signal, opts.recordedBytes) ?? writers.get(handle)?.writer;
      if (!snapshot || snapshot.head.deleted) throw notFound("Run log not found");
      const loss = snapshot.head.mayHaveLostLines ? { mayHaveLostLines: true } : {};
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
        return { ...loss, content: bytes.toString("utf8"), nextOffset };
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
        ...loss, content: Buffer.concat(parts).toString("utf8"),
        nextOffset: nextOffset ?? offset + bytes.length,
      };
    },
    async remove(handle, signal) {
      if (!form.reads.includes(handle.store)) throw new Error("Invalid object run log backend");
      await journal(handle.logRef, "background").remove(signal);
    },
    async flushInflightMirrors() {
      await Promise.all([...writers.values()].map(flush));
    },
  };
}
