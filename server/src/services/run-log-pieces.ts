import { createHash, randomUUID } from "node:crypto";
import { z } from "zod";
import { HttpError } from "../errors.js";
import { withS3FailureDiagnostics } from "../storage/s3-failure.js";
import { matchesLogStore, type PieceStore } from "./run-log-journal-stores.js";
import type { WriterAuthority } from "./heartbeat/run-log-authority.js";
import { retryThroughStorageOutage, runSharedStorageWork } from "../storage/storage-unavailable.js";
import type { StorageProvider } from "../storage/types.js";
import {
  cachedObject, cacheObject, concurrencyLimit, isMissingObject, isObjectPreconditionFailure, objectIO, ObjectJournalConflictError,
  providerCacheScope, READ_RANGE_CONCURRENCY, readObjectBytes, retryObjectOperation, untilAborted, type ObjectJournalIOPriority,
} from "./object-byte-journal.js";

/*
 * A run log as numbered pieces (`log_store` = `s3_logs_v2:<name>`). Each write is one object:
 *
 *   <prefix>/logs-v2/store.json                          operator's store mark; piece 1 identifies the log
 *   <prefix>/pieces-v2/<company>/<run>/n-0000000042      one piece: a line of JSON (`pieceSchema`), then the log's lines, never half a one
 *
 * - The store refuses a name that is taken (`If-None-Match: *`). That alone keeps a second writer out: a writer that finds another's piece
 *   at its next number stops for good and never tries a higher one. Nothing is overwritten and nothing is deleted, so no number becomes
 *   free again, also in a bucket that keeps versions.
 * - A server that takes a log over writes a `claim` at the next number before it adds a line. A log is closed when its last piece is a
 *   `close` or `final`. A repair adds a claim, the lines and a new close. A final piece or a `.closed.json` ends repairs.
 * - Every piece holds the SHA-256 of its lines and of the whole piece before it. A number that is missing below the end is an error. It
 *   never means that the log ends there.
 * - Unknown fields in a piece are ignored, so that a later release can add some. An unknown form or kind is an error.
 */
export const RUN_LOG_PIECE_FORM = "paperclip.run-log-piece.v1";


/** One batch is always one piece. A batch holds at most the bytes that a run log may have waiting. */
const MAX_LINES_BYTES = 8 * 1024 * 1024;
const MAX_HEAD_BYTES = 64 * 1024;
const MAX_READ_BYTES = 4 * 1024 * 1024;
/** `earlierPieces` works on 32-bit numbers. */
const MAX_NUMBER = 2 ** 31 - 1;
const WRITE_TIMEOUT_MS = 15_000;
const SUM_FIELD = Buffer.from('"headSha256":"');
const SUM_END = Buffer.from('"}');
const SUM_LENGTH = 64 + SUM_END.length;
const READER_LIST_TIMEOUT_MS = 60_000;
/** A reader that knows an earlier end asks for this many next numbers, then lists. */
const NEXT_PIECES_BEFORE_LIST = 8;
const REMEMBERED_LOGS = 512;
const LIST_INTERVAL_MS = 60_000;

const count = z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER);
const pieceNumber = z.number().int().positive().max(MAX_NUMBER);
const digest = z.string().regex(/^[a-f0-9]{64}$/);
const ownerSchema = z.object({ agentId: z.string(), issueId: z.string().nullable(), sessionId: z.string().nullable() });
const pieceSchema = z.object({
  form: z.literal(RUN_LOG_PIECE_FORM),
  companyId: z.string(),
  runId: z.string(),
  number: pieceNumber,
  kind: z.enum(["claim", "lines", "close", "final"]),
  writer: z.string().uuid(),
  /** Raised by one with every claim. */
  generation: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  /** The log's bytes before this piece, and with it. */
  start: count,
  end: count,
  /** The number of this piece's first line in the log, from 1, and how many lines it holds. */
  firstLine: count,
  lines: count,
  /** The last output number, and the number of the last event row, in the log up to here. */
  sequence: count,
  sourceCursor: count,
  sha256: digest,
  previous: digest.nullable(),
  /** Earlier pieces with the log's bytes up to their end. At most one for each doubling, so that a reader finds any byte in few steps. */
  earlier: z.array(z.tuple([pieceNumber, count])).max(32),
  /** Only in the first piece. */
  owner: ownerSchema.optional(),
  mayHaveLostLines: z.literal(true).optional(),
  logSha256: digest.optional(),
});
type PieceHead = z.infer<typeof pieceSchema>;
interface Piece { head: PieceHead; lines: Buffer; digest: string }
/** What the next piece, and a reader, need to know of the last one. */
type LastPiece = Pick<Piece, "head" | "digest">;


export interface PieceLogHead {
  generation: number;
  end: number;
  sequence: number;
  sourceCursor: number;
  closed: boolean;
  mayHaveLostLines?: boolean;
  firstClaim?: () => Promise<never>;
  deleted: false;
  last: LastPiece;
}
export interface PieceLogWriter { head: PieceLogHead; owner: string }

/** No server deletes a log in this form. */
export class RunLogKeptError extends Error {
  readonly code = "run_log_kept_for_good";
  constructor() { super("run_log_kept_for_good"); }
}

const sha256 = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
const NO_LINES = Buffer.alloc(0);
export class RunLogPieceError extends HttpError {
  constructor(readonly code: string, readonly finished?: { bytes: number; sha256?: string }) {
    super(409, code, { code });
  }
}
const integrity = (what: string) => new RunLogPieceError(`run_log_piece_${what}`);

function countLines(bytes: Buffer) {
  let lines = 0;
  for (let at = bytes.indexOf(10); at !== -1; at = bytes.indexOf(10, at + 1)) lines++;
  return lines;
}

/**
 * The pieces that the piece after `last` points to: `last`, then its number with the lowest set bit cleared, again and again. All of them
 * but `last` stand in `last.earlier` already.
 */
function earlierPieces(last: PieceHead): PieceHead["earlier"] {
  const earlier: PieceHead["earlier"] = [[last.number, last.end]];
  let next = last.number & (last.number - 1);
  for (const entry of last.earlier) {
    if (entry[0] !== next) continue;
    earlier.push(entry);
    next &= next - 1;
  }
  // Keep the midpoint of that first power-of-two block across its boundary.
  // This saves a hop just after 4096, including the tail-link and next-number reads.
  const midpoint = 2 ** (30 - Math.clz32(last.number));
  const half = last.earlier.find(([n]) => n === midpoint);
  if (half) earlier.push(half);
  return earlier;
}

const marked = new WeakSet<StorageProvider>();
// Keep just a number per log after its larger tail metadata is evicted.
const observed = new WeakMap<StorageProvider, Map<string, number>>();
const remembered = new WeakMap<StorageProvider, Map<string, LastPiece>>();
// Independent of tail eviction. Readers in this process share a check while it runs, then its count or its proof of a gap.
// Writers never use these results to decide which number is free.
const readerLists = new Map<string, { work: Promise<number>; expires: number }>();

// A store that ignores `If-None-Match: *` would let two writers replace each other's pieces. The test object has a fixed name outside the
// folders of the logs and stays, because the store may refuse every delete.
const refusingProviders = new WeakMap<StorageProvider, Promise<void>>();
function requireRefusedNames(provider: StorageProvider, keyPrefix: string, signal?: AbortSignal) {
  let work = refusingProviders.get(provider);
  if (!work) {
    work = runSharedStorageWork(async () => {
      const probeSignal = AbortSignal.timeout(WRITE_TIMEOUT_MS);
      const body = Buffer.from("paperclip-conditional-probe-v2");
      const accepted = () => retryObjectOperation(() => provider.putObjectConditional!({
        objectKey: `${keyPrefix}/conditional-probe-v2`, body, contentLength: body.length, contentType: "text/plain",
        ifNoneMatch: "*", signal: probeSignal,
      }), probeSignal).then(() => true, (error: unknown) => {
        if (isObjectPreconditionFailure(error)) return false;
        throw error;
      });
      if (await accepted() && await accepted()) throw new Error("Object storage does not enforce conditional publication");
    });
    refusingProviders.set(provider, work);
    work.catch(() => { refusingProviders.delete(provider); });
  }
  return untilAborted(work, signal);
}

export interface RunLogPiecesOptions {
  /** Holds the mark, the pieces, and any final marker. */
  provider: StorageProvider;
  keyPrefix: string;
  store: PieceStore;
  mark: { name: string; address: string; bucket: string; digits: string };
}

export function createRunLogPieces(options: RunLogPiecesOptions & {
  companyId: string;
  runId: string;
  owner: z.infer<typeof ownerSchema>;
  readPriority?: ObjectJournalIOPriority;
  /** True only for a repair of an ended run. */
  settled?: boolean;
  recordedBytes?: number;
  check?: WriterAuthority;
}) {
  const { provider, companyId, runId } = options;
  const priority = options.readPriority ?? "background";
  const keyPrefix = options.keyPrefix.replace(/\/+$/, "");
  if (![companyId, runId, ...keyPrefix.split("/")].every(part => /^[a-zA-Z0-9._-]+$/.test(part))) throw new Error("Invalid object log reference");

  const closedKey = `${keyPrefix}/logs-v2/${companyId}/${runId}.closed.json`;
  const piecesPrefix = `${keyPrefix}/pieces-v2/${companyId}/${runId}/n-`;
  const pieceKey = (number: number) => `${piecesPrefix}${String(number).padStart(10, "0")}`;

  let logs = remembered.get(provider);
  if (!logs) remembered.set(provider, logs = new Map());
  const memory = logs;
  let numbers = observed.get(provider);
  if (!numbers) observed.set(provider, numbers = new Map());
  const seen = numbers;
  const floorNumber = () => seen.get(piecesPrefix) ?? 0;
  function remember(last: LastPiece) {
    const known = memory.get(piecesPrefix);
    if (known && known.head.number >= last.head.number) {
      if (known.head.number === last.head.number && known.digest !== last.digest) throw integrity("damaged");
      return;
    }
    if (last.head.number < floorNumber()) return;
    seen.set(piecesPrefix, last.head.number);
    memory.set(piecesPrefix, { head: last.head, digest: last.digest });
    if (memory.size > REMEMBERED_LOGS) memory.delete(memory.keys().next().value!);
  }
  const within = (signal?: AbortSignal) => signal
    ? AbortSignal.any([signal, AbortSignal.timeout(WRITE_TIMEOUT_MS)]) : AbortSignal.timeout(WRITE_TIMEOUT_MS);

  /** A lost reply is settled by the bytes at that very number. Only other bytes are returned. */
  async function create(target: StorageProvider, objectKey: string, body: Buffer, contentType: string, signal: AbortSignal) {
    try {
      // A 409 says nothing about the name. The same bytes go to the same name again.
      await retryObjectOperation(() => objectIO(() => target.putObjectConditional!({
        objectKey, body, contentLength: body.length, contentType, ifNoneMatch: "*", storeSha256: sha256(body), signal,
      }), "background", signal), signal);
      return null;
    } catch (error) {
      if (signal.aborted) throw error;
      let stored: Buffer;
      try { stored = (await readObjectBytes(target, objectKey, MAX_LINES_BYTES + MAX_HEAD_BYTES, "background", signal)).bytes; }
      // A taken name is no failure of the store. Then the failed read is what the caller can wait out.
      catch (readError) { throw isObjectPreconditionFailure(error) ? readError : error; }
      return stored.equals(body) ? null : stored;
    }
  }

  async function verifyStore(signal?: AbortSignal) {
    if (marked.has(provider)) return;
    let bytes: Buffer;
    try { ({ bytes } = await readObjectBytes(provider, `${keyPrefix}/logs-v2/store.json`, MAX_HEAD_BYTES, priority, signal)); }
    catch (error) { if (isMissingObject(error)) throw integrity("store"); throw error; }
    try {
      const mark = JSON.parse(bytes.toString("utf8"));
      if (mark.form !== "paperclip.run-log-store.v1" || Object.entries(options.mark).some(([key, value]) => mark[key] !== value))
        throw integrity("store");
    } catch { throw integrity("store"); }
    marked.add(provider);
  }

  /** Only before reopening. The contents belong to a later release; presence alone is conclusive. */
  async function hasMarker(signal?: AbortSignal) {
    const result = await objectIO(() => retryObjectOperation(() => provider.headObject({
      objectKey: closedKey, signal: within(signal),
    }), signal), priority, signal);
    return result.exists;
  }


  function parse(bytes: Buffer, number: number): Piece {
    const split = bytes.indexOf(10);
    if (split < 1 || split > MAX_HEAD_BYTES) throw integrity("invalid");
    const prefix = bytes.subarray(0, split - SUM_LENGTH);
    if (split <= SUM_LENGTH || !prefix.subarray(-SUM_FIELD.length).equals(SUM_FIELD) ||
        !bytes.subarray(split - SUM_END.length, split).equals(SUM_END) ||
        bytes.toString("utf8", split - SUM_LENGTH, split - SUM_END.length) !== sha256(prefix)) throw integrity("damaged");
    const head = pieceSchema.parse(JSON.parse(bytes.subarray(0, split).toString("utf8")));
    const lines = bytes.subarray(split + 1);
    if (head.companyId !== companyId || head.runId !== runId || head.number !== number) throw integrity("of_another_log");
    if (lines.length !== head.end - head.start || (head.kind === "lines") !== (lines.length > 0) || sha256(lines) !== head.sha256 ||
        (lines.length > 0 && lines.at(-1) !== 10) || head.lines !== countLines(lines) ||
        (head.previous === null) !== (number === 1) ||
        (head.kind === "final" && !head.logSha256) ||
        (number === 1 && (!head.owner || head.owner.agentId !== options.owner.agentId || head.kind !== "claim" || head.start !== 0 || head.firstLine !== 1))) throw integrity("damaged");
    return { head, lines, digest: sha256(bytes) };
  }
  /** Null: the store has no piece of this number. */
  async function find(number: number, signal?: AbortSignal, fresh = false): Promise<Piece | null> {
    const target = provider, key = pieceKey(number), cacheKey = `${providerCacheScope(target)}${key}`;
    const cached = !fresh && cachedObject(cacheKey);
    if (cached) return parse(cached, number);
    let bytes: Buffer;
    try { ({ bytes } = await readObjectBytes(target, key, MAX_LINES_BYTES + MAX_HEAD_BYTES, priority, signal)); }
    catch (error) { if (isMissingObject(error)) return null; throw error; }
    const piece = parse(bytes, number);
    cacheObject(cacheKey, bytes);
    return piece;
  }
  async function load(number: number, signal?: AbortSignal, fresh = false) {
    const piece = await find(number, signal, fresh);
    if (!piece) throw integrity("missing");
    return piece;
  }
  function follows(piece: LastPiece, before: LastPiece) {
    if (before.head.kind === "final" || piece.head.number !== before.head.number + 1 || piece.head.start !== before.head.end || piece.head.previous !== before.digest ||
        piece.head.firstLine !== before.head.firstLine + before.head.lines)
      throw integrity("chain_broken");
  }

  async function linked(number: number, signal?: AbortSignal, fresh = false) {
    const last = await load(number, signal, fresh);
    if (number > 1) follows(last, await load(number - 1, signal, fresh));
    remember(last);
    return last;
  }

  /** How many pieces the store lists. They must be there from the first to the last. */
  async function listed(signal?: AbortSignal) {
    // Compare with knowledge from BEFORE the list: a concurrent append may advance memory while we list.
    const known = floorNumber();
    let last = 0, continuationToken: string | undefined;
    do {
      const page = await objectIO(() => retryObjectOperation(() => {
        const attempt = within(signal);
        // Without this record a storage outage here is not recognized: a start would fail instead of waiting it out.
        return withS3FailureDiagnostics("list_objects", () => provider.listObjects!({
          prefix: piecesPrefix, continuationToken, signal: attempt,
        }), attempt);
      }, signal), priority, signal);
      for (const key of page.keys) if (key !== pieceKey(++last)) throw integrity("missing");
      continuationToken = page.continuationToken;
    } while (continuationToken);
    if (last < known) throw integrity("missing");
    if (last > floorNumber()) seen.set(piecesPrefix, last);
    return last;
  }
  const listKey = providerCacheScope(provider) + piecesPrefix;
  async function readerList(signal?: AbortSignal) {
    const previous = readerLists.get(listKey);
    if (previous && performance.now() < previous.expires) return untilAborted(previous.work, signal);
    const work = runSharedStorageWork(() => listed(AbortSignal.timeout(READER_LIST_TIMEOUT_MS)));
    const entry = { work, expires: performance.now() + LIST_INTERVAL_MS };
    readerLists.set(listKey, entry);
    const forget = () => { if (readerLists.get(listKey) === entry) readerLists.delete(listKey); };
    setTimeout(forget, LIST_INTERVAL_MS).unref();
    work.then(n => { if (!n) forget(); }, error => {
      if (!(error instanceof RunLogPieceError && error.code === "run_log_piece_missing")) forget();
    });
    return untilAborted(work, signal);
  }

  async function findLast(recordedEnd?: number, signal?: AbortSignal): Promise<LastPiece> {
    let last = memory.get(piecesPrefix);
    let checked = false;
    for (let steps = 0; ; steps++) {
      if (last?.head.kind === "final") {
        if (last.head.end < (recordedEnd ?? 0)) throw integrity("missing");
        return last;
      }
      // Discover a cold tail, skip a long run of new pieces, or check a possible hole after a GET miss.
      if (!last || (!checked && steps === NEXT_PIECES_BEFORE_LIST)) {
        const number = await readerList(signal);
        checked = true;
        if (!last && floorNumber() > number) {
          last = await linked(floorNumber(), signal);
          if (last.head.kind === "final") continue;
        }
        if (number > (last?.head.number ?? 0)) {
          last = await linked(number, signal);
          if (last.head.kind === "final") continue;
        }
        if (!last) throw integrity("missing");
      }
      const next = await find(last.head.number + 1, signal);
      if (!next) {
        if (!checked) {
          const number = await readerList(signal);
          if (number > last.head.number) {
            // The missing GET may have raced the write. Read it again before calling this damage.
            const arrived = await load(last.head.number + 1, signal);
            follows(arrived, last);
            last = arrived;
            remember(last);
            checked = true;
            continue;
          }
        }
        if (last.head.end < (recordedEnd ?? 0)) throw integrity("missing");
        return last;
      }
      follows(next, last);
      last = next;
      remember(last);
    }
  }

  const headOf = ({ head, digest: lastDigest }: LastPiece): PieceLogHead => ({
    generation: head.generation, end: head.end, sequence: head.sequence, sourceCursor: head.sourceCursor,
    closed: head.kind === "close" || head.kind === "final", mayHaveLostLines: head.mayHaveLostLines, deleted: false, last: { head, digest: lastDigest },
  });
  async function head(signal?: AbortSignal, recordedEnd?: number): Promise<PieceLogWriter> {
    signal?.throwIfAborted();
    await verifyStore(signal);
    const last = await findLast(recordedEnd, signal);
    return { head: headOf(last), owner: last.head.writer };
  }

  /** Writes the piece after `last`. Returns another writer's piece if its number is taken. */
  async function write(last: LastPiece | null, writer: string, input: {
    kind: PieceHead["kind"]; generation: number; lines?: Buffer; sequence?: number; sourceCursor?: number;
  }, signal: AbortSignal): Promise<{ own: LastPiece } | { taken: Piece }> {
    const lines = input.lines ?? NO_LINES, number = (last?.head.number ?? 0) + 1, start = last?.head.end ?? 0;
    const pieceHead = pieceSchema.parse({
      form: RUN_LOG_PIECE_FORM, companyId, runId, number, kind: input.kind, writer, generation: input.generation, start, end: start + lines.length,
      firstLine: last ? last.head.firstLine + last.head.lines : 1, lines: countLines(lines),
      sequence: input.sequence ?? last?.head.sequence ?? 0, sourceCursor: input.sourceCursor ?? last?.head.sourceCursor ?? 0,
      sha256: sha256(lines), previous: last?.digest ?? null, earlier: last ? earlierPieces(last.head) : [],
      ...(last ? {} : { owner: options.owner }),
      mayHaveLostLines: last?.head.mayHaveLostLines || (options.settled && input.kind === "claim" && last?.head.kind !== "close" ? true : undefined),
    } satisfies PieceHead);
    const prefix = Buffer.from(JSON.stringify(pieceHead).slice(0, -1) + ',"headSha256":"');
    const body = Buffer.concat([prefix, Buffer.from(sha256(prefix) + '"}\n'), lines]);
    const other = await create(provider, pieceKey(number), body, "application/x-ndjson", signal);
    if (other) return { taken: parse(other, number) };
    const own = { head: pieceHead, digest: sha256(body) };
    remember(own);
    return { own };
  }
  async function writeOwn(writer: PieceLogWriter, input: Parameters<typeof write>[2], signal?: AbortSignal) {
    const written = await write(writer.head.last, writer.owner, input, within(signal));
    // Another server has taken the log over. This writer is done, and never tries a higher number.
    if ("taken" in written) {
      follows(written.taken, writer.head.last);
      remember(written.taken);
      throw new ObjectJournalConflictError();
    }
    return written.own;
  }

  async function isFinalized(signal?: AbortSignal) {
    const { head: snapshot } = await head(signal);
    const tail = snapshot.last.head;
    if (tail.kind !== "final" && !await hasMarker(signal)) return false as const;
    return { bytes: tail.end, sha256: tail.logSha256 };
  }
  async function claim(input: { assertAuthority: () => Promise<void>; newRun?: boolean; signal?: AbortSignal }): Promise<PieceLogWriter> {
    const timeout = AbortSignal.timeout(options.settled ? 120_000 : 300_000);
    const signal = input.signal ? AbortSignal.any([input.signal, timeout]) : timeout;
    const writer = randomUUID();
    if (!options.check) throw new Error("run_log_writer_authority_lost");
    const wait = <T>(work: () => Promise<T>) => retryThroughStorageOutage(work, signal);
    for (;;) {
      signal.throwIfAborted();
      let floor = options.recordedBytes ?? 0;
      let bound = !input.newRun;
      await options.check(row => {
        if (row.logStore && !matchesLogStore(options.store, row.logStore)) throw integrity("store");
        bound ||= !!row.logStore;
        floor = Math.max(floor, row.logBytes ?? 0, row.lastOutputBytes ?? 0);
      });
      await wait(() => verifyStore(signal));
      const number = await wait(() => listed(signal));
      const last = number ? await wait(() => linked(number, signal, true)) : null;
      if ((last?.head.end ?? 0) < floor) throw integrity("missing");
      if (!last && bound) throw integrity("missing");
      if (last?.head.kind === "final" || await wait(() => hasMarker(signal)))
        throw new RunLogPieceError("run_log_piece_finalized", last ? { bytes: last.head.end, sha256: last.head.logSha256 } : undefined);
      await wait(() => requireRefusedNames(provider, keyPrefix, signal));
      await options.check(row => {
        if (row.logStore && !matchesLogStore(options.store, row.logStore)) throw integrity("store");
        if (!last && row.logStore) throw integrity("missing");
      });
      const written = await wait(() => write(last, writer, { kind: "claim", generation: (last?.head.generation ?? 0) + 1 }, within(signal)));
      if ("own" in written) {
        const head = headOf(written.own);
        if (!last) head.firstClaim = async () => {
          if (await wait(() => listed(signal)) === 1) throw integrity(`missing:${runId}`);
          throw new ObjectJournalConflictError();
        };
        return { head, owner: writer };
      }
      if (last) follows(written.taken, last);
      remember(written.taken);
      if (last && written.taken.head.kind === "claim") throw new ObjectJournalConflictError();
      // A delayed first claim or the previous writer's final batch won. Start with a fresh row and list.
    }
  }

  async function append(
    writer: PieceLogWriter, bytes: Buffer, signal?: AbortSignal, sequence = writer.head.sequence, sourceCursor = writer.head.sourceCursor,
  ): Promise<PieceLogWriter> {
    if (writer.head.closed) throw new ObjectJournalConflictError();
    if (bytes.length === 0) return writer;
    if (bytes.length > MAX_LINES_BYTES || bytes.at(-1) !== 10 || sequence < writer.head.sequence || sourceCursor < writer.head.sourceCursor)
      throw new Error("object_journal_invalid_batch");
    const own = await writeOwn(writer, { kind: "lines", generation: writer.head.generation, lines: bytes, sequence, sourceCursor }, signal);
    return { ...writer, head: headOf(own) };
  }
  async function close(writer: PieceLogWriter, signal?: AbortSignal): Promise<PieceLogWriter> {
    if (writer.head.closed) throw new ObjectJournalConflictError();
    const { generation, sourceCursor } = writer.head;
    return { ...writer, head: headOf(await writeOwn(writer, { kind: "close", generation, sourceCursor }, signal)) };
  }

  /** The number of the piece that holds this byte, from any later piece. */
  async function locate(from: PieceHead, byte: number, signal?: AbortSignal) {
    let at = from;
    while (byte < at.start) {
      const [number] = at.earlier.reduce((nearest, entry) => entry[1] > byte && entry[0] < nearest[0] ? entry : nearest, [at.number, at.end]);
      if (number === at.number) throw integrity("chain_broken");
      at = (await load(number, signal)).head;
    }
    return at.number;
  }
  async function readRange(snapshot: PieceLogHead, start: number, limit: number, signal?: AbortSignal): Promise<Buffer> {
    if (!Number.isSafeInteger(start) || start < 0 || !Number.isSafeInteger(limit) || limit < 0 || limit > MAX_READ_BYTES)
      throw new Error("invalid_object_journal_range");
    const end = Math.min(snapshot.end, start + limit);
    if (start >= end && (snapshot.end !== 0 || start !== 0)) return Buffer.alloc(0);
    // Include zero-byte claims and closes at both ends. On the next page start at the
    // preceding byte's piece: even a whole run of claims between pages is checked.
    const lastNumber = end === snapshot.end ? snapshot.last.head.number : await locate(snapshot.last.head, end - 1, signal);
    const first = start === 0 ? 1 : await locate(snapshot.last.head, start - 1, signal);
    if (lastNumber < first) throw integrity("chain_broken");
    const failed = new AbortController(), readSignal = signal ? AbortSignal.any([signal, failed.signal]) : failed.signal;
    const limited = concurrencyLimit(READ_RANGE_CONCURRENCY);
    let pieces: Piece[];
    try {
      pieces = await Promise.all(Array.from({ length: lastNumber - first + 1 }, (_, index) =>
        limited(() => load(first + index, readSignal))));
    } catch (error) {
      failed.abort(error);
      throw error;
    }
    pieces.forEach((piece, index) => { if (index > 0) follows(piece, pieces[index - 1]!); });
    if (end === snapshot.end && pieces.at(-1)!.digest !== snapshot.last.digest) throw integrity("chain_broken");
    const bytes = Buffer.concat(pieces.map(({ head: { start: from }, lines }) => lines.subarray(Math.max(0, start - from), Math.max(0, end - from))));
    if (bytes.length !== end - start) throw integrity("missing");
    const tail = snapshot.last.head;
    if (tail.kind === "final" && !start && end === snapshot.end && sha256(bytes) !== tail.logSha256) throw integrity("damaged");
    return bytes;
  }

  return {
    head, claim, append, close, readRange, isFinalized,
    /** No proof is kept. A server that takes a log over, or adds to a closed one, compares it with the event rows. */
    hasVerifiedSourcePrefix: async () => false,
    recordVerifiedSourcePrefix: async (writer: PieceLogWriter, sourceCursor: number): Promise<PieceLogWriter> => {
      if (writer.head.closed) throw new ObjectJournalConflictError();
      if (!Number.isSafeInteger(sourceCursor) || sourceCursor < writer.head.sourceCursor) throw new Error("object_journal_invalid_source_prefix_cursor");
      return { ...writer, head: { ...writer.head, sourceCursor } };
    },
    remove: async (): Promise<void> => { throw new RunLogKeptError(); },
  };
}
