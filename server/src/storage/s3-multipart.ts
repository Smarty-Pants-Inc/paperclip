import { AbortMultipartUploadCommand, CompleteMultipartUploadCommand, CreateMultipartUploadCommand, UploadPartCommand, type S3Client } from "@aws-sdk/client-s3";
import { sendThroughStorageOutage } from "./storage-unavailable.js";
import { recordStorageBackoff, recordStorageBlock, recordStoragePart, recordStorageThrottle, withStorageRequestStats } from "./request-stats.js";
import { AsyncResource } from "node:async_hooks";
import { once } from "node:events";
import { OutgoingMessage } from "node:http";
import { open, stat, type FileHandle } from "node:fs/promises";
import { addAbortSignal, PassThrough, Readable } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import type { PutObjectInput, PutObjectReceipt } from "./types.js";
import { createHash } from "node:crypto";
import { withS3FailureDiagnostics } from "./s3-failure.js";
import { cleanupStorageFailure, STORAGE_FAILURE_CLEANUP_MS } from "./failure-cleanup.js";
import { digestFileOffThread } from "./file-crypto-pool.js";

const bufferedPartSize = 8 * 1024 * 1024;
const bufferedPayloadLimit = 4 * bufferedPartSize;
let bufferedPayloadBytes = 0;
const inFlightUploads = new Set<{ abort: (reason: unknown) => void; settled: Promise<void> }>();

function trackUpload(abort: (reason: unknown) => void) {
  let settle!: () => void;
  const entry = { abort, settled: new Promise<void>(resolve => { settle = resolve; }) };
  inFlightUploads.add(entry);
  return () => { inFlightUploads.delete(entry); settle(); };
}

function settledWithin(entries: Array<{ settled: Promise<void> }>, ms: number) {
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race([Promise.all(entries.map(entry => entry.settled)).then(() => undefined),
    new Promise<void>(resolve => { timer = setTimeout(resolve, ms); })]).finally(() => clearTimeout(timer));
}

export async function abortInFlightMultipartUploads(reason: unknown, options: { graceMs?: number; timeoutMs?: number } = {}) {
  if (options.graceMs && inFlightUploads.size) await settledWithin([...inFlightUploads], options.graceMs);
  const entries = [...inFlightUploads];
  if (!entries.length) return 0;
  for (const entry of entries) entry.abort(reason);
  await settledWithin(entries, options.timeoutMs ?? 2 * STORAGE_FAILURE_CLEANUP_MS);
  return entries.length;
}

/** Each part is streamed too: multipart must not become another whole-file
 * buffer or a fixed part-count ceiling below the storage provider's limits. */
export async function putS3Multipart(client: S3Client, bucket: string, key: string, input: PutObjectInput) {
  const source = input.body instanceof Readable ? input.body : Readable.from([input.body]);
  const iterator = source[Symbol.asyncIterator]();
  const controller = new AbortController();
  const active = new Set<Promise<void>>();
  const bodies = new Set<PassThrough>();
  let failed = false;
  let failure: unknown;
  const stop = (error: unknown) => {
    if (failed) return;
    failed = true;
    failure = error;
    controller.abort(error);
    source.destroy();
    for (const body of bodies) body.destroy();
  };
  const check = () => { if (failed) throw failure; };
  const onAbort = () => stop(input.signal!.reason);
  input.signal?.addEventListener("abort", onAbort, { once: true });
  if (input.signal?.aborted) onAbort();
  const untrack = trackUpload(stop);
  const readNext = async () => {
    controller.signal.throwIfAborted();
    let abort!: () => void;
    const interrupted = new Promise<never>((_resolve, reject) => {
      abort = () => reject(controller.signal.reason);
      controller.signal.addEventListener("abort", abort, { once: true });
    });
    try { return await Promise.race([iterator.next(), interrupted]); }
    finally { controller.signal.removeEventListener("abort", abort); }
  };
  let pending = Buffer.alloc(0);
  const readPart = async (length: number, write: (chunk: Buffer) => Promise<void>) => {
    while (length > 0) {
      check();
      if (!pending.length) {
        const next = await readNext();
        check();
        if (next.done) throw new Error("S3 upload source was truncated");
        pending = Buffer.isBuffer(next.value) ? next.value : Buffer.from(next.value);
        if (!pending.length) continue;
      }
      const count = Math.min(length, pending.length, 64 * 1024), chunk = pending.subarray(0, count);
      pending = pending.subarray(count); length -= count;
      await write(chunk);
    }
  };
  let uploadId: string | undefined;
  // Scale part sizes to the S3 part-count limit while retaining stream backpressure.
  const partSize = Math.max(bufferedPartSize, Math.ceil(input.contentLength / 10_000));
  try {
    check();
    uploadId = (await withS3FailureDiagnostics("create_multipart_upload", () => client.send(new CreateMultipartUploadCommand({ Bucket: bucket, Key: key, ContentType: input.contentType }), { abortSignal: controller.signal }), controller.signal)).UploadId;
    if (!uploadId) throw new Error("S3 did not return a multipart upload id");
    const parts: { ETag: string; PartNumber: number }[] = [];
    let partNumber = 0;
    for (let offset = 0; offset < input.contentLength;) {
      while (active.size >= 4) { await Promise.race(active); check(); }
      check();
      const length = Math.min(partSize, input.contentLength - offset);
      const number = ++partNumber;
      let buffered: Buffer | null = null;
      if (partSize <= bufferedPartSize && bufferedPayloadBytes + length <= bufferedPayloadLimit) {
        bufferedPayloadBytes += length;
        try {
          const payload = Buffer.allocUnsafe(length);
          let position = 0;
          await readPart(length, async chunk => { chunk.copy(payload, position); position += chunk.length; });
          buffered = payload;
        } catch (error) { bufferedPayloadBytes -= length; throw error; }
      }
      let remaining = length;
      const body = new PassThrough({ highWaterMark: 64 * 1024 });
      bodies.add(body);
      const write = async (chunk: Buffer) => {
        check(); remaining -= chunk.length;
        if (!body.write(chunk)) await once(body, "drain", { signal: controller.signal });
      };
      const sending = (async () => {
        const result = await withS3FailureDiagnostics("upload_part", () => client.send(new UploadPartCommand({ Bucket: bucket, Key: key, UploadId: uploadId, PartNumber: number, Body: body, ContentLength: length }), { abortSignal: controller.signal }), controller.signal);
        if (remaining || !body.readableEnded || !result.ETag) throw new Error("S3 upload part is incomplete");
        parts[number - 1] = { ETag: result.ETag, PartNumber: number };
      })().catch(stop);
      const producing = buffered ? (async () => {
        for (let position = 0; position < buffered.length; position += 64 * 1024)
          await write(buffered.subarray(position, Math.min(position + 64 * 1024, buffered.length)));
        body.end();
      })().catch(stop) : Promise.resolve();
      const uploading = Promise.all([sending, producing]).then(() => undefined)
        .finally(() => { if (buffered) bufferedPayloadBytes -= length; active.delete(uploading); bodies.delete(body); body.destroy(); });
      active.add(uploading);
      if (!buffered) {
        await readPart(length, write);
        body.end();
      }
      offset += length;
    }
    if (pending.length || !(await readNext()).done) throw new Error("S3 upload source exceeds its declared size");
    await Promise.all(active);
    check();
    await withS3FailureDiagnostics("complete_multipart_upload", () => client.send(new CompleteMultipartUploadCommand({ Bucket: bucket, Key: key, UploadId: uploadId, MultipartUpload: { Parts: parts } }), { abortSignal: controller.signal }), controller.signal);
  } catch (error) {
    stop(error);
    await Promise.all(active);
    if (uploadId) await cleanupStorageFailure(signal => withStorageRequestStats(() => client.send(new AbortMultipartUploadCommand({ Bucket: bucket, Key: key, UploadId: uploadId }), { abortSignal: signal })));
    throw failure;
  } finally {
    input.signal?.removeEventListener("abort", onAbort);
    source.destroy();
    await cleanupStorageFailure(async () => iterator.return?.());
    untrack();
  }
}

export const FILE_PART_CONCURRENCY = 8;
const FILE_PART_ATTEMPTS = 3;

/**
 * Size of a file-backed upload's parts. Each part is one billed PUT request:
 * 8 MiB parts made 128 of them for each GiB saved, 128 MiB parts make 8. A
 * part's size does not change the memory it holds while it is sent (see
 * `FilePartBody`). The server's owner can set
 * PAPERCLIP_STORAGE_S3_FILE_PART_MIB, a whole number of MiB from 5 (S3's
 * smallest part) to 5120 (its largest), for example 8 for the former size.
 */
export const FILE_PART_MIB_DEFAULT = 128;

export function filePartBytes(env: NodeJS.ProcessEnv = process.env) {
  const value = env.PAPERCLIP_STORAGE_S3_FILE_PART_MIB?.trim();
  if (!value) return FILE_PART_MIB_DEFAULT * 1024 * 1024;
  const mib = Number(value);
  if (!/^\d+$/.test(value) || mib < 5 || mib > 5120) {
    throw new Error("PAPERCLIP_STORAGE_S3_FILE_PART_MIB must be a whole number of MiB from 5 to 5120");
  }
  return mib * 1024 * 1024;
}

/**
 * Reused blocks for file uploads. Every fresh Buffer adds to the heap's
 * external memory, which only a whole-heap collection gives back, so reading
 * each part through a new stream of 64 KiB buffers made a save start a full
 * mark of the server's heap every few dozen megabytes. A part is read from
 * disk into blocks of this pool instead and sent from them in 64 KiB views.
 * At most `FILE_BLOCK_BUDGET` blocks are out at once in a process (64 MiB);
 * past that a part takes new blocks, which are dropped after it. Free blocks
 * are dropped once none has been returned for 60 seconds.
 */
const FILE_BLOCK_BYTES = 1024 * 1024;
export const FILE_BLOCK_BUDGET = 64;
/** Blocks one part holds at most: one goes out while the next is read. */
const FILE_PART_BLOCKS = 2;
const FILE_BLOCK_IDLE_MS = 60_000;
const freeFileBlocks: Buffer[] = [];
let fileBlocksOut = 0;
let fileBlockRelease: ReturnType<typeof setTimeout> | undefined;
let fileBlockReturnedAt = 0;

/** Drops the free blocks once none has been returned for FILE_BLOCK_IDLE_MS. */
function releaseIdleFileBlocks() {
  const idle = Date.now() - fileBlockReturnedAt;
  if (idle >= FILE_BLOCK_IDLE_MS || !freeFileBlocks.length) {
    fileBlockRelease = undefined;
    freeFileBlocks.length = 0;
    return;
  }
  fileBlockRelease = setTimeout(releaseIdleFileBlocks, FILE_BLOCK_IDLE_MS - idle);
  fileBlockRelease.unref?.();
}

function takeFileBlock(): { bytes: Buffer; pooled: boolean } {
  const free = freeFileBlocks.pop();
  if (free) { fileBlocksOut++; return { bytes: free, pooled: true }; }
  if (fileBlocksOut >= FILE_BLOCK_BUDGET) return { bytes: Buffer.allocUnsafeSlow(FILE_BLOCK_BYTES), pooled: false };
  fileBlocksOut++;
  return { bytes: Buffer.allocUnsafeSlow(FILE_BLOCK_BYTES), pooled: true };
}

function returnFileBlock(bytes: Buffer) {
  if (freeFileBlocks.length >= FILE_BLOCK_BUDGET) return;
  freeFileBlocks.push(bytes);
  fileBlockReturnedAt = Date.now();
  if (!fileBlockRelease) {
    fileBlockRelease = setTimeout(releaseIdleFileBlocks, FILE_BLOCK_IDLE_MS);
    fileBlockRelease.unref?.();
  }
}

/** For measurements: how many pooled blocks are out and how many wait. */
export function fileBlockCounts() {
  return { out: fileBlocksOut, free: freeFileBlocks.length };
}

async function readFileRange(handle: FileHandle, target: Buffer, start: number, length: number) {
  for (let filled = 0; filled < length;) {
    const { bytesRead } = await handle.read(target, filled, length - filled, start + filled);
    if (!bytesRead) throw new Error("S3 upload source file was truncated");
    filled += bytesRead;
  }
}

/** Slices go out at most this size at a time. One large write would make the
 * TLS layer hold that much ciphertext at once, which also counts as external
 * memory. */
const FILE_PART_SLICE_BYTES = 64 * 1024;

type FileBlock = { bytes: Buffer; pooled: boolean; writes: number; reading: boolean; settled: boolean; reuse: boolean };

/**
 * A part's body. The SDK sends a stream body with `body.pipe(request)`; this
 * body then writes the part to the request itself, so each write's callback
 * tells it when the request no longer holds that slice. The part is read from
 * disk one 1 MiB block at a time into at most two blocks, and a block is read
 * into again only after the request has called back for every slice of it. So
 * a part of any size holds at most 2 MiB, and no new buffer is made. Bytes are
 * read only once the request asks for its body, as a file stream would. Any
 * other reader gets the bytes as a plain stream of new buffers.
 */
class FilePartBody extends Readable {
  readonly #handle: FileHandle;
  readonly #start: number;
  readonly #length: number;
  readonly #blocks: FileBlock[] = [];
  readonly #reads: Promise<unknown>[] = [];
  #position = 0;
  #mode: "unread" | "request" | "stream" = "unread";
  #stopped = false;
  #settled = false;
  #wake: (() => void) | undefined;

  constructor(handle: FileHandle, start: number, length: number) {
    super({ highWaterMark: FILE_PART_SLICE_BYTES });
    this.#handle = handle;
    this.#start = start;
    this.#length = length;
  }

  override pipe<T extends NodeJS.WritableStream>(destination: T, options?: { end?: boolean }): T {
    if (this.#mode !== "unread" || !(destination instanceof OutgoingMessage) || options?.end === false) {
      return super.pipe(destination, options);
    }
    this.#mode = "request";
    const request: OutgoingMessage = destination;
    const stop = () => this.#stop();
    request.once("close", stop);
    this.#sendTo(request).catch(error => { if (!request.destroyed) request.destroy(error as Error); })
      .finally(() => request.off("close", stop));
    return destination;
  }

  override _read() {
    if (this.#mode === "request") return;
    this.#mode = "stream";
    if (this.#position >= this.#length) { this.push(null); return; }
    const count = Math.min(FILE_PART_SLICE_BYTES, this.#length - this.#position);
    const chunk = Buffer.allocUnsafeSlow(count);
    const reading = readFileRange(this.#handle, chunk, this.#start + this.#position, count);
    this.#position += count;
    this.#reads.push(reading.catch(() => undefined));
    reading.then(() => { this.push(chunk); }, error => this.destroy(error));
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void) {
    this.#stop();
    callback(error);
  }

  #stop() {
    this.#stopped = true;
    this.#wake?.();
  }

  /** A block this part may read into now, or null once the part stopped. */
  async #nextBlock(): Promise<FileBlock | null> {
    for (;;) {
      if (this.#stopped) return null;
      const idle = this.#blocks.find(block => !block.writes && !block.reading);
      if (idle) return idle;
      if (this.#blocks.length < FILE_PART_BLOCKS) {
        const block: FileBlock = { ...takeFileBlock(), writes: 0, reading: false, settled: false, reuse: false };
        this.#blocks.push(block);
        return block;
      }
      await new Promise<void>(resolve => { this.#wake = resolve; });
      this.#wake = undefined;
    }
  }

  async #sendTo(request: OutgoingMessage) {
    // The request calls back outside of the save that watches this upload, so the word is tied to that save here.
    const taken = AsyncResource.bind(recordStorageBlock);
    for (let sent = 0; sent < this.#length;) {
      const block = await this.#nextBlock();
      // A part settled during that wait has already given its blocks back.
      if (!block || this.#stopped) return;
      const count = Math.min(FILE_BLOCK_BYTES, this.#length - sent);
      block.reading = true;
      const reading = readFileRange(this.#handle, block.bytes, this.#start + sent, count);
      this.#reads.push(reading.catch(() => undefined));
      try { await reading; } finally { block.reading = false; }
      if (this.#stopped || request.destroyed) return;
      for (let offset = 0; offset < count; offset += FILE_PART_SLICE_BYTES) {
        block.writes++;
        request.write(block.bytes.subarray(offset, Math.min(offset + FILE_PART_SLICE_BYTES, count)), error => {
          if (--block.writes) return;
          // Also for the last blocks, for which no read waits any more.
          if (!error && !this.#stopped) taken();
          if (block.settled) { if (block.reuse) returnFileBlock(block.bytes); } else this.#wake?.();
        });
      }
      sent += count;
    }
    if (!this.#stopped && !request.destroyed) request.end();
  }

  /**
   * Gives the part's blocks back once no read into them runs. With `reuse`
   * (the part was accepted), a block whose slices the request still holds goes
   * back when the last of them is called back. Otherwise the blocks are
   * dropped, so no failed request can still be reading a block another part
   * uses.
   */
  async settle(reuse: boolean) {
    if (this.#settled) return;
    this.#settled = true;
    this.destroy();
    await Promise.all(this.#reads);
    for (const block of this.#blocks) {
      block.settled = true;
      block.reuse = reuse && block.pooled;
      if (!block.pooled) continue;
      fileBlocksOut--;
      if (reuse && !block.writes) returnFileBlock(block.bytes);
    }
    this.#blocks.length = 0;
  }
}
/** A provider that asks for a lower request rate gets more, longer-spaced attempts. */
export const THROTTLED_PART_ATTEMPTS = 8;
const THROTTLE_BACKOFF_BASE_MS = 1_000;
const THROTTLE_BACKOFF_MAX_MS = 20_000;

/**
 * S3 answers a request-rate limit with 503 SlowDown; compatible gateways also
 * use 429. The SDK never retries a part because its body is a stream, so the
 * upload must slow down itself.
 */
function isRequestRateLimited(error: unknown) {
  if (!error || typeof error !== "object") return false;
  const { name, $metadata } = error as { name?: unknown; $metadata?: { httpStatusCode?: unknown } };
  return name === "SlowDown" || $metadata?.httpStatusCode === 503 || $metadata?.httpStatusCode === 429;
}

const TRANSIENT_FILE_REQUEST_STATUS = new Set([408, 429, 500, 502, 503, 504]);
const TRANSIENT_FILE_REQUEST_CODES = new Set(["ECONNRESET", "ECONNREFUSED", "ECONNABORTED", "ETIMEDOUT", "EPIPE", "EAI_AGAIN",
  "ENOTFOUND", "ERR_STREAM_PREMATURE_CLOSE", "UND_ERR_SOCKET"]);
const TRANSIENT_FILE_REQUEST_NAMES = new Set(["RequestTimeout", "TimeoutError", "NetworkingError", "InternalError", "ServiceUnavailable"]);

function isTransientFileRequestFailure(error: unknown) {
  if (!error || typeof error !== "object") return false;
  const { name, code, $metadata } = error as { name?: unknown; code?: unknown; $metadata?: { httpStatusCode?: unknown } };
  const status = $metadata?.httpStatusCode;
  if (typeof status === "number") return TRANSIENT_FILE_REQUEST_STATUS.has(status);
  return (typeof code === "string" && TRANSIENT_FILE_REQUEST_CODES.has(code))
    || (typeof name === "string" && TRANSIENT_FILE_REQUEST_NAMES.has(name));
}

export function sendFileRequestWithRetry<T>(signal: AbortSignal | undefined, send: () => Promise<T>): Promise<T> {
  return sendRequestWithRetry(signal, send, true);
}

export function sendThrottledRequestWithRetry<T>(signal: AbortSignal | undefined, send: () => Promise<T>): Promise<T> {
  return sendRequestWithRetry(signal, send, false);
}

async function sendRequestWithRetry<T>(signal: AbortSignal | undefined, send: () => Promise<T>, retryTransient: boolean): Promise<T> {
  for (let failures = 0, throttles = 0; ;) {
    signal?.throwIfAborted();
    try {
      return await send();
    } catch (error) {
      if (signal?.aborted) throw error;
      if (isRequestRateLimited(error)) {
        recordStorageThrottle();
        if (++throttles >= THROTTLED_PART_ATTEMPTS) throw error;
        const ceiling = Math.min(THROTTLE_BACKOFF_MAX_MS, THROTTLE_BACKOFF_BASE_MS * 2 ** (throttles - 1));
        const wait = Math.floor(Math.random() * ceiling);
        recordStorageBackoff(wait);
        await delay(wait, undefined, { signal });
        continue;
      }
      if (!retryTransient || !isTransientFileRequestFailure(error) || ++failures >= FILE_PART_ATTEMPTS) throw error;
      recordStorageBackoff(failures * 500);
      await delay(failures * 500, undefined, { signal });
    }
  }
}

export async function withBufferedUploadBody(source: Readable, length: number, signal: AbortSignal | undefined,
  send: (body: Buffer) => Promise<void>): Promise<boolean> {
  if (bufferedPayloadBytes + length > bufferedPayloadLimit) return false;
  bufferedPayloadBytes += length;
  try {
    const payload = Buffer.allocUnsafe(length);
    let position = 0;
    for await (const chunk of signal ? addAbortSignal(signal, source) : source) {
      const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
      if (position + bytes.length > length) throw new Error("S3 upload source exceeds its declared size");
      bytes.copy(payload, position);
      position += bytes.length;
    }
    if (position !== length) throw new Error("S3 upload source was truncated");
    await send(payload);
    return true;
  } finally { bufferedPayloadBytes -= length; }
}

/** Base64 MD5 of an inclusive byte range, as the Content-MD5 header expects. Hashed off the server's thread. */
export async function fileRangeMd5(file: string, start: number, end: number, signal?: AbortSignal) {
  const digest = await digestFileOffThread({ file, start, end, algorithm: "md5" }, signal);
  return Buffer.from(digest.hex, "hex").toString("base64");
}

/** What a store that keeps versions must now report for this upload, if its SHA-256 went along. S3 calls an object without versions `null`. */
export function storedWithSum(output: { VersionId?: string }, sum: string | undefined): Pick<PutObjectReceipt, "stored"> {
  return sum && output.VersionId && output.VersionId !== "null" ? { stored: { versionId: output.VersionId, sha256: sum } } : {};
}

/** One read of the whole file before any of it is sent: every part's SHA-256, and proof that the parts are the file the caller means. */
async function filePartSums(file: string, partBytes: number, whole: string, signal: AbortSignal) {
  const digest = await digestFileOffThread({ file, algorithm: "sha256", partBytes }, signal);
  if (digest.hex !== whole) throw new Error("S3 upload source file changed before it was sent");
  return digest.parts!.map(hex => Buffer.from(hex, "hex"));
}

export async function assertSourceFileSize(file: string, contentLength: number) {
  const stats = await stat(file);
  if (!stats.isFile() || stats.size !== contentLength) throw new Error("S3 upload source file does not match its declared size");
}

/** A file source is read per part instead of through one stream. Parts upload
 * in parallel without the shared memory window, each carries Content-MD5 so
 * the backend rejects bytes it did not receive intact, and a failed part is
 * resent from disk instead of failing the whole upload. When the backend
 * limits the request rate, the part backs off with jitter and the upload
 * halves its parts in flight, once per round of throttled requests. */
export async function putS3MultipartFile(
  client: S3Client, bucket: string, key: string, input: PutObjectInput & { sourceFile: string },
): Promise<PutObjectReceipt> {
  const file = input.sourceFile;
  const controller = new AbortController();
  const onAbort = () => controller.abort(input.signal!.reason);
  input.signal?.addEventListener("abort", onAbort, { once: true });
  if (input.signal?.aborted) onAbort();
  const untrack = trackUpload(reason => { if (!controller.signal.aborted) controller.abort(reason); });
  // This path never reads the stream body; release its file descriptor now.
  if (input.body instanceof Readable) input.body.destroy();
  let uploadId: string | undefined;
  let handle: FileHandle | undefined;
  try {
    await assertSourceFileSize(file, input.contentLength);
    controller.signal.throwIfAborted();
    // S3 takes at most 10,000 parts.
    const partSize = Math.max(filePartBytes(), Math.ceil(input.contentLength / 10_000));
    const count = Math.ceil(input.contentLength / partSize);
    // Every part is read through this one handle into reused blocks.
    handle = await open(file, "r");
    const source = handle;
    const sums = input.storeSha256 ? await filePartSums(file, partSize, input.storeSha256, controller.signal) : undefined;
    uploadId = (await sendThroughStorageOutage(() => withS3FailureDiagnostics("create_multipart_upload", () => client.send(new CreateMultipartUploadCommand({ Bucket: bucket, Key: key, ContentType: input.contentType,
      ...(sums ? { ChecksumAlgorithm: "SHA256" as const } : {}) }), { abortSignal: controller.signal }), controller.signal), controller.signal)).UploadId;
    if (!uploadId) throw new Error("S3 did not return a multipart upload id");
    const id = uploadId;
    const parts: { ETag: string; PartNumber: number; ChecksumSHA256?: string }[] = new Array(count);
    // Workers at or above this slot stop taking new parts. A reduction counts
    // only for requests sent after the previous one, so a burst of parallel
    // throttled parts halves the rate once rather than once per part.
    let concurrency = FILE_PART_CONCURRENCY, reductions = 0;
    const partMd5 = (index: number) => fileRangeMd5(file, index * partSize, Math.min((index + 1) * partSize, input.contentLength) - 1, controller.signal);
    // The first round of parts is digested before any of them is sent. They
    // leave together, as they did when this thread digested them side by side,
    // so a rate limit still answers one burst rather than a trickle of requests.
    // Every digest of the round has ended, also a failed or cancelled one,
    // before a part goes on: none still reads the file when the upload settles.
    const firstRound = Array.from({ length: Math.min(FILE_PART_CONCURRENCY, count) }, (_, index) => partMd5(index));
    const firstRoundEnded = Promise.allSettled(firstRound);
    const sendPart = async (index: number) => {
      const start = index * partSize, length = Math.min(partSize, input.contentLength - start);
      if (index < firstRound.length) await firstRoundEnded;
      const contentMd5 = await (firstRound[index] ?? partMd5(index));
      const sum = sums && { ChecksumSHA256: sums[index]!.toString("base64") };
      for (let failures = 0, throttles = 0; ;) {
        controller.signal.throwIfAborted();
        // Each attempt reads the part from disk again, into blocks of its own.
        const body = new FilePartBody(source, start, length);
        const sentAfter = reductions;
        try {
          const result = await withS3FailureDiagnostics("upload_part", () => client.send(new UploadPartCommand({
            Bucket: bucket, Key: key, UploadId: id, PartNumber: index + 1, Body: body, ContentLength: length, ContentMD5: contentMd5, ...sum,
          }), { abortSignal: controller.signal }), controller.signal);
          if (!result.ETag) throw new Error("S3 upload part is incomplete");
          parts[index] = { ETag: result.ETag, PartNumber: index + 1, ...sum };
          recordStoragePart();
          await body.settle(true);
          return;
        } catch (error) {
          // Its blocks go before any wait, and none is reused.
          await body.settle(false);
          // A part read from disk can be resent; the stream path cannot.
          if (controller.signal.aborted) throw error;
          if (isRequestRateLimited(error)) {
            recordStorageThrottle();
            if (++throttles >= THROTTLED_PART_ATTEMPTS) throw error;
            if (sentAfter === reductions) { concurrency = Math.max(1, Math.floor(concurrency / 2)); reductions++; }
            const ceiling = Math.min(THROTTLE_BACKOFF_MAX_MS, THROTTLE_BACKOFF_BASE_MS * 2 ** (throttles - 1));
            const wait = Math.floor(Math.random() * ceiling);
            recordStorageBackoff(wait);
            await delay(wait, undefined, { signal: controller.signal });
            continue;
          }
          if (++failures >= FILE_PART_ATTEMPTS) throw error;
          recordStorageBackoff(failures * 500);
          await delay(failures * 500, undefined, { signal: controller.signal });
        }
      }
    };
    let next = 0;
    const worker = async (slot: number) => {
      while (next < count && slot < concurrency) {
        const index = next++;
        try { await sendThroughStorageOutage(() => sendPart(index), controller.signal); }
        catch (error) { if (!controller.signal.aborted) controller.abort(error); throw error; }
      }
    };
    // Wait for every sibling to settle before the multipart upload is aborted.
    const settled = await Promise.allSettled(Array.from({ length: Math.min(FILE_PART_CONCURRENCY, count) }, (_, slot) => worker(slot)));
    const rejected = settled.find((entry): entry is PromiseRejectedResult => entry.status === "rejected");
    if (rejected) throw controller.signal.aborted && controller.signal.reason !== undefined ? controller.signal.reason : rejected.reason;
    controller.signal.throwIfAborted();
    const completed = await sendThroughStorageOutage(() => withS3FailureDiagnostics("complete_multipart_upload", () => client.send(new CompleteMultipartUploadCommand({ Bucket: bucket, Key: key, UploadId: id, MultipartUpload: { Parts: parts } }), { abortSignal: controller.signal }), controller.signal), controller.signal);
    uploadId = undefined;
    // S3 keeps the SHA-256 of the parts' own sums, and how many there are.
    return { integrity: "server_verified_md5",
      ...storedWithSum(completed, sums && `${createHash("sha256").update(Buffer.concat(sums)).digest("base64")}-${count}`) };
  } catch (error) {
    const failedUpload = uploadId;
    if (failedUpload) await cleanupStorageFailure(signal => withStorageRequestStats(() => client.send(new AbortMultipartUploadCommand({ Bucket: bucket, Key: key, UploadId: failedUpload }), { abortSignal: signal })));
    throw error;
  } finally {
    input.signal?.removeEventListener("abort", onAbort);
    await handle?.close().catch(() => undefined);
    untrack();
  }
}
