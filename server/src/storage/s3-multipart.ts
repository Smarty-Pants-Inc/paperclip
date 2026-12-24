import { AbortMultipartUploadCommand, CompleteMultipartUploadCommand, CreateMultipartUploadCommand, UploadPartCommand, type S3Client } from "@aws-sdk/client-s3";
import { sendThroughStorageOutage } from "./storage-unavailable.js";
import { recordStorageBackoff, recordStoragePart, recordStorageThrottle, withStorageRequestStats } from "./request-stats.js";
import { once } from "node:events";
import { createReadStream } from "node:fs";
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
 * Reused part buffers for file uploads. Every fresh Buffer adds to the heap's
 * external memory, which only a whole-heap collection gives back, so reading
 * each part through a new stream of 64 KiB buffers made a save start a full
 * mark of the server's heap every few dozen megabytes. A part is read from disk
 * into one of these instead and sent from it in 64 KiB views. At most
 * `FILE_PART_BUFFER_BUDGET` are out at once in a process; past that a part is
 * streamed as before. A buffer goes back only after its part was accepted on
 * the first attempt, so no request that failed can still be reading it. Free
 * buffers are dropped once none has been returned for 60 seconds.
 */
export const FILE_PART_BUFFER_BUDGET = 16;
const FILE_PART_BUFFER_IDLE_MS = 60_000;
const freeFilePartBuffers: Buffer[] = [];
let filePartBuffersOut = 0;
let filePartBufferRelease: ReturnType<typeof setTimeout> | undefined;
let filePartBufferReturnedAt = 0;

/** Drops the free buffers once none has been returned for FILE_PART_BUFFER_IDLE_MS. */
function releaseIdleFilePartBuffers() {
  const idle = Date.now() - filePartBufferReturnedAt;
  if (idle >= FILE_PART_BUFFER_IDLE_MS || !freeFilePartBuffers.length) {
    filePartBufferRelease = undefined;
    freeFilePartBuffers.length = 0;
    return;
  }
  filePartBufferRelease = setTimeout(releaseIdleFilePartBuffers, FILE_PART_BUFFER_IDLE_MS - idle);
  filePartBufferRelease.unref?.();
}

function takeFilePartBuffer(): Buffer | null {
  const free = freeFilePartBuffers.pop();
  if (free) { filePartBuffersOut++; return free; }
  if (filePartBuffersOut >= FILE_PART_BUFFER_BUDGET) return null;
  filePartBuffersOut++;
  return Buffer.allocUnsafeSlow(bufferedPartSize);
}

function settleFilePartBuffer(buffer: Buffer, reuse: boolean) {
  filePartBuffersOut--;
  if (!reuse || freeFilePartBuffers.length >= FILE_PART_BUFFER_BUDGET) return;
  freeFilePartBuffers.push(buffer);
  filePartBufferReturnedAt = Date.now();
  if (!filePartBufferRelease) {
    filePartBufferRelease = setTimeout(releaseIdleFilePartBuffers, FILE_PART_BUFFER_IDLE_MS);
    filePartBufferRelease.unref?.();
  }
}

/** For tests: how many reused part buffers are out and how many wait. */
export function filePartBufferCounts() {
  return { out: filePartBuffersOut, free: freeFilePartBuffers.length };
}

async function readFilePart(handle: FileHandle, target: Buffer, start: number, length: number) {
  for (let filled = 0; filled < length;) {
    const { bytesRead } = await handle.read(target, filled, length - filled, start + filled);
    if (!bytesRead) throw new Error("S3 upload source file was truncated");
    filled += bytesRead;
  }
  return target.subarray(0, length);
}

/** Slices of a part go out at most this size at a time. One 8 MiB write would
 * make the TLS layer hold the whole part's ciphertext at once, which also
 * counts as external memory. */
const FILE_PART_SLICE_BYTES = 64 * 1024;

/** A part's body. Its bytes are read from disk into `target` only when the
 * request first asks for them, as a file stream would. They then go out as
 * views of that buffer, one slice each time the request asks for more, so no
 * new buffer is made. Every read is kept in `reads`, so the buffer is not
 * reused while one runs. */
function filePartBody(handle: FileHandle, target: Buffer, start: number, length: number, reads: Promise<unknown>[]) {
  let part: Buffer | null = null, offset = 0, started = false, ended = false;
  const pushSlices = (stream: Readable) => {
    while (part && !ended) {
      if (offset >= part.length) { ended = true; stream.push(null); return; }
      const slice = part.subarray(offset, Math.min(offset + FILE_PART_SLICE_BYTES, part.length));
      offset += slice.length;
      if (!stream.push(slice)) return;
    }
  };
  return new Readable({
    highWaterMark: FILE_PART_SLICE_BYTES,
    read() {
      if (part) { pushSlices(this); return; }
      if (started) return;
      started = true;
      const reading = readFilePart(handle, target, start, length);
      reads.push(reading.catch(() => undefined));
      reading.then(chunk => { part = chunk; pushSlices(this); }, error => this.destroy(error));
    },
  });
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
    const partSize = Math.max(bufferedPartSize, Math.ceil(input.contentLength / 10_000));
    const count = Math.ceil(input.contentLength / partSize);
    // Parts of the usual size are read into reused buffers through one handle.
    if (partSize === bufferedPartSize) handle = await open(file, "r");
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
      const start = index * partSize, length = Math.min(partSize, input.contentLength - start), end = start + length - 1;
      if (index < firstRound.length) await firstRoundEnded;
      const contentMd5 = await (firstRound[index] ?? partMd5(index));
      const sum = sums && { ChecksumSHA256: sums[index]!.toString("base64") };
      const pooled = handle ? takeFilePartBuffer() : null;
      const reads: Promise<unknown>[] = [];
      let accepted = false, attempts = 0;
      try {
      for (let failures = 0, throttles = 0; ;) {
        controller.signal.throwIfAborted();
        attempts++;
        // Each attempt reads the part from disk again, as the stream did.
        const body = pooled
          ? filePartBody(handle!, pooled, start, length, reads)
          : createReadStream(file, { start, end, highWaterMark: 64 * 1024 });
        const sentAfter = reductions;
        try {
          const result = await withS3FailureDiagnostics("upload_part", () => client.send(new UploadPartCommand({
            Bucket: bucket, Key: key, UploadId: id, PartNumber: index + 1, Body: body, ContentLength: length, ContentMD5: contentMd5, ...sum,
          }), { abortSignal: controller.signal }), controller.signal);
          if (!result.ETag) throw new Error("S3 upload part is incomplete");
          parts[index] = { ETag: result.ETag, PartNumber: index + 1, ...sum };
          recordStoragePart();
          accepted = true;
          return;
        } catch (error) {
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
        } finally { body.destroy(); }
      }
      } finally {
        if (pooled) { await Promise.all(reads); settleFilePartBuffer(pooled, accepted && attempts === 1); }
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
