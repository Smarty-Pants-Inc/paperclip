import { on } from "node:events";
import { Readable } from "node:stream";
import { Worker } from "node:worker_threads";
import type { FileEncryption, FileEncryptRequest } from "./file-crypto-pool.js";
import type { UploadPart } from "./types.js";

type Source = Omit<FileEncryptRequest, "target" | "detachTag"> & { size: number };
const PART = 8 * 1024 ** 2;

/**
 * The upload journal needs the *ciphertext* digest before the first request.
 * Preview the ordinary PCWSE1 envelope without writing it. Keep one hash per
 * input block, not the envelope. On the sending pass, check each private
 * buffer BEFORE passing it to the cipher: a changed file must never supply
 * different plaintext for this key and IV, not even for an uncommitted part.
 * The same descriptor, boundaries, prefix, AAD and tag are used both times.
 *
 * This worker is owned by one upload. It can wait for the store without
 * tying up either shared file worker. Only a pull from the sender advances
 * the second pass. The server terminates it on every exit, including aborts.
 */
function prepareParts(require: NodeJS.Require) {
  const { parentPort: port, workerData } = require("node:worker_threads") as typeof import("node:worker_threads");
  const { source, size, key, iv, prefix, aad, partSize } = workerData as Source & { partSize: number };
  const fs = require("node:fs") as typeof import("node:fs");
  const { createHash, createCipheriv } = require("node:crypto") as typeof import("node:crypto");
  const fd = fs.openSync(source, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW);
  const changed = () => { throw new Error("remote_workspace_snapshot_archive_changed"); };
  const hashes: string[] = [];
  let expected: string;
  const input = Buffer.allocUnsafeSlow(partSize);
  const byteSize = prefix.length + size + 16;
  function* envelope(preview: boolean) {
    const cipher = createCipheriv("aes-256-gcm", key, iv);
    cipher.setAAD(aad);
    const plaintext = createHash("sha256"), stored = createHash("sha256");
    let tag: Buffer | undefined;
    for (let start = 0; start < byteSize; start += partSize) {
      const end = Math.min(start + partSize, byteSize);
      const from = Math.max(0, start - prefix.length);
      const length = Math.max(0, Math.min(size, end - prefix.length) - from);
      const part = Buffer.allocUnsafeSlow(end - start);
      if (!start) part.set(prefix);
      if (length) {
        for (let read = 0; read < length;) {
          const count = fs.readSync(fd, input, read, length - read, from + read);
          if (!count) changed();
          read += count;
        }
        const bytes = input.subarray(0, length);
        const digest = createHash("sha256").update(bytes).digest("hex");
        if (preview) { hashes.push(digest); plaintext.update(bytes); }
        else if (hashes[start / partSize] !== digest) changed();
        part.set(cipher.update(bytes), start ? 0 : prefix.length);
      }
      if (end > prefix.length + size) {
        if (!tag) { cipher.final(); tag = cipher.getAuthTag(); }
        const offset = prefix.length + size - start;
        part.set(tag.subarray(Math.max(0, -offset), end - prefix.length - size), Math.max(0, offset));
      }
      stored.update(part);
      if (!preview) yield part;
    }
    if (fs.fstatSync(fd).size !== size) changed();
    // The provider requires EOF before completing the multipart upload.
    // Do not give it EOF for anything other than the journaled bytes.
    const sha256 = stored.digest("hex");
    if (preview) {
      expected = sha256;
      port!.postMessage({ sha256, byteSize, plaintextSha256: plaintext.digest("hex"), plaintextBytes: size });
    } else if (sha256 !== expected) changed();
  }
  envelope(true).next();
  const sending = envelope(false);
  port!.on("message", () => {
    const next = sending.next();
    if (next.done) {
      key.fill(0); fs.closeSync(fd); port!.postMessage(null); port!.close(); return;
    }
    const bytes = next.value;
    port!.postMessage({ bytes, md5: createHash("md5").update(bytes).digest("base64") }, [bytes.buffer as ArrayBuffer]);
  });
}

export function workspaceUploadParts(source: Source, signal?: AbortSignal) {
  signal?.throwIfAborted();
  const key = new Uint8Array(source.key);
  const worker = new Worker(`const __name = v => v; (${prepareParts.toString()})(require)`, {
    eval: true, execArgv: [], workerData: { ...source, key, partSize: PART }, transferList: [key.buffer],
  });
  // Abort stops the worker itself. Keep its error listener until exit,
  // including while a provider has stopped pulling parts.
  const abort = () => { void worker.terminate(); };
  const replies = on(worker, "message", { close: ["exit"] });
  signal?.addEventListener("abort", abort, { once: true });
  async function receive<T>(): Promise<T> {
    const reply = await replies.next();
    signal?.throwIfAborted();
    if (reply.done) throw new Error("remote_workspace_upload_worker_exited");
    return reply.value[0] as T;
  }
  async function* read(): AsyncGenerator<UploadPart> {
    for (;;) {
      signal?.throwIfAborted();
      worker.postMessage("next");
      const part = await receive<{ bytes: Uint8Array; md5: string } | null>();
      if (!part) return;
      yield { bytes: Buffer.from(part.bytes.buffer, part.bytes.byteOffset, part.bytes.byteLength), md5: part.md5 };
    }
  }
  const parts = read();
  return {
    preview: () => receive<FileEncryption>(),
    // Other providers consume the same parts as an ordinary byte stream.
    body: Readable.from((async function* () { for await (const part of parts) yield part.bytes; })()),
    parts,
    async close() {
      signal?.removeEventListener("abort", abort);
      await worker.terminate();
      await replies.return?.();
    },
  };
}
