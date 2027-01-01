import { createHash, randomUUID } from "node:crypto";
import { open, unlink, type FileHandle } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { pipeline as pipelineWithCallback, Readable, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { createGunzip, createGzip } from "node:zlib";
import { sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";

import type { sealEvents } from "./sealed.js";
import { readRunEventLines, RunEventCopyError, writeRunEventLines,
  runEventColumns, runEventRowSql, type RunEventCopyColumn, type RunEventCopyRun, type Tx } from "./lines.js";
import type { Download } from "./store.js";

/** A fixed text form for every type. No storage requests here. The
 * locked mode takes explicit parent and event locks instead of freezing
 * a snapshot before waiting for them. It must see intervening commits. */
export function inSnapshot<T>(db: Db, read: (tx: Tx) => Promise<T>, publish: boolean | "locked" = false): Promise<T> {
  return db.transaction(async tx => {
    await tx.execute(sql`select set_config('TimeZone', 'UTC', true), set_config('DateStyle', 'ISO, MDY', true),
      set_config('IntervalStyle', 'postgres', true), set_config('extra_float_digits', '1', true), set_config('bytea_output', 'hex', true)`);
    return read(tx);
  }, { isolationLevel: publish === "locked" ? "read committed" : "repeatable read", accessMode: publish ? "read write" : "read only" });
}

/** Local, anonymous spool. The kernel reclaims it even on SIGKILL. */
export async function privateCopy() {
  const name = path.join(tmpdir(), `paperclip-run-events-${randomUUID()}`);
  const file = await open(name, "wx+", 0o600);
  try {
    await unlink(name);
    return {
      sink: new Writable({
        write(chunk: Buffer, _encoding, done) { file.appendFile(chunk).then(() => done(), done); },
      }),
      size: async () => (await file.stat()).size,
      async header(size: number) {
        const { bytesRead, buffer } = await file.read(Buffer.alloc(size), 0, size, 0);
        if (bytesRead !== size) throw new RunEventCopyError("private_file_short");
        return buffer;
      },
      body: (size: number, offset = 0, prefix?: Buffer) =>
        Readable.from(fileBytes(file, size, offset, prefix), { objectMode: false }),
      close: () => file.close(),
    };
  } catch (error) {
    await file.close();
    throw error;
  }
}

const READ_BYTES = 256 * 1024;
async function* fileBytes(file: FileHandle, byteSize: number, position: number, prefix?: Buffer) {
  if (prefix) yield prefix;
  while (position < byteSize) {
    const { buffer, bytesRead } = await file.read(Buffer.alloc(Math.min(READ_BYTES, byteSize - position)), 0, undefined, position);
    if (bytesRead === 0) throw new RunEventCopyError("private_file_short");
    yield buffer.subarray(0, bytesRead);
    position += bytesRead;
  }
}

/** Sum the actual gzip bytes as well as the logical line stream. Exact
 * comparison therefore covers framing, trailer, and even trailing garbage.
 * No healthy GET has to expand hundreds of MiB again in the JS process. */
export async function encode(tx: Tx, run: RunEventCopyRun, seal: ReturnType<typeof sealEvents>, sink: Writable, signal: AbortSignal) {
  const { cipher, wrappedKey, header } = seal;
  const zip = createGzip();
  const hash = createHash("sha256");
  zip.on("data", bytes => hash.update(bytes));
  const drain = pipeline(zip, cipher, sink, { signal });
  const write = writeRunEventLines(tx, run, zip, signal);
  try {
    const [content] = await Promise.all([write, drain]);
    return { ...content, gzipSha256: hash.digest("hex"), wrappedKey, header: header() };
  } finally { await Promise.allSettled([write, drain]); }
}

export function uncompress(source: Readable) {
  return pipelineWithCallback(source, createGunzip(), () => {}) as AsyncIterable<Buffer>;
}

// seq is unique within a run and the file is ordered by seq. The old rows must be a
// subsequence, not necessarily a prefix, of the table projected onto the OLD columns.
// Only a page of digests crosses the connection, even for multi-MiB values.
async function* digests(tx: Tx, run: RunEventCopyRun, columns: RunEventCopyColumn[]) {
  await tx.execute(sql`declare projected no scroll cursor for
    select encode(sha256(convert_to(${runEventRowSql("e", columns)}, 'UTF8')), 'hex') as digest
    from heartbeat_run_events e where e.run_id=${run.runId}::uuid order by e.seq`);
  try {
    for (;;) {
      const page = await tx.execute<{ digest: string }>(sql`fetch forward 500 from projected`);
      if (!page.length) return;
      for (const { digest } of page) yield digest;
    }
  } finally { await tx.execute(sql`close projected`); }
}

export async function compareFile(tx: Tx, run: RunEventCopyRun, file: Download,
  expected: { gzipSha256: string; count: number }, bytes: number) {
  if (file.bytes === bytes && file.gzipSha256 === expected.gzipSha256) return "same";
  const table = await runEventColumns(tx);
  let rows: ReturnType<typeof digests> | undefined;
  let result = "more";
  try {
    for await (const { head, row } of readRunEventLines(uncompress(file.body()), run)) {
      if (row === undefined) {
        const columns = head.columns;
        const bounds = [head.firstSeq, head.lastSeq];
        if (bounds.some(seq => head.count ? !Number.isSafeInteger(seq) : seq !== null) ||
            !columns.length || new Set(columns.map(c => c.name)).size !== columns.length ||
            columns.some(c => typeof c.name !== "string" || typeof c.type !== "string")) return "file_unreadable";
        const projection = columns.map(c => table.find(t => t.name === c.name && t.type === c.type));
        if (projection.some(c => !c)) result = "columns_differ";
        else {
          rows = digests(tx, run, projection.map(c => c!));
          if (head.count === expected.count && columns.length === table.length) result = "same";
        }
      } else if (rows && result !== "rows_lost") {
        const target = createHash("sha256").update(row).digest("hex");
        let next;
        do { next = await rows.next(); } while (!next.done && next.value !== target);
        if (next.done) result = "rows_lost"; // Still verify the footer and the gzip trailer.
      }
    }
    return result;
  } catch (error) {
    if (error instanceof SyntaxError || error instanceof RunEventCopyError ||
        String((error as NodeJS.ErrnoException).code).startsWith("Z_")) return "file_unreadable";
    throw error;
  } finally { await rows?.return(undefined); }
}
