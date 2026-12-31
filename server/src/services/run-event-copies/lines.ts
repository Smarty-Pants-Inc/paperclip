import { createHash } from "node:crypto";
import { addAbortSignal, type Writable } from "node:stream";
import { finished } from "node:stream/promises";
import { sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";

/*
 * The form of the file: gzip over lines of JSON.
 *
 *   {"form", "companyId", "runId", "count", "firstSeq", "lastSeq", "columns": [{"name", "type"}, ...]}
 *   {"sha256", "row": [...]}      one line per row in `seq` order
 *   {"count", "sha256"}           the last line
 *
 * `row` holds every column of the table in the order of `columns`, each as PostgreSQL's own text of the stored value,
 * or null. So a jsonb payload keeps the form it is stored in, and a time keeps its microseconds. A row's sum covers the
 * JSON text of its `row`; the last line's sum covers every byte before that line.
 */
export const RUN_EVENT_COPY_FORM = "paperclip.run-event-copy.v1";

const PAGE_ROWS = 500;
const PAGE_BYTES = 512 * 1024;
// A base64-encoded slice including line breaks and framing fits in
// a single ordinary driver packet. Keep each FETCH below 128 KiB.
const SLICE_BYTES = 32 * 1024;

export type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
export type RunEventCopyRun = { companyId: string; runId: string };
export type RunEventCopyColumn = { name: string; type: string };
export type RunEventCopyHead = RunEventCopyRun & {
  form: typeof RUN_EVENT_COPY_FORM; count: number; firstSeq: number | null; lastSeq: number | null; columns: RunEventCopyColumn[];
};
export type RunEventCopyContent = { count: number; bytes: number; sha256: string; wireSha256: string; nextEventSeq: string; revision: string };

/** A failure with a code that is safe to log and to store. It never holds outside text. */
export class RunEventCopyError extends Error {
  constructor(readonly code: string) { super(code); this.name = "RunEventCopyError"; }
}

const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

export async function runEventColumns(db: Pick<Tx, "execute">): Promise<RunEventCopyColumn[]> {
  return [...await db.execute<RunEventCopyColumn>(sql`
    select attname::text as name, format_type(atttypid, atttypmod) as type from pg_attribute
    where attrelid = 'heartbeat_run_events'::regclass and attnum > 0 and not attisdropped order by attnum`)]
    .map(({ name, type }) => ({ name, type }));
}

/** Only use names and types resolved against the catalog. A new column
 * is not evidence that an old file (or its remaining-row sum) changed. */
export function fileColumns(table: RunEventCopyColumn[], requested: RunEventCopyColumn[]) {
  const names = new Set(requested.map(c => c.name));
  if (names.size !== requested.length || ["id", "seq", "company_id", "run_id", "agent_id", "event_type"].some(k => !names.has(k))) {
    throw new RunEventCopyError("file_columns_differ");
  }
  return requested.map(({ name, type }) => {
    const column = table.find(c => c.name === name && c.type === type);
    if (!column) throw new RunEventCopyError("file_columns_differ");
    return column;
  });
}

/** The JSON text of one row: an array with the text of every column, or null. */
export function runEventRowSql(alias: string, columns: RunEventCopyColumn[]) {
  return sql`to_json(array[${sql.join(columns.map(({ name }) => sql`${sql.identifier(alias)}.${sql.identifier(name)}::text`), sql`, `)}])::text`;
}

/** The file's lines, made from the rows of this snapshot. `content` is complete once the last line was taken. */
async function* lines(tx: Tx, run: RunEventCopyRun, content: Partial<RunEventCopyContent>, signal: AbortSignal,
  beforeSeq?: number, projection?: RunEventCopyColumn[]) {
  // A marked prefix can acquire new, higher-numbered receipts. Restore
  // checks only that prefix; normal copies always sum the entire table.
  const range = beforeSeq === undefined ? sql.empty() : sql`and seq < ${beforeSeq}::bigint`;
  const columns = projection ?? await runEventColumns(tx);
  const [found] = await tx.execute<{ next: string; revision: string }>(sql`
    select xmin::text as revision, next_event_seq::text as next from heartbeat_runs where id = ${run.runId}::uuid and company_id = ${run.companyId}::uuid`);
  if (!found) throw new RunEventCopyError("run_missing");
  const [rows] = await tx.execute<{ count: number; first: string | null; last: string | null; own: boolean }>(sql`
    select count(*)::int as count, min(seq)::text as first, max(seq)::text as last,
      coalesce(bool_and(company_id = ${run.companyId}::uuid), true) as own
    from heartbeat_run_events where run_id = ${run.runId}::uuid ${range}`);
  if (!rows!.own) throw new RunEventCopyError("rows_of_another_company");

  const whole = createHash("sha256");
  let scratch: Buffer | undefined;
  let bytes = 0;
  const line = (value: string) => Buffer.from(`${value}\n`, "utf8");
  const summed = (value: string | Buffer) => {
    const buffer = typeof value === "string" ? line(value) : value;
    bytes += buffer.length;
    whole.update(buffer);
    return buffer;
  };
  yield summed(JSON.stringify({ form: RUN_EVENT_COPY_FORM, companyId: run.companyId, runId: run.runId, count: rows!.count,
    firstSeq: rows!.first === null ? null : Number(rows!.first), lastSeq: rows!.last === null ? null : Number(rows!.last),
    columns } satisfies RunEventCopyHead));

  // Take each result out of its array when it is used (splice). Finished
  // queries keep hanging together until a full collection, and would hold
  // their texts that long: several hundred MiB in a server's large heap.

  // Measure the exact UTF-8 representation, not the size of a TOAST
  // pointer or a compressed value. The cursor advances once, even if a
  // whole batch of lengths turns out to be oversized individual rows.
  await tx.execute(sql`declare event_lengths no scroll cursor for
    select e.seq::text as seq, octet_length(${runEventRowSql("e", columns)}) as size
    from heartbeat_run_events e where e.run_id=${run.runId}::uuid ${range} order by e.seq`);
  let count = 0;
  while (count < rows!.count) {
    const lengths = await tx.execute<{ seq: string; size: number }>(sql`fetch forward ${sql.raw(String(PAGE_ROWS))} from event_lengths`);
    if (!lengths.length) throw new RunEventCopyError("rows_unreadable");
    for (let start = 0; start < lengths.length;) {
      signal.throwIfAborted();
      const first = lengths[start]!;
      let size = first.size;
      let end = start + 1;
      while (end < lengths.length && size + lengths[end]!.size <= PAGE_BYTES) size += lengths[end++]!.size;
      if (size > PAGE_BYTES) {
        scratch ??= Buffer.allocUnsafe(SLICE_BYTES);
        for await (const part of largeRow(tx, run, first.seq, columns, signal, scratch)) yield summed(part);
      } else {
        const page = await tx.execute<{ row: string }>(sql`select ${runEventRowSql("e", columns)} as row
          from heartbeat_run_events e where e.run_id=${run.runId}::uuid
            and e.seq between ${first.seq}::bigint and ${lengths[end - 1]!.seq}::bigint order by e.seq`);
        if (page.length !== end - start) throw new RunEventCopyError("rows_unreadable");
        yield summed(page.splice(0).map(({ row }) => `{"sha256":"${sha256(row)}","row":${row}}`).join("\n"));
      }
      count += end - start;
      start = end;
    }
  }
  await tx.execute(sql`close event_lengths`);
  const wire = whole.copy();
  const sum = whole.digest("hex");
  const footer = line(JSON.stringify({ count, sha256: sum }));
  wire.update(footer);
  yield footer;
  Object.assign(content, { count, bytes: bytes + footer.length, sha256: sum, wireSha256: wire.digest("hex"),
    nextEventSeq: found.next, revision: found.revision } satisfies RunEventCopyContent);
}

// Keep the expanded row and its digest on the PostgreSQL side. The driver
// must never materialize a page of giant strings, or even several JS copies
// of one giant string. Split on byte boundaries (including inside UTF-8).
async function* largeRow(tx: Tx, run: RunEventCopyRun, seq: string, columns: RunEventCopyColumn[], signal: AbortSignal, bytes: Buffer) {
  await tx.execute(sql`declare event_slices no scroll cursor for
    with data as materialized (select convert_to(${runEventRowSql("e", columns)}, 'UTF8') as bytes
      from heartbeat_run_events e where e.run_id=${run.runId}::uuid and e.seq=${seq}::bigint)
    select case when pos=1 then encode(sha256(bytes),'hex') end as digest,
      encode(substring(bytes from pos for ${SLICE_BYTES}), 'base64') as chunk
    from data cross join lateral (select pos from generate_series(1,octet_length(bytes),${SLICE_BYTES}::int) pos order by pos) slices`);
  const row = createHash("sha256");
  let digest: string | null = null;
  for (;;) {
    signal.throwIfAborted();
    const slices = await tx.execute<{ digest: string | null; chunk: string }>(sql`fetch forward 2 from event_slices`);
    if (!slices.length) break;
    for (const slice of slices.splice(0)) {
      if (slice.digest) {
        digest = slice.digest;
        yield Buffer.from(`{"sha256":"${digest}","row":`);
      }
      const part = bytes.subarray(0, bytes.write(slice.chunk, 0, "base64"));
      row.update(part);
      yield part;
    }
  }
  await tx.execute(sql`close event_slices`);
  // PostgreSQL made the sum of the row in one piece, so a slice that is missing or out of place shows here.
  if (row.digest("hex") !== digest) throw new RunEventCopyError("rows_unreadable");
  yield Buffer.from("}\n");
}

/** From an existing consistent snapshot to any byte sink. No file, store or note required. */
export async function writeRunEventLines(tx: Tx, run: RunEventCopyRun, sink: Writable, signal: AbortSignal,
  beforeSeq?: number, projection?: RunEventCopyColumn[]) {
  const content: Partial<RunEventCopyContent> = {};
  // Explicit write completion, not just a high-water mark: the next
  // iteration can refill the very same slice buffer. Small rows travel
  // together, one write per bounded page.
  const done = finished(addAbortSignal(signal, sink), { readable: false, cleanup: true });
  void done.catch(() => {}); // Also observed below if the sink fails while we read SQL.
  try {
    for await (const chunk of lines(tx, run, content, signal, beforeSeq, projection)) {
      signal.throwIfAborted();
      await new Promise<void>((resolve, reject) => {
        sink.write(chunk, error => error ? reject(error) : resolve());
      });
    }
    sink.end();
    await done;
    return content as RunEventCopyContent;
  } catch (error) {
    sink.destroy();
    throw error;
  }
}

/** Hash through EOF, including the last line (which can't cover itself). */
export async function compareRunEventLines(source: AsyncIterable<Buffer>, expected: Pick<RunEventCopyContent, "wireSha256" | "bytes">) {
  const hash = createHash("sha256");
  let bytes = 0;
  for await (const part of source) {
    bytes += part.length;
    if (bytes > expected.bytes) return false;
    hash.update(part);
  }
  return bytes === expected.bytes && hash.digest("hex") === expected.wireSha256;
}

/** The lines of a stored file. Only a line feed ends one: a row may hold every other line separator. */
async function* fileLines(stored: AsyncIterable<Buffer>): AsyncGenerator<string> {
  const parts: Buffer[] = [];
  for await (const chunk of stored) {
    let from = 0;
    for (let end = chunk.indexOf(10); end >= 0; end = chunk.indexOf(10, from)) {
      yield Buffer.concat([...parts.splice(0), chunk.subarray(from, end)]).toString("utf8");
      from = end + 1;
    }
    if (from < chunk.length) parts.push(chunk.subarray(from));
  }
  if (parts.length > 0) throw new RunEventCopyError("file_incomplete");
}

function fields(value: unknown, allowed: string[]) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new RunEventCopyError("file_invalid");
  if (Object.keys(value).some(key => !allowed.includes(key))) throw new RunEventCopyError("file_unknown_field");
  if (Object.keys(value).length !== allowed.length) throw new RunEventCopyError("file_invalid");
}

/** Strict standalone dialect. In particular never ignore a future log
 * reference, a cut, or a declaration of columns supplied by a log. */
export async function* readRunEventLines(stream: AsyncIterable<Buffer>, run: RunEventCopyRun, expectedSha256?: string) {
  const whole = createHash("sha256");
  let head: RunEventCopyHead | undefined;
  let count = 0, ended = false;
  for await (const line of fileLines(stream)) {
    if (ended) throw new RunEventCopyError("file_invalid");
    const value = JSON.parse(line);
    if (!head) {
      fields(value, ["form", "companyId", "runId", "count", "firstSeq", "lastSeq", "columns"]);
      head = value as RunEventCopyHead;
      if (head.form !== RUN_EVENT_COPY_FORM) throw new RunEventCopyError("file_form_unknown");
      if (head.companyId !== run.companyId || head.runId !== run.runId) throw new RunEventCopyError("file_of_another_run");
      if (!Number.isSafeInteger(head.count) || head.count < 0 || !Array.isArray(head.columns)) throw new RunEventCopyError("file_invalid");
      for (const column of head.columns) fields(column, ["name", "type"]);
      yield { head, row: undefined };
    } else if (count < head.count) {
      fields(value, ["sha256", "row"]);
      if (!Array.isArray(value.row) || value.row.length !== head.columns.length ||
          value.row.some((v: unknown) => v !== null && typeof v !== "string")) throw new RunEventCopyError("file_invalid");
      const prefix = `{"sha256":"${value.sha256}","row":`;
      if (!line.startsWith(prefix) || !line.endsWith("}")) throw new RunEventCopyError("file_invalid");
      const row = line.slice(prefix.length, -1);
      if (value.sha256 !== sha256(row)) throw new RunEventCopyError("file_row_sum_differs");
      count++;
      yield { head, row };
    } else {
      fields(value, ["count", "sha256"]);
      if (value.count !== count || value.sha256 !== whole.digest("hex")) throw new RunEventCopyError("file_sum_differs");
      if (expectedSha256 !== undefined && value.sha256 !== expectedSha256) throw new RunEventCopyError("file_not_pinned");
      ended = true;
    }
    if (!ended) whole.update(`${line}\n`);
  }
  if (!ended) throw new RunEventCopyError("file_incomplete");
}

const BATCH_ROWS = 500;
const BATCH_CHARACTERS = 4 * 1024 * 1024;
const scratch = sql.raw("pg_temp.run_event_copy_check");

/** The scratch table has the current types but no constraints or defaults.
 * Never evaluate a new column's default while verifying an old file. */
export const createCopyCheck = sql`create temporary table run_event_copy_check on commit delete rows
  as select * from heartbeat_run_events with no data`;

/** Caller supplies a fresh pg_temp.run_event_copy_check and a local byte stream. */
export async function restoreRunEventLines(tx: Tx, run: RunEventCopyRun, stream: AsyncIterable<Buffer>, expectedSha256?: string) {
  const table = await runEventColumns(tx);
  let columns: RunEventCopyColumn[] = [];
  let batch: string[] = [];
  let characters = 0;
  const insert = async () => {
    if (batch.length === 0) return;
    // The types come from the table, never from the file.
    await tx.execute(sql`insert into ${scratch} (${sql.join(columns.map(({ name }) => sql.identifier(name)), sql`, `)})
      select ${sql.join(columns.map(({ type }, index) => sql`(given.row->>${sql.raw(String(index))})::${sql.raw(type)}`), sql`, `)}
      from json_array_elements(${`[${batch.join(",")}]`}::json) given(row)`);
    batch = [];
    characters = 0;
  };
  for await (const { head, row } of readRunEventLines(stream, run, expectedSha256)) {
    if (row === undefined) {
      columns = fileColumns(table, head.columns);
      continue;
    }
    batch.push(row);
    characters += row.length;
    if (batch.length === BATCH_ROWS || characters >= BATCH_CHARACTERS) await insert();
  }
  await insert();
  const differs = ({ name }: RunEventCopyColumn) => sql`stored.${sql.identifier(name)}::text is distinct from original.${sql.identifier(name)}::text`;
  const [result] = await tx.execute<{ stored: number; original: number; different: Record<string, number> }>(sql`
    select count(stored.seq)::int as stored, count(original.seq)::int as original,
      json_build_object(${sql.join(columns.map(column => sql`${column.name}::text, count(*) filter (where ${differs(column)})`), sql`, `)}) as different
    from ${scratch} stored
    full join (select * from heartbeat_run_events where run_id = ${run.runId}::uuid and company_id = ${run.companyId}::uuid) original on original.seq = stored.seq`);
  const different = Object.fromEntries(Object.entries(result!.different).filter(([, rows]) => rows > 0));
  return { columns, equal: result!.stored === result!.original && Object.keys(different).length === 0, rowsInFile: result!.stored,
    rowsInTable: result!.original, columnsCompared: columns.length, ...(Object.keys(different).length > 0 ? { different } : {}) };
}
