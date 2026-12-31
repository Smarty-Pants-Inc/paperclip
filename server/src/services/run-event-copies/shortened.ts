import { Writable } from "node:stream";
import { eq, getTableColumns, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRunEventShortenings, type Db } from "@paperclipai/db";
import { inSnapshot, uncompress } from "./file.js";
import { readRunEventLines, restoreRunEventLines, RunEventCopyError, writeRunEventLines,
  type RunEventCopyRun, type Tx } from "./lines.js";
import { openCopyStore, type CopyStore } from "./store.js";

type Mark = typeof heartbeatRunEventShortenings.$inferSelect;
type Event = typeof heartbeatRunEvents.$inferSelect;
type Address = RunEventCopyRun & Pick<Mark, "objectKey" | "storeId" | "contentSha256">;

export async function downloadOriginal(store: CopyStore, address: Address, timeoutMs: number) {
  const { companyId, runId, objectKey, storeId } = address;
  const prefix = `${companyId}/run-event-copies/v2/${runId}/`;
  if (store.id !== storeId || !objectKey.startsWith(prefix) ||
      !/^\d+-[a-f0-9-]+\.jsonl\.gz$/.test(objectKey.slice(prefix.length))) {
    throw new RunEventCopyError("copy_address_changed");
  }
  return store.download(objectKey, AbortSignal.timeout(timeoutMs));
}

export async function markFor(db: Pick<Db, "select">, runId: string) {
  const [mark] = await db.select().from(heartbeatRunEventShortenings)
    .where(eq(heartbeatRunEventShortenings.runId, runId));
  return mark;
}

// Use the same column order, driver codecs (notably NUL payloads), and
// downstream redaction as a normal page. Never return a prefix before EOF.
export async function originalPage(mark: Mark, after: number, limit: number) {
  const store = openCopyStore();
  try {
    const file = await downloadOriginal(store, mark, 10_000);
    try {
      const page: Event[] = [];
      const columns = Object.entries(getTableColumns(heartbeatRunEvents));
      let indices: number[] = [];
      let seq = -1;
      for await (const { head, row } of readRunEventLines(uncompress(file.body()), mark, mark.contentSha256)) {
        if (row === undefined) {
          indices = columns.map(([, c]) => head.columns.findIndex(({ name }) => name === c.name));
          seq = head.columns.findIndex(({ name }) => name === "seq");
          if (indices.includes(-1)) throw new RunEventCopyError("file_columns_differ");
        } else if (page.length < limit) {
          const values = JSON.parse(row) as (string | null)[];
          if (Number(values[seq]) <= after) continue;
          const event = Object.fromEntries(columns.map(([key, column], index) => {
            const value = values[indices[index]!]!;
            return [key, value === null ? null : column.dataType === "date" ? new Date(value)
              : column.dataType === "number" ? Number(value) : column.mapFromDriverValue(value)];
          })) as Event;
          if (event.companyId !== mark.companyId || event.runId !== mark.runId) throw new RunEventCopyError("file_of_another_run");
          page.push(event);
        }
      }
      return page;
    } finally { await file.close(); }
  } finally { store.close(); }
}

export async function rowSum(tx: Tx, run: RunEventCopyRun, beforeSeq?: number) {
  return writeRunEventLines(tx, run, new Writable({ write(_chunk, _encoding, done) { done(); } }), AbortSignal.timeout(600_000), beforeSeq);
}

// Lock the parent (also blocking new foreign-key references) and every
// existing event, so a concurrent in-place change cannot slip past the sum.
export async function lockRows(tx: Tx, run: RunEventCopyRun) {
  const [locked] = await tx.execute(sql`select id from heartbeat_runs
    where id=${run.runId} and company_id=${run.companyId} for update`);
  if (!locked) throw new RunEventCopyError("run_missing");
  await tx.execute(sql`select count(*) from
    (select 1 from heartbeat_run_events where run_id=${run.runId} for update) locked`);
}

// A recheck may renew the note but never upload from the reduced table.
// A restore touches only missing rows and the one column that can be cut.
export async function withOriginal<T>(db: Db, store: CopyStore, mark: Mark,
  apply: (tx: Tx, file: { count: number; bytes: number; contentBytes: number }) => Promise<T>) {
  const file = await downloadOriginal(store, mark, 600_000);
  try {
    return await inSnapshot(db, async tx => {
      await lockRows(tx, mark);
      const [current] = await tx.execute(sql`select 1 from heartbeat_run_event_shortenings s
        join heartbeat_runs r on r.id=s.run_id and r.company_id=s.company_id
        where s.run_id=${mark.runId} and s.company_id=${mark.companyId} and s.store_id=${mark.storeId}
          and s.object_key=${mark.objectKey} and s.content_sha256=${mark.contentSha256} and s.kept_sha256=${mark.keptSha256}
          and r.next_event_seq>=s.next_event_seq and r.finished_at=s.run_finished_at for update of s`);
      if (!current || (await rowSum(tx, mark, mark.nextEventSeq)).sha256 !== mark.keptSha256) throw new RunEventCopyError("remaining_rows_changed");
      await tx.execute(sql`create temporary table run_event_copy_check (like heartbeat_run_events) on commit drop`);
      let contentBytes = 0;
      async function* bytes() {
        for await (const part of uncompress(file.body())) { contentBytes += part.length; yield part; }
      }
      const checked = await restoreRunEventLines(tx, mark, bytes(), mark.contentSha256);
      const [foreign] = await tx.execute(sql`select 1 from pg_temp.run_event_copy_check
        where company_id<>${mark.companyId} or run_id<>${mark.runId} or seq>=${mark.nextEventSeq} limit 1`);
      if (foreign) throw new RunEventCopyError("file_of_another_run");
      return apply(tx, { count: checked.rowsInFile, bytes: file.bytes, contentBytes });
    }, "locked");
  } finally { await file.close(); }
}

export async function putBack(db: Db, store: CopyStore, run: RunEventCopyRun) {
  const mark = await markFor(db, run.runId);
  if (!mark || mark.companyId !== run.companyId) throw new RunEventCopyError("not_shortened");
  return withOriginal(db, store, mark, async (tx, file) => {
    await tx.execute(sql`insert into heartbeat_run_events as e select * from pg_temp.run_event_copy_check
      on conflict (run_id, seq) do update set payload=excluded.payload
      where e.payload is distinct from excluded.payload`);
    if ((await rowSum(tx, run, mark.nextEventSeq)).sha256 !== mark.contentSha256) throw new RunEventCopyError("restore_differs");
    await tx.execute(sql`delete from heartbeat_run_event_shortenings where run_id=${run.runId}`);
    return { restored: file.count };
  });
}
