import { Writable } from "node:stream";
import { eq, getTableColumns, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRunEventShortenings, type Db } from "@paperclipai/db";
import { inSnapshot, uncompress } from "./file.js";
import { fileColumns, readRunEventLines, restoreRunEventLines, RunEventCopyError, runEventColumns, runEventRowSql,
  writeRunEventLines, type RunEventCopyColumn, type RunEventCopyRun, type Tx } from "./lines.js";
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
export async function originalPage(db: Db, mark: Mark, after: number, limit: number) {
  const store = openCopyStore();
  try {
    const file = await downloadOriginal(store, mark, 10_000);
    try {
      const page: Event[] = [];
      const columns = Object.entries(getTableColumns(heartbeatRunEvents));
      let fields: { key: string; column: (typeof columns)[number][1]; index: number }[] = [];
      let seq = -1;
      for await (const { head, row } of readRunEventLines(uncompress(file.body()), mark, mark.contentSha256)) {
        if (row === undefined) {
          const projection = fileColumns(await runEventColumns(db), head.columns);
          seq = projection.findIndex(({ name }) => name === "seq");
          // Only decode fields the file contains, not fields added by a
          // later server. Defaults belong to the actual INSERT on restore.
          fields = columns.flatMap(([key, column]) => {
            const index = projection.findIndex(c => c.name === column.name);
            return index < 0 ? [] : [{ key, column, index }];
          });
        } else if (page.length < limit) {
          const values = JSON.parse(row) as (string | null)[];
          if (Number(values[seq]) <= after) continue;
          const event = Object.fromEntries(fields.map(({ key, column, index }) => {
            const value = values[index]!;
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

export async function rowSum(tx: Tx, run: RunEventCopyRun, columns: RunEventCopyColumn[], beforeSeq?: number) {
  return writeRunEventLines(tx, run, new Writable({ write(_chunk, _encoding, done) { done(); } }),
    AbortSignal.timeout(600_000), beforeSeq, columns);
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
// A restore also reconciles exact replays of removed events.
export async function withOriginal<T>(db: Db, store: CopyStore, mark: Mark,
  apply: (tx: Tx, file: { count: number; bytes: number; contentBytes: number; columns: RunEventCopyColumn[] }) => Promise<T>) {
  const file = await downloadOriginal(store, mark, 600_000);
  try {
    return await inSnapshot(db, async tx => {
      await lockRows(tx, mark);
      const [current] = await tx.execute(sql`select 1 from heartbeat_run_event_shortenings s
        join heartbeat_runs r on r.id=s.run_id and r.company_id=s.company_id
        where s.run_id=${mark.runId} and s.company_id=${mark.companyId} and s.store_id=${mark.storeId}
          and s.object_key=${mark.objectKey} and s.content_sha256=${mark.contentSha256} and s.kept_sha256=${mark.keptSha256}
          and r.next_event_seq>=s.next_event_seq and r.finished_at=s.run_finished_at for update of s`);
      if (!current) throw new RunEventCopyError("remaining_rows_changed");
      await tx.execute(sql`create temporary table run_event_copy_check on commit drop
        as select * from heartbeat_run_events with no data`);
      let contentBytes = 0;
      async function* bytes() {
        for await (const part of uncompress(file.body())) { contentBytes += part.length; yield part; }
      }
      const checked = await restoreRunEventLines(tx, mark, bytes(), mark.contentSha256);
      const [foreign] = await tx.execute(sql`select 1 from pg_temp.run_event_copy_check
        where company_id<>${mark.companyId} or run_id<>${mark.runId} or seq>=${mark.nextEventSeq} limit 1`);
      if (foreign) throw new RunEventCopyError("file_of_another_run");
      const kept = await rowSum(tx, mark, checked.columns, mark.nextEventSeq);
      if (kept.sha256 !== mark.keptSha256) throw new RunEventCopyError("remaining_rows_changed");
      return apply(tx, { count: checked.rowsInFile, bytes: file.bytes, contentBytes, columns: checked.columns });
    }, "locked");
  } finally { await file.close(); }
}

export async function putBack(db: Db, store: CopyStore, run: RunEventCopyRun) {
  const mark = await markFor(db, run.runId);
  if (!mark || mark.companyId !== run.companyId) throw new RunEventCopyError("not_shortened");
  return withOriginal(db, store, mark, async (tx, file) => {
    // Only database receipt metadata can change on a retransmission. A
    // collision on either source key must agree on every other file field,
    // including the actual payload, not just a supplied payload digest.
    const content = file.columns.filter(c => !["id", "seq", "created_at"].includes(c.name));
    const replay = sql`e.company_id=${run.companyId} and e.run_id=${run.runId} and e.seq>=${mark.nextEventSeq}
      and (e.source_event_id=s.source_event_id or
           (e.source_instance_id=s.source_instance_id and e.source_seq=s.source_seq))`;
    const [conflict] = await tx.execute(sql`select 1 from heartbeat_run_events e join pg_temp.run_event_copy_check s
      on ${replay} where ${runEventRowSql("e", content)} is distinct from ${runEventRowSql("s", content)} limit 1`);
    if (conflict) throw new RunEventCopyError("replay_conflict");
    await tx.execute(sql`delete from heartbeat_run_events e using pg_temp.run_event_copy_check s where ${replay}`);

    // Omit new columns on INSERT so the table chooses their defaults.
    // On retained rows, never replace those columns or evaluate defaults.
    const fields = sql.join(file.columns.map(c => sql.identifier(c.name)), sql`, `);
    await tx.execute(sql`update heartbeat_run_events e set payload=s.payload from pg_temp.run_event_copy_check s
      where e.run_id=${run.runId} and e.seq=s.seq and e.payload is distinct from s.payload`);
    await tx.execute(sql`insert into heartbeat_run_events (${fields})
      select ${fields} from pg_temp.run_event_copy_check s where not exists
        (select from heartbeat_run_events e where e.run_id=${run.runId} and e.seq=s.seq)`);
    if ((await rowSum(tx, run, file.columns, mark.nextEventSeq)).sha256 !== mark.contentSha256)
      throw new RunEventCopyError("restore_differs");
    await tx.execute(sql`delete from heartbeat_run_event_shortenings where run_id=${run.runId}`);
    return { restored: file.count };
  });
}
