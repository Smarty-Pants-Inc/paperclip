import { randomUUID } from "node:crypto";
import { Writable } from "node:stream";
import { sql } from "drizzle-orm";
import { fileStorageDb, type Db } from "@paperclipai/db";
import { compareFile, encode, inSnapshot, privateCopy } from "./file.js";
import { RunEventCopyError, writeRunEventLines, type RunEventCopyRun } from "./lines.js";
import { sealedFolder, validFileName } from "./sealed.js";
import { markFor, withOriginal } from "./shortened.js";
import type { CopyStore, Download } from "./store.js";

export type Options = { only?: RunEventCopyRun; days: number; tries: number; minutes: number };
type Candidate = RunEventCopyRun & { revision: string; previous: string | null; tried: string; finished: string };
type Publication = { note: string; start: string; objectKey: string | null; wrappedKey: Record<string, unknown> | null };
type Attempt = Candidate & Publication;
type Reason = { bucket: string; reason: string; count: number };
const reports = ["file_unreadable", "columns_differ", "rows_lost"];

// The scratch restore checks the configured store separately, before opening the file.
export function runEventCopyCountsSql(note: string, run: string) {
  return sql.raw(`(${note}.kind='event_copy' and ${note}.state='verified' and ${note}.object_key is not null
    and ${note}.wrapped_key is not null
    and ${note}.object_key like ${run}.company_id::text || '/run-event-copies/sealed/' || ${run}.id::text || '/%.jsonl.gz.sealed'
    and ${note}.company_id=${run}.company_id and ${note}.run_finished_at=${run}.finished_at
    and ${note}.next_event_seq=${run}.next_event_seq)`);
}

// One classification for both the walk and the final census. A named retry opts into
// mismatches but never bypasses the store, age, log or ten-minute checks.
function scope(options: Options, store: string, at: string) {
  const { only } = options;
  return sql`with runs as (
    select r.id, r.company_id, r.xmin::text as revision, n.xmin::text as previous,
      r.finished_at, coalesce(n.started_at, '-infinity') as tried,
      case when s.run_id is not null and (s.company_id<>r.company_id or s.store_id<>${store}) then 'other_store'
        when s.next_event_seq<>r.next_event_seq then 'shortened_run_changed'
        when n.kind <> 'event_copy' then 'other_kind'
        when n.company_id<>r.company_id or n.store_id<>${store} then 'other_store'
        when ${runEventCopyCountsSql("n", "r")} then 'verified'
        when r.log_store not in ('', 'local_file', 's3_segments', 's3_archive') then 'other_log'
        when r.finished_at > ${at}::timestamptz - ${options.days * 24} * interval '1 hour' then 'too_young'
        when n.state='mismatch' and not ${Boolean(only)} then 'reported'
        when n.started_at > ${at}::timestamptz - interval '10 minutes' then 'recent'
        when n.state='mismatch' then 'reported'
        when n.run_id is null then 'untried'
        when n.state='verified' then 'changed'
        else 'retry' end as category, n.reason
    from heartbeat_runs r left join heartbeat_run_event_copies n on n.run_id=r.id
      left join heartbeat_run_event_shortenings s on s.run_id=r.id
    where r.finished_at is not null and r.status in ('succeeded','failed','cancelled','timed_out','interrupted')
    ${only ? sql`and r.id=${only.runId}::uuid and r.company_id=${only.companyId}::uuid` : sql.empty()}
  )`;
}

async function census(db: Db, options: Options, store: string) {
  const rows = await db.execute<Reason>(sql`${scope({ ...options, only: undefined }, store, "now")}
    select case when category in ('verified','reported') then category
      when category in ('retry','untried','changed') then 'ready' else 'passed' end as bucket,
      case when category='reported' then reason else category end as reason, count(*)::int as count
    from runs group by 1,2`);
  const total = (name?: string) => rows.reduce((sum, r) => sum + (!name || name === r.bucket ? r.count : 0), 0);
  const withCopy = total("verified");
  return { withCopy, withoutCopy: total() - withCopy, reported: total("reported"), passedOver: total("passed"),
    byReason: Object.fromEntries(rows.map(r => [r.reason, r.count])) };
}

// A fixed horizon keeps our own attempts behind the ten-minute fence even on a long pass.
// Carry microseconds as text. Never OFFSET over a set that shrinks with every commit.
async function* candidates(db: Db, options: Options, store: string) {
  const [clock] = await db.execute<{ at: string }>(sql`select clock_timestamp()::text as at`);
  const query = scope(options, store, clock!.at);
  let after = sql.empty();
  for (;;) {
    const page = await db.execute<Candidate>(sql`${query}
      select id::text as "runId", company_id::text as "companyId", revision, previous,
        tried::text as tried, finished_at::text as finished from runs
      where (category in ('untried','changed','retry') or (${Boolean(options.only)} and category='reported')) ${after}
      order by runs.tried, finished_at, id limit 100`);
    yield* page;
    if (page.length < 100) return;
    const last = page.at(-1)!;
    after = sql`and (tried, finished_at, id) > (${last.tried}::timestamptz, ${last.finished}::timestamptz, ${last.runId}::uuid)`;
  }
}

// Commit before any store I/O. Two walkers seeing the same row cannot both replace it.
// The returned row version also fences a late reply, a reset or an overtaken command.
async function begin(db: Db, run: Candidate, store: string): Promise<Attempt | null> {
  const target = sql`select id, company_id, finished_at from heartbeat_runs where id=${run.runId}::uuid
    and company_id=${run.companyId}::uuid and xmin::text=${run.revision} for share`;
  const change = run.previous === null
    ? sql`insert into heartbeat_run_event_copies (run_id,company_id,run_finished_at,state,store_id,started_at)
        select id,company_id,finished_at,'copying',${store},clock_timestamp() from target
        on conflict (run_id) do nothing`
    : sql`update heartbeat_run_event_copies n set state='copying', reason=null, started_at=clock_timestamp(),
        run_finished_at=(select finished_at from target)
        where run_id=${run.runId}::uuid and company_id=${run.companyId}::uuid and exists(select from target)
          and n.xmin::text=${run.previous} and n.kind='event_copy' and n.store_id=${store}
          and n.started_at<=clock_timestamp()-interval '10 minutes'`;
  const [started] = await db.execute<Publication>(sql`with target as (${target}) ${change}
    returning xmin::text as note, (extract(epoch from started_at)*1000000)::bigint::text as start,
      object_key as "objectKey", wrapped_key as "wrappedKey"`);
  return started ? { ...run, ...started } : null;
}

function ours(run: Attempt) {
  return sql`run_id=${run.runId}::uuid and company_id=${run.companyId}::uuid and kind='event_copy'
    and state='copying' and xmin::text=${run.note}`;
}

async function uploadSignal(db: Db, run: Attempt) {
  const before = performance.now();
  const [row] = await db.execute<{ ms: number }>(sql`
    select extract(epoch from started_at + interval '10 minutes' - clock_timestamp())::float8 * 1000 as ms
    from heartbeat_run_event_copies where ${ours(run)}`);
  if (!row) throw new RunEventCopyError("superseded");
  // Charge the entire round trip, not just time after the server answered.
  const remaining = Math.floor(row.ms - (performance.now() - before));
  if (remaining <= 0) throw new RunEventCopyError("upload_expired");
  return AbortSignal.timeout(remaining);
}

async function copy(db: Db, store: CopyStore, run: Attempt) {
  // Once our note is committed, shortening cannot start: it requires a
  // locked, verified note. Check the independent mark before any encoding.
  const mark = await markFor(db, run.runId);
  if (mark) {
    if (mark.companyId !== run.companyId) throw new RunEventCopyError("rows_of_another_company");
    return withOriginal(db, store, mark, async (tx, file) => {
      const [published] = await tx.execute(sql`update heartbeat_run_event_copies set state='verified', reason=null,
        object_key=${mark.objectKey}, wrapped_key=${JSON.stringify(mark.wrappedKey)}::jsonb,
        object_version=null, byte_size=${file.bytes}, content_bytes=${file.contentBytes},
        content_sha256=${mark.contentSha256}, event_count=${file.count}, next_event_seq=${mark.nextEventSeq},
        verified_at=clock_timestamp() where ${ours(run)} returning run_id`);
      if (!published) throw new RunEventCopyError("superseded");
      return "reused" as const;
    });
  }
  const folder = sealedFolder(run);
  const files: Download[] = [];
  const spool = await privateCopy();
  const timeout = () => AbortSignal.timeout(600_000);
  try {
    // Only an address with a committed key can be opened. An upload
    // interrupted before publication is deliberately never adopted.
    const names = await store.list(folder, timeout());
    if (run.objectKey && run.wrappedKey && validFileName(run, run.objectKey)) {
      if (!names.has(run.objectKey)) throw new RunEventCopyError("download_missing");
      files.push(await store.download(run, run.objectKey, run.wrappedKey, timeout()));
    }
    const name = `${folder}${run.start}-${randomUUID()}.jsonl.gz.sealed`;
    const { first, bytes, match } = await inSnapshot(db, async tx => {
      const first = await encode(tx, run, store.seal(run, name), spool.sink, timeout());
      if (first.revision !== run.revision) throw new RunEventCopyError("run_changed");
      const bytes = first.header.length + await spool.size();
      let match: Download | undefined;
      const findings = new Set<string>();
      for (const file of files) {
        const result = await compareFile(tx, run, file, first, bytes);
        if (result === "same") match = file;
        else if (result !== "more") findings.add(result);
      }
      for (const reason of reports) if (findings.has(reason)) throw new RunEventCopyError(reason);
      return { first, bytes, match };
    });
    let chosen = match;
    if (!chosen) {
      const signal = await uploadSignal(db, run);
      await store.upload(name, spool.body(bytes - first.header.length, 0, first.header), bytes, signal);
      chosen = await store.download(run, name, first.wrappedKey, timeout());
      files.push(chosen);
    }
    const file = chosen;
    await inSnapshot(db, async tx => {
      const [locked] = await tx.execute(sql`select 1 from heartbeat_runs where id=${run.runId}::uuid
        and company_id=${run.companyId}::uuid and xmin::text=${run.revision} for share`);
      if (!locked) throw new RunEventCopyError("run_changed");
      const second = await writeRunEventLines(tx, run, new Writable({ write(_chunk, _enc, done) { done(); } }), timeout());
      if (second.revision !== first.revision || second.nextEventSeq !== first.nextEventSeq || second.wireSha256 !== first.wireSha256)
        throw new RunEventCopyError("rows_changed");
      const checked = await compareFile(tx, run, file, first, bytes);
      if (checked !== "same") throw new RunEventCopyError(checked === "more" ? "file_unreadable" : checked);
      const [published] = await tx.execute(sql`update heartbeat_run_event_copies set state='verified', reason=null,
          object_key=${file.name}, wrapped_key=${JSON.stringify(file.wrappedKey)}::jsonb,
          object_version=null, byte_size=${file.bytes}, content_bytes=${first.bytes},
          content_sha256=${first.sha256}, event_count=${first.count}, next_event_seq=${first.nextEventSeq}::bigint,
          verified_at=clock_timestamp() where ${ours(run)} returning run_id`);
      if (!published) throw new RunEventCopyError("superseded");
    }, true);
    return match ? "reused" : "copied";
  } finally {
    await Promise.allSettled([spool.close(), ...files.map(file => file.close())]);
  }
}

export async function copyRuns(db: Db, store: CopyStore, options: Options) {
  const until = performance.now() + options.minutes * 60_000;
  const failures: Record<string, number> = {};
  const stats = { tries: 0, copied: 0, reused: 0, errors: 0, failures };
  for await (const candidate of candidates(db, options, store.id)) {
    if (performance.now() >= until) break;
    const run = await begin(db, candidate, store.id);
    if (!run) continue;
    stats.tries++;
    try {
      const result = await copy(fileStorageDb(db), store, run);
      stats[result]++;
    } catch (error) {
      const reason = error instanceof RunEventCopyError ? error.code : "operation_failed";
      const report = reports.includes(reason);
      if (!report) {
        stats.errors++;
        failures[reason] = (failures[reason] ?? 0) + 1;
      }
      // Never undo a verification whose COMMIT answer was lost.
      await db.execute(sql`update heartbeat_run_event_copies set state=${report ? "mismatch" : "waiting"},
        reason=${reason} where ${ours(run)}`);
    }
    if (stats.tries >= options.tries) break;
  }
  return { ...stats, ...await census(db, options, store.id) };
}
