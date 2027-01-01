import { readFile } from "node:fs/promises";
import { parseArgs } from "node:util";
import { sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { queryWorkPreviewsForRuns } from "../heartbeat/run-work-preview.js";
import { settledRunSql } from "../tool-access/connections/tool-invocation-liveness.js";
import { runEventCopyCountsSql } from "./copies.js";
import { inSnapshot, uncompress } from "./file.js";
import { fileColumns, readRunEventLines, runEventColumns, RunEventCopyError, type RunEventCopyColumn, type RunEventCopyRun, type Tx } from "./lines.js";
import { downloadOriginal, lockRows, rowSum } from "./shortened.js";
import type { CopyStore } from "./store.js";

type Candidate = RunEventCopyRun & {
  contentSha256: string; objectKey: string; storeId: string; wrappedKey: Record<string, unknown>; reason: string | null;
};
const uuid = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
/** How long a run must have been over, and its conversation quiet. Never less than `least`: most people come back within it. */
export const SHORTEN_DAYS = { least: 3, usual: 14 };

export async function shortenOptions(args: string[]) {
  const { values, positionals } = parseArgs({ args, allowPositionals: true, options: {
    apply: { type: "boolean" }, limit: { type: "string" }, "archive-check": { type: "string" },
    days: { type: "string", default: String(SHORTEN_DAYS.usual) },
    "max-content-mb": { type: "string", default: "30" },
  } });
  const [companyId, ...ids] = positionals.map(id => id.toLowerCase());
  const limit = values.limit === undefined ? ids.length : Number(values.limit);
  const days = /^\d+$/.test(values.days) ? Number(values.days) : 0;
  const maxBytes = /^\d+$/.test(values["max-content-mb"]) ? Number(values["max-content-mb"]) * 1_000_000 : 0;
  if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) throw new RunEventCopyError("usage");
  if (!companyId || !uuid.test(companyId) || ids.some(id => !uuid.test(id)) ||
      (values.limit !== undefined && (ids.length || !/^\d+$/.test(values.limit))) ||
      !Number.isSafeInteger(limit) || limit < 1 || limit > 10000 || days < SHORTEN_DAYS.least || days > 3650) throw new RunEventCopyError("usage");

  // This is the independent comparator's output, not a list of copy notes.
  // Never take a store credential, read the archive, or manufacture approval.
  const checks = new Map<string, string>();
  if (values["archive-check"] !== undefined) {
    const rows = JSON.parse(await readFile(values["archive-check"], "utf8"));
    if (!Array.isArray(rows)) throw new RunEventCopyError("invalid_archive_check");
    for (const row of rows) {
      if (row?.companyId !== companyId || typeof row.runId !== "string" || !uuid.test(row.runId) || typeof row.contentSha256 !== "string" ||
          !/^[a-f0-9]{64}$/.test(row.contentSha256) || checks.has(row.runId.toLowerCase())) throw new RunEventCopyError("invalid_archive_check");
      checks.set(row.runId.toLowerCase(), row.contentSha256);
    }
  }
  if (values.apply && !checks.size && !ids.length) throw new RunEventCopyError("archive_check_required");
  return { companyId, ids, limit, days, maxBytes, checks, hasManifest: values["archive-check"] !== undefined, apply: values.apply === true };
}
type Options = Awaited<ReturnType<typeof shortenOptions>>;

// Only closed tasks with a known conversation. A retry can pin the row count
// of both the source and the previous writer, so check the whole task.
const task = (r: string) => sql.raw(`coalesce(${r}.issue_id::text, ${r}.native_issue_id::text,
  ${r}.context_snapshot->>'issueId', ${r}.context_snapshot->>'taskId')`);

// A single decision supplies both the reason in a named report and the
// guard rechecked under locks. Separate probes let the session index work
// independently of task matching. Null session IDs do not link tasks.
function classify({ companyId, days, maxBytes }: Options, storeId: string, restrict: SQL, named = false) {
  const join = named ? sql`left join` : sql`join`;
  const quiet = sql`now() - ${days * 24} * interval '1 hour'`;
  return sql`select r.id::text as "runId", r.company_id::text as "companyId",
      n.content_sha256 as "contentSha256", n.store_id as "storeId", n.object_key as "objectKey", n.wrapped_key as "wrappedKey",
      case
        when exists (select from heartbeat_run_event_shortenings s where s.run_id=r.id) then 'already_shortened'
        when ${runEventCopyCountsSql("n", "r")} is not true or n.store_id<>${storeId}
          or n.content_sha256 is null or n.object_version is not null then 'no_verified_copy'
        when n.content_bytes is null or n.content_bytes not between 1 and ${maxBytes} then 'content_too_large'
        when r.finished_at > ${quiet} then 'too_young'
        when not ${settledRunSql(sql`n.run_id`)} or coalesce(r.result_json,'{}'::jsonb) ? 'contentDeletedAt'
          or exists (select from heartbeat_run_events e where e.run_id=r.id and e.seq>=r.next_event_seq) then 'run_unsettled'
        when i.id is null then 'task_unavailable'
        when i.status not in ('done','cancelled') or i.checkout_run_id is not null or i.execution_run_id is not null
          or i.monitor_next_check_at is not null then 'task_open'
        when exists (select from issue_thread_interactions q where q.company_id=i.company_id
          and (q.issue_id=i.id or q.source_run_id=r.id) and q.status='pending') then 'question_open'
        when exists (select from native_run_finalizations f where f.company_id=i.company_id
          and (f.issue_id=i.id or f.run_id=r.id) and
          (f.recovery_state in ('awaiting_evidence','awaiting_runner_reattach','resuming_session','bootstrap_incomplete')
            or f.lease_owner is not null or f.next_attempt_at is not null)) then 'recovery_open'
        when exists (select from issue_recovery_actions a where a.company_id=i.company_id
          and (a.source_issue_id=i.id or a.recovery_issue_id=i.id)
          and (a.status not in ('resolved','cancelled') or a.evidence->>'continuationDelivery'='pending'
            or a.evidence#>>'{legacyWorkspaceRehome,wake}'='pending' or a.evidence#>>'{releasedWorkspaceWriter,wake}'='pending'
            or a.evidence#>>'{systemRecovery,state}' in ('scheduled','running','awaiting_evidence'))) then 'recovery_open'
        when exists (select from issue_relations l join issues child on child.id=l.related_issue_id
          where l.issue_id=i.id and l.type='blocks' and child.status not in ('done','cancelled')) then 'dependent_open'
        when exists (select from agent_wakeup_requests w where w.company_id=i.company_id
          and w.status in ('queued','deferred_issue_execution','claimed')
          and (w.run_id=r.id or w.payload->>'issueId'=i.id::text or w.payload->>'taskId'=i.id::text)) then 'wake_pending'
        when exists (select from heartbeat_runs other where other.company_id=i.company_id
          and other.status in ('running','queued','scheduled_retry') and ${task("other")}=i.id::text) then 'task_running'
        when exists (select from heartbeat_runs other where other.company_id=i.company_id
          and other.status in ('running','queued','scheduled_retry') and other.native_session_id=r.native_session_id)
          then 'session_running'
        when exists (select from issue_approvals l join approvals a on a.id=l.approval_id
          where l.issue_id=i.id and a.status in ('pending','revision_requested')) then 'approval_open'
        when not exists (select from heartbeat_runs newer where newer.company_id=i.company_id
          and newer.agent_id=r.agent_id and ${task("newer")}=i.id::text
          and (newer.created_at,newer.id)>(r.created_at,r.id) and newer.finished_at is not null
          and newer.native_session_id is not distinct from r.native_session_id offset 1)
          and (exists (select from heartbeat_runs recent where recent.company_id=i.company_id
            and recent.agent_id=r.agent_id and ${task("recent")}=i.id::text
            and (recent.finished_at is null or recent.finished_at > ${quiet}))
          or exists (select from heartbeat_runs recent where recent.company_id=i.company_id
            and recent.native_session_id=r.native_session_id and (recent.finished_at is null or recent.finished_at > ${quiet})))
          then 'conversation_recent'
      end as reason
    from heartbeat_runs r ${join} heartbeat_run_event_copies n on n.run_id=r.id and n.company_id=r.company_id
    ${join} issues i on i.company_id=r.company_id and i.id::text=${task("r")}
    where r.company_id=${companyId} and ${restrict}`;
}

// Bound correlated work to a page of the oldest plausible candidates. A
// manifest restricts previews and writes identically, including an empty list.
async function* candidates(db: Db, storeId: string, options: Options, names: string[]) {
  let remaining = options.limit;
  if (names.length || options.hasManifest) {
    // Order only IDs first: retain the unfiltered names for reporting,
    // without loading wrapped keys for a whole manifest at once.
    const ordered = await db.execute<{ id: string }>(sql`select id from heartbeat_runs
      where company_id=${options.companyId} and id=any(${sql.param(names)}::uuid[]) order by finished_at,id`);
    for (let start = 0; start < ordered.length; start += 64) {
      const ids = ordered.slice(start, start + 64).map(row => row.id);
      if (!remaining) {
        for (const runId of ids) yield { runId, reason: "limit_reached" } as const;
        continue;
      }
      const rows = await db.execute<Candidate>(sql`${classify(options, storeId, sql`r.id=any(${sql.param(ids)}::uuid[])`, true)}
        order by r.finished_at,r.id`);
      for (const row of rows) {
        if (!remaining) yield { runId: row.runId, reason: "limit_reached" } as const;
        else {
          if (!row.reason) remaining--;
          yield row;
        }
      }
    }
    return;
  }
  let after = sql.empty();
  while (remaining > 0) {
    const page = await db.execute<{ id: string; finished: string }>(sql`
      select r.id, r.finished_at::text as finished from heartbeat_run_event_copies n join heartbeat_runs r on r.id=n.run_id
      where n.company_id=${options.companyId} and ${runEventCopyCountsSql("n", "r")} and n.store_id=${storeId}
        and n.content_bytes between 1 and ${options.maxBytes} and r.finished_at<=now()-${options.days * 24}*interval '1 hour'
        and not exists (select from heartbeat_run_event_shortenings s where s.run_id=r.id)
        ${after} order by r.finished_at,r.id limit 64`);
    if (!page.length) return;
    const ids = page.map(r => r.id);
    const rows = await db.execute<Candidate>(sql`${classify(options, storeId, sql`r.id=any(${sql.param(ids)}::uuid[])`)}
      order by r.finished_at,r.id`);
    for (const row of rows) {
      if (row.reason) continue;
      yield row;
      remaining--;
      if (!remaining) return;
    }
    if (page.length < 64) return;
    const last = page.at(-1)!;
    after = sql`and (r.finished_at,r.id)>(${last.finished}::timestamptz,${last.id}::uuid)`;
  }
}

// Transform only the allowlisted JSON subtrees. Work in PostgreSQL to
// preserve numeric precision, distinguish JSON null and count Unicode
// characters rather than UTF-16 code units. Both helpers are session-local.
async function plan(tx: Tx, runId: string) {
  await tx.execute(sql`create temporary table event_changes(id bigint primary key, preview jsonb) on commit drop`);
  await tx.execute(sql`create or replace function pg_temp.event_clip(v jsonb) returns jsonb
    language plpgsql immutable strict as $$
    begin
      case jsonb_typeof(v)
        when 'string' then return to_jsonb(left(v#>>'{}',300));
        when 'object' then return coalesce((select jsonb_object_agg(key,pg_temp.event_clip(value)) from jsonb_each(v)),v);
        when 'array' then return coalesce((select jsonb_agg(pg_temp.event_clip(value) order by ordinality)
          from jsonb_array_elements(v) with ordinality),v);
        else return v;
      end case;
    end $$`);
  await tx.execute(sql`create or replace function pg_temp.event_preview(t text, body jsonb) returns jsonb
    language plpgsql immutable strict as $$
    declare p jsonb := body#>'{prpEvent,payload}'; k text; paths text[]; field text; loc text[];
    begin
      k := coalesce(p->>'kind',p#>>'{item,kind}',p#>>'{item,type}');
      if t in ('tool.execution.started','tool.execution.completed') then paths := array['subject','output'];
      elsif t in ('session.started','session.resumed') then paths := array['context.baseInstructions'];
      elsif t in ('item.started','item.delta','item.completed')
        and k in ('dynamicToolCall','commandExecution','mcpToolCall','fileChange','webSearch','tool_use','tool_result')
        then paths := array['item.input','item.result'];
      else return body;
      end if;
      foreach field in array paths loop
        loc := array['prpEvent','payload'] || string_to_array(field,'.');
        if body#>loc is not null then body := jsonb_set(body,loc,pg_temp.event_clip(body#>loc),false); end if;
      end loop;
      return body;
    end $$`);
  await tx.execute(sql`with events as materialized (
      select id, seq, event_type t, payload, payload#>'{prpEvent,payload}' p,
        payload#>>'{prpEvent,payload,executionId}' call_id from heartbeat_run_events
      where run_id=${runId} and event_type in ('tool.execution.started','tool.execution.completed','tool.execution.progressed',
        'item.started','item.delta','item.completed','run.performance.span','session.started','session.resumed')
    ), calls as (
      select call_id, min(seq) filter(where t='tool.execution.started') first_seq,
        max(seq) filter(where t='tool.execution.completed') last_seq
      from events where t in ('tool.execution.started','tool.execution.completed') and jsonb_typeof(p->'executionId')='string'
        and btrim(call_id)<>'' group by call_id having count(*)=2
    ), changes as materialized (
      select id, payload, case
        when t='item.delta' and coalesce(p->>'kind',p#>>'{item,kind}',p#>>'{item,type}')='reasoning' then null
        when t='run.performance.span' and payload->>'outcome'='ok' then null
        when t='tool.execution.progressed' and jsonb_typeof(p->'executionId')='string'
          and seq>first_seq and seq<last_seq then null
        else pg_temp.event_preview(t,payload) end preview
      from events left join calls using(call_id)
      where payload is not null and not (payload ? '$paperclipRunEventJsonV1')
    )
    insert into event_changes select id,preview from changes where preview is distinct from payload`);
  const [counts] = await tx.execute<{ removed: number; clipped: number }>(sql`select
    count(*) filter(where preview is null)::int removed, count(preview)::int clipped from event_changes`);
  return counts!;
}

async function shortenOne(db: Db, store: CopyStore, run: Candidate, options: Options) {
  const checked = options.checks.get(run.runId) === run.contentSha256;
  if (options.apply && !checked) throw new RunEventCopyError("archive_check_required");
  const file = await downloadOriginal(store, run, 600_000);
  try {
    return await inSnapshot(db, async tx => {
      await lockRows(tx, run);
      const confirm = async () => {
        const [current] = await tx.execute<Candidate>(sql`${classify(options, store.id, sql`r.id=${run.runId}`)}
          for update of n,i`);
        if (!current || current.reason || current.objectKey !== run.objectKey || current.contentSha256 !== run.contentSha256)
          throw new RunEventCopyError("eligibility_changed");
      };
      await confirm();
      // Check through EOF and reproduce the digest on the locked rows,
      // using exactly the file's columns, even after an additive migration.
      const table = await runEventColumns(tx);
      let columns: RunEventCopyColumn[] | undefined;
      for await (const { head, row } of readRunEventLines(uncompress(file.body()), run, run.contentSha256)) {
        if (row === undefined) columns = fileColumns(table, head.columns);
      }
      if (!columns) throw new RunEventCopyError("file_incomplete");
      // Unlike restoration, removing rows needs every column. Requeue
      // the old address for comparison and replacement, never on preview.
      if (columns.length !== table.length) {
        if (options.apply) await tx.execute(sql`update heartbeat_run_event_copies set state='waiting', reason='copy_missing_columns'
          where company_id=${run.companyId} and run_id=${run.runId}`);
        return { outcome: "refused", reason: "copy_missing_columns" };
      }
      const original = await rowSum(tx, run, columns);
      if (original.bytes > options.maxBytes) throw new RunEventCopyError("content_too_large");
      if (original.sha256 !== run.contentSha256) throw new RunEventCopyError("rows_changed");
      const counts = await plan(tx, run.runId);
      if (counts.removed >= original.count || !(counts.removed + counts.clipped)) return { outcome: "unchanged" };
      if (!options.apply) return { outcome: "preview", checked, ...counts };
      // A progress event can be the only source of a display label, even
      // between a start and an end. Never change a task's compact work list.
      const preview = async () => {
        const marks = await queryWorkPreviewsForRuns(tx as unknown as Db, run.companyId, [run.runId]);
        return JSON.stringify(marks.get(run.runId));
      };
      const before = await preview();
      await tx.execute(sql`delete from heartbeat_run_events e using event_changes c
        where e.run_id=${run.runId} and e.id=c.id and c.preview is null`);
      await tx.execute(sql`update heartbeat_run_events e set payload=c.preview from event_changes c
        where e.run_id=${run.runId} and e.id=c.id and c.preview is not null`);
      if (await preview() !== before) throw new RunEventCopyError("work_preview_changed");
      const kept = await rowSum(tx, run, columns);
      if (kept.count !== original.count - counts.removed) throw new RunEventCopyError("count_changed");
      // Recheck under the task lock in a fresh statement: a recovery or
      // question may have committed while we were acquiring the lock.
      await confirm();
      const [marked] = await tx.execute(sql`insert into heartbeat_run_event_shortenings
        (run_id,company_id,store_id,object_key,wrapped_key,content_sha256,kept_sha256,next_event_seq,run_finished_at)
        select run_id,company_id,store_id,object_key,wrapped_key,content_sha256,${kept.sha256},next_event_seq,run_finished_at
          from heartbeat_run_event_copies where run_id=${run.runId} returning run_id`);
      if (!marked) throw new RunEventCopyError("mark_missing");
      return { outcome: "shortened", ...counts };
    }, "locked");
  } finally { await file.close(); }
}

export async function shortenRuns(db: Db, store: CopyStore, options: Options) {
  const names = options.ids.length ? options.ids : [...options.checks.keys()];
  const missing = new Set(names);
  const results: Array<{ runId: string; outcome: string; reason?: string }> = [];
  let reason: string | undefined;
  function refuse(runId: string, code: string) {
    reason ??= code;
    results.push({ runId, outcome: "refused", reason: code });
  }
  for await (const run of candidates(db, store.id, options, names)) {
    missing.delete(run.runId);
    if (run.reason !== null) { refuse(run.runId, run.reason); continue; }
    try {
      const result = await shortenOne(db, store, run, options);
      if (result.reason) refuse(run.runId, result.reason);
      else if (result.outcome === "unchanged" && names.length) refuse(run.runId, "nothing_to_shorten");
      else results.push({ runId: run.runId, ...result });
    } catch (error) {
      // Report only controlled codes; driver and object errors can hold content.
      refuse(run.runId, error instanceof RunEventCopyError ? error.code
        : error instanceof SyntaxError || String((error as NodeJS.ErrnoException | null)?.code).startsWith("Z_")
          ? "file_unreadable" : "operation_failed");
    }
  }
  // Never reveal whether an unavailable id belongs to another company.
  for (const id of missing) refuse(id, "run_unavailable");
  return { apply: options.apply, results, reason };
}
