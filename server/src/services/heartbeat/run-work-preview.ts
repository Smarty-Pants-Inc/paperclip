import { foldableProviderActivities, PROVIDER_ACTIVITY_PRESENTATIONS } from "@paperclipai/shared/provider-activity-presentations";
import { createBridgeCallPairing } from "@paperclipai/shared/bridge-call-pairing";
import { sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, workPreviewEventTypesSql, type Db } from "@paperclipai/db";
import { preparedStatement } from "../prepared-statements.js";
import { reasoningItemFields } from "./conversation-events.js";

export interface WorkMark {
  at: string;
  name: string | null;
  /**
   * `answer`: a completed final message that a later completed final of the same provider turn follows.
   * Only the turn's last answer is saved as the reply; the thread reads such a run's full transcript
   * on open, so the earlier answer is drawn there as it was live.
   */
  kind: "tool" | "check" | "progress" | "reasoning" | "compaction" | "answer";
  /** Run cursor at the first receipt, for ordering against protected reasoning. */
  eventSeq?: number;
  /** A compaction's context size before and after, when the provider reported them. */
  preTokens?: number | null;
  postTokens?: number | null;
}

interface WorkFact extends WorkMark {
  id: string;
  compactionId?: string | null;
  /** The provider turn that reported a compaction. */
  turnId?: string | null;
  /** The stored receipt's own identity, the same one the transcript reads: a replay repeats it. */
  receiptId?: string | null;
  firstSeq: number;
  execution: number | null;
  completed: number | null;
  bridge: number | null;
  namespace: string | null;
}

function compactMarks(facts: WorkFact[]): WorkMark[] {
  const pairing = createBridgeCallPairing();
  const boundaries = facts.flatMap(fact => [
    { seq: fact.execution, type: "tool.execution.started", fact },
    { seq: fact.completed, type: "tool.execution.completed", fact },
    { seq: fact.bridge, type: "bridge", fact },
  ]).filter(boundary => boundary.seq !== null).sort((a, b) => a.seq! - b.seq!);
  for (const { type, fact } of boundaries) {
    if (type === "bridge") pairing.bridgeCall(fact.id, fact.name);
    else pairing.execution(type, { executionId: fact.id, name: fact.name, namespace: fact.namespace });
  }
  const hasReasoning = facts.some(fact => fact.kind === "reasoning");
  // A compaction is one divider, however often its receipt was stored; it carries its token sizes.
  // A provider can also report one compaction twice in its turn: as the compaction item, and as
  // the thread's notice (whose id is the thread and turn). Within a turn an item and a notice
  // count as one compaction; the later receipt only adds token sizes the first lacked.
  const seenCompactions = new Set<string>();
  const unpaired = new Map<string, { notice: WorkFact[]; item: WorkFact[] }>();
  const oneReceiptPerCompaction = (fact: WorkFact) => {
    // A compaction item's id names one compaction, so any repeat of it is a replay. A thread notice
    // reuses its id for each compaction in its turn: only a repeat of the same stored receipt is a
    // replay. A receipt without a turn keeps the one-per-id rule.
    const receipt = fact.turnId && fact.compactionId?.endsWith(`:${fact.turnId}`) ? "notice" : "item";
    const replayKey = receipt === "notice" ? JSON.stringify([fact.compactionId, fact.receiptId ?? fact.firstSeq])
      : fact.compactionId ?? null;
    if (replayKey && seenCompactions.has(replayKey)) return false;
    if (replayKey) seenCompactions.add(replayKey);
    if (!fact.turnId) return true;
    const turn = unpaired.get(fact.turnId) ?? unpaired.set(fact.turnId, { notice: [], item: [] }).get(fact.turnId)!;
    const partner = turn[receipt === "notice" ? "item" : "notice"].shift();
    if (!partner) return Boolean(turn[receipt].push(fact));
    partner.preTokens ??= fact.preTokens;
    partner.postTokens ??= fact.postTokens;
    return false;
  };
  return facts.filter(fact => fact.kind !== "tool" || !pairing.pairedExecution(fact.id))
    .filter(fact => fact.kind !== "compaction" || oneReceiptPerCompaction(fact))
    .sort((a, b) => Date.parse(a.at) - Date.parse(b.at) || a.firstSeq - b.firstSeq)
    .map(({ at, kind, name: rawName, namespace, firstSeq, preTokens, postTokens }) => {
      if (kind === "compaction") {
        return { at, kind, name: null, eventSeq: firstSeq, preTokens: preTokens ?? null, postTokens: postTokens ?? null };
      }
      // Pair on bare names first. The first "__" after the prefix ends the app name.
      const name = kind === "tool" && namespace && rawName
        ? `mcp__${namespace.replace(/_{2,}/g, "_")}__${rawName}`
        : rawName;
      return hasReasoning && kind !== "reasoning"
        ? { at, kind, name, eventSeq: firstSeq }
        : { at, kind, name };
    });
}

const sqlLiteral = (value: string) => sql.raw(`'${value.replaceAll("'", "''")}'`);
const activityRows = sql.join(foldableProviderActivities.map(([type, { schema, idKey, name }]) =>
  sql`(${sqlLiteral(type)}::text, ${sqlLiteral(schema)}::text, ${sqlLiteral(idKey)}::text, ${sqlLiteral(name)}::text)`), sql`, `);
const foldableActivityTypesSql = sql.join(
  foldableProviderActivities.map(([type]) => sqlLiteral(type)),
  sql`, `,
);
const distinctActivityIdKeys = [...new Set(foldableProviderActivities.map(([, { idKey }]) => idKey))];
const activityIdRecordColsSql = sql.join(
  distinctActivityIdKeys.map((idKey) => sql`"${sql.raw(idKey)}" text`),
  sql`, `,
);
const activityIdObjectArgsSql = sql.join(
  distinctActivityIdKeys.map((idKey) => sql`${sqlLiteral(idKey)}, nullif(pr."${sql.raw(idKey)}", '')`),
  sql`, `,
);

const workPreviewAggSql = sql<WorkFact[]>`coalesce(jsonb_agg(jsonb_build_object('at', first_at, 'kind', kind, 'name', name, 'id', identity,
  'firstSeq', first_seq, 'execution', execution, 'completed', completed, 'bridge', bridge, 'namespace', namespace)
  order by first_at, first_seq), '[]'::jsonb)`;

function buildWorkPreviewCallsFromSql(scopeWhere: SQL, includeRunId: boolean): SQL {
  const runIdSelect = includeRunId ? sql`run_id, ` : sql``;
  const eventRunIdSelect = includeRunId ? sql`e.run_id, ` : sql``;
  const runIdGroupBy = includeRunId ? sql`run_id, ` : sql``;
  const reasoning = reasoningItemFields(sql`_env_raw.raw_env`, sql`er.payload`, sql`e.run_id`, sql`e.event_type`);
  // Parse `e.payload->'prpEvent'` once per matching event via `jsonb_to_record`
  // and emit only small scalar fields so PostgreSQL neither re-detoasts large
  // TOASTed `heartbeat_run_events.payload` blobs nor spills multi-KB JSONB rows
  // to temp disk in downstream Hash/Sort nodes.
  return sql`(
    select ${runIdSelect}kind, identity, min(seq) first_seq, (array_agg(observed_at order by seq))[1] first_at,
      min(seq) filter (where event_type in ('tool.execution.started','tool.execution.progressed')) execution,
      min(seq) filter (where event_type = 'tool.execution.completed') completed,
      min(seq) filter (where event_type = 'item.started' and item_type = 'tooluse') bridge,
      max(namespace) namespace,
      (array_agg(name order by priority, seq desc) filter (where name is not null))[1] name
    from (
      select ${eventRunIdSelect}coalesce(e.emitted_at, to_jsonb(e.created_at)#>>'{}') observed_at, e.seq, e.event_type,
        e.item_type, e.namespace,
        case when e.reasoning then 'reasoning'
             when e.earlier_answer then 'answer'
             when e.event_type = 'verification.recorded' or e.p_kind = 'verification' then 'check'
             when activity.type is not null and activity.type in ('terminal.input.sent', 'memory.citation.referenced') then 'tool'
             when activity.type is not null or e.p_channel in ('progress','commentary') then 'progress'
             else 'tool' end kind,
        case when e.reasoning then e.reasoning_id
          else coalesce(activity.schema || ':' || (e.p_activity_ids ->> activity.id_key), e.execution_id, e.tool_use_id, e.item_id, e.env_item_id, e.seq::text) end identity,
        case when e.reasoning then null when e.transport = 'process' then case
          when e.operation = 'search' then 'Grep'
          when e.operation = 'read' and e.target <> '' then 'Read'
          when e.operation = 'list' and e.target <> '' then 'Glob'
          else 'Bash' end
          else left(coalesce(activity.name, e.item_name, e.p_name, e.operation), 160) end name,
        case when e.has_execution_id then 0 else 1 end priority
      from (
        select
          ${includeRunId ? sql`e.run_id, ` : sql``}
          e.seq,
          e.event_type,
          e.created_at,
          case when e.event_type in ('item.started','item.completed') then (${reasoning.isReasoning}) is true else false end as reasoning,
          case when e.event_type = 'item.completed' and ${reasoning.condition} and ${reasoning.hasDisplayText}
            then ${reasoning.itemId} end as reasoning_id,
          case when e.event_type = 'item.completed' then ${earlierAnswer} is true else false end as earlier_answer,
          er."emittedAt" as emitted_at,
          er."itemId" as env_item_id,
          pr.schema as p_schema,
          pr.kind as p_kind,
          pr.channel as p_channel,
          pr."executionId" as execution_id,
          (er.payload ? 'executionId') as has_execution_id,
          pr.namespace,
          pr.transport,
          pr.operation,
          pr.target,
          pr.name as p_name,
          lower(replace(coalesce(ir.type, pr.type), '_', '')) as item_type,
          coalesce(ir.tool_use_id, pr.tool_use_id) as tool_use_id,
          coalesce(ir.id, pr.id) as item_id,
          coalesce(ir.name, pr.name) as item_name,
          (nullif(trim(coalesce(pr.text, ir.text)), '') is not null) as has_nonempty_text,
          case when e.event_type in (${foldableActivityTypesSql})
            then jsonb_strip_nulls(jsonb_build_object(${activityIdObjectArgsSql}))
            else null end as p_activity_ids
        from heartbeat_run_events e
        cross join lateral (select e.payload -> 'prpEvent' as raw_env offset 0) _env_raw
        cross join lateral jsonb_to_record(
          case when jsonb_typeof(_env_raw.raw_env) = 'object'
            then _env_raw.raw_env else '{}'::jsonb end
        ) as er(
          schema text,
          "schemaVersion" jsonb,
          "runId" text,
          "eventType" text,
          "emittedAt" text,
          "itemId" text,
          payload jsonb
        )
        cross join lateral jsonb_to_record(
          case when jsonb_typeof(er.payload) = 'object'
            then er.payload else '{}'::jsonb end
        ) as pr(
          schema text,
          kind text,
          channel text,
          namespace text,
          transport text,
          operation text,
          target text,
          name text,
          type text,
          tool_use_id text,
          id text,
          text text,
          item jsonb,
          ${activityIdRecordColsSql}
        )
        cross join lateral jsonb_to_record(
          case when jsonb_typeof(pr.item) = 'object'
            then pr.item else '{}'::jsonb end
        ) as ir(
          type text,
          tool_use_id text,
          id text,
          name text,
          text text
        )
        where ${scopeWhere}
          and e.event_type in (${workPreviewEventTypesSql})
          and er.schema = 'paperclip.prp.event.v1'
          and er."schemaVersion" = '1'::jsonb
          and er."runId" = e.run_id::text
          and er."eventType" = e.event_type
        offset 0
      ) e
      left join (values ${activityRows}) activity(type, schema, id_key, name)
        on activity.type = e.event_type and e.p_schema = activity.schema and (e.p_activity_ids ->> activity.id_key) is not null
      where case when e.reasoning then e.reasoning_id is not null else (
          (e.event_type in ('tool.execution.started','tool.execution.progressed','tool.execution.completed') and e.p_schema = 'paperclip.tool.execution.v1')
          or (e.event_type in ('item.started','item.completed') and e.item_type in ('tooluse','toolresult'))
          or activity.type is not null
          or e.event_type = 'verification.recorded'
          or (e.event_type = 'item.completed' and (e.p_kind = 'verification' or (e.p_channel in ('progress','commentary') and e.has_nonempty_text)))
          or e.earlier_answer
        ) end
    ) facts group by ${runIdGroupBy}kind, identity
  ) calls`;
}

// Compactions have a separate partial index. Keep their receipt identity so
// compactMarks can coalesce replays without reading transcript bodies.
const compactionFacts = sql`coalesce(jsonb_agg(jsonb_build_object(
  'at', coalesce(c.payload #>> '{prpEvent,emittedAt}', to_jsonb(c.created_at)#>>'{}'),
  'kind', 'compaction', 'name', null, 'id', 'compaction:' || c.seq::text, 'firstSeq', c.seq,
  'execution', null, 'completed', null, 'bridge', null, 'namespace', null,
  'compactionId', c.payload #>> '{prpEvent,payload,compactionId}',
  'turnId', nullif(trim(c.payload #>> '{prpEvent,turnId}'), ''),
  'receiptId', coalesce(c.payload #>> '{prpEvent,sequence}', c.source_event_id, c.payload #>> '{prpEvent,emittedAt}', to_jsonb(c.created_at)#>>'{}'),
  'preTokens', case when jsonb_typeof(c.payload #> '{prpEvent,payload,preTokens}') = 'number' then c.payload #> '{prpEvent,payload,preTokens}' end,
  'postTokens', case when jsonb_typeof(c.payload #> '{prpEvent,payload,postTokens}') = 'number' then c.payload #> '{prpEvent,payload,postTokens}' end)
  order by c.seq), '[]'::jsonb)`;
const compactionCondition = sql`c.event_type = 'context.compacted'
  and c.payload #>> '{prpEvent,payload,schema}' = ${PROVIDER_ACTIVITY_PRESENTATIONS["context.compacted"].schema}`;

// A nonempty completed final assistant message, as run-answer-completions reads one.
const finalAnswer = (envelope: ReturnType<typeof sql>) => sql`(${envelope}->'payload'->>'kind' in ('agentMessage', 'assistant_message')
  and ${envelope}->'payload'->>'channel' = 'final'
  and nullif(trim(${envelope}->'payload'->>'text'), '') is not null)`;

// A turn can write several answers; its last one is saved as the reply. Mark an earlier one (body-free).
const earlierAnswer = sql`(e.event_type = 'item.completed' and ${finalAnswer(sql`_env_raw.raw_env`)} and exists (
  select 1 from heartbeat_run_events later
  where later.company_id = e.company_id and later.run_id = e.run_id and later.seq > e.seq
    and later.event_type = 'item.completed'
    and ${finalAnswer(sql`(later.payload->'prpEvent')`)}
    and (later.payload->'prpEvent'->>'turnId') is not distinct from (_env_raw.raw_env->>'turnId')))`;

// Compact opens need work marks, never reasoning words, tool bodies or logs.
// Project each item once across start, progress and completion receipts.
// The cursor and timestamp come from the same boundary, not separate minima.
export const runWorkPreview = sql<WorkMark[]>`
  case when ${heartbeatRuns.runtimeMode} = 'native' then (
    select ${workPreviewAggSql}
    from ${buildWorkPreviewCallsFromSql(
      sql`e.company_id = ${heartbeatRuns.companyId} and e.run_id = ${heartbeatRuns.id}`,
      false,
    )}
    where name is distinct from 'paperclip_finish'
  ) || (
    select ${compactionFacts} from heartbeat_run_events c
    where c.company_id = ${heartbeatRuns.companyId} and c.run_id = ${heartbeatRuns.id} and ${compactionCondition}
  ) else '[]'::jsonb end
`.mapWith(compactMarks);

function supportsPreparedStatements(db: Db): boolean {
  return typeof db === "object" && db !== null && typeof (db as { transaction?: unknown }).transaction === "function" && "_" in db;
}

function buildWorkPreviewsForRunsQuery(db: Db, companyId: SQL, runIds: SQL) {
  return db
    .select({
      runId: sql<string>`run_id`,
      facts: sql<WorkFact[]>`facts`,
    })
    .from(
      sql`(
        select run_id, ${workPreviewAggSql} as facts
        from ${buildWorkPreviewCallsFromSql(sql`e.company_id = ${companyId} and e.run_id = any(${runIds})`, true)}
        where name is distinct from 'paperclip_finish'
        group by run_id
        union all
        select c.run_id, ${compactionFacts} as facts from heartbeat_run_events c
        where c.company_id = ${companyId} and c.run_id = any(${runIds}) and ${compactionCondition}
        group by c.run_id
      ) previews`,
    )
    .where(sql`true`);
}

const workPreviewsForRunsStatement = preparedStatement((db: Db) =>
  buildWorkPreviewsForRunsQuery(
    db,
    sql`${sql.placeholder("companyId")}::uuid`, sql`${sql.placeholder("runIds")}::uuid[]`,
  ).prepare("activity_run_work_previews_for_runs"),
);

export async function queryWorkPreviewsForRuns(
  db: Db,
  companyId: string,
  runIds: readonly string[],
): Promise<Map<string, WorkMark[]>> {
  const result = new Map<string, WorkMark[]>();
  if (runIds.length === 0) return result;
  const rows = supportsPreparedStatements(db)
    ? await workPreviewsForRunsStatement(db).execute({ companyId, runIds: [...runIds] })
    : await buildWorkPreviewsForRunsQuery(
        db,
        sql`${companyId}::uuid`, sql`${sql.param([...runIds])}::uuid[]`,
      );
  const factsByRun = new Map<string, WorkFact[]>();
  for (const row of rows) {
    if (!Array.isArray(row.facts)) continue;
    const prior = factsByRun.get(row.runId);
    factsByRun.set(row.runId, prior ? prior.concat(row.facts) : row.facts);
  }
  for (const [runId, facts] of factsByRun) result.set(runId, compactMarks(facts));
  return result;
}

export const ISSUE_RUN_PREVIEW_LIMIT = 2;
