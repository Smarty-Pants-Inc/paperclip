import { foldableProviderActivities, PROVIDER_ACTIVITY_PRESENTATIONS } from "@paperclipai/shared/provider-activity-presentations";
import { createBridgeCallPairing } from "@paperclipai/shared/bridge-call-pairing";
import { sql } from "drizzle-orm";
import { heartbeatRuns, workPreviewEventTypesSql } from "@paperclipai/db";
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

const activityRows = sql.join(foldableProviderActivities.map(([type, { schema, idKey, name }]) =>
  sql`(${type}::text, ${schema}::text, ${idKey}::text, ${name}::text)`), sql`, `);

const reasoning = reasoningItemFields(sql`envelope`, sql`p`, sql`e.run_id`, sql`e.event_type`);

// A nonempty completed final assistant message, as run-answer-completions reads one.
const finalAnswer = (envelope: ReturnType<typeof sql>) => sql`(${envelope}->'payload'->>'kind' in ('agentMessage', 'assistant_message')
  and ${envelope}->'payload'->>'channel' = 'final'
  and nullif(trim(${envelope}->'payload'->>'text'), '') is not null)`;

// A turn can write several answers; its last one is saved as the reply. Mark an earlier one (body-free).
const earlierAnswer = sql`(e.event_type = 'item.completed' and ${finalAnswer(sql`envelope`)} and exists (
  select 1 from heartbeat_run_events later
  where later.company_id = e.company_id and later.run_id = e.run_id and later.seq > e.seq
    and later.event_type = 'item.completed'
    and ${finalAnswer(sql`(later.payload->'prpEvent')`)}
    and (later.payload->'prpEvent'->>'turnId') is not distinct from (envelope->>'turnId')))`;

// Compact opens need work marks, never reasoning words, tool bodies or logs.
// Project each item once across start, progress and completion receipts.
// The cursor and timestamp come from the same boundary, not separate minima.
export const runWorkPreview = sql<WorkMark[]>`
  case when ${heartbeatRuns.runtimeMode} = 'native' then (
    select coalesce(jsonb_agg(jsonb_build_object('at', first_at, 'kind', kind, 'name', name, 'id', identity,
      'firstSeq', first_seq, 'execution', execution, 'completed', completed, 'bridge', bridge, 'namespace', namespace)
      order by first_at, first_seq), '[]'::jsonb)
    from (
      select kind, identity, min(seq) first_seq, (array_agg(observed_at order by seq))[1] first_at,
        min(seq) filter (where event_type in ('tool.execution.started','tool.execution.progressed')) execution,
        min(seq) filter (where event_type = 'tool.execution.completed') completed,
        min(seq) filter (where event_type = 'item.started' and item_type = 'tooluse') bridge,
        max(namespace) namespace,
        (array_agg(name order by priority, seq desc) filter (where name is not null))[1] name
      from (
        select coalesce(envelope->>'emittedAt', to_jsonb(e.created_at)#>>'{}') observed_at, e.seq, e.event_type,
          lower(replace(i->>'type', '_', '')) item_type, p->>'namespace' namespace,
          case when reasoning then 'reasoning'
               when ${earlierAnswer} then 'answer'
               when e.event_type = 'verification.recorded' or p->>'kind' = 'verification' then 'check'
               when activity.type is not null and activity.type in ('terminal.input.sent', 'memory.citation.referenced') then 'tool'
               when activity.type is not null or p->>'channel' in ('progress','commentary') then 'progress'
               else 'tool' end kind,
          case when reasoning then ${reasoning.itemId}
            else coalesce(activity.schema || ':' || (p ->> activity.id_key), p->>'executionId', i->>'tool_use_id', i->>'id', envelope->>'itemId', e.seq::text) end identity,
          case when reasoning then null when p->>'transport' = 'process' then case
            when p->>'operation' = 'search' then 'Grep'
            when p->>'operation' = 'read' and p->>'target' <> '' then 'Read'
            when p->>'operation' = 'list' and p->>'target' <> '' then 'Glob'
            else 'Bash' end
            else left(coalesce(activity.name, i->>'name', p->>'name', p->>'operation'), 160) end name,
          case when p ? 'executionId' then 0 else 1 end priority
        from heartbeat_run_events e
        cross join lateral (select e.payload->'prpEvent' as envelope) env
        cross join lateral (select envelope->'payload' as p) payload
        cross join lateral (select coalesce(p->'item', p) as i) item
        cross join lateral (select e.event_type in ('item.started','item.completed') and (${reasoning.isReasoning}) as reasoning) classified
        left join (values ${activityRows}) activity(type, schema, id_key, name)
          on activity.type = e.event_type and p->>'schema' = activity.schema and nullif(p ->> activity.id_key, '') is not null
        where e.company_id = ${heartbeatRuns.companyId} and e.run_id = ${heartbeatRuns.id}
          and e.event_type in (${workPreviewEventTypesSql})
          and case when reasoning then
            case when e.event_type = 'item.completed' and ${reasoning.condition} then ${reasoning.hasDisplayText} else false end
          else envelope->>'schema' = 'paperclip.prp.event.v1' and envelope->'schemaVersion' = '1'::jsonb
            and envelope->>'runId' = e.run_id::text and envelope->>'eventType' = e.event_type
            and (
              (e.event_type in ('tool.execution.started','tool.execution.progressed','tool.execution.completed') and p->>'schema' = 'paperclip.tool.execution.v1')
              or (e.event_type in ('item.started','item.completed') and lower(replace(i->>'type', '_', '')) in ('tooluse','toolresult'))
              or activity.type is not null
              or e.event_type = 'verification.recorded'
              or (e.event_type = 'item.completed' and (p->>'kind' = 'verification' or (p->>'channel' in ('progress','commentary') and nullif(trim(coalesce(p->>'text', i->>'text')), '') is not null)))
              or ${earlierAnswer}
            ) end
      ) facts group by kind, identity
    ) calls where name is distinct from 'paperclip_finish'
  ) || (
    -- Compactions divide a run's work: body-free, read through the compaction run index.
    select coalesce(jsonb_agg(jsonb_build_object('at', coalesce(c.payload #>> '{prpEvent,emittedAt}', to_jsonb(c.created_at)#>>'{}'),
      'kind', 'compaction', 'name', null, 'id', 'compaction:' || c.seq::text, 'firstSeq', c.seq,
      'execution', null, 'completed', null, 'bridge', null, 'namespace', null,
      'compactionId', c.payload #>> '{prpEvent,payload,compactionId}',
      'turnId', nullif(trim(c.payload #>> '{prpEvent,turnId}'), ''),
      'receiptId', coalesce(c.payload #>> '{prpEvent,sequence}', c.source_event_id, c.payload #>> '{prpEvent,emittedAt}', to_jsonb(c.created_at)#>>'{}'),
      'preTokens', case when jsonb_typeof(c.payload #> '{prpEvent,payload,preTokens}') = 'number' then c.payload #> '{prpEvent,payload,preTokens}' end,
      'postTokens', case when jsonb_typeof(c.payload #> '{prpEvent,payload,postTokens}') = 'number' then c.payload #> '{prpEvent,payload,postTokens}' end)
      order by c.seq), '[]'::jsonb)
    from heartbeat_run_events c
    where c.run_id = ${heartbeatRuns.id} and c.event_type = 'context.compacted'
      and c.company_id = ${heartbeatRuns.companyId}
      and c.payload #>> '{prpEvent,payload,schema}' = ${PROVIDER_ACTIVITY_PRESENTATIONS["context.compacted"].schema}
  ) else '[]'::jsonb end
`.mapWith(compactMarks);
