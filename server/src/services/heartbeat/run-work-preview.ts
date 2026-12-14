import { foldableProviderActivities } from "@paperclipai/shared/provider-activity-presentations";
import { createBridgeCallPairing } from "@paperclipai/shared/bridge-call-pairing";
import { sql } from "drizzle-orm";
import { heartbeatRuns, workPreviewEventTypesSql } from "@paperclipai/db";
import { reasoningItemFields } from "./conversation-events.js";

export interface WorkMark {
  at: string;
  name: string | null;
  kind: "tool" | "check" | "progress" | "reasoning";
  /** Run cursor at the first receipt, for ordering against protected reasoning. */
  eventSeq?: number;
}

interface WorkFact extends WorkMark {
  id: string;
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
  return facts.filter(fact => fact.kind !== "tool" || !pairing.pairedExecution(fact.id))
    .map(({ at, kind, name, firstSeq }) => hasReasoning && kind !== "reasoning"
      ? { at, kind, name, eventSeq: firstSeq }
      : { at, kind, name });
}

const activityRows = sql.join(foldableProviderActivities.map(([type, { schema, idKey, name }]) =>
  sql`(${type}::text, ${schema}::text, ${idKey}::text, ${name}::text)`), sql`, `);

const reasoning = reasoningItemFields(sql`envelope`, sql`p`, sql`e.run_id`, sql`e.event_type`);

const answerItem = (item: ReturnType<typeof sql>) =>
  sql`lower(replace(coalesce(${item}->>'type', ''), '_', '')) in ('agentmessage', 'assistantmessage')`;

// A turn can write several answers; only its last one is presented as the
// reply. An earlier completed answer of the same turn is work, like
// commentary, so a compact open still has a mark that keeps it.
const replacedAnswer = sql`(e.event_type = 'item.completed' and p->>'channel' = 'final' and ${answerItem(sql`i`)}
  and nullif(trim(coalesce(p->>'text', i->>'text')), '') is not null
  and exists (
    select 1 from heartbeat_run_events later
    cross join lateral (select later.payload->'prpEvent' as later_envelope) later_env
    where later.company_id = e.company_id and later.run_id = e.run_id and later.seq > e.seq
      and later.event_type = 'item.completed'
      and later_envelope->'payload'->>'channel' = 'final'
      and ${answerItem(sql`coalesce(later_envelope->'payload'->'item', later_envelope->'payload')`)}
      and nullif(trim(coalesce(later_envelope->'payload'->>'text', later_envelope->'payload'->'item'->>'text')), '') is not null
      and (later_envelope->>'turnId') is not distinct from (envelope->>'turnId')))`;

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
               when e.event_type = 'verification.recorded' or p->>'kind' = 'verification' then 'check'
               when activity.type is not null and activity.type in ('terminal.input.sent', 'memory.citation.referenced') then 'tool'
               when activity.type is not null or p->>'channel' in ('progress','commentary') or ${replacedAnswer} then 'progress'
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
              or ${replacedAnswer}
            ) end
      ) facts group by kind, identity
    ) calls where name is distinct from 'paperclip_finish'
  ) else '[]'::jsonb end
`.mapWith(compactMarks);
