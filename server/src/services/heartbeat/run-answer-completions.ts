import { sql } from "drizzle-orm";
import { heartbeatRuns } from "@paperclipai/db";

export interface NativeAnswerCompletion {
  /** The saved reply this completion belongs to, when the run recorded it. */
  commentId?: string;
  /** The native item, for a reply saved under its `native-final:<run>:<item>` key. */
  itemId?: string;
  /** The runner's emit time of the answer's `item.completed` event. */
  emittedAt: string;
}

const result = sql`${heartbeatRuns.resultJson}`;
const decision = sql`(${result} -> 'presentationDecision')`;

/**
 * When each saved final answer of a native run completed, from the run's own
 * records and never from text or position. A chat that draws an answer from its
 * saved reply (a compact or cold read with no transcript) then ends it at the
 * same time as the live transcript does.
 *
 * - The run's presentation decision names the saved reply and the exact source
 *   event that produced it (create or reuse). That event is read by the unique
 *   (run_id, source_event_id) index.
 * - Steered replies are recorded in `continuousReplies` under their full
 *   `native-final:<run>:<item>` key. That item's last `item.completed` is read.
 *
 * Only a runner `item.completed` of a nonempty final assistant message, with a
 * valid emit time, counts. Body-free: only ids and times are returned.
 */
export const runNativeAnswerCompletions = sql<NativeAnswerCompletion[]>`
  case when ${heartbeatRuns.runtimeMode} = 'native' then (
    select coalesce(jsonb_agg(jsonb_strip_nulls(jsonb_build_object(
      'commentId', answers.comment_id, 'itemId', answers.item_id, 'emittedAt', answers.emitted_at))), '[]'::jsonb)
    from (
      select ${decision} ->> 'commentId' comment_id, null::text item_id, ev.payload #>> '{prpEvent,emittedAt}' emitted_at
      from heartbeat_run_events ev
      where ${decision} ->> 'chosenSource' = 'final_agent_message'
        and jsonb_typeof(${decision} -> 'commentId') = 'string'
        and jsonb_typeof(${decision} -> 'sourceEventId') = 'string'
        -- Exact lookup on heartbeat_run_events_run_source_event_uq.
        and ev.run_id = ${heartbeatRuns.id}
        and ev.source_event_id = ${decision} ->> 'sourceEventId'
        and ev.source_event_id is not null
        and ev.company_id = ${heartbeatRuns.companyId}
        and ev.event_type = 'item.completed'
        and ev.payload #>> '{prpEvent,sourceKind}' = 'runner'
        and ev.payload #>> '{prpEvent,runId}' = ${heartbeatRuns.id}::text
        and ev.payload #>> '{prpEvent,payload,kind}' in ('agentMessage', 'assistant_message')
        and ev.payload #>> '{prpEvent,payload,channel}' in ('final', 'unknown')
        and nullif(trim(ev.payload #>> '{prpEvent,payload,text}'), '') is not null
      union all
      select receipts.value ->> 'commentId', receipts.item_id, (
        select ev.payload #>> '{prpEvent,emittedAt}'
        from heartbeat_run_events ev
        where ev.run_id = ${heartbeatRuns.id}
          and ev.company_id = ${heartbeatRuns.companyId}
          and ev.event_type = 'item.completed'
          and ev.payload #>> '{prpEvent,sourceKind}' = 'runner'
          and ev.payload #>> '{prpEvent,runId}' = ${heartbeatRuns.id}::text
          and coalesce(ev.payload #>> '{prpEvent,itemId}', ev.payload #>> '{prpEvent,payload,itemId}') = receipts.item_id
          and ev.payload #>> '{prpEvent,payload,kind}' in ('agentMessage', 'assistant_message')
          and ev.payload #>> '{prpEvent,payload,channel}' = 'final'
          and nullif(trim(ev.payload #>> '{prpEvent,payload,text}'), '') is not null
        order by ev.seq desc limit 1
      )
      from (
        select entry.value, substr(entry.key, length('native-final:' || ${heartbeatRuns.id}::text || ':') + 1) item_id
        from jsonb_each(case when jsonb_typeof(${result} -> 'continuousReplies') = 'object'
          then ${result} -> 'continuousReplies' else '{}'::jsonb end) entry
        where starts_with(entry.key, 'native-final:' || ${heartbeatRuns.id}::text || ':')
          and jsonb_typeof(entry.value -> 'commentId') = 'string'
      ) receipts
      where receipts.item_id <> ''
    ) answers
    where answers.emitted_at is not null
  ) else '[]'::jsonb end
`.mapWith((value: unknown): NativeAnswerCompletion[] => {
  const parsed = typeof value === "string" ? JSON.parse(value) as unknown : value;
  if (!Array.isArray(parsed)) return [];
  return parsed.flatMap((row): NativeAnswerCompletion[] => {
    if (!row || typeof row !== "object") return [];
    const { commentId, itemId, emittedAt } = row as Record<string, unknown>;
    if (typeof emittedAt !== "string" || Number.isNaN(Date.parse(emittedAt))) return [];
    return [{
      ...(typeof commentId === "string" && commentId ? { commentId } : {}),
      ...(typeof itemId === "string" && itemId ? { itemId } : {}),
      emittedAt,
    }];
  });
});
