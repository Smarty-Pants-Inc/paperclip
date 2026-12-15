import { sql } from "drizzle-orm";
import { heartbeatRuns } from "@paperclipai/db";

export interface NativeAnswerCompletion {
  /** The saved reply this completion belongs to. */
  commentId: string;
  /** The native item, for a steered reply saved under its `native-final:<run>:<item>` key. */
  itemId?: string;
  /** The runner's emit time of the answer's `item.completed` event. */
  emittedAt: string;
}

/** A native time later than this after the reply was saved is a skewed box clock, not proof. */
export const NATIVE_ANSWER_MAX_LEAD_OVER_SAVE_MS = 60_000;

const result = sql`${heartbeatRuns.resultJson}`;
const decision = sql`(${result} -> 'presentationDecision')`;
const uuidPattern = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$";

// A runner item.completed of a nonempty final assistant message of this run.
const finalAnswerEvent = (ev: ReturnType<typeof sql>) => sql`
  ${ev}.run_id = ${heartbeatRuns.id}
  and ${ev}.company_id = ${heartbeatRuns.companyId}
  and ${ev}.event_type = 'item.completed'
  and ${ev}.payload #>> '{prpEvent,sourceKind}' = 'runner'
  and ${ev}.payload #>> '{prpEvent,runId}' = ${heartbeatRuns.id}::text
  and ${ev}.payload #>> '{prpEvent,payload,kind}' in ('agentMessage', 'assistant_message')
  and ${ev}.payload #>> '{prpEvent,payload,channel}' in ('final', 'unknown')
  and nullif(trim(${ev}.payload #>> '{prpEvent,payload,text}'), '') is not null`;

/**
 * When each saved final answer of a native run completed, joined by the saved
 * reply's identity and never by text or position. A chat that draws an answer
 * from its saved reply (a compact or cold read with no transcript) then ends it
 * at the same time as the live transcript does.
 *
 * - The ordinary reply: the run's presentation decision names the comment and
 *   the exact source event that produced it (create or reuse). One probe on the
 *   unique (run_id, source_event_id) index.
 * - Steered replies: the `continuousReplies` receipt names the comment, and,
 *   when recorded, its source event (the same exact probe). Older receipts have
 *   only the `native-final:<run>:<item>` key: that item's last completion.
 * - A comment the agent posted itself during the run and the decision reused
 *   (`existing_issue_comment`): the answer ended when it was saved, so its save
 *   time is its end.
 *
 * The time is the event's `prpEvent.emittedAt`, as the live transcript reads
 * it. A time more than 60 seconds after the reply was saved is a skewed clock and
 * is left out. A summary the server wrote for the run (`semantic_result_summary`)
 * has no provable native end and is not listed. Body-free: only ids and times.
 */
export const runNativeAnswerCompletions = sql<NativeAnswerCompletion[]>`
  case when ${heartbeatRuns.runtimeMode} = 'native' then (
    select coalesce(jsonb_agg(jsonb_strip_nulls(jsonb_build_object('commentId', answers.comment_id,
      'itemId', answers.item_id, 'savedAt', reply.created_at,
      'emittedAt', case when answers.ends_at_save then to_jsonb(reply.created_at) else to_jsonb(answers.emitted_at) end))), '[]'::jsonb)
    from (
      select ${decision} ->> 'commentId' comment_id, null::text item_id, false ends_at_save, (
        select ev.payload #>> '{prpEvent,emittedAt}' from heartbeat_run_events ev
        -- Exact lookup on heartbeat_run_events_run_source_event_uq.
        where ev.source_event_id = ${decision} ->> 'sourceEventId' and ev.source_event_id is not null
          and ${finalAnswerEvent(sql`ev`)}
      ) emitted_at
      where ${decision} ->> 'chosenSource' = 'final_agent_message'
        and jsonb_typeof(${decision} -> 'commentId') = 'string'
        and jsonb_typeof(${decision} -> 'sourceEventId') = 'string'
      union all
      select ${decision} ->> 'commentId', null::text, true, null::text
      where ${decision} ->> 'chosenSource' = 'existing_issue_comment'
        and jsonb_typeof(${decision} -> 'commentId') = 'string'
      union all
      select receipts.comment_id, receipts.item_id, false, case when receipts.source_event_id is not null then (
        select ev.payload #>> '{prpEvent,emittedAt}' from heartbeat_run_events ev
        where ev.source_event_id = receipts.source_event_id and ${finalAnswerEvent(sql`ev`)}
      ) else (
        select ev.payload #>> '{prpEvent,emittedAt}' from heartbeat_run_events ev
        where ${finalAnswerEvent(sql`ev`)}
          and ev.payload #>> '{prpEvent,payload,channel}' = 'final'
          and coalesce(ev.payload #>> '{prpEvent,itemId}', ev.payload #>> '{prpEvent,payload,itemId}') = receipts.item_id
        order by ev.seq desc limit 1
      ) end
      from (
        select entry.value ->> 'commentId' comment_id,
          substr(entry.key, length('native-final:' || ${heartbeatRuns.id}::text || ':') + 1) item_id,
          case when jsonb_typeof(entry.value -> 'sourceEventId') = 'string' then entry.value ->> 'sourceEventId' end source_event_id
        from jsonb_each(case when jsonb_typeof(${result} -> 'continuousReplies') = 'object'
          then ${result} -> 'continuousReplies' else '{}'::jsonb end) entry
        where starts_with(entry.key, 'native-final:' || ${heartbeatRuns.id}::text || ':')
          and jsonb_typeof(entry.value -> 'commentId') = 'string'
      ) receipts
      where receipts.item_id <> ''
    ) answers
    join issue_comments reply on reply.id = case when answers.comment_id ~* ${uuidPattern} then answers.comment_id::uuid end
      and reply.company_id = ${heartbeatRuns.companyId}
      and reply.created_by_run_id = ${heartbeatRuns.id}
    where answers.emitted_at is not null or answers.ends_at_save
  ) else '[]'::jsonb end
`.mapWith((value: unknown): NativeAnswerCompletion[] => {
  const parsed = typeof value === "string" ? JSON.parse(value) as unknown : value;
  if (!Array.isArray(parsed)) return [];
  return parsed.flatMap((row): NativeAnswerCompletion[] => {
    if (!row || typeof row !== "object") return [];
    const { commentId, itemId, emittedAt, savedAt } = row as Record<string, unknown>;
    const emittedMs = typeof emittedAt === "string" ? Date.parse(emittedAt) : NaN;
    const savedMs = typeof savedAt === "string" ? Date.parse(savedAt) : NaN;
    if (typeof commentId !== "string" || !commentId || !Number.isFinite(emittedMs) || !Number.isFinite(savedMs) ||
      emittedMs > savedMs + NATIVE_ANSWER_MAX_LEAD_OVER_SAVE_MS) return [];
    return [{ commentId, ...(typeof itemId === "string" && itemId ? { itemId } : {}), emittedAt: emittedAt as string }];
  });
});
