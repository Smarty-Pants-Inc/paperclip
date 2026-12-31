import { getTableColumns, sql, type SQL } from "drizzle-orm";
import { heartbeatRunEvents } from "@paperclipai/db";

function planWriteCondition(runId: string) {
  return sql`(${heartbeatRunEvents.eventType} = 'item.completed'
      and ${heartbeatRunEvents.payload} #>> '{prpEvent,sourceKind}' = 'runner'
      and ${heartbeatRunEvents.payload} #>> '{prpEvent,schema}' = 'paperclip.prp.event.v1'
      and ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,type}' = 'tool_result'
      and coalesce(${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,isError}', ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,is_error}', 'false') = 'false'
      and ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,result,disposition}' in ('applied', 'duplicate')
      and ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,result,document,key}' = 'plan'
      and length(coalesce(${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,tool_use_id}', ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,id}')) between 1 and 512
      and (
        coalesce(${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,tool_use_id}', ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,id}'),
        coalesce(${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}', ''),
        coalesce(${heartbeatRunEvents.payload} #>> '{prpEvent,normalizedSessionId}', ''),
        coalesce(${heartbeatRunEvents.payload} #>> '{prpEvent,sourceInstanceId}', '')
      ) in (
        select e.payload #>> '{prpEvent,payload,item,id}',
          coalesce(e.payload #>> '{prpEvent,turnId}', ''),
          coalesce(e.payload #>> '{prpEvent,normalizedSessionId}', ''),
          coalesce(e.payload #>> '{prpEvent,sourceInstanceId}', '')
        from heartbeat_run_events e
        where e.run_id = ${runId}
          and e.event_type = 'item.started'
          and e.payload #>> '{prpEvent,sourceKind}' = 'runner'
          and e.payload #>> '{prpEvent,schema}' = 'paperclip.prp.event.v1'
          and e.payload #>> '{prpEvent,payload,item,type}' = 'tool_use'
          and e.payload #>> '{prpEvent,payload,item,name}' = 'write_document'
          and e.payload #>> '{prpEvent,payload,item,input,key}' = 'plan'
      ))`;
}

/**
 * Context readings of a run that compacted its context. The compaction divider
 * reads its "before → after" sizes from the readings around the compaction.
 * Runs that never compacted keep their usage out of the conversation view.
 */
function compactionUsageCondition(runId: string) {
  return sql`(${heartbeatRunEvents.eventType} = 'item.completed'
      and (${heartbeatRunEvents.payload} -> 'prpEvent' -> 'payload' ->> 'kind') = 'usage'
      and ${heartbeatRunEvents.payload} -> 'prpEvent' -> 'payload' -> 'usage' ? 'context'
      and exists (
        select 1 from heartbeat_run_events c
        where c.run_id = ${runId} and c.event_type = 'context.compacted'
      ))`;
}

/**
 * Canonical PRP conversation data, excluding ordinary historical tool activity.
 * Keep a session's or turn's end that settles held output (its outputTails): the end of a message can arrive only there.
 * Successful document writes retain a body-free boundary for saved Plan cards.
 * Keep request lifecycles so a cold open cannot hide a question or approval.
 * Keep MCP startup failures so a settled run still explains missing tools.
 * Keep each turn's start (fork): a page opened in the middle of a reply says by it that the agent works. It is not drawn.
 * Keep final turn errors so a settled run still explains why it stopped (the same notices
 * ui task-chat isStatusNoticePayload draws as a fatal error: category and severity "error",
 * not recoverable, turn scope), for example a usage limit or an extension that blocked the request.
 * Keep context compactions, with their run's context readings, for the divider.
 * Item identity may occur on started/completed rather than each text delta.
 */
export function conversationEventCondition(runId: string) {
  return sql`(
    ${heartbeatRunEvents.eventType} like 'runtime_request.%'
    or ${heartbeatRunEvents.eventType} = 'native.runner_connection'
    or (
      ${planWriteCondition(runId)}
    )
    or ${heartbeatRunEvents.eventType} in ('run.result.accepted', 'run.terminal', 'turn.started', 'turn.completed', 'turn.failed', 'turn.cancelled', 'turn.interrupted')
    or (
      ${heartbeatRunEvents.eventType} in ('turn.closed', 'session.completed', 'session.failed', 'session.cancelled', 'session.interrupted', 'session.closed')
      and jsonb_typeof(${heartbeatRunEvents.payload} #> '{prpEvent,payload,outputTails}') = 'array'
    )
    or (
      ${heartbeatRunEvents.eventType} = 'provider.notice.recorded'
      and ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,category}' = 'mcp_server_startup_failed'
    )
    or (
      ${heartbeatRunEvents.eventType} = 'provider.notice.recorded'
      and ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,category}' = 'error'
      and ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,severity}' = 'error'
      and ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,scope}' = 'turn'
      and coalesce(${heartbeatRunEvents.payload} #>> '{prpEvent,payload,recoverable}', '') <> 'true'
    )
    or ${heartbeatRunEvents.eventType} = 'context.compacted'
    or (
      ${compactionUsageCondition(runId)}
    )
    or (
      ${heartbeatRunEvents.eventType} in ('item.started', 'item.delta', 'item.completed')
      and (lower(replace(coalesce(${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}', ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,kind}', ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,type}', ''), '_', '')) in ('agentmessage', 'assistantmessage')
      or coalesce(
        ${heartbeatRunEvents.payload} #>> '{prpEvent,itemId}',
        ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,itemId}',
        ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,item,id}',
        ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,id}'
      ) in (
        select coalesce(e.payload #>> '{prpEvent,itemId}', e.payload #>> '{prpEvent,payload,itemId}', e.payload #>> '{prpEvent,payload,item,id}', e.payload #>> '{prpEvent,payload,id}')
        from heartbeat_run_events e
        where e.run_id = ${runId}
          and e.event_type in ('item.started', 'item.delta', 'item.completed')
          and lower(replace(coalesce(e.payload #>> '{prpEvent,payload,kind}', e.payload #>> '{prpEvent,payload,item,kind}', e.payload #>> '{prpEvent,payload,item,type}', ''), '_', '')) in ('agentmessage', 'assistantmessage')
      ))
    )
  )`;
}

function jsonString(value: SQL) {
  return sql`(case when jsonb_typeof(${value}) = 'string' then ${value} #>> '{}' end)`;
}

// Match the native transcript's kind, item ID and text precedence for canonical
// reasoning. Unlike the full renderer, never use a receipt ID as an item ID or
// infer a kind/text from another event. Only a completed item can mark a run.
export function reasoningItemFields(envelope: SQL, payload: SQL, runId: SQL, eventType: SQL) {
  const item = sql`(case when jsonb_typeof(${payload} -> 'item') = 'object' then ${payload} -> 'item' else ${payload} end)`;
  const kind = (value: SQL) => sql`lower(replace(${jsonString(value)}, '_', ''))`;
  const payloadKind = kind(sql`${payload} -> 'kind'`);
  const itemKind = kind(sql`${item} -> 'kind'`);
  const itemType = kind(sql`${item} -> 'type'`);
  const itemId = sql`coalesce(nullif(${jsonString(sql`${envelope} -> 'itemId'`)}, ''),
    nullif(${jsonString(sql`${payload} -> 'itemId'`)}, ''), nullif(${jsonString(sql`${item} -> 'id'`)}, ''))`;
  const emittedAt = jsonString(sql`${envelope} -> 'emittedAt'`);
  const channel = sql`coalesce(nullif(${jsonString(sql`${payload} -> 'channel'`)}, ''),
    ${jsonString(sql`${item} -> 'channel'`)})`;
  const directText = sql`nullif(coalesce(${jsonString(sql`${item} -> 'text'`)}, ${jsonString(sql`${payload} -> 'text'`)}), '')`;
  const parts = sql`jsonb_array_elements(case when jsonb_typeof(${item} -> 'summary') = 'array'
    then ${item} -> 'summary' else '[]'::jsonb end)`;
  const partText = sql`case when jsonb_typeof(part) = 'string' then part #>> '{}'
    when jsonb_typeof(part) = 'object' and (not (part ? 'type') or part ->> 'type' in ('summary_text', 'text'))
    then ${jsonString(sql`part -> 'text'`)} end`;
  return {
    isReasoning: sql`'reasoning' in (${payloadKind}, ${itemKind}, ${itemType})`,
    condition: sql`${envelope} ->> 'schema' = 'paperclip.prp.event.v1' and ${envelope} -> 'schemaVersion' = '1'::jsonb
      and ${envelope} ->> 'sourceKind' = 'runner' and ${envelope} ->> 'runId' = ${runId}::text
      and ${envelope} ->> 'eventType' = ${eventType}
      and coalesce(nullif(${payloadKind}, ''), nullif(${itemKind}, ''), ${itemType}) = 'reasoning'
      and coalesce(nullif(${itemKind}, ''), 'reasoning') = 'reasoning'
      and coalesce(nullif(${itemType}, ''), 'reasoning') = 'reasoning'
      and length(${itemId}) between 1 and 512 and ${itemId} ~ '[^[:space:]]'
      and ${emittedAt} ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})$'`,
    itemId,
    emittedAt,
    channel: sql`case when ${channel} in ('summary', 'detail', 'unknown') then ${channel} end`,
    hasDisplayText: sql`case when ${directText} is not null then ${directText} ~ '[^[:space:]]'
      else exists (select 1 from ${parts} as parts(part) where (${partText}) ~ '[^[:space:]]') end`,
    text: sql`coalesce(${directText}, (select string_agg(nullif(${partText}, ''), chr(10) order by ordinal)
      from ${parts} with ordinality as parts(part, ordinal)))`,
  };
}

/** Reasoning is not part of the generic conversation predicate or the full log. */
export function reasoningEventView() {
  const { eventType, runId, payload } = heartbeatRunEvents;
  const envelope = sql`${payload} -> 'prpEvent'`;
  const item = reasoningItemFields(envelope, sql`${envelope} -> 'payload'`, sql`${runId}`, sql`${eventType}`);
  const absent = sql<null>`null`;
  return {
    // Keep the two event types literal so PostgreSQL can use the work-preview partial index.
    condition: sql`${eventType} in ('item.started', 'item.completed') and case when ${item.condition}
      then ${eventType} = 'item.started' or ${item.hasDisplayText} else false end`,
    columns: {
      ...getTableColumns(heartbeatRunEvents),
      stream: absent, level: absent, color: absent, message: absent,
      sourceEventId: absent, sourceInstanceId: absent, sourceSeq: absent, sourcePayloadSha256: absent, protocolSchemaVersion: absent,
      payload: sql<Record<string, unknown> | null>`jsonb_build_object('prpEvent', jsonb_build_object(
        'schema', ${envelope} -> 'schema', 'schemaVersion', ${envelope} -> 'schemaVersion', 'sourceKind', 'runner',
        'runId', ${runId}, 'eventType', ${eventType}, 'itemId', ${item.itemId}, 'emittedAt', ${item.emittedAt},
        'payload', case when ${eventType} = 'item.started' then jsonb_build_object('kind', 'reasoning')
          else jsonb_strip_nulls(jsonb_build_object('kind', 'reasoning', 'channel', ${item.channel}, 'text', ${item.text})) end
      ))`.mapWith(heartbeatRunEvents.payload),
    },
  };
}

/** Project Plan receipts inside PostgreSQL, before large tool bodies cross the wire. */
export function conversationEventColumns(runId: string) {
  const planReceipt = planWriteCondition(runId);
  const envelope = sql`${heartbeatRunEvents.payload} -> 'prpEvent'`;
  const item = sql`${heartbeatRunEvents.payload} #> '{prpEvent,payload,item}'`;
  const itemId = sql`coalesce(${item} ->> 'tool_use_id', ${item} ->> 'id')`;
  return {
    ...getTableColumns(heartbeatRunEvents),
    message: sql<string | null>`case when ${planReceipt} then null else ${heartbeatRunEvents.message} end`,
    payload: sql<Record<string, unknown> | null>`case when ${planReceipt} then
      jsonb_build_object('prpEvent', jsonb_strip_nulls(jsonb_build_object(
        'schema', ${envelope} -> 'schema',
        'sourceEventId', ${envelope} -> 'sourceEventId',
        'sourceSeq', ${envelope} -> 'sourceSeq',
        'sourceInstanceId', ${envelope} -> 'sourceInstanceId',
        'sourceKind', ${envelope} -> 'sourceKind',
        'runId', ${envelope} -> 'runId',
        'turnId', ${envelope} -> 'turnId',
        'itemId', ${envelope} -> 'itemId',
        'normalizedSessionId', ${envelope} -> 'normalizedSessionId',
        'eventType', ${envelope} -> 'eventType',
        'schemaVersion', ${envelope} -> 'schemaVersion',
        'priority', ${envelope} -> 'priority',
        'emittedAt', ${envelope} -> 'emittedAt',
        'payload', jsonb_build_object('kind', 'tool_result', 'item', jsonb_build_object(
          'id', ${itemId}, 'tool_use_id', ${itemId}, 'type', 'tool_result',
          'name', 'write_document', 'input', jsonb_build_object('key', 'plan'),
          'result', jsonb_build_object('disposition', ${item} #> '{result,disposition}',
            'document', jsonb_build_object('key', 'plan'))
        ))
      ))) else ${heartbeatRunEvents.payload} end`.mapWith(heartbeatRunEvents.payload),
  };
}
