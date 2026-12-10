import { heartbeatRunEvents, heartbeatRuns, issueComments } from "@paperclipai/db";
import type { IssueComment } from "@paperclipai/shared";
import { getTableColumns, sql } from "drizzle-orm";

type CommentRow = typeof issueComments.$inferSelect;
type StoppedFinalReceipt = NonNullable<IssueComment["stoppedFinalReceipt"]>;

const result = heartbeatRuns.resultJson;
const decision = sql`(${result} -> 'presentationDecision')`;
const sourceEventId = sql`(${decision} ->> 'sourceEventId')`;
const event = sql`(${heartbeatRunEvents.payload} -> 'prpEvent')`;
const turnId = sql`(${event} ->> 'turnId')`;

/** Project on the existing comment SELECT, in the same snapshot as the body.
 * The pure completed marker confirms the run's personStop, including on the
 * single-process path where the run records a request but no interrupt ack.
 */
const stoppedFinalCommentReceipt = sql`
  case when ${issueComments.createdByRunId} is not null
    and ${issueComments.deletedAt} is null
    -- Only hide a pure marker; keep any authored partial or later body edit.
    and ${issueComments.body} = 'Stopped.'
  then (
    select jsonb_build_object(
      'runId', ${heartbeatRuns.id},
      'commentId', ${issueComments.id},
      'sourceEventId', ${sourceEventId}
    )
    from ${heartbeatRuns}
    where ${heartbeatRuns.id} = ${issueComments.createdByRunId}
      and ${heartbeatRuns.companyId} = ${issueComments.companyId}
      and ${heartbeatRuns.runtimeMode} = 'native'
      and jsonb_typeof(${result} #> '{personStop,requestedAt}') = 'string'
      and ${result} #>> '{personStop,requestedAt}' ~ '[^[:space:]]'
      and ${decision} @> jsonb_build_object(
        'schema', 'paperclip.run_presentation_decision.v1',
        'commentAction', 'create',
        'chosenSource', 'final_agent_message',
        'commentId', ${issueComments.id}::text
      )
      and jsonb_typeof(${decision} -> 'sourceEventId') = 'string'
      and ${sourceEventId} ~ '[^[:space:]]'
      and exists (
        select 1 from ${heartbeatRunEvents}
        -- Exact lookup on heartbeat_run_events_run_source_event_uq.
        where ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
          and ${heartbeatRunEvents.sourceEventId} = ${sourceEventId}
          and ${heartbeatRunEvents.sourceEventId} is not null
          and ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId}
          and ${heartbeatRunEvents.agentId} = ${heartbeatRuns.agentId}
          and ${heartbeatRunEvents.eventType} = 'item.completed'
          and ${heartbeatRunEvents.protocolSchemaVersion} in (1, 2, 3)
          and ${event} @> jsonb_build_object(
            'schema', 'paperclip.prp.event.v' || ${heartbeatRunEvents.protocolSchemaVersion},
            'schemaVersion', ${heartbeatRunEvents.protocolSchemaVersion},
            'eventType', 'item.completed',
            'sourceKind', 'runner',
            'sourceEventId', ${sourceEventId},
            'runId', ${heartbeatRuns.id}::text
          )
          and jsonb_typeof(${event} -> 'turnId') = 'string'
          and ${turnId} ~ '[^[:space:]]'
          and ${event} -> 'itemId' = to_jsonb(${turnId} || ':stopped')
          and ${event} #>> '{payload,kind}' in ('agentMessage', 'assistant_message')
          and ${event} #>> '{payload,channel}' = 'final'
          and ${event} #> '{payload,text}' = to_jsonb(${issueComments.body})
      )
  ) end
`;

export const commentReadFields = {
  ...getTableColumns(issueComments),
  // Keep the subquery nested: Drizzle strips column qualifiers from the
  // top-level chunks of a single-table SELECT projection.
  stoppedFinalReceipt: sql<StoppedFinalReceipt | null>`${stoppedFinalCommentReceipt}`,
};

export function omitAbsentStoppedFinalReceipt({
  stoppedFinalReceipt,
  ...comment
}: CommentRow & { stoppedFinalReceipt: StoppedFinalReceipt | null }): CommentRow & Pick<IssueComment, "stoppedFinalReceipt"> {
  return stoppedFinalReceipt ? { ...comment, stoppedFinalReceipt } : comment;
}
