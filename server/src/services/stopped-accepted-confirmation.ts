import { and, eq, inArray, isNull, sql, type SQL, type SQLWrapper } from "drizzle-orm";
import {
  activityLog,
  agentWakeupRequests,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issuePlanDecompositions,
  issueThreadInteractions,
  toolActionDeliveries,
  type Db,
} from "@paperclipai/db";
import { personStopOutcome } from "./person-stop-result.js";

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const UUID_SQL_REGEX = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$";

export const ACCEPTED_CONFIRMATION_KINDS = [
  "request_confirmation",
  "request_checkbox_confirmation",
] as const;

export const ACCEPTED_CONFIRMATION_WAKE_POLICIES = [
  "wake_assignee",
  "wake_assignee_on_accept",
] as const;

export type AcceptedConfirmationKind = (typeof ACCEPTED_CONFIRMATION_KINDS)[number];

export interface AcceptedConfirmationOrigin {
  interactionId: string;
  interactionKind: AcceptedConfirmationKind;
  interactionStatus: "accepted";
  resolvedByUserId: string;
}

function readObject(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function readNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

/**
 * SQL predicate for a confirmed in-turn person Stop that actually interrupted
 * a succeeded native run's turn: an acknowledged interrupt attempt, a
 * persisted `turn.interrupted` event, or the turn-bound Pi Stop marker event
 * (`stopped-final-comment-receipt.ts`, covering single-process Pi Stops that
 * finish via `turn.completed` with `itemId = <turnId>:stopped` and `'Stopped.'`).
 * Excludes finalization / accepted_result Stop marks written after a turn
 * already completed, as well as empty-pending returned-input marks.
 */
function turnBoundStopMarkerEventSql(runId: SQLWrapper): SQL<boolean> {
  return sql<boolean>`(
    ${heartbeatRunEvents.eventType} = 'item.completed'
    and ${heartbeatRunEvents.protocolSchemaVersion} in (1, 2, 3)
    and ${heartbeatRunEvents.payload}->'prpEvent' @> jsonb_build_object(
      'schema', 'paperclip.prp.event.v' || ${heartbeatRunEvents.protocolSchemaVersion},
      'schemaVersion', ${heartbeatRunEvents.protocolSchemaVersion},
      'eventType', 'item.completed',
      'sourceKind', 'runner',
      'runId', ${runId}::text
    )
    and jsonb_typeof(${heartbeatRunEvents.payload}#>'{prpEvent,turnId}') = 'string'
    and ${heartbeatRunEvents.payload}#>>'{prpEvent,turnId}' ~ '[^[:space:]]'
    and ${heartbeatRunEvents.payload}#>'{prpEvent,itemId}' = to_jsonb((${heartbeatRunEvents.payload}#>>'{prpEvent,turnId}') || ':stopped')
    and ${heartbeatRunEvents.payload}#>>'{prpEvent,payload,kind}' in ('agentMessage', 'assistant_message')
    and ${heartbeatRunEvents.payload}#>>'{prpEvent,payload,channel}' = 'final'
    and ${heartbeatRunEvents.payload}#>>'{prpEvent,payload,text}' = 'Stopped.'
  )`;
}

export function confirmedNativePersonStopSql(input: {
  companyId: SQLWrapper;
  runId: SQLWrapper;
  status: SQLWrapper;
  runtimeMode: SQLWrapper;
  resultJson: SQLWrapper;
}): SQL<boolean> {
  return sql<boolean>`coalesce(${input.status} = 'succeeded'
    and ${input.runtimeMode} = 'native'
    and jsonb_typeof(${input.resultJson}->'personStop') = 'object'
    and jsonb_typeof(${input.resultJson}#>'{personStop,requestedAt}') = 'string'
    and ${input.resultJson}#>>'{personStop,requestedAt}' ~ '[^[:space:]]'
    and not (${input.resultJson}->'personStop' ? 'pending')
    and (
      ${input.resultJson}#>>'{personStop,interrupt,state}' = 'acknowledged'
      or (
        jsonb_typeof(${input.resultJson}->'personStopAttempts') = 'array'
        and ${input.resultJson}->'personStopAttempts' @> '[{"state":"acknowledged"}]'::jsonb
      )
      or exists (
        select 1 from ${heartbeatRunEvents} stop_ev
        where stop_ev.company_id = ${input.companyId}
          and stop_ev.run_id = ${input.runId}
          and (
            stop_ev.event_type = 'turn.interrupted'
            or (
              stop_ev.event_type = 'item.completed'
              and stop_ev.protocol_schema_version in (1, 2, 3)
              and stop_ev.payload->'prpEvent' @> jsonb_build_object(
                'schema', 'paperclip.prp.event.v' || stop_ev.protocol_schema_version,
                'schemaVersion', stop_ev.protocol_schema_version,
                'eventType', 'item.completed',
                'sourceKind', 'runner',
                'runId', ${input.runId}::text
              )
              and jsonb_typeof(stop_ev.payload#>'{prpEvent,turnId}') = 'string'
              and stop_ev.payload#>>'{prpEvent,turnId}' ~ '[^[:space:]]'
              and stop_ev.payload#>'{prpEvent,itemId}' = to_jsonb((stop_ev.payload#>>'{prpEvent,turnId}') || ':stopped')
              and stop_ev.payload#>>'{prpEvent,payload,kind}' in ('agentMessage', 'assistant_message')
              and stop_ev.payload#>>'{prpEvent,payload,channel}' = 'final'
              and stop_ev.payload#>>'{prpEvent,payload,text}' = 'Stopped.'
            )
          )
      )
    ), false)`;
}

export async function isStoppedAcceptedConfirmationRun(
  db: Db,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "status" | "runtimeMode" | "resultJson">,
): Promise<boolean> {
  if (run.status === "cancelled") return true;
  if (run.status !== "succeeded" || run.runtimeMode !== "native" || personStopOutcome(run.resultJson) !== "confirmed") {
    return false;
  }
  const result = readObject(run.resultJson);
  const stop = readObject(result.personStop);
  if (!readNonEmptyString(stop.requestedAt)) return false;
  const interrupt = readObject(stop.interrupt);
  if (interrupt.state === "acknowledged") return true;
  if (
    Array.isArray(result.personStopAttempts) &&
    result.personStopAttempts.some((attempt) => readObject(attempt).state === "acknowledged")
  ) {
    return true;
  }
  const [interruptedEvent] = await db
    .select({ id: heartbeatRunEvents.id })
    .from(heartbeatRunEvents)
    .where(
      and(
        eq(heartbeatRunEvents.companyId, run.companyId),
        eq(heartbeatRunEvents.runId, run.id),
        sql`(${heartbeatRunEvents.eventType} = 'turn.interrupted' or ${turnBoundStopMarkerEventSql(sql`${run.id}::uuid`)})`,
      ),
    )
    .limit(1);
  return Boolean(interruptedEvent);
}

/**
 * Exact-provenance SQL check: true iff an accepted confirmation card already
 * has a durable delivery or card-bound effect receipt.
 *
 * Card-bound effect receipts (interaction activity_log effects, completed plan
 * decompositions, and delivered tool actions) are checked INDEPENDENTLY of
 * terminal status / personStop so a live Stop after the card's own effect never
 * re-offers Retry. Unbound agent writes (progress/narration comments or other
 * tool calls) are reported as review-first "may have acted" hints instead of
 * hiding Retry.
 */
export function acceptedConfirmationConsumedSql(input: {
  companyId: SQLWrapper;
  issueIdUuid: SQLWrapper;
  issueIdText: SQLWrapper;
  interactionId: SQLWrapper;
  sourceRunId: SQLWrapper;
}): SQL<boolean> {
  return sql<boolean>`(
    exists (
      select 1 from ${heartbeatRuns} applied_run
      where applied_run.company_id = ${input.companyId}
        and applied_run.status = 'succeeded'
        and applied_run.id is distinct from ${input.sourceRunId}
        and not ${confirmedNativePersonStopSql({
          companyId: sql`applied_run.company_id`,
          runId: sql`applied_run.id`,
          status: sql`applied_run.status`,
          runtimeMode: sql`applied_run.runtime_mode`,
          resultJson: sql`applied_run.result_json`,
        })}
        and (
          applied_run.native_issue_id = ${input.issueIdUuid}
          or (applied_run.native_issue_id is null and applied_run.issue_id = ${input.issueIdUuid})
          or (applied_run.native_issue_id is null and applied_run.issue_id is null
            and applied_run.context_snapshot->>'issueId' = ${input.issueIdText})
        )
        and (
          applied_run.context_snapshot->>'interactionId' = ${input.interactionId}::text
          or (
            jsonb_typeof(applied_run.context_snapshot->'interactionIds') = 'array'
            and applied_run.context_snapshot->'interactionIds' ? ${input.interactionId}::text
          )
          or (
            jsonb_typeof(applied_run.runner_profile_json#>'{nativeExecutionInput,interactionResponses}') = 'array'
            and applied_run.runner_profile_json#>'{nativeExecutionInput,interactionResponses}'
              @> jsonb_build_array(jsonb_build_object('interactionId', ${input.interactionId}::text))
          )
          or exists (
            select 1 from ${agentWakeupRequests} delivered_wake
            where delivered_wake.company_id = applied_run.company_id
              and delivered_wake.run_id = applied_run.id
              and delivered_wake.status in ('coalesced', 'completed')
              and delivered_wake.payload->>'interactionId' = ${input.interactionId}::text
          )
        )
    )
    or exists (
      select 1 from ${activityLog} effect_log
      where effect_log.company_id = ${input.companyId}
        and effect_log.entity_type = 'issue'
        and effect_log.entity_id = ${input.issueIdText}
        and effect_log.run_id is not null
        and effect_log.run_id is distinct from ${input.sourceRunId}
        and effect_log.details->>'interactionId' = ${input.interactionId}::text
        and effect_log.action <> 'issue.thread_interaction_created'
    )
    or exists (
      select 1 from ${issuePlanDecompositions} plan_decomp
      where plan_decomp.company_id = ${input.companyId}
        and plan_decomp.source_issue_id = ${input.issueIdUuid}
        and plan_decomp.accepted_interaction_id = ${input.interactionId}
        and plan_decomp.status = 'completed'
    )
    or exists (
      select 1 from ${toolActionDeliveries} tool_delivery
      where tool_delivery.company_id = ${input.companyId}
        and tool_delivery.issue_id = ${input.issueIdUuid}
        and tool_delivery.interaction_id = ${input.interactionId}
        and tool_delivery.delivered_at is not null
    )
  )`;
}

/**
 * True iff a stopped confirmation run already posted a non-marker agent
 * comment before stopping. Used to name what the run wrote in the review-first
 * Retry notice without hiding Retry.
 */
export function stoppedRunPostedCommentSql(input: {
  requestedUuid: SQLWrapper;
}): SQL<boolean> {
  return sql<boolean>`case when (
      ${heartbeatRuns.status} = 'cancelled'
      or ${confirmedNativePersonStopSql({
        companyId: heartbeatRuns.companyId,
        runId: heartbeatRuns.id,
        status: heartbeatRuns.status,
        runtimeMode: heartbeatRuns.runtimeMode,
        resultJson: heartbeatRuns.resultJson,
      })}
    )
    and ${input.requestedUuid} is not null
    and ${heartbeatRuns.contextSnapshot}->>'interactionId' ~ ${UUID_SQL_REGEX}
    and ${heartbeatRuns.contextSnapshot}->>'interactionStatus' = 'accepted'
    then exists (
      select 1 from ${issueComments} acted_comment
      where acted_comment.company_id = ${heartbeatRuns.companyId}
        and acted_comment.issue_id = ${input.requestedUuid}
        and acted_comment.created_by_run_id = ${heartbeatRuns.id}
        and acted_comment.author_agent_id is not null
        and acted_comment.deleted_at is null
        and not (
          coalesce(acted_comment.client_request_id, '') like '%:stopped'
          and acted_comment.body = 'Stopped.'
        )
    ) else false end`;
}

/**
 * True iff a stopped confirmation run already recorded a runner tool receipt
 * (`semanticToolReceipts` or `apiToolReceipts`) before stopping. Used to name
 * what the run wrote in the review-first Retry notice without hiding Retry.
 */
export function stoppedRunCommittedToolActionSql(): SQL<boolean> {
  return sql<boolean>`coalesce(
    (
      ${heartbeatRuns.status} = 'cancelled'
      or ${confirmedNativePersonStopSql({
        companyId: heartbeatRuns.companyId,
        runId: heartbeatRuns.id,
        status: heartbeatRuns.status,
        runtimeMode: heartbeatRuns.runtimeMode,
        resultJson: heartbeatRuns.resultJson,
      })}
    )
    and ${heartbeatRuns.contextSnapshot}->>'interactionId' ~ ${UUID_SQL_REGEX}
    and ${heartbeatRuns.contextSnapshot}->>'interactionStatus' = 'accepted'
    and (
      (
        jsonb_typeof(${heartbeatRuns.resultJson}->'semanticToolReceipts') = 'object'
        and ${heartbeatRuns.resultJson}->'semanticToolReceipts' <> '{}'::jsonb
      )
      or (
        jsonb_typeof(${heartbeatRuns.resultJson}->'apiToolReceipts') = 'object'
        and ${heartbeatRuns.resultJson}->'apiToolReceipts' <> '{}'::jsonb
      )
    ),
    false
  )`;
}

/**
 * Projection SQL for `loadLatestInterruptionRuns`: evaluated on cancelled runs
 * and on succeeded native runs ended by a confirmed live in-turn person Stop,
 * carrying an exact accepted confirmation `interactionId` in contextSnapshot.
 */
export function strandedAcceptedConfirmationSql(input: {
  requestedUuid: SQLWrapper;
  requestedIssueId: SQLWrapper;
  issueStatus: SQLWrapper;
}): SQL<boolean> {
  return sql<boolean>`case when (
      ${heartbeatRuns.status} = 'cancelled'
      or ${confirmedNativePersonStopSql({
        companyId: heartbeatRuns.companyId,
        runId: heartbeatRuns.id,
        status: heartbeatRuns.status,
        runtimeMode: heartbeatRuns.runtimeMode,
        resultJson: heartbeatRuns.resultJson,
      })}
    )
    and ${input.requestedUuid} is not null
    and ${input.issueStatus} not in ('done', 'cancelled')
    and ${heartbeatRuns.contextSnapshot}->>'interactionId' ~ ${UUID_SQL_REGEX}
    and ${heartbeatRuns.contextSnapshot}->>'interactionStatus' = 'accepted'
    then exists (
      select 1 from ${issueThreadInteractions} accepted_card
      where accepted_card.id = (${heartbeatRuns.contextSnapshot}->>'interactionId')::uuid
        and accepted_card.company_id = ${heartbeatRuns.companyId}
        and accepted_card.issue_id = ${input.requestedUuid}
        and accepted_card.kind in ('request_confirmation', 'request_checkbox_confirmation')
        and accepted_card.status = 'accepted'
        and accepted_card.resolved_by_user_id is not null
        and accepted_card.resolved_by_agent_id is null
        and accepted_card.continuation_policy in ('wake_assignee', 'wake_assignee_on_accept')
        and not ${acceptedConfirmationConsumedSql({
          companyId: heartbeatRuns.companyId,
          issueIdUuid: input.requestedUuid,
          issueIdText: input.requestedIssueId,
          interactionId: sql`accepted_card.id`,
          sourceRunId: sql`accepted_card.source_run_id`,
        })}
    ) else false end`;
}

export function readBoundAcceptedInteractionId(
  contextSnapshot: Record<string, unknown> | null | undefined,
): string | null {
  const interactionId = readNonEmptyString(contextSnapshot?.interactionId);
  const interactionStatus = readNonEmptyString(contextSnapshot?.interactionStatus);
  if (!interactionId || !UUID_REGEX.test(interactionId) || interactionStatus !== "accepted") {
    return null;
  }
  return interactionId;
}

export async function readStrandedAcceptedConfirmation(
  db: Db,
  input: {
    companyId: string;
    issueId: string;
    interactionId: string;
    requiredResolvedByUserId?: string;
  },
) {
  if (!UUID_REGEX.test(input.interactionId)) return null;
  const [card] = await db
    .select()
    .from(issueThreadInteractions)
    .where(
      and(
        eq(issueThreadInteractions.id, input.interactionId),
        eq(issueThreadInteractions.companyId, input.companyId),
        eq(issueThreadInteractions.issueId, input.issueId),
        inArray(issueThreadInteractions.kind, [...ACCEPTED_CONFIRMATION_KINDS]),
        eq(issueThreadInteractions.status, "accepted"),
        input.requiredResolvedByUserId
          ? eq(issueThreadInteractions.resolvedByUserId, input.requiredResolvedByUserId)
          : sql`${issueThreadInteractions.resolvedByUserId} is not null`,
        isNull(issueThreadInteractions.resolvedByAgentId),
        inArray(issueThreadInteractions.continuationPolicy, [...ACCEPTED_CONFIRMATION_WAKE_POLICIES]),
        sql`not ${acceptedConfirmationConsumedSql({
          companyId: sql`${input.companyId}::uuid`,
          issueIdUuid: sql`${input.issueId}::uuid`,
          issueIdText: sql`${input.issueId}`,
          interactionId: issueThreadInteractions.id,
          sourceRunId: issueThreadInteractions.sourceRunId,
        })}`,
      ),
    )
    .limit(1);
  if (!card || !card.resolvedByUserId) return null;
  return card;
}

export async function readStrandedAcceptedConfirmationForRun(
  db: Db,
  input: {
    companyId: string;
    issueId: string;
    run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "status" | "runtimeMode" | "resultJson" | "contextSnapshot">;
    requiredResolvedByUserId?: string;
  },
) {
  if (!(await isStoppedAcceptedConfirmationRun(db, input.run))) return null;
  const interactionId = readBoundAcceptedInteractionId(input.run.contextSnapshot);
  if (!interactionId) return null;
  return readStrandedAcceptedConfirmation(db, {
    companyId: input.companyId,
    issueId: input.issueId,
    interactionId,
    requiredResolvedByUserId: input.requiredResolvedByUserId,
  });
}

function readCheckboxSelectionForRetryWake(card: {
  kind: string;
  payload?: unknown;
  result?: unknown;
}) {
  if (card.kind !== "request_checkbox_confirmation") return null;
  const result = readObject(card.result);
  if (result.outcome !== "accepted") return null;
  const selectedOptionIds = Array.isArray(result.selectedOptionIds)
    ? result.selectedOptionIds.filter((value): value is string => typeof value === "string" && value.length > 0)
    : [];
  const payload = readObject(card.payload);
  const options = Array.isArray(payload.options)
    ? payload.options
        .map((value) => {
          const option = readObject(value);
          const id = readNonEmptyString(option.id);
          if (!id) return null;
          return {
            id,
            label: readNonEmptyString(option.label) ?? id,
            description: readNonEmptyString(option.description),
          };
        })
        .filter((value): value is { id: string; label: string; description: string | null } => Boolean(value))
    : [];
  const optionById = new Map(options.map((option) => [option.id, option]));
  return {
    prompt: readNonEmptyString(payload.prompt),
    selectedOptionIds,
    selectedOptions: selectedOptionIds.map((id) => optionById.get(id) ?? { id, label: id, description: null }),
  };
}

function readPlanReviewForRetryWake(card: {
  id: string;
  kind: string;
  status: string;
  payload?: unknown;
  result?: unknown;
}) {
  if (card.kind !== "request_confirmation") return null;
  const payload = readObject(card.payload);
  const target = readObject(payload.target);
  if (target.type !== "issue_document" || target.key !== "plan" || !readNonEmptyString(target.revisionId)) {
    return null;
  }
  return {
    id: card.id,
    kind: card.kind,
    status: card.status,
    target,
    acceptedTargetRevision: card.status === "accepted" ? target : null,
    result: readObject(card.result),
  };
}

/**
 * Rebuilds the server-verified interaction wake payload and contextSnapshot
 * fields from the authoritative DB card so a task Retry delivers the exact
 * accepted confirmation (including typed/checkbox/plan responses) on both
 * ordinary tasks and Agent Chat, and preserves provenance across Stop -> Retry -> Stop.
 */
export function buildAcceptedConfirmationWakeFields(
  card: Pick<
    typeof issueThreadInteractions.$inferSelect,
    "id" | "kind" | "status" | "continuationPolicy" | "sourceCommentId" | "sourceRunId" | "payload" | "result"
  >,
) {
  const checkboxSelection = readCheckboxSelectionForRetryWake(card);
  const planReviewInteraction = readPlanReviewForRetryWake(card);
  const shared = {
    interactionId: card.id,
    interactionKind: card.kind,
    interactionStatus: card.status,
    continuationPolicy: card.continuationPolicy,
    sourceCommentId: card.sourceCommentId ?? null,
    sourceRunId: card.sourceRunId ?? null,
    ...(checkboxSelection ? { checkboxSelection } : {}),
    ...(planReviewInteraction ? { planReviewInteraction } : {}),
  };
  return {
    payload: {
      ...shared,
      mutation: "interaction" as const,
    },
    contextSnapshot: shared,
  };
}
