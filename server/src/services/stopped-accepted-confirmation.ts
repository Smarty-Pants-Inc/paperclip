import { and, eq, inArray, isNull, sql, type SQL, type SQLWrapper } from "drizzle-orm";
import {
  activityLog,
  agentWakeupRequests,
  heartbeatRuns,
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
 * SQL predicate for a confirmed in-turn person Stop on a succeeded native run
 * (`personStopOutcome(resultJson) === "confirmed"` — object present with no
 * `pending` key). An empty `pending` array is kept only for returned input and
 * does NOT count as a Stop.
 */
export function confirmedNativePersonStopSql(
  status: SQLWrapper,
  runtimeMode: SQLWrapper,
  resultJson: SQLWrapper,
): SQL<boolean> {
  return sql<boolean>`coalesce(${status} = 'succeeded'
    and ${runtimeMode} = 'native'
    and jsonb_typeof(${resultJson}->'personStop') = 'object'
    and not (${resultJson}->'personStop' ? 'pending'), false)`;
}

export function isStoppedAcceptedConfirmationRun(
  run: Pick<typeof heartbeatRuns.$inferSelect, "status" | "runtimeMode" | "resultJson">,
): boolean {
  return (
    run.status === "cancelled" ||
    (run.status === "succeeded" &&
      run.runtimeMode === "native" &&
      personStopOutcome(run.resultJson) === "confirmed")
  );
}

/**
 * Exact-provenance SQL check: true iff an accepted confirmation card already
 * has a durable delivery, consumption, or effect receipt (never inferred from
 * timestamps, passive executionContinuation history on unrelated resumed
 * comment runs, or a succeeded native run ended by a confirmed person Stop).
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
        and not ${confirmedNativePersonStopSql(
          sql`applied_run.status`,
          sql`applied_run.runtime_mode`,
          sql`applied_run.result_json`,
        )}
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
          or exists (
            select 1 from ${activityLog} effect_log
            where effect_log.company_id = applied_run.company_id
              and effect_log.run_id = applied_run.id
              and effect_log.details->>'interactionId' = ${input.interactionId}::text
              and effect_log.action <> 'issue.thread_interaction_created'
          )
        )
    )
    or exists (
      select 1 from ${issuePlanDecompositions} plan_decomp
      where plan_decomp.company_id = ${input.companyId}
        and plan_decomp.source_issue_id = ${input.issueIdUuid}
        and plan_decomp.accepted_interaction_id = ${input.interactionId}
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
 * Projection SQL for `loadLatestInterruptionRuns`: evaluated on cancelled runs
 * and on succeeded native runs ended by a confirmed live person Stop, carrying
 * an exact accepted confirmation `interactionId` in contextSnapshot.
 */
export function strandedAcceptedConfirmationSql(input: {
  requestedUuid: SQLWrapper;
  requestedIssueId: SQLWrapper;
  issueStatus: SQLWrapper;
}): SQL<boolean> {
  return sql<boolean>`case when (
      ${heartbeatRuns.status} = 'cancelled'
      or ${confirmedNativePersonStopSql(heartbeatRuns.status, heartbeatRuns.runtimeMode, heartbeatRuns.resultJson)}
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
    run: Pick<typeof heartbeatRuns.$inferSelect, "status" | "runtimeMode" | "resultJson" | "contextSnapshot">;
    requiredResolvedByUserId?: string;
  },
) {
  if (!isStoppedAcceptedConfirmationRun(input.run)) return null;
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
