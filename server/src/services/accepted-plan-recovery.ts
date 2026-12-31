import { and, desc, eq, inArray, isNotNull, isNull, sql } from "drizzle-orm";
import { heartbeatRuns, issueThreadInteractions, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { providerWork } from "./native-runtime/pre-turn-session.js";
import { readPersistedConfirmationDecision } from "./confirmation-decision.js";
import {
  ACCEPTED_CONFIRMATION_WAKE_POLICIES, buildAcceptedConfirmationWakeFields,
  readBoundAcceptedInteractionId, readStrandedAcceptedConfirmation,
} from "./stopped-accepted-confirmation.js";

type Task = { companyId: string; issueId: string };

// A later *decision*, never the document head, replaces a queued implementation order.
// Check at dispatch too: approval can arrive after the first run has already been queued.
export async function planApprovalSuperseded(db: Db, task: Task, interactionId: string) {
  const [latest] = await db.select().from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, task.companyId), eq(issueThreadInteractions.issueId, task.issueId),
    eq(issueThreadInteractions.kind, "request_confirmation"), eq(issueThreadInteractions.status, "accepted"),
    isNotNull(issueThreadInteractions.resolvedByUserId), isNull(issueThreadInteractions.resolvedByAgentId),
    inArray(issueThreadInteractions.continuationPolicy, [...ACCEPTED_CONFIRMATION_WAKE_POLICIES]),
    sql`exists (select 1 from issue_thread_interactions original where original.id::text = ${interactionId}
      and original.company_id = ${task.companyId} and original.issue_id = ${task.issueId}
      and (original.resolved_at, original.created_at) < (${issueThreadInteractions.resolvedAt}, ${issueThreadInteractions.createdAt}))`,
    sql`${issueThreadInteractions.payload} @> '{"target":{"type":"issue_document","key":"plan"}}'::jsonb`,
  )).orderBy(desc(issueThreadInteractions.resolvedAt), desc(issueThreadInteractions.createdAt)).limit(1);
  if (!latest) return false;
  const target = readPersistedConfirmationDecision(latest)?.target;
  return target?.type === "issue_document" && (target.issueId ?? task.issueId) === task.issueId && !!target.revisionId;
}

// Admission already chose the failed run under the issue lock. Restore only its unstarted
// order, not its session policy, copies of the prompt, or an unrelated approval on the task.
export async function interruptedPlanApproval(db: Db, input: Task & { agentId: string; runId: string }) {
  const [source] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
      eq(nativeRunFinalizations.issueId, heartbeatRuns.nativeIssueId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.status, "failed"),
      sql`${heartbeatRuns.contextSnapshot}->>'workspaceRefreshReason' = 'accepted_plan_confirmation'`,
      eq(nativeRunFinalizations.phase, "terminal_failure"), isNull(nativeRunFinalizations.resultId),
      sql`not (${providerWork(input)})`,
      sql`${nativeRunFinalizations.failureDetail}->'providerEventsExist' = 'false'::jsonb`,
      sql`(${nativeRunFinalizations.failureDetail}->'beforeFirstTurn' = 'true'::jsonb
        or ${nativeRunFinalizations.failureDetail}#>>'{providerCrash,failedStage}' in ('initialize', 'thread_open')
        or (${heartbeatRuns.errorCode} = 'provider_session_open_rejected'
          and ${nativeRunFinalizations.failureDetail}->'providerSessionEstablished' = 'false'::jsonb))`,
    ));
  const interactionId = readBoundAcceptedInteractionId(source?.context);
  if (!interactionId) return null;
  const card = await readStrandedAcceptedConfirmation(db, { ...input, interactionId });
  if (!card || card.kind !== "request_confirmation") return null;
  const target = readPersistedConfirmationDecision(card)?.target;
  if (target?.type !== "issue_document" || target.key !== "plan" || !target.revisionId ||
      (target.issueId ?? input.issueId) !== input.issueId) return null;
  return buildAcceptedConfirmationWakeFields(card);
}
