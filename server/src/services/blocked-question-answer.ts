import { and, eq, exists, gte, inArray, isNotNull, isNull, notInArray, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueQuestionResponseDeliveries, issueThreadInteractions, issues, statusDecisions, type Db } from "@paperclipai/db";
import { queuedInteractionId } from "./queued-interaction-response.js";
import { ordinaryQuestionCondition } from "./issue-question-context.js";
import { NATIVE_AGENT_BLOCKER_HANDOFF_CODE } from "./native-runtime/native-agent-blocker.js";
import { NATIVE_ENVIRONMENT_BLOCKER_EXHAUSTED_CODE } from "./native-runtime/native-environment-blocker.js";

const BOARD_BOUND_BLOCKER_REASON_CODES = [NATIVE_AGENT_BLOCKER_HANDOFF_CODE, NATIVE_ENVIRONMENT_BLOCKER_EXHAUSTED_CODE];
const AGENT_REPORTED_BLOCKER_REASON_CODES = ["current_track_blocker_waiting", "task_wide_blocker_bound", ...BOARD_BOUND_BLOCKER_REASON_CODES];
const PERSON_RESOLVED_BLOCKER_OWNER_KINDS = ["user", "board", "external", "unspecified"];

export type AgentBlockingQuestionState = { lastStatusDecisionId: string; statusVersion: number };

export type BlockingQuestionDesignation = {
  interactionId: string;
  answeredProof?: { acceptedAt: string; firstTurnInteractionIds: string[] };
};

export function readBlockingQuestionDesignation(artifacts: unknown): BlockingQuestionDesignation | null | undefined {
  if (artifacts == null) return undefined;
  if (!Array.isArray(artifacts)) return null;
  const cards = artifacts.filter(artifact => artifact?.kind === "issue_thread_interaction");
  if (!cards.length) return undefined;
  if (cards.length !== 1) return null;
  const ref = cards[0].ref;
  const interactionId = typeof ref === "string"
    ? /^interaction:([0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12})$/.exec(ref)?.[1]
    : undefined;
  return interactionId ? { interactionId: interactionId.toLowerCase() } : null;
}

export async function questionsAwaitedByAgentBlock(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string | null | undefined; reasonCode: string | null;
  toStatus: string; unblockOwner: unknown; blockerOwnerKind?: string;
  /** Absent keeps legacy pending behavior; null rejects an invalid designation. */
  questionDesignation?: BlockingQuestionDesignation | null;
}): Promise<string[]> {
  const personResolves = input.blockerOwnerKind === undefined || BOARD_BOUND_BLOCKER_REASON_CODES.includes(input.reasonCode ?? "")
    ? input.unblockOwner === "board"
    : PERSON_RESOLVED_BLOCKER_OWNER_KINDS.includes(input.blockerOwnerKind);
  const designation = input.questionDesignation;
  if (!input.agentId || input.toStatus !== "blocked" || !personResolves || designation === null
    || !AGENT_REPORTED_BLOCKER_REASON_CODES.includes(input.reasonCode ?? "")) return [];
  const proof = designation?.answeredProof;
  const responseKey = sql`'question-response:' || ${issueThreadInteractions.id}::text`;
  const rows = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, input.companyId),
    eq(issueThreadInteractions.issueId, input.issueId),
    eq(issueThreadInteractions.createdByAgentId, input.agentId),
    isNull(issueThreadInteractions.dismissedAt),
    ordinaryQuestionCondition(),
    designation ? eq(issueThreadInteractions.id, designation.interactionId) : undefined,
    or(
      eq(issueThreadInteractions.status, "pending"),
      proof ? and(
        eq(issueThreadInteractions.status, "answered"),
        gte(issueThreadInteractions.resolvedAt, sql`${proof.acceptedAt}::timestamptz`),
        // A user's answer can carry run attribution without being agent-authored.
        isNotNull(issueThreadInteractions.resolvedByUserId),
        isNull(issueThreadInteractions.resolvedByAgentId),
        or(
          exists(db.select({ id: issueQuestionResponseDeliveries.id }).from(issueQuestionResponseDeliveries).where(and(
            eq(issueQuestionResponseDeliveries.companyId, issueThreadInteractions.companyId),
            eq(issueQuestionResponseDeliveries.issueId, issueThreadInteractions.issueId),
            eq(issueQuestionResponseDeliveries.interactionId, issueThreadInteractions.id),
            eq(issueQuestionResponseDeliveries.correlationId, responseKey),
            sql`${issueQuestionResponseDeliveries.sourceRunId} IS NOT DISTINCT FROM ${issueThreadInteractions.sourceRunId}`,
            inArray(issueQuestionResponseDeliveries.status, ["pending", "delivering"]),
          ))),
          exists(db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
            eq(agentWakeupRequests.companyId, issueThreadInteractions.companyId),
            eq(agentWakeupRequests.agentId, input.agentId),
            eq(agentWakeupRequests.idempotencyKey, responseKey),
            eq(agentWakeupRequests.status, "deferred_issue_execution"),
            eq(agentWakeupRequests.reason, "issue_execution_deferred"),
            isNull(agentWakeupRequests.runId),
            eq(agentWakeupRequests.requestedByActorType, "user"),
            eq(agentWakeupRequests.requestedByActorId, issueThreadInteractions.resolvedByUserId),
            sql`${agentWakeupRequests.payload}->>'issueId' = ${issueThreadInteractions.issueId}::text`,
            sql`${agentWakeupRequests.payload}->>'interactionId' = ${issueThreadInteractions.id}::text`,
          ))),
        ),
        ...(proof.firstTurnInteractionIds.length
          ? [notInArray(issueThreadInteractions.id, proof.firstTurnInteractionIds)]
          : []),
      ) : undefined,
    ),
  ));
  return rows.map((row) => row.id).sort();
}

export async function agentBlockingQuestionState(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; context: unknown;
}): Promise<AgentBlockingQuestionState | null> {
  const interactionId = queuedInteractionId(input.context);
  if (!interactionId) return null;
  const interactionStatus = (input.context as Record<string, unknown>).interactionStatus;
  const [row] = await db
    .select({ lastStatusDecisionId: statusDecisions.id, statusVersion: issues.statusVersion })
    .from(issueThreadInteractions)
    .innerJoin(issues, and(
      eq(issues.id, issueThreadInteractions.issueId),
      eq(issues.companyId, issueThreadInteractions.companyId),
    ))
    .innerJoin(statusDecisions, and(
      eq(statusDecisions.id, issues.lastStatusDecisionId),
      eq(statusDecisions.companyId, issues.companyId),
      eq(statusDecisions.issueId, issues.id),
    ))
    .innerJoin(heartbeatRuns, and(
      eq(heartbeatRuns.id, statusDecisions.runId),
      eq(heartbeatRuns.companyId, statusDecisions.companyId),
    ))
    .where(and(
      eq(issueThreadInteractions.id, interactionId),
      eq(issueThreadInteractions.companyId, input.companyId),
      eq(issueThreadInteractions.issueId, input.issueId),
      eq(issueThreadInteractions.createdByAgentId, input.agentId),
      eq(issueThreadInteractions.status, String(interactionStatus)),
      isNotNull(issueThreadInteractions.resolvedByUserId),
      isNotNull(issueThreadInteractions.resolvedAt),
      eq(issues.status, "blocked"),
      eq(issues.assigneeAgentId, input.agentId),
      eq(statusDecisions.applicationState, "applied"),
      eq(statusDecisions.toStatus, "blocked"),
      inArray(statusDecisions.reasonCode, AGENT_REPORTED_BLOCKER_REASON_CODES),
      sql`coalesce(${statusDecisions.decisionJson}->'awaitingInteractionIds', '[]'::jsonb) ? ${interactionId}`,
      sql`${statusDecisions.decisionJson}->>'projectedStatusVersion' = ${issues.statusVersion}::text`,
      eq(heartbeatRuns.agentId, input.agentId),
    ))
    .limit(1);
  return row ? { lastStatusDecisionId: row.lastStatusDecisionId, statusVersion: Number(row.statusVersion) } : null;
}
