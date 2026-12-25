import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, statusDecisions, type Db, type issues } from "@paperclipai/db";
import { readProviderFailure } from "@paperclipai/shared";
import { isPiPolicyRefusal, PROVIDER_POLICY_REFUSAL } from "./native-runtime/native-provider-failure.js";

// Fork: only the applied first-request refusal owns this block. The same
// provider event after work has started can have a different decision.
export async function policyRefusalBlocksAgentComment(db: Pick<Db, "select">, issue: Pick<typeof issues.$inferSelect,
  "id" | "companyId" | "status" | "statusVersion" | "lastStatusDecisionId" | "assigneeAgentId" | "conversationAgentId">) {
  if (issue.status !== "blocked" || issue.conversationAgentId || !issue.assigneeAgentId || !issue.lastStatusDecisionId) return false;
  const [source] = await db.select({ failure: sql<unknown>`${heartbeatRuns.resultJson}->'providerFailure'` })
    .from(statusDecisions).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, statusDecisions.runId))
    .where(and(
      eq(statusDecisions.id, issue.lastStatusDecisionId), eq(statusDecisions.companyId, issue.companyId),
      eq(statusDecisions.issueId, issue.id), eq(statusDecisions.applicationState, "applied"),
      eq(statusDecisions.toStatus, "blocked"), eq(statusDecisions.reasonCode, PROVIDER_POLICY_REFUSAL),
      sql`${statusDecisions.decisionJson}->>'projectedStatusVersion' = ${String(issue.statusVersion)}`,
      eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.nativeIssueId, issue.id),
      eq(heartbeatRuns.agentId, issue.assigneeAgentId), eq(heartbeatRuns.runtimeMode, "native"),
      eq(heartbeatRuns.status, "failed"), sql`${heartbeatRuns.resultJson}->>'finalizationReasonCode' = ${PROVIDER_POLICY_REFUSAL}`,
    ));
  return isPiPolicyRefusal(readProviderFailure(source?.failure));
}

export function shouldWakeAssigneeForIssueComment(input: {
  selfComment: boolean;
  resumeRequested: boolean;
  commentCreatedByRunId?: string | null;
  issueAtCommentStart: {
    checkoutRunId?: string | null;
    executionRunId?: string | null;
  };
  reopened: boolean;
  currentStatus: string | null | undefined;
}) {
  const sourceRunId = input.commentCreatedByRunId;
  const commentIsFromCurrentIssueRun = Boolean(
    sourceRunId &&
    (sourceRunId === input.issueAtCommentStart.checkoutRunId ||
      sourceRunId === input.issueAtCommentStart.executionRunId),
  );
  if (
    input.selfComment &&
    (!input.resumeRequested || commentIsFromCurrentIssueRun)
  ) {
    return false;
  }
  return (
    input.reopened ||
    (input.currentStatus !== "done" && input.currentStatus !== "cancelled")
  );
}
