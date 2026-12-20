import { and, eq, inArray, isNotNull, isNull, ne, notExists, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { agents, authUsers, chatPublications, companies, companyMemberships, decisionRetention, decisionTriage, heartbeatRuns,
  inboxDismissals, issueComments, issueRecoveryActions, issueRelations, issues, issueThreadInteractions, statusDecisions, type Db } from "@paperclipai/db";
import { RESPONSIBILITY_DASHBOARD_ORIGIN_KIND } from "@paperclipai/shared";
import { evaluateAgentInvokability } from "./agent-invokability.js";
import { issuePrivacyForUserColumn } from "./authorization.js";
import { currentBlockAwaitsQuestion } from "./blocked-question-answer.js";
import { isHeartbeatWakeOnDemandEnabled } from "./heartbeat-policy.js";
import { activeIssueInteractionCondition, ordinaryQuestionCondition } from "./issue-question-context.js";
import { nonChatAndChannelIssueCondition, visibleIssueCondition } from "./issue-visibility.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { runCanDeliverCommentRevision } from "./queued-comment-delivery.js";

// Delivery uses the explicit source or infers it from the questioning run's last wake comment.
// For a held answer, count only the direct opening we can prove was already delivered.
function heldAnswerSourceCovered(db: Db) {
  const question = issueThreadInteractions;
  const context = heartbeatRuns.contextSnapshot;
  const source = sql`coalesce(${question.sourceCommentId}::text, ${context}#>>'{wakeCommentIds,-1}',
    ${context}->>'wakeCommentId', ${context}->>'commentId')`;
  // question-response-delivery isolates published questions and chat turns even for
  // a board answer. queuedInteractionId cannot replay that receipt. If a live turn
  // could also affect isolation, leave coverage to the active-work check instead.
  const live = alias(heartbeatRuns, "live_turn");
  return and(
    notExists(db.select({ id: chatPublications.id }).from(chatPublications).where(and(
      eq(chatPublications.companyId, question.companyId), eq(chatPublications.issueId, question.issueId),
      sql`${chatPublications.payload}->>'interactionId' = ${question.id}::text`))),
    notExists(db.select({ id: live.id }).from(live).where(and(
      eq(live.companyId, question.companyId), eq(live.agentId, agents.id), inArray(live.status, ["queued", "running", "scheduled_retry"]),
      sql`(${live.contextSnapshot}->>'issueId' = ${question.issueId}::text or ${live.contextSnapshot}->>'taskId' = ${question.issueId}::text)`))),
    sql`(${question.sourceRunId} is null or coalesce(${context}->>'source', '') !~ '^[[:space:]]*(chat:|external_chat[.]interaction[.]resolve[[:space:]]*$)')`,
    sql`((${question.sourceRunId} is null and ${question.sourceCommentId} is null) or
      (${question.sourceRunId} = ${heartbeatRuns.id} and (${source} is null or exists (
        select 1 from ${issueComments} where ${issueComments.companyId} = ${issues.companyId}
          and ${issueComments.issueId} = ${issues.id} and ${issueComments.id} = ${canonicalExecutionUuid(source)}
          and ${context}->'wakeCommentIds' ? ${issueComments.id}::text
          and ${runCanDeliverCommentRevision(sql`${heartbeatRuns}`)}
      ))))`,
  );
}

/** Only suppress a task's own generic request if a person can still see and answer
 * the question that releases this block. Return no question or recipient data. */
export async function questionCoveredRootIds(db: Db, companyId: string, candidateIds: string[]) {
  const covered = new Set<string>();
  if (!candidateIds.length) return covered;
  const question = issueThreadInteractions;
  const downstream = alias(issues, "downstream");
  const rows = await db.select({ issueId: issues.id, agentId: agents.id, runtimeConfig: agents.runtimeConfig })
    .from(question)
    .innerJoin(issues, and(eq(issues.companyId, question.companyId), eq(issues.id, question.issueId)))
    .innerJoin(statusDecisions, and(eq(statusDecisions.companyId, issues.companyId), eq(statusDecisions.issueId, issues.id),
      eq(statusDecisions.id, issues.lastStatusDecisionId)))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issues.companyId), eq(heartbeatRuns.id, statusDecisions.runId),
      eq(heartbeatRuns.agentId, issues.assigneeAgentId), eq(boundRunIssueIdSql(), sql`${issues.id}::text`), isNotNull(heartbeatRuns.finishedAt)))
    .innerJoin(agents, and(eq(agents.companyId, issues.companyId), eq(agents.id, issues.assigneeAgentId)))
    .innerJoin(companies, and(eq(companies.id, issues.companyId), eq(companies.status, "active")))
    .innerJoin(authUsers, eq(authUsers.id, question.addresseeUserId))
    .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, issues.companyId),
      eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, question.addresseeUserId),
      eq(companyMemberships.status, "active"), ne(companyMemberships.membershipRole, "viewer")))
    .where(and(
      eq(question.companyId, companyId), inArray(question.issueId, candidateIds),
      eq(question.status, "pending"), isNull(question.dismissedAt), isNull(question.addresseeAgentId),
      eq(question.createdByAgentId, agents.id), isNull(question.createdByUserId),
      inArray(question.continuationPolicy, ["wake_assignee", "wake_assignee_on_accept"]),
      ordinaryQuestionCondition(), activeIssueInteractionCondition(), currentBlockAwaitsQuestion(sql`${question.id}::text`),
      visibleIssueCondition(), nonChatAndChannelIssueCondition(), ne(issues.originKind, RESPONSIBILITY_DASHBOARD_ORIGIN_KIND),
      issuePrivacyForUserColumn(sql`${question.addresseeUserId}`),
      // A deferred answer needs a finished source on this task (heldPersonDecision).
      // Do not infer that an unrelated recovery will deliver it.
      notExists(db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
        eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issues.id),
        inArray(issueRecoveryActions.status, ["active", "escalated"]),
        sql`(coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')
          is distinct from ${heartbeatRuns.id}::text or ${heldAnswerSourceCovered(db)} is not true)`))),
      // A separate task blocked on this one still needs the impact card.
      notExists(db.select({ id: downstream.id }).from(issueRelations)
        .innerJoin(downstream, and(eq(downstream.companyId, issueRelations.companyId), eq(downstream.id, issueRelations.relatedIssueId)))
        .where(and(eq(issueRelations.companyId, companyId), eq(issueRelations.issueId, issues.id), eq(issueRelations.type, "blocks"),
          isNull(downstream.hiddenAt), ne(downstream.status, "done"), ne(downstream.status, "cancelled")))),
      // A pending source need not have a visible card. A dismissal by anyone else is irrelevant.
      notExists(db.select({ id: inboxDismissals.id }).from(inboxDismissals).where(and(
        eq(inboxDismissals.companyId, companyId), eq(inboxDismissals.userId, question.addresseeUserId),
        eq(inboxDismissals.itemKey, sql`'attention:interaction:' || ${question.id}::text`),
        sql`(${inboxDismissals.kind} = 'dismiss' or ${inboxDismissals.snoozedUntil} > now())`))),
      notExists(db.select({ id: decisionRetention.id }).from(decisionRetention).where(and(
        eq(decisionRetention.companyId, companyId), eq(decisionRetention.sourceKind, "issue_thread_interaction"),
        eq(decisionRetention.sourceId, sql`${question.id}::text`), isNotNull(decisionRetention.archivedAt)))),
      notExists(db.select({ id: decisionTriage.id }).from(decisionTriage).where(and(
        eq(decisionTriage.companyId, companyId), eq(decisionTriage.sourceKind, "issue_thread_interaction"),
        eq(decisionTriage.sourceId, sql`${question.id}::text`), sql`${decisionTriage.snoozedUntil} > now()`))),
    ));
  if (!rows.length) return covered;
  const org = await db.select({ id: agents.id, companyId: agents.companyId, name: agents.name,
    status: agents.status, reportsTo: agents.reportsTo }).from(agents).where(eq(agents.companyId, companyId));
  const byId = new Map(org.map(agent => [agent.id, agent]));
  const wakeable = new Map<string, boolean>();
  for (const row of rows) {
    if (!wakeable.has(row.agentId)) {
      wakeable.set(row.agentId, isHeartbeatWakeOnDemandEnabled(row) && evaluateAgentInvokability(byId.get(row.agentId), org).invokable);
    }
    if (wakeable.get(row.agentId)) covered.add(row.issueId);
  }
  return covered;
}
