import { and, eq, inArray, isNotNull, isNull, ne, or, sql, type SQL } from "drizzle-orm";
import type { PgColumn } from "drizzle-orm/pg-core";
import {
  activityLog, agentWakeupRequests, approvalComments, approvals, assets, documentAnnotationComments, documentRevisions, heartbeatRuns, issueApprovals,
  issueAttachments, issueComments, issueDocuments, issues, issueThreadInteractions, runIdentityContexts, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import type { AuthorizationActor } from "./authorization.js";

/**
 * When does an agent act with its owner's rights over shared content (owner-only-shared-content.ts)? This file is the only
 * place that says it: which agent, in which turn, on which task, and what a refusal tells people about it.
 *
 * Today: only the owner's primary agent, in a turn that the owner began, on a task of the owner's on which nobody else has
 * ever put anything. The agent reads what stands there, so somebody else's words could steer it.
 */
export const OWNERS_AGENT_HINT = "start a new task for their own primary agent: on a task where somebody else has written, the agent can't";

type ReadDb = Pick<Db, "select">;
const text = (value: unknown) => typeof value === "string" && value ? value : null;

/** `afterwards`: the turn may be over, for work that it began and that ends later, such as a sign-in with a browser code. */
export async function agentUsesOwnersRights(db: ReadDb, companyId: string, actor: AuthorizationActor, afterwards = false): Promise<boolean> {
  if (actor.type !== "agent" || actor.source !== "agent_jwt" || actor.companyId !== companyId
    || !actor.agentId || !actor.runId || !actor.onBehalfOfUserId) return false;
  const turn = { companyId, agentId: actor.agentId, userId: actor.onBehalfOfUserId };
  const [primary] = await db.select({ id: userCompanyPreferences.id }).from(userCompanyPreferences).where(and(
    eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, turn.userId),
    eq(userCompanyPreferences.primaryAgentId, turn.agentId))).limit(1);
  const issueId = primary && await taskOfOwnTurn(db, turn, actor.runId, afterwards);
  return Boolean(issueId) && !await somebodyElsePutSomethingOn(db, { ...turn, issueId: issueId! });
}

type Turn = { companyId: string; agentId: string; userId: string };

/**
 * The task of this run, if the person began the turn and the task is their own. When the server cannot tell, the answer is
 * null: a turn without a task, a turn that the server begins by itself, a task that a routine or somebody else made.
 */
async function taskOfOwnTurn(db: ReadDb, { companyId, agentId, userId }: Turn, runId: string, afterwards: boolean): Promise<string | null> {
  const [row] = await db.select({
    status: heartbeatRuns.status, wakeupRequestId: heartbeatRuns.wakeupRequestId,
    identityId: heartbeatRuns.activeIdentityContextId, issueId: heartbeatRuns.issueId, nativeIssueId: heartbeatRuns.nativeIssueId,
    contextIssueId: sql<string | null>`coalesce(${heartbeatRuns.contextSnapshot}->>'issueId', ${heartbeatRuns.contextSnapshot}->>'taskId')`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId)));
  const issueId = row?.nativeIssueId ?? row?.issueId ?? text(row?.contextIssueId);
  if (!row || !row.wakeupRequestId || !issueId || !(row.status === "running" || afterwards && row.status === "succeeded")) return null;

  // Several requests can share a turn. When a message opens a finished task again, the server can have begun a turn there by
  // itself a moment earlier, and the message joins it: whose request came first is chance and doesn't count.
  const wakes = await db.select({ by: agentWakeupRequests.requestedByActorType, actorId: agentWakeupRequests.requestedByActorId })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      or(eq(agentWakeupRequests.id, row.wakeupRequestId), eq(agentWakeupRequests.runId, runId))));
  const theirs = (wake: typeof wakes[number]) => wake.by === "user" && wake.actorId === userId;
  if (!wakes.some(theirs)) return null;
  if (wakes.some(wake => (wake.by === "user" || wake.by === "agent") && !theirs(wake))) return null;
  // Its first entry can carry the person of the turn before it, until the message that began this one is entered.
  const people = row.identityId ? await db.select({ userId: runIdentityContexts.responsibleUserId, cause: runIdentityContexts.cause })
    .from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, companyId), eq(runIdentityContexts.runId, runId),
      ne(runIdentityContexts.status, "rejected"), or(ne(runIdentityContexts.correlationId, "dispatch"), eq(runIdentityContexts.id, row.identityId)))) : [];
  if (!people.length || people.some(person => person.userId !== userId || person.cause === "company_default")) return null;

  const [task] = await db.select({ createdByUserId: issues.createdByUserId, createdByAgentId: issues.createdByAgentId, originKind: issues.originKind,
    conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId })
    .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (!task) return null;
  const ownChat = task.conversationAgentId === agentId && task.conversationUserId === userId;
  const ownTask = !task.conversationAgentId && task.originKind === "manual"
    && (task.createdByUserId ? task.createdByUserId === userId : task.createdByAgentId === agentId);
  return ownChat || ownTask ? issueId : null;
}

/**
 * What somebody can do on a task without putting anything there: look at it, mark it read, start, stop or steer the work,
 * link it with other tasks. Every other entry of the activity log counts, also one that this list doesn't know yet.
 */
const PUTS_NOTHING_THERE = "^issue\\.(read_|inbox_|break_glass_read$|file_resource_|attachment\\.read$|feedback_vote_|attribution_spoof_"
  + "|checked_out$|checkout_|claim|released$|admin_force_release$|assignment_wakeup_|reopened_for_resume$|retry_|scheduled_retry_|run_stop_|native_|observed_"
  + "|ownership_|workspace|tree_|execution_|recovery_|context_compaction_|successful_run_|monitor_(?!scheduled$)|queued_comments_|queued_comment_steer"
  + "|thread_interaction_expired$|blockers_|relations\\.|dependencies_|child_|approvers_|reviewers_|approval_unlinked$|document_(un)?locked$|watchdog_removed$)";
/** Of a changed task, the parts that hold no words of their own, and what the server notes beside them. */
const WORDLESS_CHANGES = ["status", "priority", "assigneeAgentId", "assigneeUserId", "projectId", "projectWorkspaceId", "goalId", "parentId", "blockedByIssueIds",
  "labelIds", "visibility", "workMode", "reviewPolicy", "requestDepth", "hiddenAt", "completedAt", "cancelledAt", "startedAt", "identifier", "authorizationReason",
  "changes", "_previous", "source", "reopened", "reopenedFrom", "resumeIntent", "followUpRequested", "interruptedRunId", "interactionId",
  "reviewInteractionId", "recoveryActionId", "scheduledRetrySupersededByComment", "scheduledRetryRunId", "cancelledScheduledRetryRunId"];

/**
 * Has anybody but the owner and this agent ever put something on the task: a message, an answer or a reason in a card, a
 * document or a remark on one, a file, a work product, the title or the description, a comment on an approval of the task?
 * The activity log keeps its entry when the thing itself is taken away again. The rows themselves are asked too: an entry
 * is written a moment later, and people outside the company have none.
 */
async function somebodyElsePutSomethingOn(db: ReadDb, { companyId, agentId, userId, issueId }: Turn & { issueId: string }): Promise<boolean> {
  const elses = (user: PgColumn, agent: PgColumn) => or(and(isNotNull(user), ne(user, userId)), and(isNotNull(agent), ne(agent, agentId)));
  const outsiders = and(isNull(issueComments.authorUserId), isNull(issueComments.authorAgentId), sql`${issueComments.authorType} is distinct from 'system'`);
  const onTask = and(eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId));
  const linked = (id: SQL) => or(
    inArray(id, db.select({ id: issueApprovals.approvalId }).from(issueApprovals).where(and(eq(issueApprovals.companyId, companyId), eq(issueApprovals.issueId, issueId)))),
    inArray(sql`${id}::text`, db.select({ id: sql`${activityLog.details}->>'approvalId'` }).from(activityLog)
      .where(and(onTask, inArray(activityLog.action, ["issue.approval_linked", "issue.approval_unlinked"])))));
  const found = await Promise.all([
    db.select({ id: activityLog.id }).from(activityLog).where(and(onTask,
      sql`not (${activityLog.actorType} = 'user' and ${activityLog.actorId} = ${userId})`,
      sql`not (${activityLog.actorType} = 'agent' and ${activityLog.actorId} = ${agentId})`,
      // The server writes the message of somebody outside, whose account it doesn't know, in its own name.
      sql`(${activityLog.actorType} <> 'system' or ${activityLog.action} = 'issue.comment_added' and ${activityLog.details}->>'source' like 'chat:%')`,
      // Three of them can carry a reason in somebody's own words.
      sql`(${activityLog.action} !~ ${PUTS_NOTHING_THERE} or ${activityLog.details}->>'resolutionNote' <> ''
        or ${activityLog.action} in ('issue.tree_hold_created', 'issue.tree_hold_released') and ${activityLog.details}->>'reason' <> '')`,
      sql`(${activityLog.action} <> 'issue.updated' or coalesce(${activityLog.details}, '{"unknown": true}') - ${sql.param(WORDLESS_CHANGES)}::text[] <> '{}')`)).limit(1),
    db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
      or(elses(issueComments.authorUserId, issueComments.authorAgentId), outsiders))).limit(1),
    db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, companyId),
      eq(issueThreadInteractions.issueId, issueId), or(elses(issueThreadInteractions.resolvedByUserId, issueThreadInteractions.resolvedByAgentId),
        elses(issueThreadInteractions.createdByUserId, issueThreadInteractions.createdByAgentId)))).limit(1),
    db.select({ id: documentRevisions.id }).from(documentRevisions)
      .innerJoin(issueDocuments, eq(issueDocuments.documentId, documentRevisions.documentId))
      .where(and(eq(documentRevisions.companyId, companyId), eq(issueDocuments.companyId, companyId), eq(issueDocuments.issueId, issueId),
        elses(documentRevisions.createdByUserId, documentRevisions.createdByAgentId))).limit(1),
    db.select({ id: documentAnnotationComments.id }).from(documentAnnotationComments).where(and(eq(documentAnnotationComments.companyId, companyId),
      eq(documentAnnotationComments.issueId, issueId), elses(documentAnnotationComments.authorUserId, documentAnnotationComments.authorAgentId))).limit(1),
    db.select({ id: issueAttachments.id }).from(issueAttachments).innerJoin(assets, eq(assets.id, issueAttachments.assetId))
      .where(and(eq(issueAttachments.companyId, companyId), eq(assets.companyId, companyId), eq(issueAttachments.issueId, issueId),
        elses(assets.createdByUserId, assets.createdByAgentId))).limit(1),
    db.select({ id: approvalComments.id }).from(approvalComments).where(and(eq(approvalComments.companyId, companyId), linked(sql`${approvalComments.approvalId}`),
      elses(approvalComments.authorUserId, approvalComments.authorAgentId))).limit(1),
    db.select({ id: approvals.id }).from(approvals).where(and(eq(approvals.companyId, companyId), linked(sql`${approvals.id}`),
      or(elses(approvals.requestedByUserId, approvals.requestedByAgentId), and(isNotNull(approvals.decidedByUserId), ne(approvals.decidedByUserId, userId))))).limit(1),
  ]);
  return found.some(rows => rows.length > 0);
}

/**
 * An agent that is deleted takes its entries of the activity log along. What it put on tasks still counts, so those entries
 * stay, without the link to the agent.
 */
export async function keepWhatAgentPutOnTasks(tx: Db, companyId: string, agentId: string): Promise<void> {
  await tx.update(activityLog).set({ agentId: null }).where(and(eq(activityLog.companyId, companyId), eq(activityLog.agentId, agentId),
    eq(activityLog.actorType, "agent"), eq(activityLog.entityType, "issue")));
}
