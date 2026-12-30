import { and, desc, eq, gte, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { logActivityAfterCommit } from "../activity-log.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { issueService } from "../issues.js";
import { enqueueWake } from "../native-runtime/status-decision-committer.js";
import { CONTINUATION_CAP, CONTINUATION_REFUSAL_EXHAUSTED_CAUSE, type AssignedWorkFacts } from "./assigned-work-invariant.js";
import { ASSIGNED_WORK_CONTINUED_ACTION, PAUSED_FOR_AUTOMATIC_WORK } from "./task-automatic-attempts.js";

type Task = Pick<typeof issues.$inferSelect, "companyId" | "id" | "assigneeAgentId" | "status" | "statusVersion"
  | "createdAt" | "blockedTransitionAt" | "updatedAt">;

/** A refusal belongs to the run that needed a successor, not to the hourly
 * allowance shared with starts, backoffs and other kinds of retry. */
export function refusalEpisode(issue: Task, source: { id: string } | null) {
  // With no source run the sweep's own lift and revert change the version
  // twice. The original block time, unlike the version, survives both writes.
  const unstarted = issue.status === "blocked" ? `blocked:${(issue.blockedTransitionAt ?? issue.updatedAt).toISOString()}`
    : `unstarted:${issue.statusVersion}`;
  return `${issue.assigneeAgentId}:${source?.id ?? unstarted}`;
}

/** The caller holds the task lock. The comment and its durable wake, or the
 * board handoff, commit with the refusal. A new process need not send it again. */
export async function relayContinuationRefusal(tx: Db, issue: Task, source: AssignedWorkFacts["latestRun"], capped = false) {
  const { companyId, id, assigneeAgentId } = issue;
  if (!assigneeAgentId) return;
  const episode = refusalEpisode(issue, source);
  const [row] = await tx.select({ count: sql<number>`count(*)::int` }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, id),
    eq(activityLog.action, ASSIGNED_WORK_CONTINUED_ACTION),
    sql`${activityLog.details}->>'outcome' = 'not_started' and ${activityLog.details}->>'stateKey' is not null`,
    sql`coalesce(${activityLog.details}->>'continuedFromSavedWork', '') <> 'true'`,
    sql`coalesce(${activityLog.details}->>${PAUSED_FOR_AUTOMATIC_WORK}, '') <> 'true'`,
    or(eq(sql`${activityLog.details}->>'refusalEpisode'`, episode),
      // Before the episode was recorded, use this assignee's refusals since the last run ended.
      and(sql`${activityLog.details}->>'refusalEpisode' is null`, eq(activityLog.agentId, assigneeAgentId),
        gte(activityLog.createdAt, source?.finishedAt ?? issue.createdAt))),
  ));
  const count = row?.count ?? 0;
  const attempt = (count - 1) % CONTINUATION_CAP + 1;
  if (attempt !== CONTINUATION_CAP && (capped || attempt !== 2)) return;
  await deliverRefusal(tx, issue, episode, Math.ceil(count / CONTINUATION_CAP), attempt);
}

type Intent = typeof agentWakeupRequests.$inferSelect;

// The key already saved on the outbox row survives both a restart and a rollback.
export function refusalIntent(intent: Intent) {
  if (intent.reason !== "issue_commented" || intent.requestedByActorId !== "native-status-committer") return null;
  return /^issue-stop-relay:([^:]+):refusal:(.+):(\d+):(\d+)$/.exec(intent.idempotencyKey ?? "");
}

/** In the transaction marking the old intent skipped. Serialize with the sweep,
 * then recheck the child and its current parent before issuing a fresh intent. */
export async function redirectRefusal(tx: Db, intent: Intent, refused = false) {
  const match = refusalIntent(intent);
  if (!match) return;
  const [, id, episode, band, attempt] = match;
  const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, intent.companyId),
    eq(issues.id, id!), eq(issues.parentId, String(intent.payload?.issueId)))).for("update");
  if (!issue || ["done", "cancelled"].includes(issue.status)) return;
  await deliverRefusal(tx, issue, episode!, Number(band), Number(attempt), { refusedAgent: refused ? intent.agentId : null });
}

async function deliverRefusal(tx: Db, issue: Task, episode: string, band: number, attempt: number,
  redirect?: { refusedAgent: string | null }) {
  const { companyId, id, assigneeAgentId } = issue;
  if (!assigneeAgentId) return;
  const [current] = await tx.select({ id: issues.id, companyId: issues.companyId, identifier: issues.identifier,
    parentId: issues.parentId, status: issues.status }).from(issues).where(and(
    eq(issues.companyId, companyId), eq(issues.id, id), eq(issues.status, issue.status), eq(issues.statusVersion, issue.statusVersion),
    eq(issues.assigneeAgentId, assigneeAgentId), isNull(issues.assigneeUserId), isNull(issues.hiddenAt),
    isNull(issues.executionRunId), isNull(issues.checkoutRunId),
  ));
  if (!current) return;
  const [latest] = await tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, id)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (refusalEpisode(issue, latest ?? null) !== episode || (latest && ["queued", "running", "scheduled_retry"].includes(latest.status))) return;
  const [pending] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`,
    inArray(agentWakeupRequests.status, ["queued", "claimed", "deferred_issue_execution"]),
  )).limit(1);
  if (pending) return;

  // A comment records what happened, not whether dispatch succeeded. A
  // pending, coalesced or delivered wake owns the handoff, a stale skip does not.
  const key = `issue-stop-relay:${id}:refusal:${episode}:${band}:${attempt}`;
  const [owned] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, key),
    or(isNotNull(agentWakeupRequests.runId), ne(agentWakeupRequests.status, "skipped")),
  )).limit(1);
  if (owned) return;
  const [recipient] = current.parentId ? await tx.select({ agentId: issues.assigneeAgentId, status: issues.status })
    .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, current.parentId))).for("update") : [];
  if (recipient?.agentId && recipient.agentId !== redirect?.refusedAgent && recipient.status !== "done" && recipient.status !== "cancelled") {
    const relay = await issueService(tx).addStopRelayCommentIfNeeded(current, tx, { episode, band, attempt });
    if (!relay?.parent.assigneeAgentId) return;
    const { parent, comment, relayKey } = relay;
    if (relay.created) await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "issue_stop_relay",
      action: "issue.comment_added", entityType: "issue", entityId: parent.id,
      details: { commentId: comment.id, source: "child_continuation_refusal", childIssueId: id, band, attempt } });
    await enqueueWake({ tx, companyId, issueId: parent.id, agentId: relay.parent.assigneeAgentId,
      reason: "issue_commented", idempotencyKey: relayKey,
      payload: { mutation: "comment", commentId: comment.id },
      contextSnapshot: { commentId: comment.id, wakeCommentId: comment.id, childIssueId: id, childStatus: current.status } });
    return;
  }
  if (!redirect && attempt !== CONTINUATION_CAP) return;
  const fingerprint = `issue-continuation-refusal:${id}:${episode}:${band}`;
  // Neither another open hold nor a person's resolution of this band is ours to replace.
  const [handled] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, id),
    or(eq(issueRecoveryActions.fingerprint, fingerprint), inArray(issueRecoveryActions.status, ["active", "escalated"])),
  )).limit(1);
  if (handled) return;
  const action = await issueRecoveryActionService(tx).upsertSourceScoped({ companyId, sourceIssueId: id, kind: "stranded_assigned_issue",
    ownerType: "board", returnOwnerAgentId: assigneeAgentId, createOnly: true, fingerprint,
    cause: CONTINUATION_REFUSAL_EXHAUSTED_CAUSE, attemptCount: attempt,
    evidence: { runId: latest?.id, band, attempt },
    nextAction: "Automatic continuation could not start. Review the task, then retry or reassign it." });
  if (action.fingerprint !== fingerprint || current.status === "blocked") return;
  await issueService(tx).updateForCompany(id, companyId, { status: "blocked" }, tx);
  await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "execution-recovery",
    action: "issue.updated", entityType: "issue", entityId: id,
    details: { status: "blocked", previousStatus: current.status, recoveryActionId: action.id } });
}
