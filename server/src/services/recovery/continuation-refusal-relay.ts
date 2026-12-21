import { and, asc, desc, eq, gte, inArray, isNotNull, isNull, ne, notInArray, or, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issueRelations, issues, type Db } from "@paperclipai/db";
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
export function refusalEpisode(issue: Task, source: AssignedWorkFacts["latestRun"]) {
  // With no source run the sweep's own lift and revert change the version
  // twice. The original block time, unlike the version, survives both writes.
  const unstarted = issue.status === "blocked" ? `blocked:${(issue.blockedTransitionAt ?? issue.updatedAt).toISOString()}`
    : `unstarted:${issue.statusVersion}`;
  return `${issue.assigneeAgentId}:${source?.id ?? unstarted}`;
}

/** A dependency edit locks the recipient before its prerequisites. Never wait
 * in the reverse order: roll back the whole stop and re-read the edges. */
export function lockStopDependents(tx: Db, { companyId, id }: Pick<Task, "companyId" | "id">) {
  return tx.select({ issueId: issues.id, agentId: issues.assigneeAgentId })
    .from(issueRelations).innerJoin(issues, eq(issues.id, issueRelations.relatedIssueId))
    .where(and(eq(issueRelations.companyId, companyId), eq(issueRelations.issueId, id), eq(issueRelations.type, "blocks"),
      eq(issues.companyId, companyId), ne(issues.id, id), isNotNull(issues.assigneeAgentId),
      notInArray(issues.status, ["done", "cancelled"])))
    .orderBy(asc(issues.id)).for("update", { of: issues, noWait: true });
}

/** The parent shares the same comment key on a dual-role edge; wake keys
 * are company-wide and must also distinguish each recipient. */
export async function relayDependentStops(tx: Db,
  blocker: Pick<typeof issues.$inferSelect, "id" | "companyId" | "parentId" | "status" | "identifier" | "statusVersion">,
  refusal?: { episode: string; band: number; attempt: number },
  locked?: Awaited<ReturnType<typeof lockStopDependents>>) {
  const { companyId, id } = blocker;
  const recipients = locked ?? await lockStopDependents(tx, blocker);
  const svc = issueService(tx);
  for (const { issueId, agentId } of recipients) {
    if (!agentId) continue;
    const relay = await svc.addStopRelayCommentIfNeeded(blocker, tx, refusal, issueId, blocker.statusVersion);
    if (!relay) continue;
    const commentId = relay.comment.id;
    await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "issue_stop_relay",
      action: "issue.comment_added", entityType: "issue", entityId: issueId,
      details: { commentId, source: "dependency_stop_relay", blockerIssueId: id, blockerStatus: blocker.status } });
    await enqueueWake({ tx, companyId, issueId, agentId, reason: "issue_commented",
      idempotencyKey: `${relay.relayKey}:dependent:${issueId}`, payload: { mutation: "comment", commentId },
      contextSnapshot: { commentId, wakeCommentId: commentId, stopRelay: true, blockerIssueId: id, blockerStatus: blocker.status } });
  }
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
  const band = Math.ceil(count / CONTINUATION_CAP);
  const [current] = await tx.select({ id: issues.id, companyId: issues.companyId, identifier: issues.identifier,
    parentId: issues.parentId, status: issues.status, statusVersion: issues.statusVersion }).from(issues).where(and(
    eq(issues.companyId, companyId), eq(issues.id, id), eq(issues.status, issue.status), eq(issues.statusVersion, issue.statusVersion),
    eq(issues.assigneeAgentId, assigneeAgentId), isNull(issues.assigneeUserId), isNull(issues.hiddenAt),
    isNull(issues.executionRunId), isNull(issues.checkoutRunId),
  ));
  if (!current) return;
  const [latest] = await tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, id)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (latest?.id !== source?.id || (latest && ["queued", "running", "scheduled_retry"].includes(latest.status))) return;
  const [pending] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`,
    inArray(agentWakeupRequests.status, ["queued", "claimed", "deferred_issue_execution"]),
  )).limit(1);
  if (pending) return;

  // Decide the recipient before writing. A null result from the writer can
  // mean this parent already received the episode, not that the board is next.
  const [recipient] = current.parentId ? await tx.select({ agentId: issues.assigneeAgentId, status: issues.status })
    .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, current.parentId))).for("update", { noWait: true }) : [];
  if (recipient?.agentId && recipient.status !== "done" && recipient.status !== "cancelled") {
    const relay = await issueService(tx).addStopRelayCommentIfNeeded(current, tx, { episode, band, attempt });
    if (attempt === CONTINUATION_CAP) await relayDependentStops(tx, current, { episode, band, attempt });
    if (!relay?.parent.assigneeAgentId) return;
    const { parent, comment, relayKey } = relay;
    await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "issue_stop_relay",
      action: "issue.comment_added", entityType: "issue", entityId: parent.id,
      details: { commentId: comment.id, source: "child_continuation_refusal", childIssueId: id, band, attempt } });
    await enqueueWake({ tx, companyId, issueId: parent.id, agentId: relay.parent.assigneeAgentId,
      reason: "issue_commented", idempotencyKey: relayKey,
      payload: { mutation: "comment", commentId: comment.id },
      contextSnapshot: { commentId: comment.id, wakeCommentId: comment.id, stopRelay: true, childIssueId: id, childStatus: current.status } });
    return;
  }
  if (attempt !== CONTINUATION_CAP) return;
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
    evidence: { runId: source?.id, band, attempt },
    nextAction: "Automatic continuation could not start. Review the task, then retry or reassign it." });
  if (action.fingerprint !== fingerprint) return;
  const stopped = { ...current, status: "blocked" };
  if (current.status !== "blocked") await issueService(tx).updateForCompany(id, companyId, { status: "blocked" }, tx);
  await relayDependentStops(tx, stopped, { episode, band, attempt });
  if (current.status === "blocked") return;
  await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "execution-recovery",
    action: "issue.updated", entityType: "issue", entityId: id,
    details: { status: "blocked", previousStatus: current.status, recoveryActionId: action.id } });
}
