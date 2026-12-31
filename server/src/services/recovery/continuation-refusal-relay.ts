import { and, desc, eq, gte, inArray, isNull, or, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { QUEUED_MESSAGES_DELIVERED_REASON } from "../../modules/wake-queue/domain/policy.js";
import { logActivityAfterCommit } from "../activity-log.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { issueService } from "../issues.js";
import { enqueueWake } from "../native-runtime/status-decision-committer.js";
import { executionStartedEventPredicate } from "../pre-dispatch-execution-evidence.js";
import { CONTINUATION_CAP, CONTINUATION_REFUSAL_EXHAUSTED_CAUSE, type AssignedWorkFacts } from "./assigned-work-invariant.js";
import { ASSIGNED_WORK_CONTINUED_ACTION, PAUSED_FOR_AUTOMATIC_WORK } from "./task-automatic-attempts.js";

type Task = Pick<typeof issues.$inferSelect, "companyId" | "id" | "assigneeAgentId" | "status" | "statusVersion"
  | "createdAt" | "blockedTransitionAt" | "updatedAt">;

/** While nobody has heard of a stop, it is looked at again this soon. A new owner's own start gets as long to come. */
export const REFUSAL_RECHECK_MS = 60_000;
/** One agent gets at most this many wakes for one stop. Then it goes to the board. */
const WAKES_PER_AGENT = 3;
const LIVE_RUN = ["queued", "running", "scheduled_retry"];
const justNow = (at: Date | null | undefined) => (at?.getTime() ?? 0) > Date.now() - REFUSAL_RECHECK_MS;

async function latestRun(tx: Db, issue: Task) {
  const [latest] = await tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.issueId, issue.id)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return latest ?? null;
}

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
export async function relayContinuationRefusal(tx: Db, issue: Task, source: Pick<NonNullable<AssignedWorkFacts["latestRun"]>, "id" | "finishedAt"> | null,
  capped = false, follows = false) {
  const { companyId, id, assigneeAgentId } = issue;
  if (!assigneeAgentId) return false;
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
  // A later look follows the relay sent last, the one of refusal 2 or 6.
  if (follows) return deliverRefusal(tx, issue, episode, Math.ceil((count - 1) / CONTINUATION_CAP),
    attempt % CONTINUATION_CAP < 2 ? CONTINUATION_CAP : 2, { refusedAgent: null, follows });
  if (attempt !== CONTINUATION_CAP && (capped || attempt !== 2)) return false;
  return deliverRefusal(tx, issue, episode, Math.ceil(count / CONTINUATION_CAP), attempt);
}

/** Every look at a task that still cannot go on also looks at its last relay. The parent can move, or the wake can
 * end without a start, long after the handover. True while nobody has heard, so look again soon. */
export async function followRefusalRelay(db: Db, task: { companyId: string; id: string },
  withdraw?: (runId: string, status: "queued" | "scheduled_retry") => Promise<unknown>): Promise<boolean> {
  for (let pass = 0; pass < 2; pass++) {
    const next = await db.transaction(async raw => {
      const tx = raw as unknown as Db;
      const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, task.companyId), eq(issues.id, task.id))).for("update");
      return issue ? relayContinuationRefusal(tx, issue, await latestRun(tx, issue), false, true) : false;
    });
    if (typeof next === "boolean") return next;
    // The next pass reads what became of them. A run that began first has told its agent.
    for (const run of next) await withdraw?.(run.id, run.status as "queued" | "scheduled_retry");
  }
  return true;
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

/** Whom one relay's wakes have reached, for the agent who has the parent now (null: a person, nobody, or a closed
 * parent). Only a run that really began has told somebody. `runs` and `saved` wait for an agent who lost the parent. */
async function relayProgress(tx: Db, companyId: string, key: string, agentId: string | null) {
  const wakes = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, key)));
  const sent = wakes.filter(wake => wake.requestedByActorId === "native-status-committer");
  if (!sent.length) return null;
  const comments = sent.map(wake => String(wake.payload?.commentId));
  const linked = wakes.flatMap(wake => wake.runId ?? []);
  const since = new Date(Math.min(...sent.map(wake => wake.createdAt.getTime())));
  // A retry, or a new owner's own assignment, carries the comment without this key.
  const runs = await tx.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
    startedAt: heartbeatRuns.startedAt, finishedAt: heartbeatRuns.finishedAt, input: sql<unknown>`${heartbeatRuns.contextSnapshot}->'wakeCommentIds'`,
    assigned: sql<boolean>`coalesce(${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'issue_assigned', false)`,
    names: sql<boolean>`${heartbeatRuns.contextSnapshot}::text like any(${sql.param(comments.map(id => `%${id}%`))}::text[])`,
    // Nested, or the builder drops the table names of a query on one table.
    began: sql<boolean>`(${heartbeatRuns.status} = 'succeeded' or ${sql`exists (select 1 from ${heartbeatRunEvents}
      where ${heartbeatRunEvents.runId} = ${heartbeatRuns.id} and ${executionStartedEventPredicate()})`})`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), or(inArray(heartbeatRuns.id, linked),
    and(inArray(heartbeatRuns.issueId, sent.map(wake => String(wake.payload?.issueId))),
      or(inArray(heartbeatRuns.status, LIVE_RUN), gte(heartbeatRuns.startedAt, since))))))
    .orderBy(sql`${heartbeatRuns.startedAt} asc nulls first`).limit(20);
  // Somebody only mentioned on the parent sees the comment too, but has not been told for it.
  const carriers = runs.filter(run => linked.includes(run.id) || (run.names
    && (run.assigned || run.agentId === agentId || sent.some(wake => wake.agentId === run.agentId))));
  if (wakes.some(wake => wake.error === QUEUED_MESSAGES_DELIVERED_REASON)
    || carriers.some(run => run.began && (linked.includes(run.id) || run.startedAt! >= since))) return "heard";
  const idle = runs.filter(run => LIVE_RUN.includes(run.status) && !run.began);
  const former = idle.filter(run => run.agentId !== agentId && carriers.includes(run));
  const saved = wakes.filter(wake => !wake.runId && ["queued", "claimed", "deferred_issue_execution"].includes(wake.status));
  // A dispatcher that holds a wake, and a run in preparation or with somebody else's message too, end by themselves.
  if (idle.some(run => run.agentId === agentId) || carriers.some(run => run.agentId === agentId && justNow(run.finishedAt))
    || saved.some(wake => wake.agentId === agentId || wake.status === "claimed")
    || former.some(run => run.status === "running" || (Array.isArray(run.input) && run.input.some(id => !comments.includes(id))))) return "waits";
  const refused = sent.filter(wake => wake.agentId === agentId).length >= WAKES_PER_AGENT
    || carriers.some(run => run.agentId === agentId && run.status === "failed") || wakes.some(wake => wake.agentId === agentId && !wake.runId && (wake.status === "failed" || (wake.status === "skipped"
      && !sent.includes(wake) && !["issue_state_guard_mismatch", "issue_rewake_throttled"].includes(wake.reason ?? ""))));
  return { comments, runs: former, saved, refused };
}

/** True: nobody has heard yet. False: somebody has, or nothing is owed. Else a former agent's runs, to withdraw first. */
async function deliverRefusal(tx: Db, issue: Task, episode: string, band: number, attempt: number,
  redirect?: { refusedAgent: string | null; follows?: boolean }) {
  const { companyId, id, assigneeAgentId } = issue;
  if (!assigneeAgentId) return false;
  const [current] = await tx.select({ id: issues.id, companyId: issues.companyId, identifier: issues.identifier,
    parentId: issues.parentId, status: issues.status }).from(issues).where(and(
    eq(issues.companyId, companyId), eq(issues.id, id), eq(issues.status, issue.status), eq(issues.statusVersion, issue.statusVersion),
    eq(issues.assigneeAgentId, assigneeAgentId), isNull(issues.assigneeUserId), isNull(issues.hiddenAt),
    isNull(issues.executionRunId), isNull(issues.checkoutRunId),
  ));
  if (!current) return false;
  const latest = await latestRun(tx, issue);
  if (refusalEpisode(issue, latest) !== episode || (latest && LIVE_RUN.includes(latest.status))) return false;
  const [pending] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`,
    inArray(agentWakeupRequests.status, ["queued", "claimed", "deferred_issue_execution"]),
  )).limit(1);
  if (pending) return false;

  // A comment records what happened, not whether somebody heard of it. Most
  // looks change nothing, so the first read takes no lock on the parent.
  const key = `issue-stop-relay:${id}:refusal:${episode}:${band}:${attempt}`;
  let agentId: string | null = null, sent: Exclude<Awaited<ReturnType<typeof relayProgress>>, string> = null;
  for (const lock of [false, true]) {
    const parent = tx.select({ agentId: issues.assigneeAgentId, status: issues.status, updatedAt: issues.updatedAt })
      .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, current.parentId ?? id)));
    const [recipient] = current.parentId ? await (lock ? parent.for("update") : parent) : [];
    agentId = recipient && recipient.status !== "done" && recipient.status !== "cancelled" ? recipient.agentId : null;
    const progress = await relayProgress(tx, companyId, key, agentId);
    if (typeof progress === "string" || (redirect && !progress)) return progress === "waits";
    // A new owner is woken for the parent itself, and that start shows the comment too.
    if (redirect?.follows && agentId && justNow(recipient?.updatedAt)) return true;
    sent = progress;
  }
  const fingerprint = `issue-continuation-refusal:${id}:${episode}:${band}`;
  const holds = await tx.select({ fingerprint: issueRecoveryActions.fingerprint,
    attempt: sql<string | null>`${issueRecoveryActions.evidence}->>'attempt'` }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, id),
    or(eq(issueRecoveryActions.fingerprint, fingerprint), inArray(issueRecoveryActions.status, ["active", "escalated"])),
  ));
  // The board has this very stop. No agent hears of it too, even once a person has settled it.
  if (holds.some(hold => hold.fingerprint === fingerprint && hold.attempt === String(attempt))) return false;
  if (sent?.runs.length) return sent.runs;
  for (const wake of sent?.saved ?? []) {
    // A later message can have joined the saved wake. That one keeps waiting, but no longer as this relay.
    const shared = queuedCommentIdsFromWakePayload(wake.payload).some(comment => !sent!.comments.includes(comment));
    await tx.update(agentWakeupRequests).set({ updatedAt: new Date(), ...(shared ? { idempotencyKey: null }
      : { status: "cancelled", error: "The parent task changed hands before this wake started", finishedAt: new Date() }) })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.status, wake.status)));
  }
  if (agentId && agentId !== redirect?.refusedAgent && !sent?.refused) {
    const relay = await issueService(tx).addStopRelayCommentIfNeeded(current, tx, { episode, band, attempt });
    if (!relay?.parent.assigneeAgentId) return false;
    const { parent, comment, relayKey } = relay;
    if (relay.created) await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "issue_stop_relay",
      action: "issue.comment_added", entityType: "issue", entityId: parent.id,
      details: { commentId: comment.id, source: "child_continuation_refusal", childIssueId: id, band, attempt } });
    await enqueueWake({ tx, companyId, issueId: parent.id, agentId: relay.parent.assigneeAgentId,
      reason: "issue_commented", idempotencyKey: relayKey,
      payload: { mutation: "comment", commentId: comment.id },
      contextSnapshot: { commentId: comment.id, wakeCommentId: comment.id, childIssueId: id, childStatus: current.status } });
    return true;
  }
  // Neither another open hold nor a person's resolution of this band is ours to replace.
  if ((!redirect && attempt !== CONTINUATION_CAP) || holds.length) return false;
  const action = await issueRecoveryActionService(tx).upsertSourceScoped({ companyId, sourceIssueId: id, kind: "stranded_assigned_issue",
    ownerType: "board", returnOwnerAgentId: assigneeAgentId, createOnly: true, fingerprint,
    cause: CONTINUATION_REFUSAL_EXHAUSTED_CAUSE, attemptCount: attempt,
    evidence: { runId: latest?.id, band, attempt },
    nextAction: "Automatic continuation could not start. Review the task, then retry or reassign it." });
  if (action.fingerprint !== fingerprint || current.status === "blocked") return false;
  await issueService(tx).updateForCompany(id, companyId, { status: "blocked" }, tx);
  await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "execution-recovery",
    action: "issue.updated", entityType: "issue", entityId: id,
    details: { status: "blocked", previousStatus: current.status, recoveryActionId: action.id } });
  return false;
}
