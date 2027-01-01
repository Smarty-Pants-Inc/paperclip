// Fork: what a person does on a task while a run's files are being saved, apart from a message: a decision (an approval or its
// withdrawal, a tool's card, an answer, a secret) or another act that wakes the agent, such as a run started by hand or a child task
// closed. It waits for that save's hold on the task. Once the hold is over it goes like the same act done now, and before any message
// written after it. Only a later word of a person, or their Stop, keeps a decision back, and then the task says so.
import { and, asc, desc, eq, gte, inArray, isNull, or, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, approvals, heartbeatRuns, issueApprovals, issueComments, issueRecoveryActions, issueThreadInteractions, issues, nativeRunFinalizations, statusDecisions, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { parseObject } from "../adapters/utils.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { ISSUE_BLOCKERS_RESOLVED_WAKE_REASON } from "./issue-dependency-wakeups.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { messageWaitForPersonDecision, PERSON_BACKLOG_WAIT } from "./native-runtime/person-block.fork.js";
import { NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES, saveHoldSql } from "./native-runtime/saved-work-under-way.fork.js";
import { isPreDispatchExecutionWaitVerified } from "./pre-dispatch-execution-wait.js";
import { columnPlaceholder, preparedStatements, supportsPreparedStatements } from "./prepared-statements.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { savedInputFollowsStops } from "./saved-receipt-authority.js";

type Wake = typeof agentWakeupRequests.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "statusVersion" | "lastStatusDecisionId" | "assigneeAgentId">;
const payload = agentWakeupRequests.payload;

/** The two outcomes on the approvals page that wake the agent, and the status that the approval then has. */
const APPROVAL_STATUS: Record<string, string | undefined> = { approval_approved: "approved", approval_cancelled: "cancelled" };
const SECRET_DECIDED = "secret_proposal_resolved";
/** The page shows a pause itself, and every act goes on when it ends. */
const PAUSED = "the task is paused";
const STOPPED = "a person pressed Stop after it";

/** Whether to keep this act, which has no message and no card, for after the save. A finished dependency and a hand-over have the
 * server's own sweeps, and the same act once more brings nothing new. A decision on a secret doesn't say which secret, so each one is kept. */
export async function keepsPersonAct(tx: Db, act: { companyId: string; issueId: string; agentId: string; userId: string; reason: string | null; approvalId: unknown }) {
  if (act.reason !== null && [ISSUE_BLOCKERS_RESOLVED_WAKE_REASON, "issue_assigned", "issue_handed_off"].includes(act.reason)) return false;
  if (act.reason === SECRET_DECIDED) return true;
  return (await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, act.companyId),
    eq(agentWakeupRequests.agentId, act.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${payload}->>'issueId' = ${act.issueId} and ${payload}#>>'{executionWait,personAct}' = 'true'`, eq(agentWakeupRequests.requestedByActorId, act.userId),
    sql`${agentWakeupRequests.reason} is not distinct from ${act.reason}`,
    sql`${payload}->>'approvalId' is not distinct from ${typeof act.approvalId === "string" ? act.approvalId : null}`)).limit(1)).length === 0;
}

/** An act that waits, as against a message. */
export function isSavedAct(wake: Pick<Wake, "payload" | "requestedByActorType" | "idempotencyKey">) {
  const wait = parseObject(wake.payload?.executionWait);
  return wake.requestedByActorType === "user" && !wake.idempotencyKey?.startsWith("chat-inbound:")
    && typeof wait.recoveryActionId === "string" && (wait.personAct === true || wake.payload?.mutation === "interaction");
}

/** Between two tries of the save no hold stands, so an act gets a run in line. When the last try fails, the new hold refuses that run before
 * its start. The act then waits behind the hold like one done later. Returns the request that waits now. */
export async function keepActOfRefusedRun(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string, now: Date): Promise<string | null> {
  if (!run.wakeupRequestId || !await isPreDispatchExecutionWaitVerified(tx, run)) return null;
  const wait = parseObject(run.resultJson?.executionWait);
  const [hold] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    eq(issueRecoveryActions.id, canonicalExecutionUuid(sql`${wait.recoveryActionId ?? null}::text`)), saveHoldSql));
  const [wake] = hold ? await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.requestedByActorType, "user"), inArray(agentWakeupRequests.status, ["queued", "claimed"]))).for("update") : [];
  if (!wake?.requestedByActorId || wake.payload?.issueId !== issueId || wake.idempotencyKey?.startsWith("chat-inbound:")) return null;
  const card = wake.payload.mutation === "interaction";
  // A message and a Retry come back on ways of their own.
  if (!card && (wake.payload.commentId || wake.payload.taskRetry || run.retryOfRunId || run.contextSnapshot?.retryOfRunId || !await keepsPersonAct(tx, {
    companyId: run.companyId, issueId, agentId: run.agentId, userId: wake.requestedByActorId, reason: wake.reason, approvalId: wake.payload.approvalId }))) return null;
  await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: wake.id });
  await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null, error: null, updatedAt: now,
    payload: { ...wake.payload, _paperclipWakeContext: run.contextSnapshot, executionWait: { ...wait, reason: "execution_recovery",
      message: "Waiting for execution recovery. Your message is saved.", ...(card ? {} : { personAct: true }) } } })
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, wake.id)));
  return wake.id;
}

/** A decision has its run in line, and before that run starts a person puts the task aside. The run is refused, and the decision waits again:
 * the task says so, and it goes when the task is open. Only where something keeps it back, so it can't go round in circles. */
export async function returnKeptDecision(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string, now: Date): Promise<string | null> {
  const [wake] = run.wakeupRequestId ? await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
    inArray(agentWakeupRequests.status, ["queued", "claimed"]), savedActSql)).for("update") : [];
  const [task] = wake ? await tx.select().from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId))) : [];
  if (!wake || !task) return null;
  // The queue renamed the request when it gave it this run.
  const reason = typeof run.contextSnapshot?.wakeReason === "string" ? run.contextSnapshot.wakeReason : wake.reason, decision = { ...wake, reason };
  if (!isDecision(decision) || !(await actDuringSave(tx, task, decision))?.keptBy) return null;
  await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: wake.id });
  await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", reason, runId: null, claimedAt: null, finishedAt: null, error: null, updatedAt: now,
    payload: { ...wake.payload, _paperclipWakeContext: run.contextSnapshot } }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, wake.id)));
  return wake.id;
}

/** The run of such an act goes in the name of the task's own person, also when somebody else has spoken last. */
export async function runsForTaskPerson(tx: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "wakeupRequestId">) {
  const [act] = run.wakeupRequestId ? await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id), savedActSql)) : [];
  return Boolean(act);
}

/** This run was for such an act in a chat, and a person's message comes next. The chat must not go over to its person in
 * between: that is a new status, and the message's run, if it stands in line already, would be refused for it. */
export async function messageFollowsAct(tx: Db, scope: { id: string; companyId: string }, issueId: string) {
  // Read here: the caller can hold a shortened row.
  const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, wakeupRequestId: heartbeatRuns.wakeupRequestId })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, scope.id)));
  if (!run || !await runsForTaskPerson(tx, run)) return false;
  // Once it has its run, its request no longer names the hold. Not one that waits for its person: behind their own Stop, or on a task set aside.
  return (await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId), sql`${payload}->>'issueId' = ${issueId} and ${payload}->>'commentId' is not null`,
    inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued", "claimed"]), eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`coalesce(${payload}#>>'{executionWait,reason}', '') not in ('message_predates_stop', 'task_blocked')`)).limit(1)).length > 0;
}

/** `isSavedAct` for a query, and behind the hold of a save. An answer that waits behind any other hold keeps the rules it had. Literals, not
 * parameters: some of these lookups are prepared statements that are planned once. */
export const savedActSql = sql`(coalesce(${agentWakeupRequests.requestedByActorType}, '') = 'user' and coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'
  and coalesce(${payload}#>>'{executionWait,personAct}' = 'true' or ${payload}->>'mutation' = 'interaction', false)
  and exists (select 1 from issue_recovery_actions save where save.company_id = ${agentWakeupRequests.companyId}
    and save.id = ${canonicalExecutionUuid(sql`${payload}#>>'{executionWait,recoveryActionId}'`)}
    and save.source_issue_id = ${canonicalExecutionUuid(sql`${payload}->>'issueId'`)}
    and save.cause in (${sql.raw(NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES.map(cause => `'${cause}'`).join(", "))})))`;

/** Only a decision is worth a word in the task, and reopens a task that the run closed without knowing of it. A card that ran out is none.
 * Whoever starts a run by hand words its reason, so that is no proof of one. */
export function isDecision(wake: Pick<Wake, "payload" | "reason">) {
  if (wake.payload?.manualUserWake === true) return false;
  return wake.payload?.mutation === "interaction" ? ["accepted", "answered", "rejected"].includes(String(wake.payload.interactionStatus))
    : wake.reason === SECRET_DECIDED || Boolean(APPROVAL_STATUS[wake.reason ?? ""]);
}

/** The approval still says what this wake says, and still belongs to this task and this agent. */
export async function savedApprovalCurrent(tx: Db, task: Task, wake: Wake) {
  const id = wake.payload?.approvalId, status = APPROVAL_STATUS[wake.reason ?? ""];
  if (!status) return true;
  if (wake.payload?.approvalStatus !== status || typeof id !== "string" || !isUuidLike(id) || !wake.requestedByActorId) return false;
  const [approval] = await tx.select({ id: approvals.id }).from(approvals).innerJoin(issueApprovals, and(
    eq(issueApprovals.companyId, task.companyId), eq(issueApprovals.issueId, task.id), eq(issueApprovals.approvalId, approvals.id)))
    .where(and(eq(approvals.companyId, task.companyId), eq(approvals.id, id), eq(approvals.status, status),
      eq(approvals.requestedByAgentId, wake.agentId), eq(approvals.decidedByUserId, wake.requestedByActorId)));
  return Boolean(approval);
}

/** Null: not an act done during a save. Else `keptBy` says what keeps it back, or null when it may go. The caller holds the task's lock and
 * has seen that no hold blocks the task. Where the run's result left the task is no reason to wait: the result was given without the act. */
export async function actDuringSave(tx: Db, task: Task, wake: Wake): Promise<{ keptBy: string | null } | null> {
  if (!isSavedAct(wake)) return null;
  const [hold] = await tx.select({ outcome: issueRecoveryActions.outcome, runId: sql<string | null>`${issueRecoveryActions.evidence}->>'runId'` }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
    eq(issueRecoveryActions.id, canonicalExecutionUuid(sql`${parseObject(wake.payload?.executionWait).recoveryActionId}::text`)),
    saveHoldSql));
  if (!hold) return null;
  if (task.assigneeAgentId !== wake.agentId) return { keptBy: "another agent has the task" };
  if (await issueTreeControlService(tx).getActivePauseHoldGate(task.companyId, task.id)) return { keptBy: PAUSED };
  if (task.status === "cancelled") return { keptBy: "the task is cancelled" };
  if (task.status === "done" && !(isDecision(wake) && await closedByRun(tx, task))) return { keptBy: "the task is done" };
  const word = task.status === "done" ? null : await messageWaitForPersonDecision(tx, { companyId: task.companyId, issueId: task.id }, wake.requestedAt);
  if (word === PERSON_BACKLOG_WAIT) return { keptBy: "the task is in the backlog" };
  if (word || (task.status === "blocked" && hold.outcome === "blocked")) return { keptBy: "the task is set to Blocked" };
  return { keptBy: await stoppedSince(tx, task, wake, hold.runId) ? STOPPED : null };
}

/** A person's Stop comes after the act, and nobody has asked the agent to go on since. It holds the act back like a message from before the Stop;
 * a person's next message or Retry brings it along. Anybody's Stop counts. A pause leaves the same mark on a run, but it ends by itself. */
async function stoppedSince(tx: Db, task: Task, wake: Wake, savedRunId: string | null) {
  // A card's decision can come to the queue later than the person made it.
  const card = canonicalExecutionUuid(sql`${typeof wake.payload?.interactionId === "string" ? wake.payload.interactionId : null}::text`);
  const [decided] = await tx.select({ at: issueThreadInteractions.resolvedAt }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, task.companyId), eq(issueThreadInteractions.issueId, task.id), eq(issueThreadInteractions.id, card)));
  const [said] = await tx.select({ at: sql<string | null>`max(${issueComments.createdAt})` }).from(issueComments).where(and(eq(issueComments.companyId, task.companyId),
    eq(issueComments.issueId, task.id), eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt)));
  const [retried] = await tx.select({ at: sql<string | null>`max(${agentWakeupRequests.requestedAt})` }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, task.companyId), eq(agentWakeupRequests.agentId, wake.agentId), eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`${payload}->>'issueId' = ${task.id} and ${payload} ? 'taskRetry'`));
  const acted = Math.min(wake.requestedAt.getTime(), decided?.at?.getTime() ?? Infinity);
  const last = new Date(Math.max(acted, ...[said?.at, retried?.at].map(at => at ? new Date(at).getTime() : 0)));
  const pause = sql`${heartbeatRuns.resultJson} ?| array['pauseTurnStop', 'treeHoldTurnStop', 'pauseStop']`;
  // The run whose files were saved is asked by its name: once its result counts, it reads as ended before the save.
  return !await savedInputFollowsStops(tx, task, wake.agentId, last, savedRunId, undefined, [], pause);
}

/** A run's own result closed the task, and nobody has changed it since. */
async function closedByRun(tx: Db, task: Task) {
  const [closed] = task.lastStatusDecisionId ? await tx.select({ id: statusDecisions.id }).from(statusDecisions).where(and(
    eq(statusDecisions.companyId, task.companyId), eq(statusDecisions.issueId, task.id), eq(statusDecisions.id, task.lastStatusDecisionId),
    sql`${statusDecisions.decisionJson}->>'statusAction' = 'done'`,
    sql`${statusDecisions.decisionJson}->>'projectedStatusVersion' = ${String(task.statusVersion)}`)) : [];
  return Boolean(closed);
}

/** An act goes before what was written after it. The queue's own drain starts it, so a message waits only where that drain can start
 * something: behind a run whose result is committed, or behind the run that the act waited for. */
export async function savedActGoesFirst(tx: Db, task: Task, agentId: string, before: SQL) {
  const earlier = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, task.companyId),
    eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${payload}->>'issueId' = ${task.id}`, savedActSql, before)).limit(20);
  if (!earlier.length) return false;
  const [latest] = await tx.select({ id: heartbeatRuns.id, mode: heartbeatRuns.runtimeMode, finishedAt: heartbeatRuns.finishedAt, phase: nativeRunFinalizations.phase })
    .from(heartbeatRuns).leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, task.companyId), eq(boundRunIssueIdSql(), task.id)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (!latest?.finishedAt) return false;
  for (const wake of earlier) {
    if (latest.mode === "native" && latest.phase !== "committed" && !await waitedForRun(tx, wake, latest.id)) continue;
    const act = await actDuringSave(tx, task, wake);
    if (act && !act.keptBy && await savedApprovalCurrent(tx, task, wake)) return true;
  }
  return false;
}

async function waitedForRun(tx: Db, wake: Wake, runId: string) {
  return (await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, wake.companyId),
    eq(issueRecoveryActions.id, canonicalExecutionUuid(sql`${parseObject(wake.payload?.executionWait).recoveryActionId}::text`)),
    sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`))).length > 0;
}

type Placeholder = ReturnType<typeof sql.placeholder>;

/** Acts that wait although no hold blocks their task any more, on a task that a person or a result has put aside or stopped since. */
function keptActsQuery(db: Db, scope: { companyId?: string | Placeholder; requestId?: string | Placeholder }, cutoff: Date | ReturnType<typeof columnPlaceholder> | null) {
  const place = sql<string>`case when ${issues.assigneeAgentId} is distinct from ${agentWakeupRequests.agentId} then 'reassigned' else ${issues.status} end`;
  return db.select({ id: agentWakeupRequests.id, companyId: issues.companyId, issueId: issues.id }).from(agentWakeupRequests)
    .innerJoin(issues, and(eq(issues.companyId, agentWakeupRequests.companyId), eq(issues.id, canonicalExecutionUuid(sql`${payload}->>'issueId'`))))
    .innerJoin(issueRecoveryActions, and(eq(issueRecoveryActions.companyId, issues.companyId), eq(issueRecoveryActions.sourceIssueId, issues.id),
      eq(issueRecoveryActions.id, canonicalExecutionUuid(sql`${payload}#>>'{executionWait,recoveryActionId}'`)), inArray(issueRecoveryActions.status, ["resolved", "cancelled"])))
    .where(and(scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined, scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, isNull(agentWakeupRequests.runId), savedActSql,
      or(and(or(sql`${issues.assigneeAgentId} is distinct from ${agentWakeupRequests.agentId}`, inArray(issues.status, ["done", "cancelled", "backlog", "blocked"])),
        sql`${payload}#>>'{executionWait,toldAt}' is distinct from ${place}`),
      and(sql`${payload}#>>'{executionWait,toldAt}' is distinct from 'stopped'`, sql`exists (select 1 from heartbeat_runs stopped where stopped.company_id = ${issues.companyId}
        and stopped.native_issue_id = ${issues.id} and (stopped.finished_at is null or stopped.finished_at >= ${agentWakeupRequests.requestedAt}
          or stopped.id::text = ${issueRecoveryActions.evidence}->>'runId')
        and stopped.result_json ?| array['personStop', 'cancellation'])`)),
      cutoff ? gte(agentWakeupRequests.requestedAt, cutoff) : undefined))
    .orderBy(asc(agentWakeupRequests.requestedAt));
}

/** Every pass over the saved requests asks this, so it is built once for each scope and not each time. */
const keptActsStatements = preparedStatements((db: Db, shape: `${"c" | "_"}${"r" | "_"}${"t" | "_"}`) => keptActsQuery(db, {
  companyId: shape[0] === "c" ? sql.placeholder("companyId") : undefined, requestId: shape[1] === "r" ? sql.placeholder("requestId") : undefined,
}, shape[2] === "t" ? columnPlaceholder("cutoff", agentWakeupRequests.requestedAt) : null).prepare(`heartbeat_kept_acts_${shape}`));

/** Says in the task why a decision has not started the agent, once for each place where a person put the task. The decision stays saved and
 * goes when the task is open again. Any other act ends here: opening the task again is a newer one. No act may hold up another task's: every
 * one is looked at, and one that fails is reported after the rest. */
export async function settleKeptActs(db: Db, scope: { companyId?: string; requestId?: string }, cutoff: Date | null) {
  const rows = supportsPreparedStatements(db)
    ? await keptActsStatements(db, `${scope.companyId ? "c" : "_"}${scope.requestId ? "r" : "_"}${cutoff ? "t" : "_"}`).execute({
      ...(scope.companyId ? { companyId: scope.companyId } : {}), ...(scope.requestId ? { requestId: scope.requestId } : {}), ...(cutoff ? { cutoff } : {}) })
    : await keptActsQuery(db, scope, cutoff);
  const failed: unknown[] = [];
  for (const row of rows) await db.transaction(transaction => settleKeptAct(transaction as unknown as Db, row)).catch(error => { failed.push(error); });
  if (failed.length) throw failed[0];
}

async function settleKeptAct(tx: Db, { id, companyId, issueId }: { id: string; companyId: string; issueId: string }) {
  const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
  const [wake] = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, id),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId))).for("update");
  if (!task || !wake || await getExecutionBlocker(tx, companyId, issueId)) return;
  const keptBy = (await actDuringSave(tx, task, wake))?.keptBy, now = new Date();
  if (!keptBy || keptBy === PAUSED) return;
  if (!isDecision(wake)) {
    await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now, updatedAt: now, error: `Not started: ${keptBy}` })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wake.id)));
    return;
  }
  // Another server can have said it while this one waited for the task.
  const mine = task.assigneeAgentId === wake.agentId, place = keptBy === STOPPED ? "stopped" : mine ? task.status : "reassigned";
  if (parseObject(wake.payload?.executionWait).toldAt === place) return;
  const decision = wake.reason === "approval_approved" ? "An approval" : wake.reason === "approval_cancelled" ? "The withdrawal of an approval request"
    : wake.reason === SECRET_DECIDED ? "The decision on a secret" : "An answer to the agent's card";
  await insertIssueComment(tx, { companyId, issueId, authorType: "system",
    body: `${decision} is saved, but the agent has not started on it: ${keptBy}. It goes to the agent ${keptBy === STOPPED ? "with the next message" : mine ? "when the task is open again" : "when it has the task"}.`,
    presentation: systemNoticePresentation({ tone: "info", title: "Decision saved" }) });
  await tx.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${payload}, '{executionWait,toldAt}', to_jsonb(${place}::text))`, updatedAt: now })
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wake.id)));
}
