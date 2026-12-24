/**
 * Wake the issues waiting on a stalled one (`issue_blocker_stalled`).
 *
 * A parent hears about a child only when the child completes
 * (`issue_children_completed`), and a dependent hears about a blocker only when
 * every blocker is done (`issue_blockers_resolved`). When a child or blocker
 * instead stalls on a recovery action that needs the board (for example a run
 * whose retries are exhausted), nothing told the waiting agent: restart chaos
 * w-20261108T181313-s9701 t05 left a parent silently blocked for 50+ minutes.
 *
 * A stall is the issue's latest recovery action needing the board, on an
 * issue that is not done or cancelled:
 * - open (`active` or `escalated`) and board-owned or escalated; or
 * - board-owned and resolved with outcome `blocked` while the issue is still
 *   `blocked`. Recovery resolves its action this way when it gives the issue
 *   to the board (t05: created and resolved within six seconds), so an open
 *   action alone misses the common case.
 * Each open, agent-assigned waiter (the parent, and every issue the stalled
 * one `blocks`) is woken once per stall. The idempotency key names the
 * recovery action, so a repeated sweep never wakes twice, and a later stall
 * (a new action after a Retry or another failure) wakes again.
 *
 * A wake that did not reach the agent is retried, boundedly. A refusal
 * (wake-on-demand off, agent paused) is retried when that gate changes or
 * after ten minutes; a broken reporting chain waits for its backoff. A stall whose
 * runs failed (the keyed wake's run or a resource-wait retry carrying it) is
 * retried with a doubling wait and given up after MAX_FAILED_STALL_DELIVERIES
 * failed runs; the stall stays listed on the waiter's page. A waiter whose last
 * run failed setup on its bound remote workspace's hold is not woken again while
 * reservation would still refuse that hold (remoteWorkspaceHoldRefusesStart):
 * its run could only fail the same way. It is woken once the hold settles.
 */
import { and, desc, eq, gt, inArray, isNull, ne, notInArray, or, sql, type Placeholder } from "drizzle-orm";
import { agents, agentWakeupRequests, approvals, executionWorkspaces, heartbeatRuns, issueApprovals, issueRecoveryActions, issueRelations, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import type { BlockerStallGate, StallTarget } from "../issue-recovery-notifications.js";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON, isUuidLike, readRemoteWorkspaceAuthority, type IssueBlockerStalledWakeContext,
  type IssueBlockerStallRelation } from "@paperclipai/shared";
import { logActivity } from "../activity-log.js";
import { REFUSED_ASSIGNMENT_POLICY, isAssignmentRefusal } from "../project-access-denial.js";
import { readSetupWait, setupWaitLeftText } from "../setup-wait.fork.js";
import { isPersonsCard, terminalBlockerRequiresAttention } from "../attention-source-eligibility.js";
import { issueService } from "../issues.js";
import { isProspectiveBlockedTransition } from "../routable-blocked.js";
import { recheckRefusedAssignment, refusedAssignmentRoute } from "./assignment-refusal.js";
import { parseHeartbeatPolicy } from "../heartbeat/timer-policy.js";
import { evaluateAgentInvokabilityFromDb } from "../agent-invokability.js";
import { authorizationService } from "../authorization.js";
import { preparedStatements } from "../prepared-statements.js";
import { awaitingWorkspaceAdoption } from "../workspace-recovery-source.js";
import { activeIssueInteractionCondition } from "../issue-question-context.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { readRemoteWorkspaceWriterHold, REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE,
  remoteWorkspaceHoldRefusesStart } from "../remote-workspace-writer-hold.js";

const TERMINAL_ISSUE_STATUSES = ["done", "cancelled"];
/** Waiters that may be woken: not finished, and not parked in the backlog by the board. */
const WAKEABLE_WAITER_STATUSES = ["todo", "in_progress", "in_review", "blocked"];
const MAX_STALLS_PER_PASS = 200;
/** A wake row with one of these statuses was delivered or is still pending. */
const DELIVERED_OR_PENDING_WAKE_STATUSES = ["queued", "deferred_issue_execution", "claimed", "coalesced", "completed"];
const DELIVERED_OR_PENDING_WAKE_STATUSES_SQL = sql.raw(DELIVERED_OR_PENDING_WAKE_STATUSES.map(status => `'${status}'`).join(", "));
/** Waiters of one stall read per page, and scanned per pass before a cursor resumes the rest. */
const MAX_WAITERS_PER_STALL = 100;
const MAX_WAITERS_SCANNED_PER_STALL = 500;
const waiterCursors = new Map<string, string>();
/** Runs that still hold, or already delivered, a stall prompt. A failed setup never did. */
const DELIVERING_RUN_STATUSES = ["queued", "scheduled_retry", "running", "succeeded"];
/** A refused wake (skipped, failed, cancelled) is retried, but not more often than this. */
const REFUSED_WAKE_RETRY_MS = 10 * 60_000;
/** Failed runs of one stall's wake before it is no longer retried; each retry waits twice as long. */
const MAX_FAILED_STALL_DELIVERIES = 3;
/** Re-check for a waiter whose workspace hold refuses a run; settling the hold is what lets it run. */
const HELD_WORKSPACE_RECHECK_MS = 60 * 60_000;
const NON_INVOKABLE_AGENT_STATUSES = ["paused", "terminated", "pending_approval"];
/** Company-wide passes resume after the last stall a capped pass reached, so every stall is visited. */
const companyCursors = new Map<string, string>();

export type BlockerStallWakeup = (agentId: string, input: {
  source: "automation";
  triggerDetail: "system";
  reason: string;
  payload: Record<string, unknown>;
  idempotencyKey: string;
  requestedByActorType: "system";
  requestedByActorId: string;
  contextSnapshot: Record<string, unknown>;
  allowRunCoalescing: false;
  issueStateGuard: { statuses: string[]; assigneeAgentId: string };
}) => Promise<unknown>;

export function issueBlockerStalledWakeKey(input: { waiterIssueId: string; stalledIssueId: string; recoveryActionId: string }) {
  return [ISSUE_BLOCKER_STALLED_WAKE_REASON, input.waiterIssueId, input.stalledIssueId, input.recoveryActionId].join(":");
}

function isoDate(value: string | Date | null | undefined): string | null {
  if (!value) return null;
  const date = value instanceof Date ? value : new Date(value);
  return Number.isNaN(date.getTime()) ? null : date.toISOString();
}

// Fork: a person's hold, pending card, approval or human recovery hold keeps the cancellation wake out.
export async function waiterHasPersonHold(db: Db, companyId: string, issueId: string) {
  if (await issueTreeControlService(db).getActivePauseHoldGate(companyId, issueId)) return true;
  const [interaction] = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions)
    .where(and(eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId),
      eq(issueThreadInteractions.status, "pending"), activeIssueInteractionCondition())).limit(1);
  if (interaction) return true;
  const [approval] = await db.select({ id: approvals.id }).from(issueApprovals)
    .innerJoin(approvals, eq(approvals.id, issueApprovals.approvalId))
    .where(and(eq(issueApprovals.companyId, companyId), eq(issueApprovals.issueId, issueId),
      eq(approvals.companyId, companyId), eq(approvals.status, "pending"))).limit(1);
  if (approval) return true;
  const [hold] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
    .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      inArray(issueRecoveryActions.status, ["active", "escalated"]),
      or(inArray(issueRecoveryActions.ownerType, ["user", "board"]), eq(issueRecoveryActions.status, "escalated")))).limit(1);
  return Boolean(hold);
}

/** Stop keeps its board watchdog for repair proof. Until adoption, a conservative
 * file hold is not a request to Retry. Missing evidence (SQL UNKNOWN), proven
 * copy-back failures and exhausted hand-backs must still reach the waiters. */
function resolvedBoardStall() {
  const pending = and(awaitingWorkspaceAdoption("restore"),
    sql`${issueRecoveryActions.evidence}->>'workspaceRestoreFailure' = 'restore_failed'`,
    sql`not (${issueRecoveryActions.evidence} ? 'filesNotPutBack')`);
  return and(eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
    eq(issueRecoveryActions.ownerType, "board"), sql`(${pending}) is not true`);
}

/**
 * Recovery-action rows that keep a company in the recovery-action sweep: open
 * actions, and a board action resolved as "blocked" on an issue that is still
 * blocked (a stall with no open action left). Without the second case, an
 * unassigned stalled blocker with a todo waiter is visited by no sweep.
 */
export function recoveryActionSweepCondition() {
  return or(
    sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
    and(resolvedBoardStall(),
      sql`exists (select 1 from ${issues} stalled where stalled.id = ${issueRecoveryActions.sourceIssueId}
        and stalled.company_id = ${issueRecoveryActions.companyId} and stalled.status = 'blocked')`),
    // A legacy subtask moved to its own workspace whose wake is still owed.
    // The pass returns its retry time, which schedules the company again.
    and(eq(issueRecoveryActions.status, "resolved"),
      sql`${issueRecoveryActions.evidence}#>>'{legacyWorkspaceRehome,wake}' = 'pending'`),
    // Likewise a task continued once its workspace's writer let go.
    and(eq(issueRecoveryActions.status, "resolved"),
      sql`${issueRecoveryActions.evidence}#>>'{releasedWorkspaceWriter,wake}' = 'pending'`),
  )!;
}

type StallFilter = { companyId?: string | null; issueId?: string | null; issueIds?: readonly string[]; afterActionId?: string | null };

/** The stalled issues matching `filter` and the recovery action each one waits on. */
async function readStalls(db: Db, filter: StallFilter, limit = MAX_STALLS_PER_PASS, includeMaker = true) {
  if (filter.issueIds && filter.issueIds.length === 0) return [];
  const selectColumns = {
    actionId: issueRecoveryActions.id, companyId: issueRecoveryActions.companyId,
    kind: issueRecoveryActions.kind, cause: issueRecoveryActions.cause, status: issueRecoveryActions.status,
    ownerType: issueRecoveryActions.ownerType, nextAction: issueRecoveryActions.nextAction,
    ownerAgentId: issueRecoveryActions.ownerAgentId,
    makerIssueId: sql<string | null>`${issueRecoveryActions.evidence}->>'makerIssueId'`,
    makerRunId: sql<string | null>`${issueRecoveryActions.evidence}->>'makerRunId'`,
    setupWait: sql<unknown>`${issueRecoveryActions.evidence}->'setupWait'`, // Fork
    issueId: issues.id, identifier: issues.identifier, title: issues.title, issueStatus: issues.status, parentId: issues.parentId,
    projectId: issues.projectId, assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId,
  };
  const latestActionCondition = sql`not exists (select 1 from ${issueRecoveryActions} newer
    where newer.company_id = ${issueRecoveryActions.companyId}
      and newer.source_issue_id = ${issueRecoveryActions.sourceIssueId}
      and newer.created_at > ${issueRecoveryActions.createdAt})`;

  // Split the two branches so PostgreSQL can use `issue_recovery_actions_active_source_uq`
  // for open actions and drive the resolved-blocked branch from `issues` (`status = 'blocked'`)
  // + `issue_recovery_actions_company_source_status_idx` instead of scanning all historical
  // resolved `issue_recovery_actions` rows.
  const [activeStalls, resolvedBlockedStalls] = await Promise.all([
    db.select(selectColumns)
      .from(issueRecoveryActions)
      .innerJoin(issues, and(eq(issues.id, issueRecoveryActions.sourceIssueId), eq(issues.companyId, issueRecoveryActions.companyId)))
      .where(and(
        filter.companyId ? eq(issueRecoveryActions.companyId, filter.companyId) : undefined,
        filter.issueId ? eq(issueRecoveryActions.sourceIssueId, filter.issueId) : undefined,
        filter.issueIds ? inArray(issueRecoveryActions.sourceIssueId, [...filter.issueIds]) : undefined,
        filter.afterActionId ? gt(issueRecoveryActions.id, filter.afterActionId) : undefined,
        notInArray(issues.status, TERMINAL_ISSUE_STATUSES),
        sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
        or(
          includeMaker ? and(eq(issueRecoveryActions.status, "active"), eq(issueRecoveryActions.ownerType, "agent"),
            eq(issueRecoveryActions.kind, "stranded_assigned_issue"), eq(issues.status, "blocked"),
            eq(issueRecoveryActions.returnOwnerAgentId, issues.assigneeAgentId),
            sql`${issueRecoveryActions.evidence}->>'routingPolicy' = ${REFUSED_ASSIGNMENT_POLICY}`) : undefined,
          // A final board refusal is not a request to the old maker via a parent edge.
          and(sql`${issueRecoveryActions.evidence}->>'routingPolicy' is distinct from ${REFUSED_ASSIGNMENT_POLICY}`,
            or(eq(issueRecoveryActions.ownerType, "board"), eq(issueRecoveryActions.status, "escalated"))),
        ),
        latestActionCondition,
      ))
      .orderBy(issueRecoveryActions.id)
      .limit(limit),
    db.select(selectColumns)
      .from(issues)
      .innerJoin(issueRecoveryActions, and(
        eq(issueRecoveryActions.companyId, issues.companyId),
        eq(issueRecoveryActions.sourceIssueId, issues.id),
      ))
      .where(and(
        filter.companyId ? eq(issues.companyId, filter.companyId) : undefined,
        filter.issueId ? eq(issues.id, filter.issueId) : undefined,
        filter.issueIds ? inArray(issues.id, [...filter.issueIds]) : undefined,
        filter.afterActionId ? gt(issueRecoveryActions.id, filter.afterActionId) : undefined,
        eq(issues.status, "blocked"),
        resolvedBoardStall(),
        latestActionCondition,
      ))
      .orderBy(issueRecoveryActions.id)
      .limit(limit),
  ]);

  if (resolvedBlockedStalls.length === 0) return activeStalls;
  if (activeStalls.length === 0) return resolvedBlockedStalls;
  const merged = new Map<string, (typeof activeStalls)[number]>();
  for (const row of activeStalls) merged.set(row.actionId, row);
  for (const row of resolvedBlockedStalls) merged.set(row.actionId, row);
  return [...merged.values()]
    .sort((a, b) => (a.actionId < b.actionId ? -1 : a.actionId > b.actionId ? 1 : 0))
    .slice(0, limit);
}

type StallRow = Awaited<ReturnType<typeof readStalls>>[number] & { /** Fork: set when the stall is a cancelled blocker. */ cancelledAt?: string };

/** Fork: the context source of a turn that tells an agent of a cancelled blocker. */
export const BLOCKER_CANCELLED_WAKE_SOURCE = "issue.blocker_cancelled";
/** Fork: who asks for that turn. */
export const BLOCKER_CANCELLED_WAKE_ACTOR = "issue-blocker-cancelled";
/** Fork: an older cancellation keeps its card, so an installation or an agent back after days does not start old tasks at once. */
const CANCELLED_BLOCKER_WAKE_WINDOW = sql.raw("interval '24 hours'");
const cancelledBlockerCursors = new Map<string, string>();
/**
 * Fork: one cancellation, from the moment a task is cancelled until it is opened again. "Cancelled" sent again moves its time, and
 * another assignee its version: neither is a new one. A notice keeps the version it was written with. The requests for it carry the
 * time, and `sameCancellationSentAgain` moves that along, so they name every version under which this one cancellation was told.
 */
const cancellationId = (statusVersion: number) => `cancelled:${statusVersion}`;
type CancelledBlocker = { companyId: string; id: string; status: string; cancelledAt: Date | null; statusVersion: number };
const cancellationTimeOfRequest = sql`${agentWakeupRequests.payload}#>>'{cancelledBlocker,cancelledAt}'`;
/** Fork: the ids under which this waiter was told of this cancellation. */
const toldAs = (companyId: string, waiterId: string, blockerId: string, cancelledAt: string) => sql`select told.payload#>>'{recoveryAction,id}' as id
  from ${agentWakeupRequests} told where told.company_id = ${companyId} and told.payload->>'issueId' = ${waiterId}
    and told.payload->>'stalledIssueId' = ${blockerId} and told.payload#>>'{cancelledBlocker,cancelledAt}' = ${cancelledAt}`;

async function tellsCancellation(db: Db, stall: Partial<IssueBlockerStalledWakeContext>, blocker: CancelledBlocker | undefined, waiterId: string) {
  if (blocker?.status !== "cancelled" || !blocker.cancelledAt) return false;
  const at = blocker.cancelledAt.toISOString(), id = stall.recoveryAction?.id;
  if (id === cancellationId(blocker.statusVersion) || stall.cancelledBlocker?.cancelledAt === at) return true;
  const told = await db.execute<{ id: string | null }>(toldAs(blocker.companyId, waiterId, blocker.id, at));
  return told.some(row => row.id !== null && row.id === id);
}

/**
 * Fork: asked in the transaction that writes the request, under the waiting task's lock. A sweep reads the cancellations first and writes
 * its requests later: meanwhile a newer sweep can have told this one, or the cancelled task was changed and is told as it is now. It stays
 * as it is until the request stands, so a "cancelled" that is sent at this moment finds the request and moves its time along.
 */
export async function cancellationStillOwed(tx: Db, input: { companyId: string; waiterId: string; payload: Record<string, unknown> | null }): Promise<boolean> {
  const stall = (input.payload ?? {}) as Partial<IssueBlockerStalledWakeContext>, at = stall.cancelledBlocker?.cancelledAt;
  if (!at || !stall.stalledIssueId || !isUuidLike(stall.stalledIssueId)) return false;
  const [now] = await tx.select({ status: issues.status, cancelledAt: issues.cancelledAt, statusVersion: issues.statusVersion }).from(issues)
    .where(and(eq(issues.companyId, input.companyId), eq(issues.id, stall.stalledIssueId))).for("share");
  if (now?.status !== "cancelled" || isoDate(now.cancelledAt) !== at || cancellationId(now.statusVersion) !== stall.recoveryAction?.id) return false;
  const [told] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, input.companyId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.waiterId}`, sql`${agentWakeupRequests.payload}->>'stalledIssueId' = ${stall.stalledIssueId}`,
    sql`${cancellationTimeOfRequest} = ${at}`, inArray(agentWakeupRequests.status, DELIVERED_OR_PENDING_WAKE_STATUSES))).limit(1);
  return !told;
}

/** Fork: "cancelled" was sent for a task that is cancelled already. Whoever was told of that cancellation has been told of this one. */
export async function sameCancellationSentAgain(tx: Db, before: CancelledBlocker, cancelledAt: Date) {
  if (before.status !== "cancelled" || !before.cancelledAt) return;
  await tx.update(agentWakeupRequests).set({
    payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{cancelledBlocker,cancelledAt}', to_jsonb(${cancelledAt.toISOString()}::text))`,
  }).where(and(eq(agentWakeupRequests.companyId, before.companyId),
    sql`${agentWakeupRequests.payload}->>'issueId' in (select r.related_issue_id::text from ${issueRelations} r
      where r.company_id = ${before.companyId} and r.type = 'blocks' and r.issue_id = ${before.id})`,
    sql`${agentWakeupRequests.payload}->>'stalledIssueId' = ${before.id}`,
    or(sql`${cancellationTimeOfRequest} = ${before.cancelledAt.toISOString()}`,
      and(sql`${cancellationTimeOfRequest} is not null`, sql`${agentWakeupRequests.payload}#>>'{recoveryAction,id}' = ${cancellationId(before.statusVersion)}`))));
}

/**
 * Fork: blockers that were cancelled while others wait on them. A cancelled blocker is not resolved, so it never fires
 * `issue_blockers_resolved`, and its waiters would only get a card for a person. Each cancellation is a stall of its own,
 * keyed by the task's status version, and is delivered like any other stall: once, with the same backoff, reader and workspace checks.
 */
async function readCancelledBlockers(db: Db, filter: { companyId?: string | null; issueIds?: readonly string[]; afterIssueId?: string | null },
  limit: number): Promise<StallRow[]> {
  if (filter.issueIds && filter.issueIds.length === 0) return [];
  const rows = await db.select({ companyId: issues.companyId, issueId: issues.id, identifier: issues.identifier, title: issues.title,
    projectId: issues.projectId, assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, cancelledAt: issues.cancelledAt,
    statusVersion: issues.statusVersion }).from(issues).where(and(
      filter.companyId ? eq(issues.companyId, filter.companyId) : undefined,
      filter.issueIds ? inArray(issues.id, [...filter.issueIds]) : undefined,
      filter.afterIssueId ? gt(issues.id, filter.afterIssueId) : undefined,
      eq(issues.status, "cancelled"), sql`${issues.cancelledAt} > now() - ${CANCELLED_BLOCKER_WAKE_WINDOW}`,
      sql`exists (select 1 from issue_relations r join issues w on w.id = r.related_issue_id and w.company_id = r.company_id
        where r.company_id = ${issues.companyId} and r.issue_id = ${issues.id} and r.type = 'blocks' and w.hidden_at is null
          and w.assignee_agent_id is not null and w.status in ('todo', 'in_progress', 'in_review', 'blocked'))`,
    )).orderBy(issues.id).limit(limit);
  return rows.map(row => cancelledStall({ ...row, cancelledAt: row.cancelledAt! }));
}

function cancelledStall({ companyId, issueId, identifier, title, projectId, assigneeAgentId, assigneeUserId, cancelledAt, statusVersion }:
  Pick<StallRow, "companyId" | "issueId" | "identifier" | "title" | "projectId" | "assigneeAgentId" | "assigneeUserId"> & { cancelledAt: Date; statusVersion: number }): StallRow {
  return { companyId, issueId, identifier, title, projectId, assigneeAgentId, assigneeUserId, issueStatus: "cancelled", cancelledAt: cancelledAt.toISOString(),
    actionId: cancellationId(statusVersion), kind: "blocker_cancelled", cause: "blocker_cancelled",
    status: "cancelled", ownerType: "none", ownerAgentId: null, makerIssueId: null, makerRunId: null, setupWait: null,
    // Only its dependents wait on it: a parent hears about its finished children elsewhere.
    parentId: null,
    nextAction: `${identifier ?? issueId} was cancelled. Remove it from this task's blockers if it is no longer needed, then continue the remaining work in this conversation.` };
}

type Bound<Value> = Value | Placeholder;
export type StallWaiterPageBinding = {
  companyId: Bound<string>;
  stalledIssueId: Bound<string>;
  parentId: Bound<string | null>;
  hasParent: boolean;
  onlyIssueId?: Bound<string>;
  after?: Bound<string>;
  wakeKeySuffix: Bound<string>;
};

export function stallWaiterPageQuery(db: Db, bind: StallWaiterPageBinding) {
  return db.select({ id: issues.id, identifier: issues.identifier, assigneeAgentId: issues.assigneeAgentId,
    status: issues.status, responsibleUserId: issues.responsibleUserId, executionWorkspaceId: issues.executionWorkspaceId,
    relation: bind.hasParent
      ? sql<"child" | "blocker">`case when ${issues.id} = ${bind.parentId} then 'child' else 'blocker' end`
      : sql<"child" | "blocker">`'blocker'` })
    .from(issues)
    .where(and(
      eq(issues.companyId, bind.companyId),
      ne(issues.id, bind.stalledIssueId),
      inArray(issues.status, WAKEABLE_WAITER_STATUSES),
      isNull(issues.hiddenAt),
      sql`${issues.assigneeAgentId} is not null`,
      bind.onlyIssueId !== undefined ? eq(issues.id, bind.onlyIssueId) : undefined,
      bind.after !== undefined ? gt(issues.id, bind.after) : undefined,
      bind.hasParent
        ? sql`${issues.id} in (
            select ${bind.parentId}::uuid
            union
            select r.related_issue_id from ${issueRelations} r
            where r.company_id = ${bind.companyId} and r.type = 'blocks' and r.issue_id = ${bind.stalledIssueId}
          )`
        : sql`${issues.id} in (
            select r.related_issue_id from ${issueRelations} r
            where r.company_id = ${bind.companyId} and r.type = 'blocks' and r.issue_id = ${bind.stalledIssueId}
          )`,
      sql`not exists (select 1 from ${agentWakeupRequests} w where w.company_id = ${bind.companyId}
            and w.idempotency_key like 'issue_blocker_stalled:%'
            and w.idempotency_key = 'issue_blocker_stalled:' || ${issues.id}::text || ${bind.wakeKeySuffix}
            and w.status in (${DELIVERED_OR_PENDING_WAKE_STATUSES_SQL}))`,
    )).orderBy(issues.id).limit(MAX_WAITERS_PER_STALL);
}

type StallWaiterPageShape = `${"child" | "blocker"}:${"all" | "one"}:${"first" | "after"}`;

const stallWaiterPageStatements = preparedStatements((db, shape: StallWaiterPageShape) => {
  const [parent, waiters, page] = shape.split(":");
  return stallWaiterPageQuery(db, {
    companyId: sql.placeholder("companyId"), stalledIssueId: sql.placeholder("stalledIssueId"),
    parentId: sql.placeholder("parentId"), hasParent: parent === "child",
    onlyIssueId: waiters === "one" ? sql.placeholder("onlyIssueId") : undefined,
    after: page === "after" ? sql.placeholder("after") : undefined,
    wakeKeySuffix: sql.placeholder("wakeKeySuffix"),
  }).prepare(`issue_blocker_stall_waiter_page_${shape.replace(/:/g, "_")}`);
});

type StallWaiterPageInput = {
  stall: Pick<StallRow, "companyId" | "issueId" | "actionId" | "parentId">;
  onlyIssueId: string | null;
  after: string | null;
};

export function stallWaiterPageStatement(db: Db, input: StallWaiterPageInput) {
  const { stall } = input;
  return {
    statement: stallWaiterPageStatements(db,
      `${stall.parentId ? "child" : "blocker"}:${input.onlyIssueId ? "one" : "all"}:${input.after ? "after" : "first"}`),
    values: {
      companyId: stall.companyId, stalledIssueId: stall.issueId, parentId: stall.parentId ?? null,
      wakeKeySuffix: `:${stall.issueId}:${stall.actionId}`,
      ...(input.onlyIssueId ? { onlyIssueId: input.onlyIssueId } : {}),
      ...(input.after ? { after: input.after } : {}),
    },
  };
}

/**
 * Whether a run of the waiter's assignee could only fail setup on its bound
 * remote workspace's hold. The evidence is the assignee's own latest run on the
 * task: it failed setup on that hold, so this agent uses the workspace and
 * reservation already tried, and refused, to release the writer. The hold must
 * still be one reservation refuses outright (an ended writer past the holder
 * cutoff with its save unsettled, or a writer that cannot be named). Another
 * assignee, a later run, or a settled hold lets the wake through.
 */
async function waiterWorkspaceRefusesStart(db: Db, companyId: string,
  waiter: { id: string; assigneeAgentId: string | null; executionWorkspaceId: string | null }) {
  if (!waiter.executionWorkspaceId || !waiter.assigneeAgentId) return false;
  const [latest] = await db.select({ status: heartbeatRuns.status, error: heartbeatRuns.error }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, waiter.assigneeAgentId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${waiter.id}`))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(1);
  if (latest?.status !== "failed" || latest.error !== REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE) return false;
  const [workspace] = await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, waiter.executionWorkspaceId)));
  const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
  if (!authority?.writerRunId) return false;
  return remoteWorkspaceHoldRefusesStart(await readRemoteWorkspaceWriterHold(db, { companyId, authority }));
}

/**
 * Fork: what the user's card for this stall says, or null when no card is up. An open action of a person is a card, and
 * so is a task that stays blocked after its action was settled: the attention feed shows it for its named unblock owner,
 * or because nothing moves it.
 */
async function userCardOf(db: Db, stall: StallRow): Promise<string | null> {
  if (isPersonsCard(stall)) {
    const wait = openSetupWait(stall);
    return !wait ? stall.nextAction : (await quietStalls(db, [stall])).has(stall.issueId) ? null : setupWaitLeftText(wait);
  }
  const [task] = await db.select().from(issues).where(and(eq(issues.companyId, stall.companyId), eq(issues.id, stall.issueId)));
  if (task?.status !== "blocked") return null;
  const owner = task.unblockDescriptor?.owner;
  if (owner && (owner === "board" || "userId" in owner) && isProspectiveBlockedTransition(task)) return task.unblockDescriptor!.action;
  const attention = (await issueService(db).listBlockerAttention(stall.companyId, [task])).get(task.id);
  if (!terminalBlockerRequiresAttention(attention)) return null;
  return attention.state === "needs_attention" ? "Needs human attention." : "Choose the next owner or action.";
}

/** Fork: a stop whose action is settled in another way than "blocked", while its task is still blocked. */
async function stillBlocked(db: Db, companyId: string, issueId: string, action: NonNullable<Partial<IssueBlockerStalledWakeContext>["recoveryAction"]>): Promise<StallRow | null> {
  const [task] = await db.select({ issueId: issues.id, identifier: issues.identifier, title: issues.title, issueStatus: issues.status, parentId: issues.parentId,
    projectId: issues.projectId, assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId }).from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId), eq(issues.status, "blocked"), isNull(issues.hiddenAt)));
  return task ? { ...task, companyId, actionId: action.id, kind: action.kind, cause: action.cause, status: "resolved", ownerType: action.ownerType,
    ownerAgentId: null, makerIssueId: null, makerRunId: null, setupWait: null, nextAction: "Find out what the task is blocked on." } : null;
}

/** Fork: the stopped tasks that the server starts again by itself. They have no card, and nobody has to act on them. */
async function quietStalls(db: Db, stalls: readonly StallRow[]) {
  const quiet = new Set<string>(), waiting = stalls.filter(openSetupWait);
  if (!waiting.length) return quiet;
  const { tasksWithQuietSetupWait } = await import("./quiet-setup-wait.fork.js");
  for (const companyId of new Set(waiting.map(stall => stall.companyId)))
    for (const id of await tasksWithQuietSetupWait(db, companyId, waiting.flatMap(stall => stall.companyId === companyId ? [stall.issueId] : []))) quiet.add(id);
  return quiet;
}
function openSetupWait(stall: StallRow) {
  const wait = readSetupWait(stall);
  return wait && !wait.stoppedAt ? wait : null;
}

/** Fork: a queued notice is as old as its wake. Tell of the stop, and of the user's card, as they are at delivery. */
async function currentStallNotice(db: Db, stall: StallRow, relation: IssueBlockerStallRelation, waiterId: string, agentId: string) {
  const [waiter] = await db.select({ person: issues.responsibleUserId }).from(issues)
    .where(and(eq(issues.companyId, stall.companyId), eq(issues.id, waiterId)));
  return stallNotice(stall, relation, await userCardOf(db, stall),
    await mayReadStall(authorizationService(db), agentId, waiter?.person ?? null, stall));
}

function stallNotice(stall: StallRow, relation: IssueBlockerStallRelation, userCard: string | null, readable: boolean) {
  return readable ? { ...stallContext(stall, relation), userCard } : redactedStallContext(stall, relation, userCard);
}

async function mayReadStall(access: ReturnType<typeof authorizationService>, agentId: string, onBehalfOfUserId: string | null, stall: StallRow) {
  return (await access.decide({
    actor: { type: "agent", agentId, companyId: stall.companyId, onBehalfOfUserId },
    action: "issue:read",
    resource: { type: "issue", companyId: stall.companyId, issueId: stall.issueId, projectId: stall.projectId,
      parentIssueId: stall.parentId, assigneeAgentId: stall.assigneeAgentId, assigneeUserId: stall.assigneeUserId,
      status: stall.issueStatus },
  })).allowed;
}

/** What a waiter's agent may see of a stalled issue it cannot read: that it is stalled, nothing more. */
function redactedStallContext(stall: StallRow, relation: IssueBlockerStallRelation, userCard: string | null): IssueBlockerStalledWakeContext {
  const withheld = "The user decides on it; its details are not available to you.";
  return {
    stalledIssueId: stall.issueId, stalledIssueIdentifier: null, stalledIssueTitle: "A task you cannot read",
    stalledIssueStatus: stall.issueStatus, relation,
    ...(stall.cancelledAt ? { cancelledBlocker: { cancelledAt: stall.cancelledAt } } : {}),
    recoveryAction: { id: stall.actionId, kind: stall.cancelledAt ? stall.kind : "", cause: "", status: stall.status, ownerType: stall.ownerType,
      nextAction: stall.cancelledAt ? "Remove it from this task's blockers if it is no longer needed, then continue the remaining work in this conversation."
        : userCard ? withheld : "Ask a user to act on it; its details are not available to you." },
    userCard: userCard && withheld,
  };
}

function stallContext(stall: StallRow, relation: IssueBlockerStallRelation): IssueBlockerStalledWakeContext {
  return {
    stalledIssueId: stall.issueId,
    stalledIssueIdentifier: stall.identifier,
    stalledIssueTitle: stall.title,
    stalledIssueStatus: stall.issueStatus,
    relation,
    ...(stall.cancelledAt ? { cancelledBlocker: { cancelledAt: stall.cancelledAt } } : {}),
    recoveryAction: { id: stall.actionId, kind: stall.kind, cause: stall.cause, status: stall.status,
      ownerType: stall.ownerType, nextAction: stall.nextAction },
  };
}

/**
 * The children and blockers of `issueId` that are stalled on the board, for
 * the waiting issue's own page: the board sees them without opening each one.
 */
export async function listStalledDependencies(db: Db, input: { companyId: string; issueId: string }): Promise<IssueBlockerStalledWakeContext[]> {
  const children = await db.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.companyId, input.companyId), eq(issues.parentId, input.issueId), isNull(issues.hiddenAt)));
  const blockers = await db.select({ id: issueRelations.issueId }).from(issueRelations)
    .where(and(eq(issueRelations.companyId, input.companyId), eq(issueRelations.type, "blocks"),
      eq(issueRelations.relatedIssueId, input.issueId)));
  const childIds = new Set(children.map(row => row.id));
  const stalls = await readStalls(db, { companyId: input.companyId, issueIds: [...new Set([...childIds, ...blockers.map(row => row.id)])] }, 50, false);
  return stalls.map(stall => stallContext(stall, childIds.has(stall.issueId) ? "child" : "blocker"));
}

/** A refused assignment blocks its maker's work, not necessarily the parent. Only
 * the maker may receive this wake, and only on the recorded originating task. */
async function makerWaiter(db: Db, stall: StallRow) {
  if (!isAssignmentRefusal(stall.cause) || !stall.ownerAgentId || !stall.makerIssueId || stall.makerIssueId === stall.issueId) return [];
  return db.select({ id: issues.id, assigneeAgentId: issues.assigneeAgentId, responsibleUserId: issues.responsibleUserId,
    executionWorkspaceId: issues.executionWorkspaceId, relation: sql<"blocker">`'blocker'` })
    .from(issues).where(and(eq(issues.companyId, stall.companyId), eq(issues.id, stall.makerIssueId),
      eq(issues.assigneeAgentId, stall.ownerAgentId), inArray(issues.status, WAKEABLE_WAITER_STATUSES), isNull(issues.hiddenAt)));
}

async function currentMakerStall(db: Db, stall: StallRow, originId: string, agentId: string | null | undefined, runId?: string) {
  if (!agentId || stall.ownerAgentId !== agentId || stall.makerIssueId !== originId || !isAssignmentRefusal(stall.cause)) return null;
  const [task] = await db.select().from(issues).where(and(eq(issues.companyId, stall.companyId), eq(issues.id, stall.issueId),
    eq(issues.status, "blocked"), eq(issues.assigneeAgentId, stall.assigneeAgentId!), isNull(issues.hiddenAt)));
  if (!task) return null;
  const route = await refusedAssignmentRoute(db, task, runId);
  if (!route?.maker && runId) {
    // A run may carry a narrower boundary than its agent. Recheck under the
    // recovery lock rather than leaving an undeliverable action agent-owned.
    await recheckRefusedAssignment(db, { companyId: stall.companyId, sourceIssueId: stall.issueId,
      id: stall.actionId, cause: stall.cause, ownerType: stall.ownerType }, { runId, agentId, originId });
  }
  if (route?.maker?.agentId !== agentId || route.maker.issueId !== originId || route.maker.runId !== stall.makerRunId) return null;
  // The prepared wake can itself be saved on the origin run. Address the
  // assignment by UUID, never by its potentially private title or identifier.
  return { ...stallContext({ ...stall, nextAction: route.nextAction }, "blocker"), stalledIssueTitle: null, stalledIssueIdentifier: null };
}

/** A queued assignment instruction is a reference, not authority. Rebuild it on every
 * delivery, including resource retries. Dropping it leaves other wake input intact. */
export async function currentBlockerStall(db: Db, companyId: string, issueId: string | null,
  agentId: string | null | undefined, snapshot: unknown, runId?: string | null) {
  const stall = snapshot as Partial<IssueBlockerStalledWakeContext> | undefined;
  // Fork: verify the cancelled-blocker wake still matches the cancelled blocker and edge.
  if (stall?.cancelledBlocker) {
    if (!issueId || !stall.stalledIssueId || !isUuidLike(stall.stalledIssueId)) return null;
    const [blocker] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, stall.stalledIssueId)));
    if (!blocker || !await tellsCancellation(db, stall, blocker, issueId)) return null;
    const [edge] = await db.select({ id: issueRelations.id }).from(issueRelations)
      .where(and(eq(issueRelations.companyId, companyId), eq(issueRelations.type, "blocks"),
        eq(issueRelations.issueId, stall.stalledIssueId), eq(issueRelations.relatedIssueId, issueId))).limit(1);
    if (!edge || !agentId) return null;
    // What the agent may read of the task is asked now, not when the notice was written. It stays the notice of the same cancellation.
    const now = cancelledStall({ ...blocker, issueId: blocker.id, cancelledAt: blocker.cancelledAt! });
    return currentStallNotice(db, { ...now, actionId: stall.recoveryAction?.id ?? now.actionId }, "blocker", issueId, agentId);
  }
  const action = stall?.recoveryAction;
  // Maker references have just the two IDs. Also recheck older full snapshots.
  if (!action || (action.ownerType && !(action.ownerType === "agent" && isAssignmentRefusal(action.cause)))) {
    if (!action || !issueId || !agentId || !stall?.stalledIssueId || !isUuidLike(stall.stalledIssueId)) return snapshot ?? null;
    // Fork: a stop that is over keeps its notice, told as over and with no card and no old instruction: they went with it. Admission decides
    // whether it still counts. A task that is still blocked has not ended its stop, although no action is open on it. One that goes on by itself has.
    const relation = stall.relation === "blocker" ? "blocker" as const : "child" as const;
    const now = (await readStalls(db, { companyId, issueIds: [stall.stalledIssueId] }, 1, false))[0] ?? await stillBlocked(db, companyId, stall.stalledIssueId, action);
    return now && !(await quietStalls(db, [now])).has(now.issueId) ? currentStallNotice(db, now, relation, issueId, agentId)
      : { ...stall, recoveryAction: { ...action, nextAction: "The stop is over." }, userCard: null, over: true };
  }
  if (!issueId || !agentId || !runId || !stall?.stalledIssueId || !isUuidLike(stall.stalledIssueId)) return null;
  const [current] = await readStalls(db, { companyId, issueIds: [stall.stalledIssueId] }, 1);
  if (!current || current.actionId !== action.id || current.ownerType !== "agent") return null;
  return currentMakerStall(db, current, issueId, agentId, runId);
}

// Start from the released agent or workspace, not every recovery action in
// the company. The worker rechecks both ends before delivering each pair.
export async function loadStallWaiterPage(db: Db, companyId: string, gate: BlockerStallGate, cursor?: string) {
  const limit = 25;
  const [waiter, blocker] = cursor?.split(":") ?? [];
  const rows = await db.execute<{ waiterId: string; blockerId: string }>(sql`
    select w.id as "waiterId", b.id as "blockerId" from issues w
    cross join lateral (
      select child.id from issues child where child.company_id = w.company_id and child.parent_id = w.id
      union
      select r.issue_id from issue_relations r where r.company_id = w.company_id
        and r.type = 'blocks' and r.related_issue_id = w.id
    ) b
    where w.company_id = ${companyId}::uuid and w.hidden_at is null and w.assignee_agent_id is not null
      and w.status in ('todo', 'in_progress', 'in_review', 'blocked')
      and ${"agentId" in gate ? sql`w.assignee_agent_id = ${gate.agentId}::uuid`
        : sql`w.execution_workspace_id = ${gate.workspaceId}::uuid`}
      and ${waiter && blocker ? sql`(w.id, b.id) > (${waiter}::uuid, ${blocker}::uuid)` : sql`true`}
      and exists (select 1 from issue_recovery_actions a where a.company_id = w.company_id
        and a.source_issue_id = b.id and (a.status = 'escalated' or (a.owner_type = 'board'
          and (a.status = 'active' or (a.status = 'resolved' and a.outcome = 'blocked')))))
    order by w.id, b.id limit ${limit}`);
  const last = rows.at(-1);
  return { rows, next: last && rows.length === limit ? `${last.waiterId}:${last.blockerId}` : undefined };
}

export async function wakeWaitersOfStalledIssues(db: Db, enqueueWakeup: BlockerStallWakeup,
  opts: { companyId?: string | null; issueId?: string | null; maxStalls?: number; stallTarget?: StallTarget;
    /** Fork: only the waiters of this blocker, which was just cancelled. */ cancelledBlockerId?: string } = {}) {
  const result = { stalls: 0, woken: 0, alreadyWoken: 0, deferred: 0, failed: 0, retryAt: null as number | null };
  const retryAt = (at: number) => { result.retryAt = result.retryAt === null ? at : Math.min(result.retryAt, at); };
  const maxStalls = opts.maxStalls ?? MAX_STALLS_PER_PASS;
  let stalled: StallRow[];
  const target = opts.stallTarget;
  if (opts.cancelledBlockerId) {
    stalled = await readCancelledBlockers(db, { companyId: opts.companyId, issueIds: [opts.cancelledBlockerId] }, 1);
  } else if (target) {
    if (!opts.companyId) return result;
    stalled = await readStalls(db, { companyId: opts.companyId, issueId: target.blockerId }, 1, false);
  } else if (opts.issueId) {
    // The per-issue sweep checks the issue itself and its own children and
    // blockers, so a stalled dependency that this sweep never visits (for
    // example an unassigned blocker) still reaches the waiting issue.
    const scope = opts.companyId ? [eq(issues.companyId, opts.companyId)] : [];
    const children = await db.select({ id: issues.id }).from(issues).where(and(...scope, eq(issues.parentId, opts.issueId)));
    const blockers = await db.select({ id: issueRelations.issueId }).from(issueRelations)
      .where(and(eq(issueRelations.type, "blocks"), eq(issueRelations.relatedIssueId, opts.issueId),
        opts.companyId ? eq(issueRelations.companyId, opts.companyId) : undefined));
    stalled = await readStalls(db, { companyId: opts.companyId,
      issueIds: [...new Set([opts.issueId, ...children.map(row => row.id), ...blockers.map(row => row.id)])] }, maxStalls);
    stalled = [...stalled, ...await readCancelledBlockers(db, { companyId: opts.companyId, issueIds: [...new Set([opts.issueId, ...blockers.map(row => row.id)])] }, maxStalls)];
  } else {
    const cursorKey = opts.companyId ?? "*";
    stalled = await readStalls(db, { companyId: opts.companyId, afterActionId: companyCursors.get(cursorKey) ?? null }, maxStalls);
    if (stalled.length >= maxStalls) {
      companyCursors.set(cursorKey, stalled.at(-1)!.actionId);
      retryAt(Date.now());
    } else companyCursors.delete(cursorKey);
    const cancelled = await readCancelledBlockers(db, { companyId: opts.companyId, afterIssueId: cancelledBlockerCursors.get(cursorKey) ?? null }, maxStalls);
    if (cancelled.length >= maxStalls) {
      cancelledBlockerCursors.set(cursorKey, cancelled.at(-1)!.issueId);
      retryAt(Date.now());
    } else cancelledBlockerCursors.delete(cursorKey);
    stalled = [...stalled, ...cancelled];
  }
  const access = authorizationService(db);
  const agentAcceptsWakes = new Map<string, boolean>();
  const acceptsWakes = async (agentId: string) => {
    if (!agentAcceptsWakes.has(agentId)) {
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      agentAcceptsWakes.set(agentId, Boolean(agent) && !NON_INVOKABLE_AGENT_STATUSES.includes(agent!.status)
        && parseHeartbeatPolicy(agent!).wakeOnDemand);
    }
    return agentAcceptsWakes.get(agentId)!;
  };
  // A targeted gate release may scan several waiters (for example one workspace),
  // so check invokability per agent.
  const gateInvokable = new Map<string, boolean>();
  const gateAgentCanWake = async (agentId: string) => {
    if (!gateInvokable.has(agentId)) {
      const [agent] = await db.select().from(agents).where(and(eq(agents.id, agentId), eq(agents.companyId, opts.companyId!)));
      gateInvokable.set(agentId, !!agent && parseHeartbeatPolicy(agent).wakeOnDemand && (await evaluateAgentInvokabilityFromDb(db, agent)).invokable);
    }
    return gateInvokable.get(agentId)!;
  };

  const quiet = await quietStalls(db, stalled);
  for (const stall of stalled) {
    result.stalls += 1;
    if (quiet.has(stall.issueId)) {
      result.deferred += 1;
      retryAt(Date.now() + REFUSED_WAKE_RETRY_MS);
      continue;
    }
    const cursorKey = `${stall.issueId}:${stall.actionId}:${target ? `gate:${target.waiterId}` : opts.issueId ?? "*"}`;
    let after = waiterCursors.get(cursorKey) ?? null;
    let scanned = 0;
    for (;;) {
      const page = stallWaiterPageStatement(db, {
        stall, after, onlyIssueId:
          // A waiter's own sweep wakes only that waiter for its children and
          // blockers; the stalled issue's own pass covers all of its waiters.
          target ? target.waiterId : opts.issueId && stall.issueId !== opts.issueId ? opts.issueId : null,
      });
      const maker = stall.ownerType === "agent" && stall.status === "active";
      const waiters = maker ? await makerWaiter(db, stall) : await page.statement.execute(page.values);
      for (const waiter of waiters) {
        if (target && ("agentId" in target.gate ? target.gate.agentId !== waiter.assigneeAgentId
          : target.gate.workspaceId !== waiter.executionWorkspaceId)) continue;
        const idempotencyKey = issueBlockerStalledWakeKey({ waiterIssueId: waiter.id, stalledIssueId: stall.issueId, recoveryActionId: stall.actionId });
        // (company_id, payload->>'issueId') is indexed; the key narrows to this stall.
        // A delivered or pending wake ends it. A refused one (wake-on-demand off,
        // agent paused) is retried once the refusal is old, so re-enabling wakes
        // still delivers the stall. Failed runs carrying this stall (the keyed
        // wake's run, or a resource-wait retry that keeps its context) are
        // retried after a doubling wait, and not after MAX_FAILED_STALL_DELIVERIES.
        const [prior] = await db.select({
          delivered: sql<boolean>`coalesce(bool_or(${inArray(agentWakeupRequests.status, DELIVERED_OR_PENDING_WAKE_STATUSES)}), false)`,
          lastRequestedAt: sql<string | null>`max(${agentWakeupRequests.requestedAt})::text`,
        }).from(agentWakeupRequests)
          .where(and(eq(agentWakeupRequests.companyId, stall.companyId),
            sql`${agentWakeupRequests.payload}->>'issueId' = ${waiter.id}`,
            or(eq(agentWakeupRequests.idempotencyKey, idempotencyKey), stall.cancelledAt ? and( // Fork
              sql`${agentWakeupRequests.payload}->>'stalledIssueId' = ${stall.issueId}`,
              sql`${cancellationTimeOfRequest} = ${stall.cancelledAt}`) : undefined)));
        if (prior?.delivered) { result.alreadyWoken += 1; continue; }
        // Fork: a cancellation can have been told under an earlier version of the cancelled task.
        const carriesStall = stall.cancelledAt
          ? sql`${heartbeatRuns.contextSnapshot}#>>'{blockerStall,recoveryAction,id}' in (select ${stall.actionId}::text union ${toldAs(stall.companyId, waiter.id, stall.issueId, stall.cancelledAt)})`
          : sql`${heartbeatRuns.contextSnapshot}#>>'{blockerStall,recoveryAction,id}' = ${stall.actionId}`;
        const [failed] = await db.select({
          runs: sql<number>`count(*)::int`,
          lastAt: sql<string | null>`max(coalesce(${heartbeatRuns.finishedAt}, ${heartbeatRuns.createdAt}))`,
        }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, stall.companyId), eq(heartbeatRuns.status, "failed"),
            sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${waiter.id}`,
            sql`${heartbeatRuns.contextSnapshot}#>>'{blockerStall,stalledIssueId}' = ${stall.issueId}`,
            carriesStall));
        const failedRuns = Number(failed?.runs ?? 0);
        if (failedRuns >= MAX_FAILED_STALL_DELIVERIES) {
          if (maker) await recheckRefusedAssignment(db, { companyId: stall.companyId, sourceIssueId: stall.issueId,
            id: stall.actionId, cause: stall.cause, ownerType: stall.ownerType }, "exhausted");
          else result.alreadyWoken += 1;
          continue;
        }
        const lastAttemptAt = Math.max(prior?.lastRequestedAt ? new Date(prior.lastRequestedAt).getTime() : 0,
          failed?.lastAt ? new Date(failed.lastAt).getTime() : 0);
        if (lastAttemptAt > 0) {
          const dueAt = lastAttemptAt + REFUSED_WAKE_RETRY_MS * 2 ** Math.max(0, failedRuns - 1);
          // Absence of a failed run does not prove refusal: a timeout or a
          // person's Stop also leaves no failed run. Only a matching skipped
          // agent request that never started can use an early agent release,
          // and only when the agent can take wakes now: a broken reporting
          // chain keeps its backoff instead of skipping again on every release.
          let refused = false;
          if (dueAt > Date.now() && !failedRuns && target && "agentId" in target.gate) {
            const [last] = await db.select({ status: agentWakeupRequests.status, reason: agentWakeupRequests.reason,
              runId: agentWakeupRequests.runId, agentId: agentWakeupRequests.agentId }).from(agentWakeupRequests).where(and(
              eq(agentWakeupRequests.companyId, stall.companyId), eq(agentWakeupRequests.idempotencyKey, idempotencyKey),
              sql`${agentWakeupRequests.payload}->>'issueId' = ${waiter.id}`,
            )).orderBy(desc(agentWakeupRequests.requestedAt), desc(agentWakeupRequests.id)).limit(1);
            refused = last?.agentId === target.gate.agentId && last.status === "skipped" && last.runId === null &&
              (last.reason === "agent.not_invokable" || last.reason === "heartbeat.wakeOnDemand.disabled") &&
              await gateAgentCanWake(target.gate.agentId);
          }
          if (dueAt > Date.now() && !refused) {
            result.alreadyWoken += 1;
            retryAt(dueAt);
            continue;
          }
        }
        // A resource wait cancels the stall wake's run and schedules a retry
        // with no idempotency key; the retry keeps the stall in its context.
        const [carried] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, stall.companyId), eq(heartbeatRuns.agentId, waiter.assigneeAgentId!),
            inArray(heartbeatRuns.status, DELIVERING_RUN_STATUSES),
            sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${waiter.id}`,
            sql`${heartbeatRuns.contextSnapshot}#>>'{blockerStall,stalledIssueId}' = ${stall.issueId}`,
            carriesStall)).limit(1);
        if (carried) { result.alreadyWoken += 1; continue; }
        if (await waiterWorkspaceRefusesStart(db, stall.companyId, waiter)) {
          result.deferred += 1;
          retryAt(Date.now() + HELD_WORKSPACE_RECHECK_MS);
          continue;
        }
        if (!(await acceptsWakes(waiter.assigneeAgentId!))) {
          result.deferred += 1;
          retryAt(Date.now() + REFUSED_WAKE_RETRY_MS);
          continue;
        }
        // A targeted release is not a new refusal: when the reporting chain
        // cannot run, defer before admission so no refusal is saved for it.
        if (target && !(await gateAgentCanWake(waiter.assigneeAgentId!))) {
          result.deferred += 1;
          retryAt(Date.now() + REFUSED_WAKE_RETRY_MS);
          continue;
        }
        // Fork: a person's hold, card or approval on the waiter comes first. The cancellation is told once it is settled.
        if (stall.cancelledAt && await waiterHasPersonHold(db, stall.companyId, waiter.id)) {
          result.deferred += 1;
          retryAt(Date.now() + HELD_WORKSPACE_RECHECK_MS);
          continue;
        }
        // A private stalled issue's details never reach an agent that cannot read it.
        const readable = await mayReadStall(access, waiter.assigneeAgentId!, waiter.responsibleUserId, stall);
        if (maker && !readable) { result.failed += 1; continue; } // Revalidate the maker on the next recovery pass.
        // A reader of the origin run need not be able to read the refused task.
        const context = maker ? { stalledIssueId: stall.issueId, recoveryAction: { id: stall.actionId } }
          // Fork: the card is looked up when the wake is handed over (currentBlockerStall), not here.
          : stallNotice(stall, waiter.relation, null, readable);
        try {
          const wake = await enqueueWakeup(waiter.assigneeAgentId!, {
            source: "automation", triggerDetail: "system", reason: ISSUE_BLOCKER_STALLED_WAKE_REASON,
            payload: maker ? { issueId: waiter.id, stalledIssueId: stall.issueId, recoveryActionId: stall.actionId }
              : { issueId: waiter.id, ...context }, idempotencyKey,
            requestedByActorType: "system", requestedByActorId: stall.cancelledAt ? BLOCKER_CANCELLED_WAKE_ACTOR : "issue-blocker-stall",
            contextSnapshot: { issueId: waiter.id, taskId: waiter.id, wakeReason: ISSUE_BLOCKER_STALLED_WAKE_REASON,
              // A top-level recoveryActionId would ask the maker to take over the refused task.
              source: stall.cancelledAt ? BLOCKER_CANCELLED_WAKE_SOURCE : "issue.blocker_stalled", blockerStall: context },
            // One stall per run: coalescing would keep only the last blockerStall
            // context while marking every merged stall as delivered.
            allowRunCoalescing: false,
            issueStateGuard: { statuses: WAKEABLE_WAITER_STATUSES, assigneeAgentId: waiter.assigneeAgentId! },
          });
          // Null is a normal deferral (for example wake-on-demand disabled): no
          // wake row exists yet, so a later sweep tries again.
          if (!wake) { result.deferred += 1; continue; }
          await logActivity(db, {
            companyId: stall.companyId, actorType: "system", actorId: stall.cancelledAt ? "issue-blocker-cancelled" : "issue-blocker-stall",
            action: stall.cancelledAt ? "issue.blocker_cancelled_wake" : "issue.blocker_stalled_wake", entityType: "issue", entityId: waiter.id,
            agentId: waiter.assigneeAgentId, issueId: waiter.id,
            details: maker ? { stalledIssueId: stall.issueId, recoveryActionId: stall.actionId }
              : { stalledIssueId: stall.issueId, stalledIssueIdentifier: readable ? stall.identifier : null,
              relation: waiter.relation, recoveryActionId: stall.actionId,
              recoveryActionKind: readable ? stall.kind : null, recoveryActionStatus: stall.status, detailsWithheld: !readable },
          });
          result.woken += 1;
        } catch (error) {
          // A save of the skipped request is a known refusal, not a failed
          // enqueue. Compare database timestamps, not the worker's clock. Use
          // the receipt id admission carried out of its own save, so a newer
          // refusal for the same waiter cannot set this attempt's backoff.
          const details = error && typeof error === "object" && "details" in error ? error.details : null;
          const refusalRequestId = details && typeof details === "object" && !Array.isArray(details)
            && typeof (details as Record<string, unknown>).requestId === "string"
            ? (details as Record<string, unknown>).requestId as string : null;
          const [savedSkip] = await db.select({ requestedAt: agentWakeupRequests.requestedAt }).from(agentWakeupRequests)
            .where(and(eq(agentWakeupRequests.companyId, stall.companyId),
              eq(agentWakeupRequests.agentId, waiter.assigneeAgentId!), eq(agentWakeupRequests.status, "skipped"),
              eq(agentWakeupRequests.idempotencyKey, idempotencyKey),
              sql`${agentWakeupRequests.payload}->>'issueId' = ${waiter.id}`,
              isNull(agentWakeupRequests.runId),
              // Keep the exact receipt predicate: without an id, never attribute
              // another skipped request to this failed enqueue.
              refusalRequestId ? eq(agentWakeupRequests.id, refusalRequestId) : sql`false`,
              prior?.lastRequestedAt
                ? sql`${agentWakeupRequests.requestedAt} > ${prior.lastRequestedAt}::timestamptz` : undefined))
            .orderBy(desc(agentWakeupRequests.requestedAt)).limit(1);
          if (savedSkip) {
            result.deferred += 1;
            retryAt(savedSkip.requestedAt.getTime() + REFUSED_WAKE_RETRY_MS);
            continue;
          }
          // The next sweep retries: no wake row with this key exists yet.
          result.failed += 1;
        }
      }
      scanned += waiters.length;
      if (waiters.length < MAX_WAITERS_PER_STALL) { waiterCursors.delete(cursorKey); break; }
      after = waiters.at(-1)!.id;
      // Skipped waiters (agents taking no wakes) never pin later ones: the next pass resumes here.
      if (scanned >= MAX_WAITERS_SCANNED_PER_STALL) { waiterCursors.set(cursorKey, after); retryAt(Date.now()); break; }
    }
  }
  return result;
}

/**
 * Whether a wake's `issue_blocker_stalled` context is real, so it may run past
 * the waiter's unresolved blockers. The reason string alone is not trusted:
 * the wake must come from the system, name a recovery action that is the
 * stalled issue's current stall, and that issue must be a child or blocker of
 * the waking issue. A refused assignment instead requires its maker's own
 * recorded issue and current assignee. Otherwise use the normal dependency gate.
 */
export async function verifyBlockerStallWake(db: Db, input: {
  companyId: string;
  issueId: string;
  contextSnapshot: Record<string, unknown> | null | undefined;
  requestedByActorType: string | null | undefined;
}): Promise<boolean> {
  const context = input.contextSnapshot;
  // A resource wait (AI connection busy, workspace busy) replaces the run with
  // a server-created retry that keeps the context but not the wake reason or
  // request. It carries the stall that admitted the original run.
  const serverRetry = typeof context?.retryOfRunId === "string" && context.retryOfRunId.length > 0;
  if (!context || (context.wakeReason !== ISSUE_BLOCKER_STALLED_WAKE_REASON && !serverRetry)) return false;
  if (!serverRetry && input.requestedByActorType !== "system") return false;
  const stall = context.blockerStall as Partial<IssueBlockerStalledWakeContext> | undefined;
  const stalledIssueId = typeof stall?.stalledIssueId === "string" ? stall.stalledIssueId : null;
  // Fork: admit a cancellation wake past the dependency gate only while it is still current and unheld.
  if (stall?.cancelledBlocker) {
    if (!stalledIssueId || stalledIssueId === input.issueId) return false;
    const [blocker] = await db.select({ companyId: issues.companyId, id: issues.id, status: issues.status, cancelledAt: issues.cancelledAt,
      statusVersion: issues.statusVersion }).from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, stalledIssueId)));
    if (!await tellsCancellation(db, stall, blocker, input.issueId)) return false;
    const [edge] = await db.select({ id: issueRelations.id }).from(issueRelations)
      .where(and(eq(issueRelations.companyId, input.companyId), eq(issueRelations.type, "blocks"),
        eq(issueRelations.issueId, stalledIssueId), eq(issueRelations.relatedIssueId, input.issueId))).limit(1);
    if (!edge) return false;
    return !(await waiterHasPersonHold(db, input.companyId, input.issueId));
  }
  const actionId = typeof stall?.recoveryAction?.id === "string" ? stall.recoveryAction.id : null;
  if (!stalledIssueId || !actionId || stalledIssueId === input.issueId) return false;
  const [current] = await readStalls(db, { companyId: input.companyId, issueIds: [stalledIssueId] }, 1);
  if (!current || current.actionId !== actionId) return false;
  if (current.ownerType === "agent" && current.status === "active") {
    return Boolean(await currentMakerStall(db, current, input.issueId, current.ownerAgentId));
  }
  if (current.parentId === input.issueId) return true;
  const [edge] = await db.select({ id: issueRelations.id }).from(issueRelations)
    .where(and(eq(issueRelations.companyId, input.companyId), eq(issueRelations.type, "blocks"),
      eq(issueRelations.issueId, stalledIssueId), eq(issueRelations.relatedIssueId, input.issueId))).limit(1);
  return Boolean(edge);
}
