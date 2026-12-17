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
 * (wake-on-demand off, agent paused) is retried after ten minutes. A stall whose
 * runs failed (the keyed wake's run or a resource-wait retry carrying it) is
 * retried with a doubling wait and given up after MAX_FAILED_STALL_DELIVERIES
 * failed runs; the stall stays listed on the waiter's page. A waiter whose last
 * run failed setup on its bound remote workspace's hold is not woken again while
 * reservation would still refuse that hold (remoteWorkspaceHoldRefusesStart):
 * its run could only fail the same way. It is woken once the hold settles.
 */
import { and, desc, eq, gt, inArray, isNull, ne, notInArray, or, sql, type Placeholder } from "drizzle-orm";
import { activityLog, agents, agentWakeupRequests, executionWorkspaces, heartbeatRuns, issueAccessGrants, issueRecoveryActions,
  issueRelations, issues,
  userCompanyPreferences, type Db } from "@paperclipai/db";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON, readRemoteWorkspaceAuthority, type IssueBlockerStalledWakeContext,
  type IssueBlockerStallRelation } from "@paperclipai/shared";
import { logActivity } from "../activity-log.js";
import { parseHeartbeatPolicy } from "../heartbeat/timer-policy.js";
import { authorizationService } from "../authorization.js";
import { preparedStatements } from "../prepared-statements.js";
import { RECOVERY_ORIGIN_KINDS } from "./origins.js";
import { isUniqueViolation } from "../../db-errors.js";
import { HttpError } from "../../errors.js";
import { logger } from "../../middleware/logger.js";
import { PERSONAL_DASHBOARD_CONVERSATION_KINDS } from "../responsibility-privacy.js";
import { readRemoteWorkspaceWriterHold, REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE,
  remoteWorkspaceHoldRefusesStart } from "../remote-workspace-writer-hold.js";

const TERMINAL_ISSUE_STATUSES = ["done", "cancelled"];
/** Waiters that may be woken: not finished, and not parked in the backlog by the board. */
const WAKEABLE_WAITER_STATUSES = ["todo", "in_progress", "in_review", "blocked"];
const MAX_STALLS_PER_PASS = 200;
/** A wake row with one of these statuses was delivered or is still pending. */
const DELIVERED_OR_PENDING_WAKE_STATUSES = ["queued", "deferred_issue_execution", "claimed", "coalesced", "completed"];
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
/** Ancestors checked before a stalled issue's recovery task is handed to an agent. */
const BLOCKER_STALL_MAX_ANCESTORS = 50;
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

/**
 * Recovery-action rows that keep a company in the recovery-action sweep: open
 * actions, and a board action resolved as "blocked" on an issue that is still
 * blocked (a stall with no open action left). Without the second case, an
 * unassigned stalled blocker with a todo waiter is visited by no sweep.
 */
export function recoveryActionSweepCondition() {
  return or(
    inArray(issueRecoveryActions.status, ["active", "escalated"]),
    and(eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
      eq(issueRecoveryActions.ownerType, "board"),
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
async function readStalls(db: Db, filter: StallFilter, limit = MAX_STALLS_PER_PASS) {
  if (filter.issueIds && filter.issueIds.length === 0) return [];
  return db.select({
    actionId: issueRecoveryActions.id, companyId: issueRecoveryActions.companyId,
    kind: issueRecoveryActions.kind, cause: issueRecoveryActions.cause, status: issueRecoveryActions.status,
    ownerType: issueRecoveryActions.ownerType, nextAction: issueRecoveryActions.nextAction,
    issueId: issues.id, identifier: issues.identifier, title: issues.title, issueStatus: issues.status, parentId: issues.parentId,
    projectId: issues.projectId, assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId,
  }).from(issueRecoveryActions)
    .innerJoin(issues, and(eq(issues.id, issueRecoveryActions.sourceIssueId), eq(issues.companyId, issueRecoveryActions.companyId)))
    .where(and(
      filter.companyId ? eq(issueRecoveryActions.companyId, filter.companyId) : undefined,
      filter.issueId ? eq(issueRecoveryActions.sourceIssueId, filter.issueId) : undefined,
      filter.issueIds ? inArray(issueRecoveryActions.sourceIssueId, [...filter.issueIds]) : undefined,
      filter.afterActionId ? gt(issueRecoveryActions.id, filter.afterActionId) : undefined,
      notInArray(issues.status, TERMINAL_ISSUE_STATUSES),
      or(
        and(inArray(issueRecoveryActions.status, ["active", "escalated"]),
          or(eq(issueRecoveryActions.ownerType, "board"), eq(issueRecoveryActions.status, "escalated"))),
        and(eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
          eq(issueRecoveryActions.ownerType, "board"), eq(issues.status, "blocked")),
      ),
      // Only the issue's latest action describes its current state.
      sql`not exists (select 1 from ${issueRecoveryActions} newer
        where newer.company_id = ${issueRecoveryActions.companyId}
          and newer.source_issue_id = ${issueRecoveryActions.sourceIssueId}
          and newer.created_at > ${issueRecoveryActions.createdAt})`,
    ))
    .orderBy(issueRecoveryActions.id)
    .limit(limit);
}

type StallRow = Awaited<ReturnType<typeof readStalls>>[number];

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
    relation: sql<"child" | "blocker">`case when ${issues.id} = ${bind.parentId} then 'child' else 'blocker' end` })
    .from(issues)
    .where(and(
      eq(issues.companyId, bind.companyId),
      ne(issues.id, bind.stalledIssueId),
      inArray(issues.status, WAKEABLE_WAITER_STATUSES),
      isNull(issues.hiddenAt),
      sql`${issues.assigneeAgentId} is not null`,
      bind.onlyIssueId !== undefined ? eq(issues.id, bind.onlyIssueId) : undefined,
      bind.after !== undefined ? gt(issues.id, bind.after) : undefined,
      sql`not exists (select 1 from ${agentWakeupRequests} w where w.company_id = ${bind.companyId}
            and w.idempotency_key = 'issue_blocker_stalled:' || ${issues.id}::text || ${bind.wakeKeySuffix}
            and w.status in (${sql.join(DELIVERED_OR_PENDING_WAKE_STATUSES.map(status => sql`${status}`), sql`, `)}))`,
      or(
        bind.hasParent ? eq(issues.id, bind.parentId as Bound<string>) : sql`false`,
        sql`exists (select 1 from ${issueRelations} r where r.company_id = ${bind.companyId}
              and r.type = 'blocks' and r.issue_id = ${bind.stalledIssueId} and r.related_issue_id = ${issues.id})`,
      ),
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

/** What a waiter's agent may see of a stalled issue it cannot read: that it is stalled, nothing more. */
function redactedStallContext(stall: StallRow, relation: IssueBlockerStallRelation): IssueBlockerStalledWakeContext {
  return {
    stalledIssueId: stall.issueId, stalledIssueIdentifier: null, stalledIssueTitle: "A task you cannot read",
    stalledIssueStatus: stall.issueStatus, relation,
    recoveryAction: { id: stall.actionId, kind: "", cause: "", status: stall.status, ownerType: stall.ownerType,
      nextAction: "Ask a user to act on it; its details are not available to you." },
  };
}

function stallContext(stall: StallRow, relation: IssueBlockerStallRelation): IssueBlockerStalledWakeContext {
  return {
    stalledIssueId: stall.issueId,
    stalledIssueIdentifier: stall.identifier,
    stalledIssueTitle: stall.title,
    stalledIssueStatus: stall.issueStatus,
    relation,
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
  const stalls = await readStalls(db, { companyId: input.companyId, issueIds: [...new Set([...childIds, ...blockers.map(row => row.id)])] }, 50);
  return stalls.map(stall => stallContext(stall, childIds.has(stall.issueId) ? "child" : "blocker"));
}

/** Origin of the recovery task a stall nobody waits on is handed to. */
export const STALL_OWNER_CHAIN_ORIGIN_FINGERPRINT_PREFIX = "issue_blocker_stalled_owner_chain";
const RECOVERY_TASK_ORIGIN_KINDS: readonly string[] = Object.values(RECOVERY_ORIGIN_KINDS);

/** Whether any open, agent-assigned issue waits on the stalled one (its parent, or an issue it blocks). */
async function stallHasAgentWaiter(db: Db, stall: StallRow) {
  const [waiter] = await db.select({ id: issues.id }).from(issues).where(and(
    eq(issues.companyId, stall.companyId), ne(issues.id, stall.issueId),
    inArray(issues.status, WAKEABLE_WAITER_STATUSES), isNull(issues.hiddenAt),
    sql`${issues.assigneeAgentId} is not null`,
    or(
      stall.parentId ? eq(issues.id, stall.parentId) : sql`false`,
      sql`exists (select 1 from ${issueRelations} r where r.company_id = ${stall.companyId}
            and r.type = 'blocks' and r.issue_id = ${stall.issueId} and r.related_issue_id = ${issues.id})`,
    ),
  )).limit(1);
  return Boolean(waiter);
}

/** The task the owner-chain walk picks an agent for. */
export type OwnerChainIssue = {
  companyId: string; issueId: string; parentId: string | null; assigneeAgentId: string | null; createdByAgentId: string | null;
};

/**
 * The agent a stall nobody waits on goes to, in the company's own recovery-owner
 * order: the stuck assignee's managers (nearest first), then the managers of the
 * agent that created the task, then the company's top agents. Never the stuck
 * assignee, never an agent that takes no wakes, and never a person's own
 * assistant: a person's primary agent, or the agent of an open personal
 * dashboard conversation. Background recovery stays out of those conversations.
 * An agent that merely has a chat with a person is not skipped. Only an agent
 * that may read the stalled task is chosen; when none may, nobody is.
 */
export async function ownerChainAgent(db: Db, stall: OwnerChainIssue,
  acceptsWakes: (agentId: string) => Promise<boolean>, canRead: (agentId: string) => Promise<boolean>) {
  const createdByAgentId = stall.createdByAgentId;
  const companyAgents = await db.select({ id: agents.id, reportsTo: agents.reportsTo, createdAt: agents.createdAt,
    permissions: agents.permissions }).from(agents).where(eq(agents.companyId, stall.companyId));
  // An agent whose interaction policy refuses assignments from agents (agent-interaction-policy.ts) is never chosen,
  // so an agent's create of the task cannot be refused.
  const refusesAssignments = new Set(companyAgents.filter((agent) => {
    const interactions = (agent.permissions as Record<string, unknown> | null)?.interactions;
    return Boolean(interactions) && typeof interactions === "object"
      && (interactions as Record<string, unknown>).canReceiveAssignmentsFromAgents === false;
  }).map((agent) => agent.id));
  const byId = new Map(companyAgents.map((agent) => [agent.id, agent]));
  const primaryAgents = await db.select({ agentId: userCompanyPreferences.primaryAgentId }).from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, stall.companyId), sql`${userCompanyPreferences.primaryAgentId} is not null`));
  const dashboardAgents = await db.selectDistinct({ agentId: issues.assigneeAgentId }).from(issues).where(and(
    eq(issues.companyId, stall.companyId), inArray(issues.originKind, [...PERSONAL_DASHBOARD_CONVERSATION_KINDS]),
    sql`${issues.assigneeAgentId} is not null`, notInArray(issues.status, TERMINAL_ISSUE_STATUSES), isNull(issues.hiddenAt),
    // The conversation belongs to a person (responsibility-privacy.ts dashboardConversationReadable).
    sql`(case when ${issues.originKind} = 'responsibility_dashboard' then ${issues.originId} else ${issues.responsibleUserId} end) is not null`,
  ));
  const personalAssistants = new Set([...primaryAgents, ...dashboardAgents].map((row) => row.agentId));
  const order: string[] = [];
  const chainOf = (startAgentId: string | null) => {
    const seen = new Set<string>();
    let current = startAgentId ? byId.get(startAgentId) : undefined;
    while (current?.reportsTo && !seen.has(current.reportsTo)) {
      seen.add(current.reportsTo);
      const manager = byId.get(current.reportsTo);
      if (!manager) break;
      order.push(manager.id);
      current = manager;
    }
  };
  chainOf(stall.assigneeAgentId);
  chainOf(createdByAgentId);
  for (const root of companyAgents.filter((agent) => !agent.reportsTo)
    .sort((left, right) => left.createdAt.getTime() - right.createdAt.getTime() || left.id.localeCompare(right.id))) {
    order.push(root.id);
  }
  for (const agentId of new Set(order)) {
    if (agentId === stall.assigneeAgentId || personalAssistants.has(agentId) || refusesAssignments.has(agentId)) continue;
    // A private task (or a person's conversation) never reaches an agent that may not read it.
    if (await acceptsWakes(agentId) && await canRead(agentId)) return agentId;
  }
  return null;
}

/** Failed or refused deliveries of one hand-off before it is no longer retried; each waits twice as long. */
const MAX_OWNER_CHAIN_DELIVERIES = MAX_FAILED_STALL_DELIVERIES;
const OWNER_CHAIN_REFUSED_ACTION = "issue.blocker_stalled_owner_chain_wake_refused";

/**
 * Hand a spent recovery that nobody waits on to an agent in the owner chain, once
 * per stall. The recovery task is DETACHED from the stalled task (no parent: its
 * agent sees no ancestor) and NEUTRAL (no title, identifier or recovery details of
 * the stalled task, only its id), so the agent opens the stalled task by id and
 * the normal read check decides. It is a PRIVACY CHILD of the stalled task, so the
 * read check hides it, live, from everyone who may not read a source made private
 * later, and it leaves its agent once the agent may no longer read the source. It
 * has no responsible person, so its runs act as the agent alone.
 *
 * The product's own routable block (the agent as the stalled task's unblock owner,
 * with an issue_unblock_requested wake) cannot carry this hand-off: the spent
 * restore's execution blocker parks every wake scoped to the stalled task
 * (execution_reconciliation_required), and a wake with no task is refused for
 * Runner agents. So the agent is woken on a task of its own.
 */
/**
 * Whether the stalled task and every task above it are open to the whole company. The walk follows both
 * links up (the structural parent and the privacy parent) and reads each task's own flag AND the actual
 * visibility of its project and channel, since a channel made private later and the channel moves of a
 * hand-off or claim release leave a task's flag open. A recovery task is an open row that points at its
 * source, so it is opened only for a source that nothing above it makes private.
 */
async function stallIsOpenToCompany(db: Db, stall: StallRow) {
  const rows = await db.execute(sql`with recursive above(id, depth) as (
      select ${stall.issueId}::uuid, 0
      union
      select link.id, above.depth + 1 from above
      join issues i on i.id = above.id and i.company_id = ${stall.companyId}
      cross join lateral (values (i.parent_id), (i.privacy_parent_issue_id)) link(id)
      where link.id is not null and above.depth < ${BLOCKER_STALL_MAX_ANCESTORS}
    )
    select count(distinct above.id) filter (where i.visibility = 'private' or p.visibility = 'private'
        or ch.visibility = 'private')::int as closed
    from above
    left join issues i on i.id = above.id and i.company_id = ${stall.companyId}
    left join projects p on p.id = i.project_id and p.company_id = i.company_id
    left join channels ch on ch.id = i.channel_id and ch.company_id = i.company_id`);
  const [row] = rows as unknown as Array<{ closed: number }>;
  return row?.closed === 0;
}

async function handStallToOwnerChain(db: Db, enqueueWakeup: BlockerStallWakeup, stall: StallRow,
  acceptsWakes: (agentId: string) => Promise<boolean>,
  canRead: (agentId: string, onBehalfOfUserId: string | null) => Promise<boolean>) {
  const [stalledIssue] = await db.select({ originKind: issues.originKind, createdByAgentId: issues.createdByAgentId })
    .from(issues)
    .where(and(eq(issues.companyId, stall.companyId), eq(issues.id, stall.issueId)));
  if (!stalledIssue || RECOVERY_TASK_ORIGIN_KINDS.includes(stalledIssue.originKind)) return "skipped" as const;
  const fingerprint = `${STALL_OWNER_CHAIN_ORIGIN_FINGERPRINT_PREFIX}:${stall.actionId}`;
  // An agent that may no longer read the source loses this stall's recovery task: it is closed and unassigned,
  // and the assignment grant a privatized tree gave it is revoked, so the privacy tree hides it from that
  // agent too.
  const [own] = await db.select({ id: issues.id, assigneeAgentId: issues.assigneeAgentId,
    responsibleUserId: issues.responsibleUserId }).from(issues).where(and(eq(issues.companyId, stall.companyId),
    eq(issues.originKind, RECOVERY_ORIGIN_KINDS.stalledOwnerChainRecovery), eq(issues.privacyParentIssueId, stall.issueId),
    eq(issues.originFingerprint, fingerprint), notInArray(issues.status, TERMINAL_ISSUE_STATUSES))).limit(1);
  if (own?.assigneeAgentId && !(await canRead(own.assigneeAgentId, own.responsibleUserId))) {
    const now = new Date();
    await db.update(issues).set({ status: "cancelled", cancelledAt: now, assigneeAgentId: null, updatedAt: now })
      .where(and(eq(issues.companyId, stall.companyId), eq(issues.id, own.id)));
    await db.update(issueAccessGrants).set({ revokedAt: now }).where(and(eq(issueAccessGrants.issueId, own.id),
      eq(issueAccessGrants.subjectType, "agent"), eq(issueAccessGrants.subjectId, own.assigneeAgentId),
      isNull(issueAccessGrants.revokedAt)));
    await logActivity(db, {
      companyId: stall.companyId, actorType: "system", actorId: "issue-blocker-stall",
      action: "issue.blocker_stalled_owner_chain_task_withdrawn", entityType: "issue", entityId: own.id,
      agentId: own.assigneeAgentId, issueId: own.id, details: { recoveryActionId: stall.actionId },
    });
    return "withdrawn" as const;
  }
  if (await stallHasAgentWaiter(db, stall)) return "skipped" as const;
  if (!(await stallIsOpenToCompany(db, stall))) return "skipped" as const;
  // One open recovery task per stalled task: the issue monitor's (by origin) or an owner-chain one (under it for
  // privacy). An open one, from an earlier stall or the monitor, already holds it; only this stall's own task is
  // woken. A closed one for this very stall means it was handed over once already.
  const openRecoveryTask = (read: Db) => read.select({ id: issues.id, assigneeAgentId: issues.assigneeAgentId,
    status: issues.status, originFingerprint: issues.originFingerprint, responsibleUserId: issues.responsibleUserId })
    .from(issues).where(and(eq(issues.companyId, stall.companyId), or(
      and(eq(issues.originKind, RECOVERY_ORIGIN_KINDS.strandedIssueRecovery), eq(issues.originId, stall.issueId)),
      and(eq(issues.originKind, RECOVERY_ORIGIN_KINDS.stalledOwnerChainRecovery), eq(issues.privacyParentIssueId, stall.issueId))),
    isNull(issues.hiddenAt), notInArray(issues.status, TERMINAL_ISSUE_STATUSES))).limit(1);
  const [open] = await openRecoveryTask(db);
  if (open && open.originFingerprint !== fingerprint) return "already" as const;
  let task: { id: string; assigneeAgentId: string | null; status: string; responsibleUserId: string | null } | undefined = open;
  if (!task) {
    const [handed] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, stall.companyId),
      eq(issues.originKind, RECOVERY_ORIGIN_KINDS.stalledOwnerChainRecovery), eq(issues.privacyParentIssueId, stall.issueId),
      eq(issues.originFingerprint, fingerprint))).limit(1);
    if (handed) return "already" as const;
    const ownerAgentId = await ownerChainAgent(db, { companyId: stall.companyId, issueId: stall.issueId,
      parentId: stall.parentId, assigneeAgentId: stall.assigneeAgentId, createdByAgentId: stalledIssue.createdByAgentId },
      acceptsWakes, (agentId) => canRead(agentId, null));
    if (!ownerAgentId) return "no_owner" as const;
    const { issueService } = await import("../issues.js");
    // The task holds no id of its source: the source is its privacy parent, set in the same insert, and the read
    // check shows the task only to those who may read the source (authorization.ts issuePrivacyCondition).
    task = await db.transaction(async (tx) => {
      // Two passes or servers check and create under one lock per stalled task.
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`owner-chain-recovery:${stall.companyId}:${stall.issueId}`}, 0))`);
      if ((await openRecoveryTask(tx as unknown as Db)).length) return undefined;
      return issueService(db).create(stall.companyId, {
        title: "Recover a stalled task",
        description: [
          "A blocked task has a spent saved-work recovery, and no agent waits on it.",
          "It is this task's privacy parent: open it from this task.",
          "If you can read it, release it (Retry, or a restore with a board user's Retry grant), reassign it, or raise it to your own manager.",
          "If you cannot read it, close this task. Ask a person only for a call that only they can make.",
        ].join("\n"),
        status: "todo",
        priority: "high",
        assigneeAgentId: ownerAgentId,
        originKind: RECOVERY_ORIGIN_KINDS.stalledOwnerChainRecovery,
        privacyParentIssueId: stall.issueId,
        originFingerprint: fingerprint,
      }, tx);
    });
    // Another pass or server opened the stalled task's recovery task first.
    if (!task) return "already" as const;
    await logActivity(db, {
      companyId: stall.companyId, actorType: "system", actorId: "issue-blocker-stall",
      action: "issue.blocker_stalled_owner_chain_task", entityType: "issue", entityId: stall.issueId,
      agentId: ownerAgentId, issueId: stall.issueId,
      details: { relation: "owner_chain", recoveryActionId: stall.actionId, recoveryIssueId: task!.id, ownerAgentId },
    });
  }
  if (!task?.assigneeAgentId || TERMINAL_ISSUE_STATUSES.includes(task.status)) return "already" as const;
  // The waiter key form, so the pending-wake unique index (agent_wakeup_requests_issue_blocker_stalled_uq)
  // also keeps two servers from waking the same agent for the same stall.
  const idempotencyKey = issueBlockerStalledWakeKey({ waiterIssueId: task.id, stalledIssueId: stall.issueId,
    recoveryActionId: stall.actionId });
  // As for a waiter: a delivered or pending wake ends it; refused or failed deliveries are
  // retried with a doubling wait and given up after MAX_OWNER_CHAIN_DELIVERIES.
  const [prior] = await db.select({
    delivered: sql<boolean>`coalesce(bool_or(${inArray(agentWakeupRequests.status, DELIVERED_OR_PENDING_WAKE_STATUSES)}), false)`,
    attempts: sql<number>`count(*)::int`,
    lastRequestedAt: sql<string | null>`max(${agentWakeupRequests.requestedAt})`,
  }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, stall.companyId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`, eq(agentWakeupRequests.idempotencyKey, idempotencyKey)));
  if (prior?.delivered) return "already" as const;
  const [refused] = await db.select({ attempts: sql<number>`count(*)::int`,
    at: sql<string | null>`max(${activityLog.createdAt})` }).from(activityLog).where(and(
    eq(activityLog.companyId, stall.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id),
    eq(activityLog.action, OWNER_CHAIN_REFUSED_ACTION), sql`${activityLog.details}->>'idempotencyKey' = ${idempotencyKey}`));
  const attempts = Number(prior?.attempts ?? 0) + Number(refused?.attempts ?? 0);
  if (attempts >= MAX_OWNER_CHAIN_DELIVERIES) return "already" as const;
  const lastAttemptAt = Math.max(prior?.lastRequestedAt ? new Date(prior.lastRequestedAt).getTime() : 0,
    refused?.at ? new Date(refused.at).getTime() : 0);
  if (lastAttemptAt > 0) {
    const dueAt = lastAttemptAt + REFUSED_WAKE_RETRY_MS * 2 ** Math.max(0, attempts - 1);
    if (dueAt > Date.now()) return { deferredUntil: dueAt };
  }
  // A stopped agent is not asked, and access can change after the hand-off: an agent
  // that may no longer read the stalled task (acting for the task's responsible person,
  // if one is set) is not woken.
  if (!(await acceptsWakes(task.assigneeAgentId))) return { deferredUntil: Date.now() + REFUSED_WAKE_RETRY_MS };
  if (!(await canRead(task.assigneeAgentId, task.responsibleUserId))) return { deferredUntil: Date.now() + REFUSED_WAKE_RETRY_MS };
  let wake: unknown;
  try {
    wake = await enqueueWakeup(task.assigneeAgentId, {
      source: "automation", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: task.id, recoveryActionId: stall.actionId },
      idempotencyKey, requestedByActorType: "system", requestedByActorId: "issue-blocker-stall",
      contextSnapshot: { issueId: task.id, taskId: task.id, wakeReason: "issue_assigned",
        source: "issue.blocker_stalled_owner_chain" },
      allowRunCoalescing: false,
      issueStateGuard: { statuses: WAKEABLE_WAITER_STATUSES, assigneeAgentId: task.assigneeAgentId },
    });
  } catch (err) {
    if (isUniqueViolation(err, "agent_wakeup_requests_issue_blocker_stalled_uq")) return "already" as const;
    // A refusal the heartbeat raises (a budget stop, a paused company) is expected; anything
    // else is logged as an error. Either way it is recorded and counted, so it is bounded.
    const refusal = err instanceof HttpError && err.status >= 400 && err.status < 500;
    if (!refusal) logger.error({ err, issueId: task.id, stalledIssueId: stall.issueId }, "owner-chain recovery wake failed");
    await logActivity(db, { companyId: stall.companyId, actorType: "system", actorId: "issue-blocker-stall",
      action: OWNER_CHAIN_REFUSED_ACTION, entityType: "issue", entityId: task.id, agentId: task.assigneeAgentId,
      issueId: task.id, details: { idempotencyKey, recoveryActionId: stall.actionId,
        refusal, error: err instanceof Error ? err.message.slice(0, 200) : "refused" } });
    return { deferredUntil: Date.now() + REFUSED_WAKE_RETRY_MS };
  }
  return wake ? "woken" as const : { deferredUntil: Date.now() + REFUSED_WAKE_RETRY_MS };
}

/**
 * Whether the agent (acting for onBehalfOfUserId, if set) may read the issue and every ancestor, by the same
 * issue:read decision. An agent that holds a task about this issue may see any of them, so it must be allowed all.
 * A missing ancestor, a cycle or more than BLOCKER_STALL_MAX_ANCESTORS levels fail closed.
 */
export async function agentMayReadIssueAndAncestors(db: Db, agentId: string, onBehalfOfUserId: string | null,
  issue: { companyId: string; id: string; projectId: string | null; parentId: string | null;
    assigneeAgentId: string | null; assigneeUserId: string | null; status: string }) {
  const access = authorizationService(db);
  const decide = async (row: typeof issue) => (await access.decide({
    actor: { type: "agent", agentId, companyId: issue.companyId, onBehalfOfUserId },
    action: "issue:read",
    resource: { type: "issue", companyId: issue.companyId, issueId: row.id, projectId: row.projectId,
      parentIssueId: row.parentId, assigneeAgentId: row.assigneeAgentId, assigneeUserId: row.assigneeUserId,
      status: row.status },
  })).allowed;
  if (!(await decide(issue))) return false;
  const seen = new Set<string>([issue.id]);
  let parentId = issue.parentId;
  while (parentId && !seen.has(parentId) && seen.size <= BLOCKER_STALL_MAX_ANCESTORS) {
    seen.add(parentId);
    const [ancestor] = await db.select({ id: issues.id, projectId: issues.projectId, parentId: issues.parentId,
      assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, status: issues.status })
      .from(issues).where(and(eq(issues.companyId, issue.companyId), eq(issues.id, parentId)));
    if (!ancestor || !(await decide({ ...ancestor, companyId: issue.companyId }))) return false;
    parentId = ancestor.parentId;
  }
  return !parentId;
}

/**
 * Close every open owner-chain recovery task whose stall is over by any exit: its source is no longer blocked
 * (released, retried, done), or its source has a newer recovery action than the one it was handed for. Its agent is
 * unassigned. The read check already hides the task from anyone who may not read its source; this keeps no stale
 * task open for those who may.
 */
async function closeEndedOwnerChainTasks(db: Db, companyId: string | null | undefined) {
  await db.execute(sql`update issues r set status = 'cancelled', cancelled_at = now(), assignee_agent_id = null,
      updated_at = now()
    where ${companyId ? sql`r.company_id = ${companyId} and` : sql``}
      r.origin_kind = ${RECOVERY_ORIGIN_KINDS.stalledOwnerChainRecovery} and r.status not in ('done', 'cancelled')
      and not exists (select 1 from issues source
        join lateral (select a.id from issue_recovery_actions a where a.company_id = source.company_id
          and a.source_issue_id = source.id order by a.created_at desc, a.id desc limit 1) latest on true
        where source.company_id = r.company_id and source.id = r.privacy_parent_issue_id and source.status = 'blocked'
          and r.origin_fingerprint = ${`${STALL_OWNER_CHAIN_ORIGIN_FINGERPRINT_PREFIX}:`} || latest.id::text)`);
}

export async function wakeWaitersOfStalledIssues(db: Db, enqueueWakeup: BlockerStallWakeup,
  opts: { companyId?: string | null; issueId?: string | null; maxStalls?: number } = {}) {
  const result = { stalls: 0, woken: 0, alreadyWoken: 0, deferred: 0, failed: 0, ownerChain: 0,
    retryAt: null as number | null };
  if (!opts.issueId) {
    await closeEndedOwnerChainTasks(db, opts.companyId).catch((err: unknown) => {
      logger.warn({ err, companyId: opts.companyId }, "closing ended owner-chain recovery tasks failed; a later pass retries");
    });
  }
  const retryAt = (at: number) => { result.retryAt = result.retryAt === null ? at : Math.min(result.retryAt, at); };
  const maxStalls = opts.maxStalls ?? MAX_STALLS_PER_PASS;
  let stalled: StallRow[];
  if (opts.issueId) {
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
  } else {
    const cursorKey = opts.companyId ?? "*";
    stalled = await readStalls(db, { companyId: opts.companyId, afterActionId: companyCursors.get(cursorKey) ?? null }, maxStalls);
    if (stalled.length >= maxStalls) {
      companyCursors.set(cursorKey, stalled.at(-1)!.actionId);
      retryAt(Date.now());
    } else companyCursors.delete(cursorKey);
  }
  const access = authorizationService(db);
  const agentCanRead = async (agentId: string, onBehalfOfUserId: string | null, stall: StallRow) => (await access.decide({
    actor: { type: "agent", agentId, companyId: stall.companyId, onBehalfOfUserId },
    action: "issue:read",
    resource: { type: "issue", companyId: stall.companyId, issueId: stall.issueId, projectId: stall.projectId,
      parentIssueId: stall.parentId, assigneeAgentId: stall.assigneeAgentId, assigneeUserId: stall.assigneeUserId,
      status: stall.issueStatus },
  })).allowed;
  const agentCanReadStallAndAncestors = (agentId: string, onBehalfOfUserId: string | null, stall: StallRow) =>
    agentMayReadIssueAndAncestors(db, agentId, onBehalfOfUserId, { companyId: stall.companyId, id: stall.issueId,
      projectId: stall.projectId, parentId: stall.parentId, assigneeAgentId: stall.assigneeAgentId,
      assigneeUserId: stall.assigneeUserId, status: stall.issueStatus });
  const agentAcceptsWakes = new Map<string, boolean>();
  const acceptsWakes = async (agentId: string) => {
    if (!agentAcceptsWakes.has(agentId)) {
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      agentAcceptsWakes.set(agentId, Boolean(agent) && !NON_INVOKABLE_AGENT_STATUSES.includes(agent!.status)
        && parseHeartbeatPolicy(agent!).wakeOnDemand);
    }
    return agentAcceptsWakes.get(agentId)!;
  };

  for (const stall of stalled) {
    result.stalls += 1;
    const cursorKey = `${stall.actionId}:${opts.issueId ?? "*"}`;
    let after = waiterCursors.get(cursorKey) ?? null;
    let scanned = 0;
    for (;;) {
      const page = stallWaiterPageStatement(db, {
        stall, after, onlyIssueId:
          // A waiter's own sweep wakes only that waiter for its children and
          // blockers; the stalled issue's own pass covers all of its waiters.
          opts.issueId && stall.issueId !== opts.issueId ? opts.issueId : null,
      });
      const waiters = await page.statement.execute(page.values);
      for (const waiter of waiters) {
        const idempotencyKey = issueBlockerStalledWakeKey({ waiterIssueId: waiter.id, stalledIssueId: stall.issueId, recoveryActionId: stall.actionId });
        // (company_id, payload->>'issueId') is indexed; the key narrows to this stall.
        // A delivered or pending wake ends it. A refused one (wake-on-demand off,
        // agent paused) is retried once the refusal is old, so re-enabling wakes
        // still delivers the stall. Failed runs carrying this stall (the keyed
        // wake's run, or a resource-wait retry that keeps its context) are
        // retried after a doubling wait, and not after MAX_FAILED_STALL_DELIVERIES.
        const [prior] = await db.select({
          delivered: sql<boolean>`coalesce(bool_or(${inArray(agentWakeupRequests.status, DELIVERED_OR_PENDING_WAKE_STATUSES)}), false)`,
          lastRequestedAt: sql<string | null>`max(${agentWakeupRequests.requestedAt})`,
        }).from(agentWakeupRequests)
          .where(and(eq(agentWakeupRequests.companyId, stall.companyId),
            sql`${agentWakeupRequests.payload}->>'issueId' = ${waiter.id}`,
            eq(agentWakeupRequests.idempotencyKey, idempotencyKey)));
        if (prior?.delivered) { result.alreadyWoken += 1; continue; }
        const [failed] = await db.select({
          runs: sql<number>`count(*)::int`,
          lastAt: sql<string | null>`max(coalesce(${heartbeatRuns.finishedAt}, ${heartbeatRuns.createdAt}))`,
        }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, stall.companyId), eq(heartbeatRuns.status, "failed"),
            sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${waiter.id}`,
            sql`${heartbeatRuns.contextSnapshot}#>>'{blockerStall,stalledIssueId}' = ${stall.issueId}`,
            sql`${heartbeatRuns.contextSnapshot}#>>'{blockerStall,recoveryAction,id}' = ${stall.actionId}`));
        const failedRuns = Number(failed?.runs ?? 0);
        if (failedRuns >= MAX_FAILED_STALL_DELIVERIES) { result.alreadyWoken += 1; continue; }
        const lastAttemptAt = Math.max(prior?.lastRequestedAt ? new Date(prior.lastRequestedAt).getTime() : 0,
          failed?.lastAt ? new Date(failed.lastAt).getTime() : 0);
        if (lastAttemptAt > 0) {
          const dueAt = lastAttemptAt + REFUSED_WAKE_RETRY_MS * 2 ** Math.max(0, failedRuns - 1);
          if (dueAt > Date.now()) {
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
            sql`${heartbeatRuns.contextSnapshot}#>>'{blockerStall,recoveryAction,id}' = ${stall.actionId}`)).limit(1);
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
        // A private stalled issue's details never reach an agent that cannot read it.
        const readable = await agentCanRead(waiter.assigneeAgentId!, waiter.responsibleUserId, stall);
        const context = readable ? stallContext(stall, waiter.relation) : redactedStallContext(stall, waiter.relation);
        try {
          const wake = await enqueueWakeup(waiter.assigneeAgentId!, {
            source: "automation", triggerDetail: "system", reason: ISSUE_BLOCKER_STALLED_WAKE_REASON,
            payload: { issueId: waiter.id, ...context }, idempotencyKey,
            requestedByActorType: "system", requestedByActorId: "issue-blocker-stall",
            contextSnapshot: { issueId: waiter.id, taskId: waiter.id, wakeReason: ISSUE_BLOCKER_STALLED_WAKE_REASON,
              source: "issue.blocker_stalled", blockerStall: context },
            // One stall per run: coalescing would keep only the last blockerStall
            // context while marking every merged stall as delivered.
            allowRunCoalescing: false,
            issueStateGuard: { statuses: WAKEABLE_WAITER_STATUSES, assigneeAgentId: waiter.assigneeAgentId! },
          });
          // Null is a normal deferral (for example wake-on-demand disabled): no
          // wake row exists yet, so a later sweep tries again.
          if (!wake) { result.deferred += 1; continue; }
          await logActivity(db, {
            companyId: stall.companyId, actorType: "system", actorId: "issue-blocker-stall",
            action: "issue.blocker_stalled_wake", entityType: "issue", entityId: waiter.id,
            agentId: waiter.assigneeAgentId, issueId: waiter.id,
            details: { stalledIssueId: stall.issueId, stalledIssueIdentifier: readable ? stall.identifier : null,
              relation: waiter.relation, recoveryActionId: stall.actionId,
              recoveryActionKind: readable ? stall.kind : null, recoveryActionStatus: stall.status, detailsWithheld: !readable },
          });
          result.woken += 1;
        } catch {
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
    // A spent recovery nobody waits on goes up the owner chain (the stalled
    // issue's own pass only). An open board hold keeps its own path to a person.
    if (stall.status === "resolved" && (!opts.issueId || stall.issueId === opts.issueId)) {
      try {
        const handed = await handStallToOwnerChain(db, enqueueWakeup, stall, acceptsWakes,
          (agentId, onBehalfOfUserId) => agentCanReadStallAndAncestors(agentId, onBehalfOfUserId, stall));
        if (handed === "woken") result.ownerChain += 1;
        else if (typeof handed === "object") { result.deferred += 1; retryAt(handed.deferredUntil); }
      } catch {
        // The next sweep retries: the task's origin and the wake's key keep it once per stall.
        result.failed += 1;
      }
    }
  }
  return result;
}

/**
 * Whether a wake's `issue_blocker_stalled` context is real, so it may run past
 * the waiter's unresolved blockers. The reason string alone is not trusted:
 * the wake must come from the system, name a recovery action that is the
 * stalled issue's current stall, and that issue must be a child or blocker of
 * the waking issue. Anything else falls back to the ordinary dependency gate.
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
  const actionId = typeof stall?.recoveryAction?.id === "string" ? stall.recoveryAction.id : null;
  if (!stalledIssueId || !actionId || stalledIssueId === input.issueId) return false;
  const [current] = await readStalls(db, { companyId: input.companyId, issueIds: [stalledIssueId] }, 1);
  if (!current || current.actionId !== actionId) return false;
  if (current.parentId === input.issueId) return true;
  const [edge] = await db.select({ id: issueRelations.id }).from(issueRelations)
    .where(and(eq(issueRelations.companyId, input.companyId), eq(issueRelations.type, "blocks"),
      eq(issueRelations.issueId, stalledIssueId), eq(issueRelations.relatedIssueId, input.issueId))).limit(1);
  return Boolean(edge);
}
