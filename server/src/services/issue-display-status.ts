import { and, eq, sql, type SQL } from "drizzle-orm";
import { approvals, issueApprovals, issueRecoveryActions, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import {
  EXECUTION_RECONCILIATION_CAUSES,
  isUuidLike,
  PROVIDER_QUOTA_MONITOR_SERVICE_NAME,
  type IssueActionRequired,
  type IssueDisplayStatus,
} from "@paperclipai/shared";
import { inUuidArray } from "../database-id-filter.js";
import { collapsePendingConfirmationsToNewest, loadNewestSettledConfirmationAt, recoveryActionAttentionCondition } from "./attention-source-eligibility.js";
import { openChildBlockerCondition } from "./issue-blocker-attention-probe.js";
import { activeIssueInteractionCondition, listedForPersonCondition } from "./issue-question-context.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "./workspace-restore-recovery-state.js";

/** A linked approval in one of these states still waits for its decision. */
export const PENDING_APPROVAL_STATUSES = ["pending", "revision_requested"] as const;

/** The task-detail sign projection. Collection reads must use the same status
 * calculation and explicit nullable descriptor, not lifecycle status alone. */
export function issueStatusProjectionFields(companyId?: string) {
  return {
    displayStatus: issueDisplayStatusSql(),
    unblockDescriptor: issues.unblockDescriptor,
    actionRequired: issueActionRequiredSql(companyId),
  };
}

/** The sign's fields for a list that names tasks without checking who may open them: it says no more about those. */
export function readableSignFields(companyId: string, readable: SQL) {
  return {
    displayStatus: issueDisplayStatusSql(),
    actionRequired: sql<ProjectedActionRequired | null>`CASE WHEN ${readable} THEN ${issueActionRequiredSql(companyId)} END`,
  };
}

/** Internal flags keep lower-priority reasons available if a card or a board action falls away. */
type ProjectedActionRequired = IssueActionRequired & { cards?: boolean; board?: boolean; recovery?: boolean };

const card = issueThreadInteractions;
const forPerson = sql`(${card.effectiveResolverPolicy} = 'human_only' OR ${card.addresseeUserId} IS NOT NULL)`;
const humanReview = sql`(${issues.status} = 'in_review' AND ${issues.reviewPolicy} = 'human_only')`;

/**
 * Who must act on a task, said once for every screen: the words of the action, or
 * null when nobody has to. Read-only, like the display status: it never starts,
 * stops or admits work. A read that selects it must pass its rows through
 * `settleActionRequired`.
 *
 * Broad reads build signal sets once per company. For links and small pages, probe just the selected tasks.
 */
export function issueActionRequiredSql(companyId?: string): SQL<ProjectedActionRequired | null> {
  const issueId = sql`"issues"."id"`;
  const descriptor = sql`"issues"."unblock_descriptor"`;
  const action = (words: string) => sql.raw(`jsonb_build_object('action', '${words}')`);
  const described = sql`jsonb_build_object('action',
    coalesce(nullif(btrim(${descriptor} ->> 'action'), ''), 'Unblock this task'))`;
  /** Whether this task is named by a row of `from` that matches. */
  const has = (from: SQL, task: SQL, company: SQL, where: SQL) => companyId
    ? sql`${issueId} IN (SELECT ${task} FROM ${from}
        WHERE ${company} = ${companyId} AND ${task} IS NOT NULL AND ${where})`
    : sql`EXISTS (SELECT 1 FROM ${from}
        WHERE ${company} = "issues"."company_id" AND ${task} = ${issueId} AND ${where})`;
  const hasLiveRun = has(sql`heartbeat_runs display_run`, sql`display_run.issue_id`, sql`display_run.company_id`, LIVE_RUN);
  const hasChild = has(sql`issues child`, sql`child.parent_id`, sql`child.company_id`, openChildBlockerCondition("child"));
  // The board branch alone probes this task's explicit links. Check workspace history in a batch below.
  const hasBlocker = (where: SQL) => sql`EXISTS (SELECT 1 FROM issue_relations r JOIN issues child
    ON child.id = r.issue_id AND child.company_id = r.company_id
    WHERE r.company_id = "issues"."company_id" AND r.related_issue_id = ${issueId} AND r.type = 'blocks' AND ${where})`;
  const hasCard = (which: SQL) => has(sql`${card}`,
    sql`"issue_thread_interactions"."issue_id"`, sql`"issue_thread_interactions"."company_id"`,
    sql`${card.status} = 'pending' AND (${which})`);
  // This flag only schedules cardActions, which checks the Inbox predicate once for these candidates.
  const checkCards = sql`${hasCard(sql`(${card.addresseeAgentId} IS NOT NULL AND NOT ${forPerson})
      OR (${card.kind} = 'request_confirmation' AND ${forPerson})`)}
    OR (${humanReview} AND ${hasCard(sql`${card.kind} = 'request_confirmation'`)})`;
  const hasPendingApproval = has(
    sql`${issueApprovals} action_link JOIN ${approvals} action_approval
      ON action_approval.id = action_link.approval_id AND action_approval.company_id = action_link.company_id`,
    sql`action_link.issue_id`, sql`action_link.company_id`,
    sql`action_approval.status IN (${sql.join(PENDING_APPROVAL_STATUSES.map(status => sql`${status}`), sql`, `)})`);
  // An open hold may still be waiting quietly or already resumed.
  const hasRecovery = has(sql`${issueRecoveryActions}`,
    sql`"issue_recovery_actions"."source_issue_id"`, sql`"issue_recovery_actions"."company_id"`,
    recoveryActionAttentionCondition());
  // Only agent handoffs and replaceable confirmations need the Inbox checks. Keep the
  // fallback in the same projection; an empty action means there is no fallback.
  return sql<ProjectedActionRequired | null>`CASE
    WHEN ${issues.status} IN ('done', 'cancelled') THEN NULL
    WHEN ${issues.status} = 'blocked' AND ${descriptor} -> 'owner' ->> 'userId' IS NOT NULL THEN ${described}
    WHEN ${hasCard(sql`${card.kind} = 'ask_user_questions' AND (${card.addresseeAgentId} IS NULL OR ${forPerson})
      AND ${listedForPersonCondition()}`)}
      THEN ${action("Answer question")}
    ELSE nullif(
      CASE WHEN ${checkCards} THEN jsonb_build_object('cards', true, 'action', '') ELSE '{}'::jsonb END ||
      CASE WHEN ${hasPendingApproval} OR (${issues.status} = 'in_review' AND ${issues.assigneeUserId} IS NOT NULL)
          OR ${hasCard(sql`${card.kind} NOT IN ('ask_user_questions', 'request_confirmation') AND ${forPerson}
             AND ${activeIssueInteractionCondition()}`)}
          OR (${humanReview} AND ${hasCard(sql`${card.kind} = 'request_checkbox_confirmation' AND ${activeIssueInteractionCondition()}`)})
          THEN ${action("Decide approval")}
        WHEN ${issues.status} = 'blocked' AND ${descriptor} ->> 'owner' = 'board' AND NOT ${hasChild} AND NOT ${hasLiveRun}
          AND NOT ${hasBlocker(openChildBlockerCondition("child"))}
          THEN ${described} || CASE WHEN ${hasBlocker(sql`child.status = 'done' AND child.execution_workspace_id IS NOT NULL`)}
            THEN jsonb_build_object('board', true, 'recovery', ${hasRecovery}) ELSE '{}'::jsonb END
        WHEN ${hasRecovery} AND NOT ${hasLiveRun} THEN jsonb_build_object('action', '', 'recovery', true)
        ELSE '{}'::jsonb END, '{}'::jsonb)
  END`;
}

async function cardActions(db: Db, companyId: string, ids: string[]) {
  const actions = new Map<string, string>();
  if (!ids.length) return actions;
  const { cardsAwaitingAgent, interactionSummaryPayload } = await import("./attention-source-lanes.js");
  const { id, issueId, kind, createdAt, addresseeAgentId, addresseeUserId } = card;
  const rows = await db.select({
    id, issueId, kind, createdAt, addresseeAgentId, addresseeUserId, payload: interactionSummaryPayload(),
    active: listedForPersonCondition(),
    human: sql<boolean>`${forPerson} OR (${humanReview} AND ${kind} = 'request_confirmation')`,
  }).from(card).innerJoin(issues, eq(issues.id, issueId)).where(and(
    eq(issues.companyId, companyId), eq(card.companyId, companyId), inUuidArray(issueId, ids), eq(card.status, "pending"),
    sql`(${addresseeAgentId} IS NOT NULL OR ${kind} = 'request_confirmation')`));
  const confirmations = rows.filter(row => row.kind === "request_confirmation").map(row => row.issueId);
  const [awaitingAgent, settled] = await Promise.all([
    cardsAwaitingAgent(db, companyId, rows.filter(row => !row.human)),
    loadNewestSettledConfirmationAt(db, companyId, confirmations),
  ]);
  const boardRows = rows.filter(row => !awaitingAgent.has(row.id));
  for (const row of collapsePendingConfirmationsToNewest(boardRows, settled)) {
    if (!row.active || (!row.human && !row.addresseeAgentId)) continue;
    const question = row.kind === "ask_user_questions";
    if (question || !actions.has(row.issueId)) actions.set(row.issueId, question ? "Answer question" : "Decide approval");
  }
  return actions;
}

/** Follow the remaining reasons in order, in batches. Omitted projections stay omitted. */
export async function settleActionRequired<T extends { actionRequired?: ProjectedActionRequired | null }>(
  db: Db,
  companyId: string,
  rows: readonly T[],
  taskId: (row: T) => string,
): Promise<void> {
  const pending = rows.filter(({ actionRequired: a }) => a?.cards || a?.board || a?.recovery);
  if (!pending.length) return;
  // The downstream setup-wait and provider probes still bind individual task/run IDs.
  const batch = 10_000;
  if (pending.length > batch) {
    for (let i = 0; i < pending.length; i += batch) await settleActionRequired(db, companyId, pending.slice(i, i + batch), taskId);
    return;
  }
  const cards = await cardActions(db, companyId, pending.filter(row => row.actionRequired?.cards).map(taskId));
  const boards = pending.filter(row => row.actionRequired?.board && !cards.has(taskId(row))).map(taskId);
  const waiting = boards.length
    ? await (await import("./issues.js")).boardTasksPendingFinalize(db, companyId, boards)
    : new Set<string>();
  const recoveries: T[] = [];
  for (const row of pending) {
    const id = taskId(row), fallback = row.actionRequired!;
    const action = cards.get(id) ?? (waiting.has(id) ? "" : fallback.action);
    if (!action && fallback.recovery) recoveries.push(row);
    else row.actionRequired = action ? { action } : null;
  }
  if (!recoveries.length) return;
  const ids = recoveries.map(taskId);
  const [{ tasksWithQuietSetupWait }, { providerHoldRuns }, { readSetupWait }] = await Promise.all([
    import("./recovery/quiet-setup-wait.fork.js"),
    import("./attention-provider-limits.js"),
    import("./setup-wait.fork.js"),
  ]);
  const holds = await db.select({
    issueId: issueRecoveryActions.sourceIssueId, cause: issueRecoveryActions.cause, evidence: issueRecoveryActions.evidence,
  }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
    inUuidArray(issueRecoveryActions.sourceIssueId, ids), recoveryActionAttentionCondition()));
  const limitRunIds = holds.flatMap(hold => {
    const runId = hold.cause === PROVIDER_LIMIT_CAUSE ? String(hold.evidence?.runId) : "";
    return isUuidLike(runId) ? [runId] : [];
  });
  const waitingIds = holds.flatMap(hold => {
    const wait = readSetupWait(hold.evidence);
    return wait && !wait.stoppedAt ? [hold.issueId] : [];
  });
  const [quiet, limitRuns] = await Promise.all([
    tasksWithQuietSetupWait(db, companyId, waitingIds),
    providerHoldRuns(db, companyId, limitRunIds),
  ]);
  const needsPerson = new Set(holds.filter((hold) => {
    const wait = readSetupWait(hold.evidence);
    if (wait && !wait.stoppedAt && quiet.has(hold.issueId)) return false;
    const run = hold.cause === PROVIDER_LIMIT_CAUSE ? limitRuns.get(String(hold.evidence?.runId)) : undefined;
    return !(run?.taskId === hold.issueId && run.resumed);
  }).map(hold => hold.issueId));
  for (const row of recoveries) {
    row.actionRequired = needsPerson.has(taskId(row)) ? { action: "Resolve recovery" } : null;
  }
}

/** The same answer for tasks that a read found by another query, in one read. */
export async function readActionRequired(
  db: Db,
  companyId: string,
  ids: readonly string[],
): Promise<Map<string, IssueActionRequired | null>> {
  if (ids.length === 0) return new Map();
  const rows = await db.select({ id: issues.id, actionRequired: issueActionRequiredSql(companyId) }).from(issues)
    .where(and(eq(issues.companyId, companyId), inUuidArray(issues.id, ids)));
  await settleActionRequired(db, companyId, rows, row => row.id);
  return new Map(rows.map(row => [row.id, row.actionRequired]));
}

/** A run that is queued or running, over `heartbeat_runs display_run`. */
const LIVE_RUN = sql`display_run.status IN ('queued', 'running')`;

const PROVIDER_LIMIT_CAUSE = "native_provider_usage_limit";

const DISPLAYED_NO_REPLAY_HOLD_CAUSES = EXECUTION_RECONCILIATION_CAUSES
  .filter(cause => cause !== "legacy_execution_requires_reconciliation");

function replayHoldFilterSql(alias: string): SQL {
  const ref = sql.raw(alias);
  return sql`${ref}.cause IN (${sql.join(DISPLAYED_NO_REPLAY_HOLD_CAUSES.map(cause => sql`${cause}`), sql`, `)})
    AND ${ref}.evidence->'automaticRecovery'->>'replay' = 'blocked'
    AND ${ref}.evidence->'workspaceRestoreRecovery'->>'schema' IS DISTINCT FROM ${LEGACY_WORKSPACE_RECOVERY_SCHEMA}`;
}

function buildIssueDisplayStatusCase(signals: {
  hasActiveRun: SQL;
  hasActiveRecovery: SQL;
  hasReplayHold: SQL;
  hasPendingInteraction: SQL;
}): SQL<IssueDisplayStatus> {
  return sql<IssueDisplayStatus>`CASE
    WHEN ${issues.status} <> 'in_progress'
      OR ${issues.assigneeAgentId} IS NULL OR ${issues.assigneeUserId} IS NOT NULL
      THEN ${issues.status}
    WHEN ${signals.hasActiveRun} THEN 'in_progress'
    WHEN ${signals.hasActiveRecovery} THEN 'blocked'
    WHEN ${issues.conversationAgentId} IS NULL AND ${signals.hasReplayHold} THEN 'blocked'
    WHEN (${issues.executionState}->>'status' = 'pending'
      AND ${issues.executionState}->>'currentParticipant' IS NOT NULL)
      OR ${signals.hasPendingInteraction} THEN 'in_review'
    WHEN ${issues.monitorNextCheckAt} IS NOT NULL
      AND ${issues.executionRunId} IS NULL AND ${issues.checkoutRunId} IS NULL
      AND COALESCE(${issues.executionState}#>>'{monitor,status}', 'scheduled') = 'scheduled'
      AND ${issues.executionPolicy}->'monitor' IS NOT NULL
      AND COALESCE(${issues.executionPolicy}#>>'{monitor,serviceName}', '') <> ${PROVIDER_QUOTA_MONITOR_SERVICE_NAME}
      THEN 'monitoring'
    ELSE 'todo' END`;
}

/** Read-only projection shared by task reads, search, filters and counts.
 * Lifecycle status and locks remain admission/recovery inputs. Neither alone
 * proves that an agent still has active execution.
 */
export function issueDisplayStatusSql(): SQL<IssueDisplayStatus> {
  // Drizzle removes column qualifiers in a single-table SELECT. Keep these
  // outer references explicitly qualified so correlated reads cannot bind to
  // the run/recovery table's own id or company_id instead.
  const issueId = sql`"issues"."id"`;
  const companyId = sql`"issues"."company_id"`;
  return buildIssueDisplayStatusCase({
    hasActiveRun: sql`EXISTS (
      SELECT 1 FROM heartbeat_runs display_run
      WHERE display_run.company_id = ${companyId}
        AND display_run.issue_id = ${issueId}
        AND ${LIVE_RUN}
    )`,
    hasActiveRecovery: sql`EXISTS (
      SELECT 1 FROM issue_recovery_actions display_recovery
      WHERE display_recovery.company_id = ${companyId}
        AND display_recovery.source_issue_id = ${issueId}
        AND display_recovery.status IN ('active', 'escalated')
    )`,
    hasReplayHold: sql`EXISTS (
      SELECT 1 FROM issue_recovery_actions display_hold
      WHERE display_hold.company_id = ${companyId}
        AND display_hold.source_issue_id = ${issueId}
        AND ${replayHoldFilterSql("display_hold")}
    )`,
    hasPendingInteraction: sql`EXISTS (
      SELECT 1 FROM ${issueThreadInteractions}
      WHERE ${issueThreadInteractions.companyId} = ${companyId}
        AND ${issueThreadInteractions.issueId} = ${issueId}
        AND ${issueThreadInteractions.status} = 'pending'
        AND ${activeIssueInteractionCondition()}
    )`,
  });
}

/**
 * Candidate-scoped `DISTINCT issue_id` CTEs backing set-based `display_status`
 * derivation for `taskSearchCtes(..., { includeDisplayStatus: true })`.
 *
 * Restricting signal lookups to `display_status_candidates` (the matched
 * `in_progress`, agent-assigned rows) avoids scanning unrelated company history
 * on selective searches while eliminating per-row correlated `EXISTS` SubPlans
 * on broad searches, sharing the exact `buildIssueDisplayStatusCase()` rules.
 */
export function issueDisplayStatusResolutionCtes(companyId: string): SQL {
  const displayStatusCase = buildIssueDisplayStatusCase({
    hasActiveRun: sql`dar.issue_id IS NOT NULL`,
    hasActiveRecovery: sql`COALESCE(drec.has_active_recovery, false)`,
    hasReplayHold: sql`COALESCE(drec.has_replay_hold, false)`,
    hasPendingInteraction: sql`dpi.issue_id IS NOT NULL`,
  });
  return sql`
    display_status_candidates AS MATERIALIZED (
      SELECT mb.id
      FROM matched_base mb
      WHERE mb.status = 'in_progress'
        AND mb.assignee_agent_id IS NOT NULL
        AND mb.assignee_user_id IS NULL
    ),
    display_active_runs AS MATERIALIZED (
      SELECT DISTINCT display_run.issue_id
      FROM display_status_candidates dsc
      JOIN heartbeat_runs display_run
        ON display_run.company_id = ${companyId}
        AND display_run.issue_id = dsc.id
        AND display_run.status IN ('queued', 'running')
    ),
    display_recovery_signals AS MATERIALIZED (
      SELECT
        display_recovery.source_issue_id AS issue_id,
        bool_or(display_recovery.status IN ('active', 'escalated')) AS has_active_recovery,
        bool_or(${replayHoldFilterSql("display_recovery")}) AS has_replay_hold
      FROM display_status_candidates dsc
      LEFT JOIN display_active_runs dar ON dar.issue_id = dsc.id
      JOIN issue_recovery_actions display_recovery
        ON display_recovery.company_id = ${companyId}
        AND display_recovery.source_issue_id = dsc.id
        AND (
          display_recovery.status IN ('active', 'escalated')
          OR (${replayHoldFilterSql("display_recovery")})
        )
      WHERE dar.issue_id IS NULL
      GROUP BY display_recovery.source_issue_id
    ),
    display_pending_interactions AS MATERIALIZED (
      SELECT DISTINCT ${issueThreadInteractions.issueId} AS issue_id
      FROM display_status_candidates dsc
      LEFT JOIN display_active_runs dar ON dar.issue_id = dsc.id
      LEFT JOIN display_recovery_signals drec ON drec.issue_id = dsc.id
      JOIN ${issueThreadInteractions}
        ON ${issueThreadInteractions.companyId} = ${companyId}
        AND ${issueThreadInteractions.issueId} = dsc.id
        AND ${issueThreadInteractions.status} = 'pending'
        AND ${activeIssueInteractionCondition()}
      WHERE dar.issue_id IS NULL
        AND NOT COALESCE(drec.has_active_recovery, false)
    ),
    display_status_resolved AS MATERIALIZED (
      SELECT
        ${issues.id} AS id,
        (${displayStatusCase}) AS display_status
      FROM display_status_candidates dsc
      JOIN ${issues}
        ON ${issues.id} = dsc.id
        AND ${issues.companyId} = ${companyId}
      LEFT JOIN display_active_runs dar ON dar.issue_id = ${issues.id}
      LEFT JOIN display_recovery_signals drec ON drec.issue_id = ${issues.id}
      LEFT JOIN display_pending_interactions dpi ON dpi.issue_id = ${issues.id}
    ),
    matched AS MATERIALIZED (
      SELECT mb.*, COALESCE(dsr.display_status, mb.status) AS display_status
      FROM matched_base mb
      LEFT JOIN display_status_resolved dsr ON dsr.id = mb.id
    )
  `;
}
