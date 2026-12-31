import { and, eq, inArray, ne, or, sql } from "drizzle-orm";
import { createHash } from "node:crypto";
import type { Db } from "@paperclipai/db";
import { agentWakeupRequests, type heartbeatRuns, issueRelations, issues } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { PERSON_BLOCKED_ACTION } from "./native-runtime/person-block.fork.js";

export const ISSUE_BLOCKERS_RESOLVED_WAKE_REASON = "issue_blockers_resolved";

/** Fork: the end of a blocker did not start a task whose refused text still stands (heartbeat/queue.ts). A person decides. */
export const REFUSED_TEXT_STANDS_REASON = "issue_refused_text_stands";

export const ISSUE_CHILDREN_COMPLETED_WAKE_REASON = "issue_children_completed";

/** The settled-hold drain fenced this one wake. A retry with a copied
 * context has its own receipt, not this checkout. */
export function settledDependencyDecision(run: Pick<typeof heartbeatRuns.$inferSelect, "contextSnapshot" | "wakeupRequestId">) {
  const value = run.contextSnapshot?.settledDependencyDecision as {
    wakeId: string; sourceRunId: string; status: string; statusVersion: number; lastStatusDecisionId: string | null;
  } | undefined;
  return value && run.wakeupRequestId && value.wakeId === run.wakeupRequestId ? value : null;
}

/** Checkout advances the decision version only when it changes the status. */
export function dependencyCheckoutVersion(decision: { status: string; statusVersion: number }) {
  return decision.statusVersion + (decision.status === "in_progress" ? 0 : 1);
}

const DEPENDENCY_RESOLVED_WAKE_REASONS = [ISSUE_BLOCKERS_RESOLVED_WAKE_REASON, ISSUE_CHILDREN_COMPLETED_WAKE_REASON];

export const dependencyResolvedWakePayloadSql =
  sql`${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,wakeReason}' in (${sql.join(
    DEPENDENCY_RESOLVED_WAKE_REASONS.map(reason => sql`${reason}`), sql`, `)})`;

export function isDependencyResolvedWakePayload(payload: Record<string, unknown> | null | undefined): boolean {
  const context = payload?._paperclipWakeContext;
  return context !== null && typeof context === "object" && !Array.isArray(context)
    && DEPENDENCY_RESOLVED_WAKE_REASONS.includes(String((context as Record<string, unknown>).wakeReason));
}

/**
 * Whether moving an issue into `blocked` should immediately wake its assignee
 * because every recorded blocker is already resolved ("blockers restored").
 *
 * The assignee agent blocking its own issue is declaring a wait on something
 * outside the blocker graph (a pending confirmation, a human action). Waking it
 * straight back made it re-block in a loop: every re-block stamps a new
 * `blockedTransitionAt`, so the ready-state dedup key never matched and the
 * agent was woken again on each run (five wakes in four minutes observed).
 * Board or other-actor transitions and assignee changes still wake, and the
 * dependency backstop still covers a genuinely stranded issue.
 */
export function shouldWakeOnRestoredBlockedDependency(input: {
  previousStatus: string;
  nextStatus: string;
  previousAssigneeAgentId: string | null;
  nextAssigneeAgentId: string | null;
  blockerSetEdited: boolean;
  actorType: string;
  actorAgentId: string | null;
}): boolean {
  if (input.nextStatus !== "blocked" || !input.nextAssigneeAgentId) return false;
  const assigneeChanged = input.previousAssigneeAgentId !== input.nextAssigneeAgentId;
  if (input.previousStatus === "blocked" && !input.blockerSetEdited && !assigneeChanged) return false;
  const selfBlockedByAssignee =
    input.actorType === "agent" &&
    input.actorAgentId !== null &&
    input.actorAgentId === input.nextAssigneeAgentId &&
    !assigneeChanged;
  return !selfBlockedByAssignee;
}

// A wake counts as "already delivered or in flight for the current ready state"
// for these statuses. The level-triggered state key uses this full set so that
// one wake for a ready state suppresses further wakes for the SAME state. This
// bounds reconciliation: after one wake, later passes find the completed row.
const IDEMPOTENT_DEPENDENCY_WAKE_STATUSES = [
  "queued",
  "deferred_issue_execution",
  "claimed",
  "completed",
] as const;

// A wake counts as "still in flight" for these statuses. The `completed` status
// is not in this set on purpose. Dependency readiness is level-triggered, so a
// historical completed per-edge wake must never suppress a new wake for the
// current ready state. The dedup uses this set only for the legacy per-edge key
// and for old no-cycle state keys that are still queued after a deploy.
const IN_FLIGHT_DEPENDENCY_WAKE_STATUSES = [
  "queued",
  "deferred_issue_execution",
  "claimed",
] as const;

const IDEMPOTENT_DEPENDENCY_WAKE_STATUS_SET = new Set<string>(IDEMPOTENT_DEPENDENCY_WAKE_STATUSES);
const IN_FLIGHT_DEPENDENCY_WAKE_STATUS_SET = new Set<string>(IN_FLIGHT_DEPENDENCY_WAKE_STATUSES);

export type IssueBlockersResolvedWakeCycleInput = Date | string | null | undefined;

export type IssueBlockersResolvedReadyStateInput = {
  dependentIssueId: string;
  blockerIssueIds: string[];
  blockedTransitionAt?: IssueBlockersResolvedWakeCycleInput;
};

/**
 * Canonical blocked-cycle stamp for the dependency-ready state key.
 * `blockedTransitionAt` is UTC ISO-8601, or `none` when the dependent has no
 * recorded transition into `blocked`.
 */
export function formatIssueBlockersResolvedWakeCycle(
  blockedTransitionAt: IssueBlockersResolvedWakeCycleInput,
): string {
  if (blockedTransitionAt == null || blockedTransitionAt === "") return "none";
  const parsed = blockedTransitionAt instanceof Date
    ? blockedTransitionAt
    : new Date(blockedTransitionAt);
  if (Number.isNaN(parsed.getTime())) return "none";
  return parsed.toISOString();
}

function uniqueSortedBlockerIssueIds(blockerIssueIds: string[]): string[] {
  return [...new Set(blockerIssueIds.filter(Boolean))].sort();
}

function hashBlockerReadyStateDigest(sortedBlockerIssueIds: string[], cycle: string | null): string {
  const payload = cycle == null
    ? sortedBlockerIssueIds.join(",")
    : `${sortedBlockerIssueIds.join(",")}\n${cycle}`;
  return createHash("sha256").update(payload).digest("hex").slice(0, 32);
}

function buildStateKey(dependentIssueId: string, digest: string, blockerCount: number): string {
  return [
    ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
    "state",
    dependentIssueId,
    String(blockerCount),
    digest,
  ].join(":");
}

/**
 * Legacy per-edge idempotency key. One key encodes a single resolved blocker
 * edge `issue_blockers_resolved:{dependentIssueId}:{resolvedBlockerIssueId}`.
 * The dedup keeps this format only to read wake rows written before the
 * level-triggered state key existed.
 */
export function buildIssueBlockersResolvedWakeIdempotencyKey(input: {
  dependentIssueId: string;
  resolvedBlockerIssueId: string;
}) {
  return [
    ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
    input.dependentIssueId,
    input.resolvedBlockerIssueId,
  ].join(":");
}

/**
 * Pre-cycle level-triggered key. Rows written before the ready state included
 * `blockedTransitionAt` hashed only the sorted blocker ids. Lookup still reads
 * this format so an in-flight deploy-overlap wake can suppress a duplicate.
 */
export function buildIssueBlockersResolvedWakeStateKeyWithoutCycle(input: {
  dependentIssueId: string;
  blockerIssueIds: string[];
}) {
  const sortedBlockerIssueIds = uniqueSortedBlockerIssueIds(input.blockerIssueIds);
  return buildStateKey(
    input.dependentIssueId,
    hashBlockerReadyStateDigest(sortedBlockerIssueIds, null),
    sortedBlockerIssueIds.length,
  );
}

/**
 * Level-triggered idempotency key. One key encodes the full set of blockers that
 * defines the current dependency-ready state plus the dependent's current
 * blocked cycle (`blockedTransitionAt`, or `none`). Two wakes for the same ready
 * state share the key. A wake from an earlier blocked cycle has a different
 * cycle stamp, so it produces a different key and never suppresses the current
 * wake. All three emit paths (route-time, finalize-time, periodic backstop) use
 * this key so they share one idempotency rule.
 */
export function buildIssueBlockersResolvedWakeStateKey(input: IssueBlockersResolvedReadyStateInput) {
  const sortedBlockerIssueIds = uniqueSortedBlockerIssueIds(input.blockerIssueIds);
  const cycle = formatIssueBlockersResolvedWakeCycle(input.blockedTransitionAt);
  return buildStateKey(
    input.dependentIssueId,
    hashBlockerReadyStateDigest(sortedBlockerIssueIds, cycle),
    sortedBlockerIssueIds.length,
  );
}

function parseWakeCycleDate(blockedTransitionAt: IssueBlockersResolvedWakeCycleInput): Date | null {
  if (blockedTransitionAt == null || blockedTransitionAt === "") return null;
  const parsed = blockedTransitionAt instanceof Date
    ? blockedTransitionAt
    : new Date(blockedTransitionAt);
  if (Number.isNaN(parsed.getTime())) return null;
  return parsed;
}

function wakeCoversIssueBlockersResolvedReadyState(
  wake: {
    status: string;
    reason?: string | null;
    idempotencyKey: string | null;
    requestedAt: Date;
  },
  keys: {
    cycleKey: string;
    oldStateKey: string;
    legacyKeys: Set<string>;
    blockedTransitionAt: Date | null;
  },
): boolean {
  const idempotencyKey = wake.idempotencyKey;
  if (!idempotencyKey) return false;

  // Fork: that skip settled the end of these blockers. A wake for it at every pass would only be skipped again.
  if (wake.reason === REFUSED_TEXT_STANDS_REASON && wake.status === "skipped") {
    return idempotencyKey === keys.cycleKey
      || (keys.legacyKeys.has(idempotencyKey) && keys.blockedTransitionAt !== null && wake.requestedAt.getTime() >= keys.blockedTransitionAt.getTime());
  }

  if (idempotencyKey === keys.cycleKey) {
    return IDEMPOTENT_DEPENDENCY_WAKE_STATUS_SET.has(wake.status);
  }

  if (idempotencyKey === keys.oldStateKey) {
    if (IN_FLIGHT_DEPENDENCY_WAKE_STATUS_SET.has(wake.status)) return true;
    if (wake.status !== "completed") return false;
    if (!keys.blockedTransitionAt) return true;
    return wake.requestedAt.getTime() >= keys.blockedTransitionAt.getTime();
  }

  if (keys.legacyKeys.has(idempotencyKey)) {
    return IN_FLIGHT_DEPENDENCY_WAKE_STATUS_SET.has(wake.status);
  }

  return false;
}

/**
 * Find a wake that already covers the current dependency-ready state of the
 * dependent issue. The check is level-triggered and cycle-aware:
 *
 * - The cycle-aware state key matches a wake in any idempotent status
 *   (including `completed`). This suppresses a duplicate for the SAME ready
 *   state, including the current blocked cycle.
 * - The old no-cycle state key matches in-flight statuses (deploy overlap),
 *   or a `completed` wake whose `requestedAt` is at or after the current
 *   `blockedTransitionAt` (same cycle). A completed old-key wake from a
 *   previous cycle does not suppress.
 * - Each legacy per-edge key matches only a wake that is still in flight.
 *
 * Returns the first matching wake or `null`.
 */
export async function findExistingIssueBlockersResolvedWakeForReadyState(
  db: Db,
  input: {
    companyId: string;
    dependentIssueId: string;
    blockerIssueIds: string[];
    blockedTransitionAt?: IssueBlockersResolvedWakeCycleInput;
  },
) {
  const cycleKey = buildIssueBlockersResolvedWakeStateKey(input);
  const oldStateKey = buildIssueBlockersResolvedWakeStateKeyWithoutCycle(input);
  const legacyKeyList = [
    ...new Set(
      input.blockerIssueIds
        .filter(Boolean)
        .map((resolvedBlockerIssueId) =>
          buildIssueBlockersResolvedWakeIdempotencyKey({
            dependentIssueId: input.dependentIssueId,
            resolvedBlockerIssueId,
          }),
        ),
    ),
  ];
  const lookupKeys = [...new Set([cycleKey, oldStateKey, ...legacyKeyList])];
  const blockedTransitionAt = parseWakeCycleDate(input.blockedTransitionAt);

  const rows = await db
    .select({
      id: agentWakeupRequests.id,
      status: agentWakeupRequests.status,
      reason: agentWakeupRequests.reason,
      idempotencyKey: agentWakeupRequests.idempotencyKey,
      requestedAt: agentWakeupRequests.requestedAt,
      // A person's Stop covers this exact ready cycle even after the wake
      // becomes cancelled. Do not regenerate an unguarded replacement.
      stopped: sql<boolean>`exists (select 1 from heartbeat_runs stopped
        inner join issues task on task.company_id = stopped.company_id and task.id = ${input.dependentIssueId}
        where stopped.id = agent_wakeup_requests.run_id and stopped.company_id = agent_wakeup_requests.company_id
          and stopped.agent_id = agent_wakeup_requests.agent_id and stopped.agent_id = task.assignee_agent_id
          and stopped.wakeup_request_id = agent_wakeup_requests.id
          and stopped.context_snapshot#>>'{settledDependencyDecision,wakeId}' = agent_wakeup_requests.id::text
          and stopped.context_snapshot->>'issueId' = task.id::text and stopped.status = 'cancelled'
          and stopped.result_json#>>'{cancellation,initiator,type}' = 'user'
          and stopped.result_json#>>'{cancellation,source}' in ('operator','queued_message'))`,
      // Fork: neither does the end of a run that waited when a person blocked the task (person-block.fork.ts). A new wake would be
      // younger than that Blocked, and start. When the person has named tasks to wait for since then, their end counts again.
      blockedByPerson: sql<boolean>`exists (select 1 from heartbeat_runs ended
        where ended.id = agent_wakeup_requests.run_id and ended.company_id = agent_wakeup_requests.company_id
          and ended.wakeup_request_id = agent_wakeup_requests.id and ended.status = 'cancelled' and ended.error_code = 'issue_blocked')
        and coalesce((select mark.details->>'awaitsTasks' is null from activity_log mark
          where mark.company_id = agent_wakeup_requests.company_id and mark.entity_type = 'issue' and mark.entity_id = ${input.dependentIssueId}::text
            and mark.action = ${PERSON_BLOCKED_ACTION}
          order by coalesce(mark.details->>'saidAt', mark.details->>'blockedAt') desc limit 1), false)`,
    })
    .from(agentWakeupRequests)
    .where(
      and(
        eq(agentWakeupRequests.companyId, input.companyId),
        or(
          inArray(agentWakeupRequests.idempotencyKey, lookupKeys),
          // An explicit Retry waiting on this exact cycle owns the next attempt.
          // Its admission still checks authority. A cancelled or declined Retry,
          // an older cycle or a different assignee must not suppress a wake.
          input.blockerIssueIds.length ? and(
            eq(agentWakeupRequests.reason, "task_retry"),
            sql`${agentWakeupRequests.payload}->>'issueId' = ${input.dependentIssueId}`,
            sql`${agentWakeupRequests.payload}->>'retryBlockerKey' = ${cycleKey}`,
            sql`${agentWakeupRequests.payload}#>>'{taskRetry,generationId}' = ${agentWakeupRequests.id}::text`,
            sql`((${agentWakeupRequests.status} = 'deferred_issue_execution' and
                coalesce(${agentWakeupRequests.payload}#>>'{executionWait,reason}', '') in ('', 'agent.not_invokable', 'company.inactive'))
              or (${agentWakeupRequests.status} = 'coalesced' and ${agentWakeupRequests.runId} is not null))`,
            sql`exists (select 1 from issues task where task.id = ${input.dependentIssueId}
              and task.company_id = ${agentWakeupRequests.companyId} and task.assignee_agent_id = ${agentWakeupRequests.agentId})`,
          ) : undefined,
        ),
      ),
    );

  const covering = rows.find((row) =>
    (row.reason === "task_retry" && row.idempotencyKey?.startsWith("task-retry:")) ||
    ((row.stopped || row.blockedByPerson) && (row.idempotencyKey === cycleKey || !blockedTransitionAt || row.requestedAt >= blockedTransitionAt)) ||
    wakeCoversIssueBlockersResolvedReadyState(row, {
      cycleKey,
      oldStateKey,
      legacyKeys: new Set(legacyKeyList),
      blockedTransitionAt,
    }),
  );
  return covering ?? null;
}

/** A task in progress whose newest run is a queued wake that the dependency gate cancelled. No later run took its place,
 * so its finished dependencies still owe it a wake. A person's Stop since that wake, or a hold that the board or a
 * person owns, decides what the task does next instead. Reads heartbeat_runs_company_ctx_issue_created_idx. */
export const owedDependencyWakeCondition = sql`(${issues.status} = 'in_progress' and exists (
  select 1 from (
    select run.status, run.error_code, run.created_at from heartbeat_runs run
    where run.company_id = ${issues.companyId} and run.context_snapshot->>'issueId' = ${issues.id}::text
    order by run.created_at desc, run.id desc limit 1
  ) newest
  where newest.status = 'cancelled' and newest.error_code = 'issue_dependencies_blocked'
    and not exists (select 1 from heartbeat_runs stopped
      where stopped.company_id = ${issues.companyId} and stopped.context_snapshot->>'issueId' = ${issues.id}::text
        and stopped.finished_at >= newest.created_at
        and (stopped.error_code = 'operator_interrupted' or stopped.result_json->'personStop' is not null
          or stopped.result_json->>'cancelledByActorType' in ('user', 'board')))
    and not exists (select 1 from issue_recovery_actions hold
      where hold.company_id = ${issues.companyId} and hold.source_issue_id = ${issues.id}
        and hold.status in ('active', 'escalated') and hold.owner_type in ('board', 'user'))))`;

type DbTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

export async function isOwedDependencyWake(tx: Db | DbTransaction, task: { companyId: string; id: string }): Promise<boolean> {
  return (await tx.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.companyId, task.companyId), eq(issues.id, task.id), owedDependencyWakeCondition))).length > 0;
}

export async function hasUnfinishedBlockers(dbOrTx: Db | DbTransaction, task: { companyId: string; id: string }): Promise<boolean> {
  try {
    return await dbOrTx.transaction(async (read) => (await read
      .select({ blockerId: issueRelations.issueId })
      .from(issueRelations)
      .innerJoin(issues, eq(issueRelations.issueId, issues.id))
      .where(and(
        eq(issueRelations.companyId, task.companyId),
        eq(issueRelations.relatedIssueId, task.id),
        eq(issueRelations.type, "blocks"),
        ne(issues.status, "done"),
      ))
      .limit(1)).length > 0);
  } catch (err) {
    logger.warn({ err, issueId: task.id }, "failed to read task blockers");
    return false;
  }
}
