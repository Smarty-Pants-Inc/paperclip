import { and, desc, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { canonicalExecutionUuid } from "./execution-identity.js";

const UNSTARTED_SUPERSEDED_RUN_CODES = [
  "recovery_no_longer_needed",
  "issue_closed_before_start",
  "issue_blocked",
  "issue_execution_lock_changed",
  "issue_disposition_repair_superseded",
];
export const PRE_DISPATCH_SUPPRESSED_REPAIR_CODE = "legacy_disposition_repair_suppressed"; // Fork: also read by legacy-execution-recovery.ts
/** A conversation's completion-report turn that the heartbeat cancels before dispatch because the report it was woken
 * for is no longer current (ChatCompletionSupersededError). It began no work, so it is never the task's attempt: the
 * conversation keeps showing its own latest turn, not a failed one with Retry. Only the pre-dispatch cancel records this
 * code; a supersede after dispatch may have begun fails the run instead, and that run stays an attempt. */
const PRE_DISPATCH_SUPERSEDED_COMPLETION_CODE = "chat_completion_superseded";

export function isSuppressedDispositionRepairRun(run: {
  status: string;
  errorCode: string | null | undefined;
  startedAt?: Date | null;
}): boolean {
  return (
    run.status === "cancelled" &&
    (run.errorCode === PRE_DISPATCH_SUPPRESSED_REPAIR_CODE ||
      (run.errorCode === "issue_disposition_repair_superseded" && run.startedAt == null))
  );
}

export function taskAttemptCondition(run: { status: SQL | typeof heartbeatRuns.status; startedAt: SQL | typeof heartbeatRuns.startedAt;
  errorCode: SQL | typeof heartbeatRuns.errorCode } = heartbeatRuns) {
  return sql`not (${run.status} = 'cancelled' and ((${run.startedAt} is null
    and coalesce(${run.errorCode}, '') in (${sql.join(UNSTARTED_SUPERSEDED_RUN_CODES.map(code => sql`${code}`), sql`, `)}))
    or coalesce(${run.errorCode}, '') in (${PRE_DISPATCH_SUPPRESSED_REPAIR_CODE}, ${PRE_DISPATCH_SUPERSEDED_COMPLETION_CODE})))`;
}

/** The order in which Retry looks for the task's latest attempt. A run that retries another one comes after it, also when
 * both rows have the same time; without that, their random ids would decide which of them a press is for. */
export function newestAttemptFirst() {
  return [desc(heartbeatRuns.createdAt), desc(sql`(${heartbeatRuns.retryOfRunId} is not null)`), desc(heartbeatRuns.id)];
}

export function liveExecutionOwnerCondition(companyId: string, issueId: SQL | string) {
  return sql`${heartbeatRuns.status} in ('queued', 'running') and ${heartbeatRuns.id} = (select ${issues.executionRunId} from ${issues}
    where ${issues.companyId} = ${companyId} and ${issues.id} = ${issueId})`;
}

export const GITHUB_REVIEW_REQUESTER_MISMATCH = "Only the person responsible for the original GitHub review can retry it. Ask that person to press Retry.";
export const GITHUB_REVIEW_SOURCE_UNAVAILABLE = "Retry cannot verify the original review request. Ask for a new review on the pull request in GitHub.";

/** Declined for who asked: this request starts nothing any more, and a new press by somebody who may can. */
export const DECLINED_TASK_RETRY_REASONS = ["retry_authority_denied", "github_review_requester_mismatch", "retry_delegation_ended"] as const;
export const isDeclinedTaskRetryReason = (reason: unknown) => DECLINED_TASK_RETRY_REASONS.some(value => value === reason);
/** The recheck before an agent's accepted Retry is dispatched found its original basis gone (owner-agent-retry.ts). */
export const RETRY_DELEGATION_ENDED_MESSAGE =
  "The agent that pressed this Retry no longer presses it for the person (its switch or grant changed, the task no longer answers to them, or a person stopped the work or set it to Blocked). The person can press Retry.";

const REFUSALS_A_CLICK_CANNOT_CHANGE: ReadonlySet<string> = new Set([
  "github_review_source_unavailable", "cancelled_by_operator", "retry_source_changed", "workspace_owner_stop_required", "previous_execution_unverified",
]);

export function heldRetryOffersRetry(reason: string | null | undefined, cleanupSettling = false): boolean {
  if (!reason) return true;
  return !REFUSALS_A_CLICK_CANNOT_CHANGE.has(reason) && (reason !== "cleanup_quarantined" || !cleanupSettling);
}

/**
 * Index-backed batched latest attempt run lookup across issues using three
 * `LEFT JOIN LATERAL` probes (`issue_id`, `native_issue_id`, `context_snapshot->>'issueId'`)
 * without casting indexed UUID columns to text.
 */
export async function loadLatestAttemptRunIdsForIssues(
  db: Pick<Db, "select">,
  companyId: string,
  issueIds: readonly string[],
): Promise<Map<string, string>> {
  const uniqueIds = [...new Set(issueIds)];
  const latestByIssue = new Map<string, string>();
  if (!uniqueIds.length) return latestByIssue;
  const requested = sql`unnest(${sql.param(uniqueIds)}::text[]) as req_attempt_issues(issue_id)`;
  const reqIssueId = sql<string>`"req_attempt_issues"."issue_id"`;
  const reqUuid = canonicalExecutionUuid(reqIssueId);
  const byIssueId = db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(sql`${reqUuid} is not null`, eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, reqUuid), taskAttemptCondition()))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1).as("latest_attempt_by_issue");
  const byNativeIssueId = db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(sql`${reqUuid} is not null`, eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, reqUuid), taskAttemptCondition()))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1).as("latest_attempt_by_native");
  const byCtxIssueId = db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${reqIssueId}`, taskAttemptCondition()))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1).as("latest_attempt_by_ctx");
  const rows = await db.select({
    issueId: reqIssueId, issueRunId: byIssueId.id, issueRunCreatedAt: byIssueId.createdAt,
    nativeRunId: byNativeIssueId.id, nativeRunCreatedAt: byNativeIssueId.createdAt,
    ctxRunId: byCtxIssueId.id, ctxRunCreatedAt: byCtxIssueId.createdAt,
  }).from(requested).leftJoinLateral(byIssueId, sql`true`).leftJoinLateral(byNativeIssueId, sql`true`).leftJoinLateral(byCtxIssueId, sql`true`);
  for (const row of rows) {
    const candidates = [
      row.issueRunId && row.issueRunCreatedAt ? { id: row.issueRunId, createdAt: row.issueRunCreatedAt } : null,
      row.nativeRunId && row.nativeRunCreatedAt ? { id: row.nativeRunId, createdAt: row.nativeRunCreatedAt } : null,
      row.ctxRunId && row.ctxRunCreatedAt ? { id: row.ctxRunId, createdAt: row.ctxRunCreatedAt } : null,
    ].filter((c): c is { id: string; createdAt: Date } => c !== null);
    if (!candidates.length) continue;
    candidates.sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime() || (b.id > a.id ? 1 : b.id < a.id ? -1 : 0));
    latestByIssue.set(row.issueId, candidates[0]!.id);
  }
  return latestByIssue;
}

export async function resolveHeldTaskRetryRefusals(
  db: Pick<Db, "select">,
  companyId: string,
  candidates: ReadonlyMap<string, { sourceRunId: string; reason: string }>,
): Promise<Map<string, string>> {
  const resolved = new Map<string, string>();
  if (!candidates.size) return resolved;
  const latestByIssue = await loadLatestAttemptRunIdsForIssues(db, companyId, [...candidates.keys()]);
  for (const [issueId, candidate] of candidates) {
    if (candidate.sourceRunId === latestByIssue.get(issueId)) resolved.set(issueId, candidate.reason);
  }
  return resolved;
}

export async function heldTaskRetryRefusals(
  db: Pick<Db, "select" | "selectDistinctOn">,
  companyId: string,
  issueIds: string[],
): Promise<Map<string, string>> {
  if (!issueIds.length) return new Map();
  const issueId = sql<string>`${agentWakeupRequests.payload}->>'issueId'`;
  const rows = await db.selectDistinctOn([issueId], {
    issueId,
    sourceRunId: sql<string | null>`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}'`,
    reason: sql<string | null>`${agentWakeupRequests.payload}#>>'{executionWait,reason}'`,
  }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.reason, "task_retry"),
    sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
    isNull(agentWakeupRequests.runId),
    inArray(issueId, issueIds),
    sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' is not null`,
  )).orderBy(issueId, desc(agentWakeupRequests.requestedAt), desc(agentWakeupRequests.id));
  const candidates = new Map<string, { sourceRunId: string; reason: string }>();
  for (const row of rows) {
    if (row.reason && row.sourceRunId) candidates.set(row.issueId, { sourceRunId: row.sourceRunId, reason: row.reason });
  }
  return resolveHeldTaskRetryRefusals(db, companyId, candidates);
}
