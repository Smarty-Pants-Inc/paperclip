import { isDeepStrictEqual } from "node:util";
import { isUuidLike, issueExecutionMonitorPolicySchema, PROVIDER_QUOTA_MONITOR_SERVICE_NAME } from "@paperclipai/shared";
import { agentWakeupRequests, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { and, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { z } from "zod";
import { forbidden, unprocessable } from "../errors.js";
import type { accessService } from "./access.js";
import { preDispatchResourceWaitSql } from "./pre-dispatch-execution-evidence.js";
import { authorizationDeniedDetails, type AuthorizationActor } from "./authorization.js";
import { applyIssueMonitorPolicyTransition, normalizeIssueExecutionPolicy, parseIssueExecutionState, redactIssueMonitorExternalRef, setIssueExecutionPolicyMonitorScheduledBy, stripMonitorFromExecutionPolicy } from "./issue-execution-policy.js";

type NormalizedExecutionPolicy = ReturnType<typeof normalizeIssueExecutionPolicy>;

export function monitorPoliciesEqual(
  left: NormalizedExecutionPolicy | null,
  right: NormalizedExecutionPolicy | null,
) {
  return (
    JSON.stringify(left?.monitor ?? null) ===
    JSON.stringify(right?.monitor ?? null)
  );
}

/** Fork: whether two stored policies differ in anything but the monitor. A new, moved or removed timer alone does not count. */
export function policiesDifferBesidesMonitor(left: unknown, right: unknown) {
  const [before, after] = [left, right].map(policy => stripMonitorFromExecutionPolicy(normalizeIssueExecutionPolicy(policy)));
  return !isDeepStrictEqual(before, after);
}

export function applyActorMonitorScheduledBy(
  policy: NormalizedExecutionPolicy | null,
  actorType: "agent" | "user",
) {
  return setIssueExecutionPolicyMonitorScheduledBy(
    policy,
    actorType === "user" ? "board" : "assignee",
  );
}

type SelfWakeMonitor = { recoveryPolicy?: string | null; serviceName?: string | null; scheduledBy?: string | null };

function isSelfWakeMonitor(monitor: SelfWakeMonitor | null) {
  return !monitor || ((monitor.recoveryPolicy ?? "wake_owner") === "wake_owner"
    && monitor.serviceName !== PROVIDER_QUOTA_MONITOR_SERVICE_NAME
    && (monitor.scheduledBy ?? "assignee") === "assignee");
}

export async function assertCanManageIssueMonitor(
  accessSvc: Pick<ReturnType<typeof accessService>, "decide">,
  req: { actor: AuthorizationActor },
  companyId: string,
  assigneeAgentId: string | null,
  monitorChanged: boolean,
  ownTask?: { monitor: SelfWakeMonitor | null; existing: SelfWakeMonitor | null },
) {
  if (!monitorChanged) return;
  if (req.actor.type === "board") return;
  const isAssignee =
    req.actor.type === "agent" &&
    !!req.actor.agentId &&
    req.actor.agentId === assigneeAgentId;
  const runtimeDecision = await accessSvc.decide({
    actor: req.actor,
    action: "runtime:manage",
    resource: { type: "company", companyId },
  });
  const ownTaskSelfWake =
    ownTask &&
    isAssignee &&
    runtimeDecision.reason === "deny_low_trust_boundary" &&
    isSelfWakeMonitor(ownTask.monitor) &&
    isSelfWakeMonitor(ownTask.existing);
  if (!runtimeDecision.allowed && !ownTaskSelfWake) {
    throw forbidden(
      runtimeDecision.explanation,
      authorizationDeniedDetails(runtimeDecision),
    );
  }
  if (isAssignee) return;
  throw forbidden(
    "Only the assignee agent or a user can manage issue monitors",
  );
}

export function summarizeIssueMonitor(
  issue: {
    monitorNextCheckAt?: Date | null;
    monitorLastTriggeredAt?: Date | null;
    monitorAttemptCount?: number | null;
    monitorNotes?: string | null;
    monitorScheduledBy?: string | null;
    executionState?: unknown;
  },
  policy: NormalizedExecutionPolicy | null,
) {
  const state = parseIssueExecutionState(issue.executionState);
  return {
    nextCheckAt:
      issue.monitorNextCheckAt?.toISOString() ??
      policy?.monitor?.nextCheckAt ??
      null,
    lastTriggeredAt:
      issue.monitorLastTriggeredAt?.toISOString() ??
      state?.monitor?.lastTriggeredAt ??
      null,
    attemptCount:
      issue.monitorAttemptCount ?? state?.monitor?.attemptCount ?? 0,
    notes:
      policy?.monitor?.notes ??
      issue.monitorNotes ??
      state?.monitor?.notes ??
      null,
    scheduledBy:
      issue.monitorScheduledBy ??
      policy?.monitor?.scheduledBy ??
      state?.monitor?.scheduledBy ??
      null,
    ...(policy?.monitor?.wakeWhen ? { wakeWhen: policy.monitor.wakeWhen } : {}),
    kind: policy?.monitor?.kind ?? state?.monitor?.kind ?? null,
    serviceName:
      policy?.monitor?.serviceName ?? state?.monitor?.serviceName ?? null,
    externalRef: redactIssueMonitorExternalRef(
      policy?.monitor?.externalRef ?? state?.monitor?.externalRef ?? null,
    ),
    timeoutAt: policy?.monitor?.timeoutAt ?? state?.monitor?.timeoutAt ?? null,
    maxAttempts:
      policy?.monitor?.maxAttempts ?? state?.monitor?.maxAttempts ?? null,
    recoveryPolicy:
      policy?.monitor?.recoveryPolicy ?? state?.monitor?.recoveryPolicy ?? null,
    status: state?.monitor?.status ?? (policy?.monitor ? "scheduled" : null),
    clearReason: state?.monitor?.clearReason ?? null,
  };
}

export const setTaskMonitorSchema = z.object({
  taskId: z.string().uuid().optional(),
  idempotencyKey: z.string().trim().min(1).max(240),
  monitor: issueExecutionMonitorPolicySchema.omit({ scheduledBy: true, wakeBooking: true }).extend({
    notes: z.string().trim().min(1).max(500),
  }).strict().refine(monitor => monitor.serviceName !== PROVIDER_QUOTA_MONITOR_SERVICE_NAME, {
    message: "This serviceName is reserved for server-owned quota recovery; use a different service name for an ordinary task check",
    path: ["serviceName"],
  }).nullable(),
}).strict();

export function validateMonitorDates(monitor: z.infer<typeof setTaskMonitorSchema>["monitor"], now = new Date()) {
  if (monitor && Date.parse(monitor.nextCheckAt) <= now.getTime()) {
    throw unprocessable("Monitor nextCheckAt must be in the future");
  }
  if (monitor?.timeoutAt && Date.parse(monitor.timeoutAt) <= Date.parse(monitor.nextCheckAt)) {
    throw unprocessable("Monitor timeoutAt must be later than nextCheckAt");
  }
}

/** Caller holds the issue lock; merge only monitor state, never review policy. */
export function prepareIssueMonitorUpdate(
  issue: typeof issues.$inferSelect,
  monitor: z.infer<typeof setTaskMonitorSchema>["monitor"],
  actor: AuthorizationActor,
  now = new Date(),
  options: { blockedCheck?: boolean } = {},
) {
  validateMonitorDates(monitor, now);
  const previousPolicy = normalizeIssueExecutionPolicy(issue.executionPolicy);
  // A blocked check cannot take over (or clear) a board booking or a
  // provider recovery that was scheduled in the meantime.
  if (options.blockedCheck && (!isSelfWakeMonitor(monitor) || !isSelfWakeMonitor(previousPolicy?.monitor ?? null))) {
    throw forbidden("A blocked check can only manage its own ordinary follow-up");
  }
  const policy = applyActorMonitorScheduledBy(normalizeIssueExecutionPolicy({
    ...previousPolicy, monitor,
  }), actor.type === "board" ? "user" : "agent");
  const transition = applyIssueMonitorPolicyTransition({
    issue, policy, previousPolicy, requestedAssigneePatch: {},
    actor: { agentId: actor.agentId ?? null, userId: actor.userId ?? null },
    monitorExplicitlyUpdated: true,
    blockedMonitorFollowup: options.blockedCheck,
  });
  // Normalization supplies monitor defaults, but must not rewrite unrelated
  // review/authorization settings (including forward-compatible policy fields).
  const storedPolicy = { ...(issue.executionPolicy ?? {}) };
  if (policy?.monitor) storedPolicy.monitor = policy.monitor;
  else delete storedPolicy.monitor;
  return { ...transition.patch, executionPolicy: Object.keys(storedPolicy).length ? storedPolicy : null } as Partial<typeof issues.$inferInsert>;
}

/** A saved result can settle into this schedule even if its limits elapsed
 * during workspace recovery. The scheduler owns applying those limits next. */
export function scheduledIssueMonitorWait(
  issue: Pick<typeof issues.$inferSelect, "assigneeAgentId" | "assigneeUserId" | "status" | "monitorNextCheckAt" | "executionPolicy">,
  agentId: string,
): string | null {
  if (issue.assigneeAgentId !== agentId || issue.assigneeUserId ||
      !["in_progress", "in_review", "blocked"].includes(issue.status) || !issue.monitorNextCheckAt) return null;
  const monitor = normalizeIssueExecutionPolicy(issue.executionPolicy)?.monitor;
  if (!monitor || (monitor.wakeBooking && monitor.wakeBooking.agentId !== agentId) ||
      monitor.serviceName === PROVIDER_QUOTA_MONITOR_SERVICE_NAME ||
      Date.parse(monitor.nextCheckAt) !== issue.monitorNextCheckAt.getTime()) return null;
  return issue.monitorNextCheckAt.toISOString();
}

/** New provider results still need an unexpired, unexhausted monitor. */
export function eligibleIssueMonitorWait(
  issue: typeof issues.$inferSelect,
  agentId: string,
  now = new Date(),
): string | null {
  const nextCheckAt = scheduledIssueMonitorWait(issue, agentId);
  if (!nextCheckAt) return null;
  const monitor = normalizeIssueExecutionPolicy(issue.executionPolicy)!.monitor!;
  if ((monitor.timeoutAt && Date.parse(monitor.timeoutAt) <= now.getTime()) ||
      (monitor.maxAttempts != null && issue.monitorAttemptCount >= monitor.maxAttempts)) return null;
  return nextCheckAt;
}

export async function verifyIssueMonitorWake(
  db: Pick<Db, "select">,
  input: {
    companyId: string;
    issueId: string;
    agentId: string;
    contextSnapshot: Record<string, unknown> | null | undefined;
    wakeupRequestId?: string | null;
    runId?: string;
    issue?: Pick<
      typeof issues.$inferSelect,
      "assigneeAgentId" | "assigneeUserId" | "status" | "monitorNextCheckAt" | "monitorWakeRequestedAt"
    > & { executionPolicy?: typeof issues.$inferSelect["executionPolicy"] } | null;
  },
): Promise<boolean> {
  const context = input.contextSnapshot;
  if (!context) return false;
  // An expired check uses a separate status-only owner wake. Verify it
  // against its own claim/receipt, never against an ordinary check's key.
  const serverRetry = typeof context.retryOfRunId === "string" && context.retryOfRunId.length > 0;
  const recovery = context.source === "issue.monitor.recovery" &&
    (context.wakeReason === "issue_monitor_recovery" || serverRetry) && context.recoveryIntent === "status_only" &&
    context.allowDeliverableWork === false && context.allowDocumentUpdates === false;
  const nextCheckAt = typeof context.nextCheckAt === "string" && context.nextCheckAt.length > 0 ? context.nextCheckAt : null;
  if (!nextCheckAt) return false;
  const joined = context.source === "issue.comment";
  if (joined && (input.issue || context.dependencyBlockedInteraction !== true ||
      context.allowDeliverableWork === false || context.recoveryIntent === "status_only")) return false;
  if (!joined && !recovery && (context.source !== "issue.monitor" ||
      (context.wakeReason !== "issue_monitor_due" && !serverRetry))) return false;
  if (input.issue) {
    if (recovery && input.issue.status !== "blocked") return false;
    if (!input.issue.monitorWakeRequestedAt || !input.issue.monitorNextCheckAt) return false;
    const executionPolicy =
      input.issue.executionPolicy !== undefined
        ? input.issue.executionPolicy
        : (await db
            .select({ executionPolicy: issues.executionPolicy })
            .from(issues)
            .where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId)))
            .limit(1))[0]?.executionPolicy ?? null;
    return scheduledIssueMonitorWait({ ...input.issue, executionPolicy }, input.agentId) === nextCheckAt;
  }
  const receipt = context.monitorWakeupRequestId;
  if (joined || (serverRetry && (recovery || receipt != null))) {
    if (!input.runId || typeof receipt !== "string" || !isUuidLike(receipt)) return false;
    // The scheduler asks about the original turn before the retry exists.
    // Only its own pre-dispatch wait can admit a joined comment here.
    if (!serverRetry) return hasMonitorReceipt(db, input, nextCheckAt, false, receipt, "waiting");
    if (typeof context.retryOfRunId !== "string" || !isUuidLike(context.retryOfRunId)) return false;
    const [retry] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.issueId, input.issueId),
      eq(heartbeatRuns.retryOfRunId, context.retryOfRunId),
      sql`${heartbeatRuns.contextSnapshot}->>'monitorWakeupRequestId' = ${receipt}`,
    )).limit(1);
    return Boolean(retry) && hasMonitorReceipt(db, input, nextCheckAt, recovery, receipt, "retry");
  }
  return hasMonitorReceipt(db, input, nextCheckAt, recovery, serverRetry ? null : input.wakeupRequestId);
}

async function hasMonitorReceipt(
  db: Pick<Db, "select">,
  input: { companyId: string; issueId: string; agentId: string; runId?: string },
  nextCheckAt: string,
  recovery: boolean,
  wakeupRequestId?: string | null,
  mode: "ordinary" | "waiting" | "retry" = "ordinary",
) {
  const [wake] = await db
    .select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
    .from(agentWakeupRequests)
    .innerJoin(issues, and(
      eq(issues.id, input.issueId),
      eq(issues.companyId, input.companyId),
      eq(issues.assigneeAgentId, input.agentId),
      isNull(issues.assigneeUserId),
      recovery ? eq(issues.status, "blocked") : inArray(issues.status, ["in_progress", "in_review", "blocked"]),
    ))
    .where(and(
      eq(agentWakeupRequests.companyId, input.companyId),
      eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.reason, recovery ? "issue_monitor_recovery" : "issue_monitor_due"),
      ne(agentWakeupRequests.status, "skipped"),
      eq(agentWakeupRequests.idempotencyKey, `${recovery ? "issue-monitor-recovery" : "issue-monitor"}:${input.issueId}:${nextCheckAt}`),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      sql`${agentWakeupRequests.payload}->>'nextCheckAt' = ${nextCheckAt}`,
      wakeupRequestId ? eq(agentWakeupRequests.id, wakeupRequestId) : undefined,
    ))
    .limit(1);
  if (!wake) return false;
  if (wake.status !== "cancelled" && mode !== "waiting") return true;
  // A resource wait cancels the receipt, not the check. Before a retry
  // exists, the gate must be evaluating the exact turn that hit the wait.
  if (!wakeupRequestId || !wake.runId || (mode !== "retry" && input.runId !== wake.runId)) return false;
  const [wait] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, wake.runId), eq(heartbeatRuns.wakeupRequestId, wakeupRequestId),
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    eq(heartbeatRuns.issueId, input.issueId), preDispatchResourceWaitSql("heartbeat_runs"),
    sql`${heartbeatRuns.resultJson}->'cancellation' @> '{"expected":true,"source":"control_plane","initiator":{"type":"system"}}'::jsonb`,
    sql`${heartbeatRuns.resultJson}->'personStop' is null`,
  )).limit(1);
  return Boolean(wait);
}

/** Called under the native task/run lock. Keep the comment's source intact:
 * this authorizes a follow-up booking, never checkout or dependency bypass. */
export async function isBlockedMonitorTurn(
  db: Pick<Db, "select">,
  issue: Pick<typeof issues.$inferSelect, "id" | "status" | "executionRunId" | "monitorLastTriggeredAt" | "monitorAttemptCount">,
  run: { id: string; nativeIssueId: string | null; companyId: string; agentId: string;
    retryOfRunId: string | null; contextSnapshot: Record<string, unknown> | null },
): Promise<boolean> {
  const wake = run.contextSnapshot;
  if (issue.status !== "blocked" || issue.id !== run.nativeIssueId || issue.executionRunId !== run.id ||
      !issue.monitorLastTriggeredAt || !wake || wake.allowDeliverableWork === false || wake.recoveryIntent === "status_only") return false;
  if (wake.source === "issue.monitor" && wake.wakeReason === "issue_monitor_due") return true;
  const retry = run.retryOfRunId !== null && run.retryOfRunId === wake.retryOfRunId;
  const joinedComment = wake.source === "issue.comment" && (wake.wakeReason === "issue_commented" || retry);
  if (!(wake.source === "issue.monitor" && retry) && !joinedComment) return false;
  if (wake.monitorAttemptCount !== issue.monitorAttemptCount || typeof wake.nextCheckAt !== "string" ||
      typeof wake.monitorWakeupRequestId !== "string" || !isUuidLike(wake.monitorWakeupRequestId)) return false;
  return hasMonitorReceipt(db, { companyId: run.companyId, issueId: issue.id, agentId: run.agentId },
    wake.nextCheckAt, false, wake.monitorWakeupRequestId, retry ? "retry" : undefined);
}
