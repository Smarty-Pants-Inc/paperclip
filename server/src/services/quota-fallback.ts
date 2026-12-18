import { and, desc, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import {
  agents, agentWakeupRequests, chatConversations, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, type Db,
} from "@paperclipai/db";
import { isAntigravityAgent, isUuidLike } from "@paperclipai/shared";
import { HttpError, unprocessable } from "../errors.js";
import { persistActivity, publishActivity } from "./activity-log.js";
import { assertAssignableAgent } from "./agent-assignability.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { hasPendingRunCleanup } from "./execution-blocker.js";
import { issueService } from "./issues.js";
import { taskAttemptCondition } from "./task-retry-eligibility.js";
import { readTaskRetryHold } from "./task-retry-hold.js";
import { hasRequiredWorkspaceRecovery } from "./workspace-restore-recovery-state.js";

/** Snapshot the root requester once, before dispatch. UNION also terminates a malformed parent cycle. */
export async function readQuotaAttribution(db: Db, binding: { companyId: string; issueId: string; runId: string }, accountSha256: string) {
  const { companyId, issueId, runId } = binding;
  const [root] = await db.execute<{ id: string; requester: string | null; agent: string | null }>(sql`
    with recursive lineage as (
      select id, parent_id, created_by_user_id, created_by_agent_id from ${issues}
        where company_id = ${companyId} and id = ${issueId}
      union
      select p.id, p.parent_id, p.created_by_user_id, p.created_by_agent_id from ${issues} p
        join lineage l on l.parent_id = p.id where p.company_id = ${companyId}
    ) select l.id, coalesce(l.created_by_user_id, r.responsible_user_id) as requester, l.created_by_agent_id as agent
      from ${heartbeatRuns} r left join lineage l on l.parent_id is null
      where r.company_id = ${companyId} and r.id = ${runId}`);
  return { companyId, rootIssueId: root?.id ?? null, requesterUserId: root?.requester ?? null,
    requesterAgentId: root?.agent ?? null, accountSha256 };
}

/** Operator choice, not a model-routing rule. Validate on save and again under the task lock. */
export async function quotaFallbackAgent(db: Db, companyId: string, id: unknown) {
  if (id == null) return null;
  const [agent] = typeof id === "string" && isUuidLike(id) ? await db.select({
    id: agents.id, name: agents.name, adapterType: agents.adapterType, adapterConfig: agents.adapterConfig,
  }).from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, id),
    eq(agents.lifecycleState, "ready"), inArray(agents.status, ["active", "idle", "running"]))).for("share") : [];
  if (!agent || isAntigravityAgent(agent)) {
    throw unprocessable("Choose an active, non-Antigravity quota fallback agent in this company.");
  }
  await assertAssignableAgent(db, companyId, agent.id);
  return agent;
}

/** A provider refusal and a never-dispatched wait are the only handoff boundaries. */
export async function continueAfterQuota(db: Db, input: {
  companyId: string; issueId: string; runId: string; agentId: string; resetAt: Date | null;
  actionId?: string;
}) {
  const { companyId, issueId, runId, agentId, actionId } = input;
  const result = await db.transaction(async tx => {
    const store = tx as unknown as Db;
    const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
    if (!task || task.assigneeAgentId !== agentId || task.conversationAgentId || task.hiddenAt ||
        (task.executionRunId && task.executionRunId !== runId) || (task.checkoutRunId && task.checkoutRunId !== runId) ||
        (actionId ? task.status !== "blocked" : !["todo", "in_progress"].includes(task.status)) ||
        await readTaskRetryHold(store, task)) return null;
    const [binding] = await tx.select({ id: chatConversations.id }).from(chatConversations)
      .where(and(eq(chatConversations.companyId, companyId), eq(chatConversations.issueId, issueId))).limit(1);
    if (binding) return null;
    // Assignment invalidates outstanding person requests. A board Retry can
    // already own the next turn even though it has not created a run yet.
    const [person] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.requestedByActorType, "user"),
      inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"]),
      or(isNull(agentWakeupRequests.runId), ne(agentWakeupRequests.runId, runId)),
      sql`coalesce(${agentWakeupRequests.payload}->>'issueId', ${agentWakeupRequests.payload}->>'taskId',
        ${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,issueId}',
        ${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,taskId}') = ${issueId}`)).limit(1);
    if (person) return null;
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`), taskAttemptCondition()))
      .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1).for("update");
    if (run?.id !== runId || run.agentId !== agentId || !run.finishedAt || run.resultJson?.personStop ||
        run.resultJson?.startupCancellation || run.resultJson?.nativeCancellation || run.resultJson?.personStopHeld) return null;
    const holds = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId), inArray(issueRecoveryActions.status, ["active", "escalated"]))).for("update");
    if (actionId) {
      const [hold] = holds;
      const block = hold?.evidence?.nativeFailureBlock as { runId?: string; statusVersion?: number } | undefined;
      if (holds.length !== 1 || hold.id !== actionId || hold.status !== "active" || hold.resolvedAt ||
          hold.kind !== "active_run_watchdog" || hold.cause !== "native_provider_usage_limit" ||
          hold.evidence?.runId !== runId || hold.evidence.providerLimitResume || block?.runId !== runId ||
          block.statusVersion !== task.statusVersion || hasRequiredWorkspaceRecovery(hold.evidence) || hold.evidence.systemRecovery ||
          run.nativeIssueId !== issueId || run.status !== "failed" || run.errorCode !== hold.cause) return null;
      const [terminal] = await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
        eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
        eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.phase, "terminal_failure")));
      if (!terminal) return null;
      if (await hasPendingRunCleanup(store, companyId, runId)) return { pending: true } as const;
    } else if (holds.length || run.status !== "cancelled" || run.errorCode !== "provider_limit_wait") return null;

    const [source] = await tx.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId))).for("share");
    if (!source || !isAntigravityAgent(source) || source.lifecycleState !== "ready" ||
        !["active", "idle", "running", "error"].includes(source.status)) return null;
    const configured = source.runtimeConfig?.quotaFallbackAgentId;
    const target = await quotaFallbackAgent(store, companyId, configured).catch((error: unknown) => {
      if (!(error instanceof HttpError)) throw error;
      return null;
    });
    const model = target?.adapterConfig?.model;
    const reset = input.resetAt ? `Google reports a reset at ${input.resetAt.toISOString()}.` : "Google did not report a reset time.";
    const decision = target
      ? `Reassigned to ${target.name} (${target.adapterType}, configured model: ${typeof model === "string" && model ? model : "default"}) to continue from this task thread in a fresh session.`
      : `${configured == null ? "No quota fallback agent is configured" : "The configured quota fallback agent is unavailable or invalid"}. The task remains on hold.`;
    const svc = issueService(db);
    const key = `quota-fallback:${runId}`;
    const clientRequestId = target ? key : `${key}:held`;
    // A hold can be read again on restart. Only user comments deduplicate automatically.
    if (!target && (await tx.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
      eq(issueComments.authorType, "system"), eq(issueComments.clientRequestId, clientRequestId))).limit(1)).length) return null;
    const comment = await svc.addComment(issueId, `Antigravity quota exhausted. ${reset} ${decision}`, {}, {
      authorType: "system", clientRequestId,
      presentation: { kind: "system_notice", tone: "warning", detailsDefaultOpen: false },
    }, tx);
    if (!target) return null;
    const updated = await svc.update(issueId, { companyGuard: companyId, assigneeAgentId: target.id,
      assigneeUserId: null, assigneeAdapterOverrides: null, status: "todo" }, tx);
    if (updated?.assigneeAgentId !== target.id) throw new Error("quota_fallback_assignment_changed");
    const [wake] = await tx.insert(agentWakeupRequests).values({ companyId, agentId: target.id,
      source: "assignment", triggerDetail: "system", reason: "issue_assigned", status: "deferred_issue_execution",
      requestedByActorType: "system", requestedByActorId: "quota-fallback", idempotencyKey: key,
      payload: { issueId, taskId: issueId,
        // The settled-hold drain verifies this exact terminal failure; the ordinary
        // stranded-assignment drain requires a committed (successful) finalization.
        ...(actionId ? { executionWait: { reason: "execution_recovery", recoveryActionId: actionId } } : {}),
        _paperclipWakeContext: { issueId, taskId: issueId, wakeReason: "issue_assigned", forceFreshSession: true },
      },
    }).returning({ id: agentWakeupRequests.id });
    if (actionId) {
      const now = new Date();
      await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "delegated", resolvedAt: now, updatedAt: now,
        resolutionNote: decision, evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
          providerLimitResume: { state: "reassigned", requestId: wake.id, agentId: target.id },
        })}::jsonb` }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, actionId)));
    }
    await notifyDeferredExecutionWork(tx, { companyId, requestId: wake.id });
    const { publication } = await persistActivity(store, { companyId, actorType: "system", actorId: "quota-fallback",
      action: "issue.updated", entityType: "issue", entityId: issueId, runId,
      details: { assigneeAgentId: target.id, previousAssigneeAgentId: agentId, commentId: comment.id, requestId: wake.id } });
    return { publication, requestId: wake.id };
  });
  if (result && "publication" in result && result.publication) publishActivity(result.publication);
  return result;
}
