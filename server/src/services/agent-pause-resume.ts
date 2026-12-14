import { and, eq, gt, ne, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { isAgentStatusInvokable } from "@paperclipai/shared";
import { getExecutionBlocker } from "./execution-blocker.js";
import { ISSUE_TREE_RESUME_EXECUTABLE_STATUSES } from "./issue-tree-control.js";

type Wakeup = (agentId: string, opts: {
  source: "assignment";
  triggerDetail: "system";
  reason: string;
  payload: Record<string, unknown>;
  requestedByActorType: "system";
  requestedByActorId: string;
  idempotencyKey: string;
  contextSnapshot: Record<string, unknown>;
}) => Promise<unknown>;

/** A Pause older than this is not restarted by a later Resume. */
const RESUME_LOOKBACK = sql`interval '7 days'`;

export function agentPauseResumeWakeKey(runId: string) {
  return `agent-pause-resume:${runId}`;
}

const runIssueId = sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')`;

/**
 * A person's agent Pause of a live Pi turn stops only that turn (pause-turn-before-cancel.ts): the run
 * succeeds through its result, and its task waits as a person's Stop leaves it. The Pause meant "not
 * now", not "stop this work", so once the agent can run again, restart the work that turn was doing,
 * once, as a task Pause's Resume does (issue-tree-resume.ts). The agent's Resume and the stopped run's
 * end both call this, so neither order loses the restart; a claim on the run keeps it to one.
 *
 * Skipped: a turn a person's Stop (or a task Pause) ended, a task that moved on (a newer run, another
 * assignee, a closed or blocked task), and an agent that is still held.
 */
export async function resumeAgentPauseTurnStops(db: Db, input: { companyId: string; agentId: string; runId?: string }, wakeup: Wakeup) {
  const [agent] = await db.select({ status: agents.status, holds: agents.lifecycleHolds }).from(agents)
    .where(and(eq(agents.id, input.agentId), eq(agents.companyId, input.companyId)));
  if (!agent || !isAgentStatusInvokable(agent.status) || (agent.holds ?? []).length > 0) return;
  const stopped = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt, issueId: runIssueId })
    .from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      input.runId ? eq(heartbeatRuns.id, input.runId) : undefined,
      eq(heartbeatRuns.status, "succeeded"),
      sql`${heartbeatRuns.createdAt} > now() - ${RESUME_LOOKBACK}`,
      sql`${heartbeatRuns.resultJson} ? 'pauseTurnStop'`,
      sql`not (${heartbeatRuns.resultJson} ? 'personStop')`,
      sql`not (${heartbeatRuns.resultJson} ? 'treeHoldTurnStop')`,
      sql`not (${heartbeatRuns.resultJson} ? 'agentPauseResume')`,
    ));
  for (const run of stopped) {
    if (!run.issueId) continue;
    const [issue] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId,
      assigneeUserId: issues.assigneeUserId, hiddenAt: issues.hiddenAt }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), sql`${issues.id}::text = ${run.issueId}`));
    if (!issue || issue.assigneeAgentId !== input.agentId || issue.assigneeUserId || issue.hiddenAt
      || !ISSUE_TREE_RESUME_EXECUTABLE_STATUSES.includes(issue.status)) continue;
    // Work that went on after the stop (a person's message answered, another restart) owns the task now.
    const [newer] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.companyId), sql`${runIssueId} = ${run.issueId}`,
      ne(heartbeatRuns.id, run.id), gt(heartbeatRuns.createdAt, run.createdAt))).limit(1);
    if (newer || await getExecutionBlocker(db, input.companyId, run.issueId)) continue;
    const claimedAt = new Date().toISOString();
    const [claimed] = await db.update(heartbeatRuns).set({
      resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ agentPauseResume: { claimedAt } })}::jsonb`,
    }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId),
      sql`not (${heartbeatRuns.resultJson} ? 'agentPauseResume')`)).returning({ id: heartbeatRuns.id });
    if (!claimed) continue;
    const key = agentPauseResumeWakeKey(run.id);
    try {
      await wakeup(input.agentId, {
        source: "assignment",
        triggerDetail: "system",
        reason: "agent_pause_resumed",
        payload: { issueId: run.issueId, interruptedRunId: run.id },
        requestedByActorType: "system",
        requestedByActorId: "system",
        idempotencyKey: key,
        // interruptedRunId tells the next turn that this run was cut short (execution-continuation.ts).
        contextSnapshot: { issueId: run.issueId, taskId: run.issueId, wakeReason: "agent_pause_resumed",
          source: "agent.pause_resume", interruptedRunId: run.id },
      });
    } catch {
      // Handled below: no saved wake means the claim is released for a later Resume or run end.
    }
    const [receipt] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.idempotencyKey, key), ne(agentWakeupRequests.status, "skipped"))).limit(1);
    if (receipt) continue;
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'agentPauseResume'` })
      .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId),
        sql`${heartbeatRuns.resultJson}->'agentPauseResume'->>'claimedAt' = ${claimedAt}`));
  }
}
