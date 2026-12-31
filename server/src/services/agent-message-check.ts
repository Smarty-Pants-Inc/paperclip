import { and, eq, inArray, isNull, lte, sql } from "drizzle-orm";
import { agentMessages as messages, agents, agentWakeupRequests as wakes, heartbeatRuns as runs,
  issueComments, issues, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { queuedCommentInteractionDenial } from "./agent-interaction-delivery.js";
import { startAgentMessage, type MessageWake } from "./agent-message-delivery.js";
import { settleAgentMessageRun } from "./agent-message-finish.js";
import { deliverAgentMessageNotice } from "./agent-message-notice.js";
import { nextMessageCheck, returnAgentMessage, type AgentMessage } from "./agent-message-state.js";
import { personReview } from "./agent-messages.js";
import { steeredReleaseHoldsChat } from "./pending-steered-wake-release.js";
import { agentTaskWorkspaceHoldRefusesStart } from "./remote-workspace-writer-hold.js";

// Lease only the receipt. Never take a task lock while holding this lock.
async function claimDue(db: Db) {
  return db.transaction(async tx => {
    const [row] = await tx.select().from(messages).where(lte(messages.dueAt, new Date()))
      .orderBy(messages.dueAt, messages.commentId).limit(1).for("update", { skipLocked: true });
    if (row) await tx.update(messages).set({ dueAt: nextMessageCheck() }).where(eq(messages.commentId, row.commentId));
    return row;
  });
}

/** The row to start now; "with him" while a turn that has it is running; otherwise nothing to do yet. */
async function checkWaiting(db: Db, row: AgentMessage): Promise<AgentMessage | "with him" | undefined> {
  const { companyId, issueId, commentId } = row;
  return db.transaction(async tx => {
    const [task] = await tx.select({ status: issues.status, executionState: issues.executionState,
      assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId,
      executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId,
      conversationAgentId: issues.conversationAgentId, generation: issues.conversationSessionGeneration }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId))).for("update");
    const stillWaiting = and(eq(messages.commentId, commentId), eq(messages.state, "waiting"));
    const [current] = await tx.select().from(messages).where(stillWaiting);
    if (!current) return;
    const back = async (why: string) => { await returnAgentMessage(tx, commentId, why); return undefined; };
    if (!task || task.status === "cancelled") return back("cancelled");
    if (current.runId) {
      const [run] = await tx.select({ runId: runs.id, agentId: runs.agentId, status: runs.status })
        .from(runs).where(eq(runs.id, current.runId));
      if (run?.status === "running") return "with him" as const;
      if (run && ["queued", "scheduled_retry"].includes(run.status)) return;
      if (run) {
        // As on release, wait until the chat knows which messages the turn handed back.
        if (task.conversationAgentId && await steeredReleaseHoldsChat(tx, companyId, issueId)) return;
        await settleAgentMessageRun(tx, { issueId, ...run });
        return;
      }
      await tx.update(messages).set({ runId: null }).where(stillWaiting);
    }
    // An old writer may have closed the task without updating the receipt.
    if (task.status === "done") return back("person_done");
    if (personReview(task)) return;
    const agentId = task.assigneeAgentId;
    if (!agentId) return back("no_agent");
    const [owner] = await tx.select({ status: agents.status }).from(agents)
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    if (!owner || ["terminated", "pending_approval"].includes(owner.status)) return back("agent_unavailable");
    if (owner.status === "paused" || task.executionRunId || task.checkoutRunId) return;
    // A queued run doesn't yet own executionRunId. Neither it nor a saved
    // deferred start needs a second wake after a controller restart.
    const [busy] = await tx.select({ id: runs.id }).from(runs).where(and(eq(runs.companyId, companyId),
      eq(runs.issueId, issueId), inArray(runs.status, ["queued", "running", "scheduled_retry"]))).limit(1);
    if (busy) return;
    const [queued] = await tx.select({ id: wakes.id }).from(wakes).where(and(eq(wakes.companyId, companyId),
      eq(wakes.agentId, agentId), sql`${wakes.payload}->>'issueId' = ${issueId}`,
      sql`${wakes.status} in ('queued', 'claimed', 'deferred_issue_execution')`)).limit(1);
    if (queued) return;
    const [comment] = await tx.select({ generation: issueComments.conversationSessionGeneration }).from(issueComments)
      .where(and(eq(issueComments.id, commentId), eq(issueComments.issueId, issueId), isNull(issueComments.deletedAt)));
    if (!comment || (comment.generation !== null && comment.generation !== task.generation)) return back("message_unavailable");
    if (await queuedCommentInteractionDenial(tx, { companyId, issueId, agentId, commentId })) return back("permission_changed");
    if (await agentTaskWorkspaceHoldRefusesStart(tx as unknown as Db, { companyId, issueId, agentId })) return back("task_held");
    const [ready] = await tx.update(messages).set({ receiverAgentId: agentId, reason: null })
      .where(stillWaiting).returning();
    return ready;
  });
}

export async function checkAgentMessages(db: Db, wake: MessageWake, signal?: AbortSignal) {
  for (let n = 0; n < 32 && !signal?.aborted; n++) {
    const row = await claimDue(db);
    if (!row) break;
    try {
      if (row.state === "returned") {
        await deliverAgentMessageNotice(db, row.commentId, "returned");
      } else if (row.state === "waiting") {
        const ready = await checkWaiting(db, row);
        if (ready && ready !== "with him") await startAgentMessage(db, wake, ready);
        // A turn can work on it for hours. Then nobody waits, and "nobody has read it" would be wrong.
        if (ready !== "with him" && !row.delayedAt && row.createdAt.getTime() <= Date.now() - 3_600_000) {
          await deliverAgentMessageNotice(db, row.commentId, "delayed");
        }
      }
    } catch {
      logger.warn({ commentId: row.commentId }, "message check deferred");
    }
  }
}
