import { and, eq, isNull, ne, or, sql } from "drizzle-orm";
import { agentTaskSessions, type Db, issues } from "@paperclipai/db";
import { getServerAdapter } from "../../adapters/index.js";
import { logActivityAfterCommit } from "../activity-log.js";
import { lastTurnRefused } from "./native-provider-failure-evidence.js";

/**
 * Fork: a conversation whose last turn was refused is not started again by an agent's comment or by the end of a blocker, however
 * the task's hold has changed since. The refused text stands in it, so the refusal would only repeat. A person can start it. A
 * fresh session is another conversation: it starts as any other does.
 */

/** The last turn of this agent on the task that did anything was refused, and its conversation is still the one that the agent
 * would go on with there. After a fresh session, or when the saved conversation is gone, no refused text stands. */
export async function refusedTextStands(db: Db, task: { companyId: string; issueId: string; agentId: string }): Promise<boolean> {
  return savedConversationIs(db, task, (await lastTurnRefused(db, task))?.nativeSessionId ?? null);
}

/** Whether the agent's saved conversation on the task is this one. */
export async function savedConversationIs(db: Db, task: { companyId: string; issueId: string; agentId: string }, sessionId: string | null): Promise<boolean> {
  if (!sessionId) return false;
  // An older session can stand under the task's own name (getTaskSession in heartbeat/run-state.ts). The adapter reads what it saved.
  const saved = await db.select({ adapterType: agentTaskSessions.adapterType, params: agentTaskSessions.sessionParamsJson }).from(agentTaskSessions)
    .where(and(eq(agentTaskSessions.companyId, task.companyId), eq(agentTaskSessions.agentId, task.agentId),
      sql`${agentTaskSessions.taskKey} in (${task.issueId}, (select ${issues.identifier} from ${issues} where ${issues.id} = ${task.issueId}))`));
  return saved.some(row => getServerAdapter(row.adapterType).sessionCodec?.deserialize(row.params)?.sessionId === sessionId);
}

/** What the refused task waited for has ended, and its refused text still stands in the conversation: a person decides. In the
 * transaction that holds the task's lock, instead of the wake. Returns since when the task is blocked. */
export async function holdRefusedTaskAgain(tx: Db, issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "blockedTransitionAt">): Promise<Date | null> {
  const unblockDescriptor = { owner: "board" as const, action: "What this task waited for is done, but a model refused its text, and that text still stands in the conversation. "
    + "Change the text and start a fresh session, or give the work to another agent." };
  // A hold that somebody has written since stays. The time makes the person's card a new one: an earlier one can be dismissed.
  const now = new Date();
  const [held] = await tx.update(issues).set({ status: "blocked", unblockDescriptor, blockedTransitionAt: now, updatedAt: now }).where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId),
    or(ne(issues.status, "blocked"), isNull(issues.unblockDescriptor)))).returning({ id: issues.id });
  if (!held) return issue.blockedTransitionAt;
  await logActivityAfterCommit(tx, { companyId: issue.companyId, actorType: "system", actorId: "refused-task", entityType: "issue", entityId: issue.id,
    action: "issue.updated", details: { status: "blocked", unblockDescriptor, source: "refused_task_held_again", _previous: { status: issue.status } } });
  return now;
}
