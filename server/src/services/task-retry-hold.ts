import { and, eq, inArray } from "drizzle-orm";
import { agents, authUsers, issues, issueTreeHolds, type Db } from "@paperclipai/db";

/** Why Retry is refused on a held task. The API's 409 and the page carry the same words. */
export const TASK_RETRY_HELD_CODE = "task_retry_held";

/** A board hold: a paused subtree containing the task (issue_tree_holds mode "pause"), such as a custody hold.
 * Agent, project and company pauses are not holds here: a Retry under them saves files and never runs the agent. */
export type TaskRetryHold = { kind: "tree_hold"; holdId: string; rootIssueId: string; rootIdentifier: string | null;
  ownTask: boolean; reason: string | null; placedBy: string | null };

const clip = (text: string | null | undefined) => {
  const trimmed = text?.trim();
  return trimmed ? (trimmed.length > 200 ? `${trimmed.slice(0, 199)}…` : trimmed) : null;
};

/** One sentence naming the hold, who placed it and why, and the way on. A hold
 * placed on another task (a parent) is named only generically: its reason, placer
 * and identifier belong to that task, which this task's reader may not see. */
export function taskRetryHoldMessage(hold: TaskRetryHold): string {
  if (!hold.ownTask) return "Retry is unavailable. This task is under a hold on a parent task. Release that hold to retry.";
  const reason = clip(hold.reason);
  return `Retry is unavailable. This task is on hold${hold.placedBy ? `, placed by ${hold.placedBy}` : ""}`
    + `${reason ? ` (reason: ${reason})` : ""}. Release the hold to retry.`;
}

/** The hold details this task's reader may see: a parent's hold keeps only its ids. */
export function visibleTaskRetryHold(hold: TaskRetryHold): TaskRetryHold {
  return hold.ownTask ? hold : { ...hold, rootIdentifier: null, reason: null, placedBy: null };
}

/** Names of the people or agents who placed these tree holds. */
export async function treeHoldPlacers(db: Db, companyId: string, holdIds: readonly string[]) {
  if (!holdIds.length) return new Map<string, string | null>();
  const holds = await db.select({ id: issueTreeHolds.id, actorType: issueTreeHolds.createdByActorType,
    userId: issueTreeHolds.createdByUserId, agentId: issueTreeHolds.createdByAgentId })
    .from(issueTreeHolds).where(and(eq(issueTreeHolds.companyId, companyId), inArray(issueTreeHolds.id, [...holdIds])));
  const userIds = [...new Set(holds.flatMap(hold => hold.userId ? [hold.userId] : []))];
  const agentIds = [...new Set(holds.flatMap(hold => hold.agentId ? [hold.agentId] : []))];
  const [users, agentRows] = await Promise.all([
    userIds.length ? db.select({ id: authUsers.id, name: authUsers.name }).from(authUsers).where(inArray(authUsers.id, userIds)) : [],
    agentIds.length ? db.select({ id: agents.id, name: agents.name }).from(agents)
      .where(and(eq(agents.companyId, companyId), inArray(agents.id, agentIds))) : [],
  ]);
  const userName = new Map(users.map(user => [user.id, user.name]));
  const agentName = new Map(agentRows.map(agent => [agent.id, agent.name]));
  return new Map(holds.map(hold => [hold.id, hold.userId ? (userName.get(hold.userId) || "a board user")
    : hold.agentId ? (agentName.get(hold.agentId) ? `the agent ${agentName.get(hold.agentId)}` : "an agent")
    : hold.actorType === "system" ? "Paperclip" : null]));
}

/** The board hold that refuses Retry on this task now, if any: on the task or any ancestor. */
export async function readTaskRetryHold(db: Db, issue: { id: string; companyId: string }): Promise<TaskRetryHold | null> {
  const { issueTreeControlService } = await import("./issue-tree-control.js");
  const gate = await issueTreeControlService(db).getActivePauseHoldGate(issue.companyId, issue.id);
  if (!gate) return null;
  const [root] = await db.select({ identifier: issues.identifier }).from(issues)
    .where(and(eq(issues.companyId, issue.companyId), eq(issues.id, gate.rootIssueId)));
  const placers = await treeHoldPlacers(db, issue.companyId, [gate.holdId]);
  return { kind: "tree_hold", holdId: gate.holdId, rootIssueId: gate.rootIssueId, rootIdentifier: root?.identifier ?? null,
    ownTask: gate.rootIssueId === issue.id, reason: gate.reason ?? null, placedBy: placers.get(gate.holdId) ?? null };
}
