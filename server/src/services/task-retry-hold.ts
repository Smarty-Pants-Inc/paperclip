import { and, eq, exists, gte, inArray, isNull, notExists, or, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, heartbeatRuns, issues, issueTreeHolds, type Db } from "@paperclipai/db";
import { readSystemRecovery } from "./system-recovery-state.js";
import { boundTaskRetryReceipt, canonicalTaskRetryReceipt, scheduledTaskRetryBinding } from "./task-retry-eligibility.js";
import { hasRequiredWorkspaceRecovery } from "./workspace-restore-recovery-state.js";

/** Why Retry is refused on a held task. The API's 409 and the page carry the same words. */
export const TASK_RETRY_HELD_CODE = "task_retry_held";

/** A board hold: a paused subtree containing the task (issue_tree_holds mode "pause"), such as a custody hold.
 * Agent, project and company pauses are not holds here: a Retry under them saves files and never runs the agent. */
export type TaskRetryHold = { kind: "tree_hold"; holdId: string; rootIssueId: string; rootIdentifier: string | null;
  ownTask: boolean; reason: string | null; placedBy: string | null };

/** A board hold refuses only a Retry that would start saved-work recovery: a native run's kept
 * workspace, or a workspace or system recovery of the task's saved files. That recovery would
 * resume the sandbox the hold keeps untouched. An ordinary Retry is accepted and waits on the
 * hold (dispatch parks it as issue_tree_hold_active), and runs once the hold is released.
 * A Retry that joins a queued, running or scheduled run starts no recovery. */
export function heldRetryStartsSavedWork(
  run: { runtimeMode?: string | null; status?: string | null } | null | undefined,
  recoveryEvidence: ReadonlyArray<Record<string, unknown> | null | undefined>,
): boolean {
  if (!run || ["queued", "running", "scheduled_retry"].includes(run.status ?? "")) return false;
  return run.runtimeMode === "native"
    || recoveryEvidence.some(evidence => hasRequiredWorkspaceRecovery(evidence) || readSystemRecovery(evidence) !== null);
}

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

/** The wait reason of a Retry that dispatch parked behind a board hold. */
export const TASK_RETRY_PARKED_REASON = "issue_tree_hold_active";
/** Existing board Cancel reason, shared by the subtree sweep and joined receipts. */
export const SUBTREE_CANCEL_WAKE_ERROR = "Cancelled because a subtree cancel operation was applied";

/** Dispatch holds the issue, scheduled run and active pause. Keep the click
 * bound to that run; making it a second deferred wake would race the scheduler. */
export async function parkJoinedTaskRetry(db: Db, companyId: string, runId: string, holdId: string) {
  const wake = agentWakeupRequests;
  const wait = { reason: TASK_RETRY_PARKED_REASON, holdId };
  const [parked] = await db.update(wake).set({
    payload: sql`jsonb_set(${wake.payload}, '{executionWait}', ${JSON.stringify(wait)}::jsonb)`, updatedAt: new Date(),
  }).where(and(eq(wake.companyId, companyId), eq(wake.runId, runId),
    exists(db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(scheduledTaskRetryBinding()))))
    .returning({ id: wake.id });
  return Boolean(parked);
}

/** Use the same exclusion for the due batch and its next deadline. Release
 * signals the scheduler, which checks all gates again, including outer holds.
 * The recorded hold parks the run only while it still covers the task: a move
 * out of its subtree (signalled by the issue update) makes the run due again. */
export function scheduledTaskRetryNotParked(db: Pick<Db, "select">) {
  const wake = agentWakeupRequests;
  return notExists(db.select({ id: wake.id }).from(wake).innerJoin(issueTreeHolds, and(
    eq(issueTreeHolds.companyId, wake.companyId), eq(issueTreeHolds.status, "active"), eq(issueTreeHolds.mode, "pause"),
    sql`${issueTreeHolds.id}::text = ${wake.payload}#>>'{executionWait,holdId}'`,
    // The task and its live ancestors, with the pause gate's depth bound.
    sql`${issueTreeHolds.rootIssueId} in (with recursive chain(id, depth) as (
      select ${heartbeatRuns.issueId}, 1
      union all select ancestor.parent_id, chain.depth + 1 from chain
      join issues ancestor on ancestor.id = chain.id and ancestor.company_id = ${wake.companyId}
      where ancestor.parent_id is not null and chain.depth < 100) select id from chain)`,
  )).where(and(scheduledTaskRetryBinding(), sql`${wake.payload}#>>'{executionWait,reason}' = ${TASK_RETRY_PARKED_REASON}`)));
}

/** Called under the issue admission lock. The plain Resume wake must neither
 * overtake an accepted Retry nor start a second run if Retry won the lock. */
export async function taskRetryOwnsPauseRelease(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; holdId: string;
}) {
  const wake = agentWakeupRequests;
  const [owner] = await db.select({ id: wake.id }).from(wake)
    .innerJoin(issueTreeHolds, and(eq(issueTreeHolds.companyId, wake.companyId), eq(issueTreeHolds.id, input.holdId),
      eq(issueTreeHolds.mode, "pause"), eq(issueTreeHolds.status, "released")))
    .where(and(eq(wake.companyId, input.companyId), eq(wake.agentId, input.agentId),
      sql`${wake.payload}->>'issueId' = ${input.issueId}`,
      or(and(eq(wake.status, "deferred_issue_execution"), isNull(wake.runId), canonicalTaskRetryReceipt()),
        and(gte(wake.finishedAt, issueTreeHolds.releasedAt), boundTaskRetryReceipt(db)),
        // A scheduled join completed the click before release. Its run, not
        // the click time, tells us whether that claim owns this Resume.
        exists(db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(scheduledTaskRetryBinding(),
          or(inArray(heartbeatRuns.status, ["scheduled_retry", "queued", "running"]),
            gte(heartbeatRuns.startedAt, issueTreeHolds.releasedAt),
            sql`${wake.payload}#>>'{executionWait,holdId}' = ${issueTreeHolds.id}::text`))))),
    )).limit(1);
  return Boolean(owner);
}

/** One sentence for an accepted Retry that waits on a board hold: which hold, and that the
 * Retry runs once the hold is released. A parent's hold is named only generically. */
export function taskRetryParkedMessage(hold: TaskRetryHold): string {
  if (!hold.ownTask) return "Your Retry is saved. It waits on a hold on a parent task and runs once that hold is released.";
  const reason = clip(hold.reason);
  return `Your Retry is saved. It waits on the hold${hold.placedBy ? ` placed by ${hold.placedBy}` : ""}`
    + `${reason ? ` (reason: ${reason})` : ""} and runs once the hold is released.`;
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
