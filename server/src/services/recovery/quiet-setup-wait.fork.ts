import { and, eq, inArray, sql } from "drizzle-orm";
import { issueRecoveryActions, type Db } from "@paperclipai/db";
import { readSetupWait, setupWaitLeftText } from "../setup-wait.fork.js";
import { goesOnByItself } from "./assigned-work-invariant.js";
import { assignedWorkSweep } from "./assigned-work-sweep.js";

/**
 * Fork: the tasks whose failed setup needs nobody, because the assigned-work sweep really tries them again. The sweep's own facts and its own
 * decision answer it, so a task that the sweep leaves alone (its agent is paused or gone, the block is too old, somebody named a reason, the
 * failure is not a passing one) keeps its card. Everything that keeps quiet about such a task, or promises that it goes on, asks here.
 */
export async function tasksWithQuietSetupWait(db: Db, companyId: string, issueIds: readonly string[], now = new Date()): Promise<Set<string>> {
  if (!issueIds.length) return new Set();
  const holds = await db.select({ issueId: issueRecoveryActions.sourceIssueId, evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions)
    .where(and(eq(issueRecoveryActions.companyId, companyId), inArray(issueRecoveryActions.sourceIssueId, [...new Set(issueIds)]),
      inArray(issueRecoveryActions.status, ["active", "escalated"]), sql`${issueRecoveryActions.evidence} ? 'setupWait'`));
  const waiting = holds.flatMap(hold => { const wait = readSetupWait(hold.evidence); return wait && !wait.stoppedAt ? [hold.issueId] : []; });
  if (!waiting.length) return new Set();
  const tasks = await assignedWorkSweep(db, { enqueueWakeup: async () => null, now: () => now }).prefetchBatch(companyId, waiting);
  return new Set([...tasks].flatMap(([issueId, task]) => goesOnByItself(task.facts, now) ? [issueId] : []));
}

/** What the person's card for a task's open hold says, or null while the task goes on by itself and there is no card. */
export async function openHoldCardText(db: Db, hold: { companyId: string; issueId: string; actionId: string; nextAction: string }): Promise<string | null> {
  const [action] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions)
    .where(and(eq(issueRecoveryActions.companyId, hold.companyId), eq(issueRecoveryActions.id, hold.actionId)));
  const wait = readSetupWait(action?.evidence);
  if (!wait || wait.stoppedAt) return hold.nextAction;
  return (await tasksWithQuietSetupWait(db, hold.companyId, [hold.issueId])).has(hold.issueId) ? null : setupWaitLeftText(wait);
}
