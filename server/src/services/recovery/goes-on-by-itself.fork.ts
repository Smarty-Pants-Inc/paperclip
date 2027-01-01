import { and, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { providerWorkResumedSql } from "../attention-provider-limits.js";
import { goesOnByItself } from "./assigned-work-invariant.js";
import { assignedWorkSweep } from "./assigned-work-sweep.js";
import { STRANDED_KIND } from "./stranded-hold-continuation.js";

/**
 * Fork: of these held tasks, the ones whose hold needs nothing from the person who created them: a newer run is at work or has succeeded, or
 * the assigned-work sweep really tries the task again. The sweep's own facts and its own decision answer that, so a task that it leaves alone
 * (its agent is paused or gone, the block is too old, the failure is not a passing one) is not among them.
 */
export async function createdTasksThatGoOn(db: Db, companyId: string, issueIds: readonly string[], now = new Date()): Promise<Set<string>> {
  if (!issueIds.length) return new Set();
  const holds = await db.select({ issueId: issues.id, kind: issueRecoveryActions.kind, resumed: providerWorkResumedSql({
    companyId: issueRecoveryActions.companyId, createdAt: issueRecoveryActions.updatedAt, taskKey: sql`${issues.id}::text` }) })
    .from(issueRecoveryActions).innerJoin(issues, and(eq(issues.companyId, companyId), eq(issues.id, issueRecoveryActions.sourceIssueId)))
    .where(and(eq(issueRecoveryActions.companyId, companyId), inArray(issueRecoveryActions.sourceIssueId, [...new Set(issueIds)]),
      inArray(issueRecoveryActions.status, ["active", "escalated"]), eq(issueRecoveryActions.ownerType, "board"), isNotNull(issues.createdByUserId)));
  const goOn = new Set(holds.flatMap(hold => hold.resumed ? [hold.issueId] : []));
  const stranded = holds.flatMap(hold => hold.kind === STRANDED_KIND && !goOn.has(hold.issueId) ? [hold.issueId] : []);
  if (!stranded.length) return goOn;
  const tasks = await assignedWorkSweep(db, { enqueueWakeup: async () => null, now: () => now }).prefetchBatch(companyId, stranded);
  for (const [issueId, task] of tasks) if (goesOnByItself(task.facts, now)) goOn.add(issueId);
  return goOn;
}
