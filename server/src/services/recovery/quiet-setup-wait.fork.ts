import { and, eq, inArray, sql } from "drizzle-orm";
import { issueRecoveryActions, type Db } from "@paperclipai/db";
import type { IssueBlockerStalledWakeContext, IssueRecoveryAction, TaskInterruptionPresentation } from "@paperclipai/shared";
import { readSetupWait, setupWaitLeftText } from "../setup-wait.fork.js";
import { goesOnByItself } from "./assigned-work-invariant.js";
import { assignedWorkSweep, type KnownInterruptions } from "./assigned-work-sweep.js";

/**
 * Fork: which of these tasks, whose hold records a wait, the assigned-work sweep really tries again. The sweep's own facts and its own decision
 * answer it, so a task that the sweep leaves alone (its agent is paused or gone, the block is too old, somebody named a reason, the failure is
 * not a passing one) keeps its card. Everything that keeps quiet about such a task, or promises that it goes on, asks here.
 */
export async function tasksTriedAgain(db: Db, companyId: string, waitingIssueIds: readonly string[],
  options: { now?: Date; interruptions?: KnownInterruptions } = {}): Promise<Set<string>> {
  if (!waitingIssueIds.length) return new Set();
  const now = options.now ?? new Date();
  const tasks = await assignedWorkSweep(db, { enqueueWakeup: async () => null, now: () => now })
    .prefetchBatch(companyId, waitingIssueIds, { interruptions: options.interruptions });
  return new Set([...tasks].flatMap(([issueId, task]) => goesOnByItself(task.facts, now) ? [issueId] : []));
}

/** Fork: the waits among any tasks: whether the task is tried again, and what to say when it is not. Most tasks have none, and then this is one read. */
export async function setupWaitsOf(db: Db, companyId: string, issueIds: readonly string[], now = new Date()): Promise<Map<string, { quiet: boolean; leftText: string }>> {
  if (!issueIds.length) return new Map();
  const holds = await db.select({ issueId: issueRecoveryActions.sourceIssueId, evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions)
    .where(and(eq(issueRecoveryActions.companyId, companyId), inArray(issueRecoveryActions.sourceIssueId, [...new Set(issueIds)]),
      inArray(issueRecoveryActions.status, ["active", "escalated"]), sql`${issueRecoveryActions.evidence} ? 'setupWait'`));
  const waits = holds.flatMap(hold => { const wait = readSetupWait(hold.evidence); return wait && !wait.stoppedAt ? [{ issueId: hold.issueId, wait }] : []; });
  const quiet = await tasksTriedAgain(db, companyId, waits.map(({ issueId }) => issueId), { now });
  return new Map(waits.map(({ issueId, wait }) => [issueId, { quiet: quiet.has(issueId), leftText: setupWaitLeftText(wait) }]));
}

/**
 * Fork: the recovery actions on a task's own page. A quiet wait asks nobody there: it is no stalled dependency and no blocker that needs recovery
 * (it leaves `relationActions`). A wait that nothing ends by itself says so, which the text saved with the hold cannot know.
 */
export async function withSetupWaitsAsked<Action extends Pick<IssueRecoveryAction, "evidence" | "nextAction">>(db: Db, issue: { id: string; companyId: string }, page: {
  ownAction: Action | null; interruption: TaskInterruptionPresentation | null; stalled: IssueBlockerStalledWakeContext[];
  relationActions: Map<string, { evidence?: unknown }>;
}): Promise<{ ownAction: Action | null; stalled: IssueBlockerStalledWakeContext[] }> {
  const { ownAction, stalled, relationActions } = page;
  const related = [...relationActions].flatMap(([id, action]) => readSetupWait(action.evidence) ? [id] : []);
  const own = readSetupWait(ownAction?.evidence) && page.interruption?.setupWait?.state !== "waiting" ? [issue.id] : [];
  const waits = await setupWaitsOf(db, issue.companyId, [...own, ...related, ...stalled.map(entry => entry.stalledIssueId)]);
  for (const id of related) if (waits.get(id)?.quiet) relationActions.delete(id);
  const left = waits.get(issue.id);
  return {
    ownAction: ownAction && left && !left.quiet ? { ...ownAction, nextAction: left.leftText } : ownAction,
    stalled: stalled.flatMap(entry => {
      const wait = waits.get(entry.stalledIssueId);
      if (!wait) return [entry];
      return wait.quiet ? [] : [{ ...entry, recoveryAction: { ...entry.recoveryAction, nextAction: wait.leftText } }];
    }),
  };
}
