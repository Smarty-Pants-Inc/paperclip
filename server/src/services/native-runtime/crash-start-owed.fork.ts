// Fork: a provider that crashed while it opened a saved conversation. The server goes on in that conversation by itself, once the
// files of the fallen run are saved, which can take minutes.
import { and, desc, eq, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { CRASH_START_WAIT } from "../../lib/queued-comment-context.js";
import { crashDecisionCurrent, NATIVE_PROVIDER_CRASH_HOLD_CAUSE, systemHeldProviderCrashCondition } from "./native-terminal-hold.js";
import { retrySessionDecision } from "./retry-keeps-session.js";

export const CRASH_START_OWED = CRASH_START_WAIT;
export const CRASH_START_OWED_TEXT = "Your message waits: the files of the last turn are being saved. It goes on in the same conversation.";

/** Longer than this after the fall nobody waits for the saved conversation: a person gets an answer in a new one. */
export const CRASH_START_LIMIT_MS = 15 * 60_000;

/** Whether the page shows that wait: somebody waits for the start after this fall. It goes on by itself, so there is nothing to retry. */
export function crashStartWaitShown(task: { status: string }, run: { status: string; errorCode: string | null; finishedAt?: Date | null },
  waits: Array<{ executionWaitReason?: string | null } | undefined>, now: number): boolean {
  return task.status === "in_progress" && run.status === "failed" && run.errorCode === NATIVE_PROVIDER_CRASH_HOLD_CAUSE && !!run.finishedAt
    && now - run.finishedAt.getTime() < CRASH_START_LIMIT_MS && waits.some(wait => wait?.executionWaitReason === CRASH_START_WAIT);
}

/** Whether the server still owes this task that start. Whoever comes before it waits for it: a message would go on in a new conversation, and
 * a Retry would find the conversation's place still taken by the fallen run. False as soon as the start is recorded, somebody else has
 * decided about the task, or the conversation cannot be kept: then a message and a Retry go their own way, as before. */
export async function crashStartOwed(db: Db, input: { companyId: string; issueId: string; agentId: string }): Promise<boolean> {
  const [held] = await db.select({ evidence: issueRecoveryActions.evidence, status: issues.status, statusVersion: issues.statusVersion,
    lastStatusDecisionId: issues.lastStatusDecisionId }).from(issueRecoveryActions)
    .innerJoin(issues, and(eq(issues.companyId, issueRecoveryActions.companyId), eq(issues.id, issueRecoveryActions.sourceIssueId),
      eq(issues.assigneeAgentId, input.agentId)))
    .where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, input.agentId), systemHeldProviderCrashCondition())).limit(1);
  const runId = held?.evidence.runId;
  if (!held || typeof runId !== "string" || !held.evidence.crashSession || !crashDecisionCurrent(held, held.evidence)) return false;
  const [latest] = await db.select({ id: heartbeatRuns.id, late: sql<boolean>`coalesce(${heartbeatRuns.finishedAt}, ${heartbeatRuns.updatedAt}) <= now() - ${CRASH_START_LIMIT_MS} * interval '1 millisecond'` }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return latest?.id === runId && !latest.late
    && await retrySessionDecision(db, { ...input, adapterType: "paperclip_runner", sourceRunId: runId }) !== false;
}
