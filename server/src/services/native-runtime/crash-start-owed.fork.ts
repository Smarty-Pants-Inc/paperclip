// Fork: a provider that crashed while it opened a saved conversation. The server goes on in that conversation by itself, once the
// files of the fallen run are saved, which can take minutes.
import { and, desc, eq, inArray, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { CRASH_START_WAIT } from "../../lib/queued-comment-context.js";
import { ownStopHolds, personStopRecords, stoppedAt } from "./crash-start-stop.fork.js";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "./native-checkpoint-resume-stop.js";
import { crashDecisionCurrent, NATIVE_PROVIDER_CRASH_HOLD_CAUSE, systemHeldProviderCrashCondition } from "./native-terminal-hold.js";

export const CRASH_START_OWED = CRASH_START_WAIT;
export { CRASH_START_OWED_TEXT } from "./crash-start-waiting.fork.js";

/** Longer than this after the fall nobody waits for the saved conversation: a person gets an answer in a new one. */
export const CRASH_START_LIMIT_MS = 20 * 60_000;

/** Whether the page shows that wait: somebody waits for the start after this fall. It goes on by itself, so there is nothing to retry. */
export function crashStartWaitShown(task: { status: string }, run: { status: string; errorCode: string | null; finishedAt?: Date | null },
  waits: Array<{ executionWaitReason?: string | null } | undefined>, now: number): boolean {
  return task.status === "in_progress" && run.status === "failed" && run.errorCode === NATIVE_PROVIDER_CRASH_HOLD_CAUSE && !!run.finishedAt
    && now - run.finishedAt.getTime() < CRASH_START_LIMIT_MS && waits.some(wait => wait?.executionWaitReason === CRASH_START_WAIT);
}

/** Whether the server still owes this task that start. Whoever comes before it waits for it: a message would go on in a new conversation, and
 * a Retry would find the conversation's place still taken by the fallen run. Also between the record of the start and its run: whoever took
 * that place would carry the words of everybody who waits. False as soon as its run is written, somebody else has decided about the task, or
 * the conversation cannot be kept: then a message and a Retry go their own way, as before. */
export async function crashStartOwed(db: Db, input: { companyId: string; issueId: string; agentId: string }): Promise<boolean> {
  const [held] = await db.select({ evidence: issueRecoveryActions.evidence, open: sql<boolean>`${issueRecoveryActions.status} = 'active'`, status: issues.status, statusVersion: issues.statusVersion,
    lastStatusDecisionId: issues.lastStatusDecisionId }).from(issueRecoveryActions)
    .innerJoin(issues, and(eq(issues.companyId, issueRecoveryActions.companyId), eq(issues.id, issueRecoveryActions.sourceIssueId),
      eq(issues.assigneeAgentId, input.agentId)))
    .where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, input.agentId), or(systemHeldProviderCrashCondition(),
        // Recorded, but its run isn't written yet.
        and(eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), eq(issueRecoveryActions.kind, "active_run_watchdog"),
          eq(issueRecoveryActions.ownerType, "system"), eq(issueRecoveryActions.status, "resolved"),
          sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`,
          sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,session}' = 'kept'`)))).orderBy(desc(issueRecoveryActions.createdAt)).limit(1);
  const runId = held?.evidence.runId;
  // On a task in review the server saves the fallen run's comment again (comment-after-crash.fork.ts). Until then others wait here too.
  const inReview = held?.status === "in_review", anew = held?.evidence.beginsAnew === true;
  if (!held || typeof runId !== "string" || !(anew ? inReview : held.evidence.crashSession) || !crashDecisionCurrent(inReview ? { ...held, status: "in_progress" } : held, held.evidence)) return false;
  // On a task in review the comment can come back until a person is asked, so others wait for that decision itself and not for a time: whoever went
  // first would end that way, and nobody would hear the comment. The server asks a person after half an hour at the latest, or after a pause.
  const timed = !(inReview && held.open);
  const [latest] = await db.select({ id: heartbeatRuns.id, late: sql<boolean>`coalesce(${heartbeatRuns.finishedAt}, ${heartbeatRuns.updatedAt}) <= now() - ${CRASH_START_LIMIT_MS} * interval '1 millisecond'`,
    resultJson: personStopRecords }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  // A person's Stop while that run fell ends the start as well.
  if (latest?.id !== runId || timed && latest.late || await stoppedAt(latest) !== null) return false;
  if (inReview) {
    // The server has looked, and an approval is open: the comment does not come back then.
    if ((held.evidence.freshContinuationCheck as { reason?: unknown } | undefined)?.reason === "approval_pending") return false;
    const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, runId)));
    if (!run || !await (await import("./comment-after-crash.fork.js")).commentsOfFallenOpening(db, run, input.issueId, anew)) return false;
    if (anew) return true;
  }
  // Loaded when it is asked: this file is read early, and that one reads much of the server.
  const { retrySessionDecision } = await import("./retry-keeps-session.js");
  return await retrySessionDecision(db, { ...input, adapterType: "paperclip_runner", sourceRunId: runId }) !== false;
}

/** Whether that start of this fallen run is still to come: the passes over saved messages lift none of its task before it. */
export async function crashStartStillToCome(db: Db, run: { id: string; companyId: string }): Promise<boolean> {
  const [fallen] = await db.select({ agentId: heartbeatRuns.agentId,
    issueId: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text)` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), inArray(heartbeatRuns.errorCode, [NATIVE_PROVIDER_CRASH_HOLD_CAUSE, NATIVE_CHECKPOINT_RESUME_REFUSED])));
  return !!fallen?.issueId && await crashStartOwed(db, { companyId: run.companyId, issueId: fallen.issueId, agentId: fallen.agentId });
}

/** Whether this person stopped the task's fallen opening after `at`: what they had saved before that Stop does not start by itself. */
export async function crashStoppedAfter(db: Db, input: { companyId: string; issueId: string; userId: string | null; commentIds?: string[] }, at: Date): Promise<boolean> {
  const [latest] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, resultJson: personStopRecords }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (latest?.status !== "failed" || latest.errorCode !== NATIVE_PROVIDER_CRASH_HOLD_CAUSE) return false;
  // The last press counts, and one without a readable time (NaN) keeps every message.
  if (await ownStopHolds(latest, input.userId, at)) return true;
  const { stoppersWordsAmong } = await import("../saved-receipt-authority.js");
  return stoppersWordsAmong(db, { id: latest.id, companyId: input.companyId }, input.issueId, input.userId, input.commentIds ?? []);
}
