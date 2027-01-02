// Fork: the company's Emergency STOP cut an agent off in the middle of an answer in a chat. In a task the check of assigned work
// starts him again after Resume. It leaves chats out, since a chat mostly waits for its person, so nobody answered the question.
// Here he goes on, through the same recorded continuation: once, whichever server comes first.
import { and, eq, or, sql } from "drizzle-orm";
import { agents, heartbeatRuns, issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { logActivityAfterCommit } from "./activity-log.js";
import { conversationChainHold, conversationDeliveryHold } from "./agent-conversations.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { continueFreshInTransaction, createdObjects, FRESH_CONTINUATION_PENDING_BOUND_MS, freshContinuationNote, recordFreshContinuationCheck, unverifiedActions,
  type FreshContinuationResult } from "./fresh-continuation-fallback.js";
import { personRetryOwedQuestionIds } from "./fresh-continuation-retry-fold.js";
import { isCompanyEmergencyStop, isRunCutByPause } from "./governance-pause-stop.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";

/** The product's own line, no part of the conversation (native-session-handoff.ts). */
export const STOPPED_ANSWER_WAITS_KEY_PREFIX = "stopped-answer-waits:";

/** How he goes on, or when to look again. Null: nothing here is the server's to answer. The save of the cut turn's files waited for the
 * Resume as well. It comes first, within the time that every recovery has: a turn that starts before it is over does without those files. */
export async function continueChatCutByCompanyStop(db: Db, input: { companyId: string; issueId: string; runId: string; resumedAt: Date | null },
  now = new Date()): Promise<FreshContinuationResult | null> {
  const { companyId, issueId, runId } = input, savedBy = (input.resumedAt?.getTime() ?? 0) + FRESH_CONTINUATION_PENDING_BOUND_MS;
  return db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [chat] = await tx.select({ agentId: issues.conversationAgentId, userId: issues.conversationUserId }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    if (!chat?.agentId || !chat.userId || !run || !isCompanyEmergencyStop(run) || !isRunCutByPause(run)) return null;
    // Empty after the chat began anew or went to somebody else, once the question has its answer, and while it waits on a request of its own.
    if (!(await personRetryOwedQuestionIds(tx, { companyId, issueId, agentId: run.agentId, sourceRunId: runId, userId: chat.userId,
      unstopped: true }))?.length) return null;
    const holds = await tx.select({ id: issueRecoveryActions.id, saving: sql<boolean>`coalesce(${issueRecoveryActions.evidence}#>>'{systemRecovery,state}'
      in ('scheduled', 'running', 'awaiting_evidence'), false)` }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId), sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`));
    // What holds the person's messages back from him holds his answer, too, and the chat says so in the same words.
    const [agent] = await tx.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, chat.agentId)));
    const limit = agent ? await conversationDeliveryHold(tx, agent) : null, block = agent ? await conversationChainHold(tx, agent) ?? limit : null;
    if (block) {
      await sayWhyItWaits(tx, { companyId, issueId, runId, reason: `${block.reason}:${limit?.retryAt}`, message: block.message });
      if (block !== limit) return null;
      const wait = { kind: "backoff", retryAt: new Date(limit!.retryAt) } as const;
      for (const hold of holds) await recordFreshContinuationCheck(tx, { companyId, actionId: hold.id }, wait, now);
      return wait;
    }
    if (now.getTime() < savedBy && holds.some(hold => hold.saving))
      return { kind: "exact_recovery_pending", reason: "saved_work_recovery_running", retryAt: new Date(Math.min(savedBy, now.getTime() + 60_000)) };
    const result = await continueFreshInTransaction(tx, { companyId, runId, trigger: "assigned_work", now });
    return "retryAt" in result || ["continued", "already_continued", "successor_exists"].includes(result.kind) ? result : null;
  });
}

/** Once for each thing that it waits for. */
async function sayWhyItWaits(tx: Db, input: { companyId: string; issueId: string; runId: string; reason: string; message: string }) {
  const { companyId, issueId, message } = input, clientRequestId = `${STOPPED_ANSWER_WAITS_KEY_PREFIX}${input.runId}:${input.reason}`;
  const [said] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), eq(issueComments.clientRequestId, clientRequestId))).limit(1);
  if (said) return;
  const { issueService } = await import("./issues.js");
  const notice = await issueService(tx).addComment(issueId, message, {}, { authorType: "system", clientRequestId,
    presentation: systemNoticePresentation({ tone: "info", title: "Your answer has to wait" }) }, tx);
  await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "conversation", action: "issue.comment_added", entityType: "issue",
    entityId: issueId, details: { commentId: notice.id, source: "stopped_answer_waits", sourceRunId: input.runId } });
}

/** What the cut turn had done already, for the turn that answers now, his own next start or the one of the person's new message. A task's
 * opening says so by itself, a chat's doesn't, and he would do it a second time. */
export async function chatAnswerCutNote(db: Db, input: { companyId: string; issueId: string; startId: string }): Promise<string | null> {
  const { companyId, issueId, startId } = input;
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    or(eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.issueId, issueId)),
    eq(heartbeatRuns.id, canonicalExecutionUuid(sql`(select opening.context_snapshot->>'previousRunId' from heartbeat_runs opening
      where opening.company_id = ${companyId} and opening.id = ${startId}::uuid)`))));
  if (!run?.startedAt || !isCompanyEmergencyStop(run)) return null;
  const [unverified, created] = await Promise.all([unverifiedActions(db, run), createdObjects(db, run)]);
  return freshContinuationNote({ runId: run.id, unverified, created, workspace: "kept" });
}
