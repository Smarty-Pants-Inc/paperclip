import { and, eq, gte, inArray, isNotNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromRunContext, WAKE_COMMENT_IDS_KEY } from "../../lib/queued-comment-context.js";

/** The comments that somebody else than this person wrote. */
const writtenByAnother = (person: string | null | typeof heartbeatRuns.responsibleUserId) =>
  and(or(eq(issueComments.authorType, "user"), isNotNull(issueComments.authorUserId)), sql`${issueComments.authorUserId} is distinct from ${person}`);

/**
 * Fork: a message starts a run of its own when its author isn't the person the waiting try works for.
 *
 * A run that isn't a retry works for the author of its last message, so it can take in anybody's. A retry keeps the person
 * of the run before it, whatever it takes in, so it takes in only that person's messages. The authors are read from the
 * messages themselves: the request that brings them can name somebody else.
 */
export async function waitingTryIsForAnotherPerson(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; wakeContext: Record<string, unknown>;
  run: Pick<typeof heartbeatRuns.$inferSelect, "status" | "retryOfRunId" | "contextSnapshot" | "responsibleUserId">;
}): Promise<boolean> {
  const { run, wakeContext } = input;
  if (run.status !== "scheduled_retry" && run.status !== "queued") return false;
  if (!run.retryOfRunId && !run.contextSnapshot?.retryOfRunId) return false;
  const ids = [...new Set([...queuedCommentIdsFromRunContext(wakeContext), wakeContext.wakeCommentId, wakeContext.commentId])]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id));
  if (!ids.length) return false;
  const [other] = await db.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), inArray(issueComments.id, ids),
    writtenByAnother(run.responsibleUserId))).limit(1);
  return other !== undefined;
}

/**
 * Fork: another person's messages that wait for a run of their own, as a retry opens. A retry reads the whole task again, and
 * a message in that opening counts as delivered: its author's own run would never come. So the retry opens without it.
 */
export async function messagesKeptForTheirOwnRun(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; runId: string;
}): Promise<Set<string>> {
  const rows = await db.select({ id: issueComments.id }).from(heartbeatRuns)
    .innerJoin(issueComments, and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.agentId, input.agentId),
      writtenByAnother(heartbeatRuns.responsibleUserId),
      // A different server can start the retry between the comment commit and its wake.
      // Both creation times come from the database; older history still needs a waiting receipt.
      // An ordinary run can take in anybody's message, but not one that already waits for a run of its own.
      // Task Retry has a receipt rather than a retry link. Already joined input stays in the opening
      // via originCommentIds; an unclaimed message must wait for its author's wake.
      or(and(or(isNotNull(heartbeatRuns.retryOfRunId), sql`${heartbeatRuns.contextSnapshot}->>'retryOfRunId' is not null`,
          sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' is not null`),
          gte(issueComments.createdAt, heartbeatRuns.createdAt)),
        sql`exists (select 1 from ${agentWakeupRequests} where ${agentWakeupRequests.companyId} = ${input.companyId}
          and ${agentWakeupRequests.agentId} = ${input.agentId} and ${agentWakeupRequests.status} = 'deferred_issue_execution'
          and ${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}
          and (${agentWakeupRequests.payload}->>'commentId' = ${issueComments.id}::text
            or ${agentWakeupRequests.payload}->${DEFERRED_WAKE_CONTEXT_KEY}::text->${WAKE_COMMENT_IDS_KEY}::text ? ${issueComments.id}::text))`)));
  return new Set(rows.map(row => row.id));
}
