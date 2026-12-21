import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agents, documentAnnotationCommentReactions, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { isAntigravityAgent, isUuidLike } from "@paperclipai/shared";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { readFailedBeforeProviderTurnRecord } from "./native-runtime/failed-before-provider-turn.js";
import { deliveredQueuedCommentIds } from "./queued-comment-delivery.js";

/** The server-owned marker of a run that holds a person's saved input (heartbeat/retries.ts sets it on a quota retry). */
export const QUOTA_INPUT_HELD = { quotaInputHeld: true } as const;

/** Whether carried input names any comment or question. */
export function carriesInput(carried: Record<string, unknown>): boolean {
  return Array.isArray(carried.wakeCommentIds) && carried.wakeCommentIds.length > 0 || typeof carried.annotationCommentId === "string";
}

type StoppedRun = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "status" | "contextSnapshot" | "resultJson" | "runnerProfileJson">;

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const text = (value: unknown) => typeof value === "string" && value.trim() ? value : null;

/**
 * The person's input a stopped run held and never delivered, as run context for the next run made for the same task
 * (a generic release recovery, or a person's task Retry). Without it that run starts with a blank envelope: the
 * person's comment or annotation question is no longer its input, so a quota handoff sees nothing undelivered and
 * another person's comment can join it.
 *
 * Only a run with proof that no provider work started qualifies: the pre-dispatch stop's own
 * `executionRecovery.providerWorkStarted === false`, or the native before-turn proof a startup refusal records.
 * Only an opted-in Google Antigravity agent's run, a quota-held retry, or a run its Gemini quota episode stopped
 * (recorded only while the fallback was set) is carried. Any other provider wait, such as a temporary rate limit,
 * keeps its recovery as it is. Each comment is checked against delivery receipts; a comment already delivered,
 * deleted or not a person's is dropped. With `author`, only that person's input is carried.
 *
 * A run that receives this input must carry `QUOTA_INPUT_HELD`, so the one-person check
 * (`quotaInputHasOtherAuthor`) keeps another person's input out of it even after the setting is cleared.
 */
/** A Google Antigravity agent with the quota fallback set keeps each run's input to one person. */
export function keepsInputToOnePerson(agent: { adapterType: string; adapterConfig: unknown; runtimeConfig: unknown }) {
  return isAntigravityAgent(agent) && object(agent.runtimeConfig).quotaFallbackAgentId != null;
}

export async function undeliveredPreProviderInput(db: Pick<Db, "select">, input: {
  run: StoppedRun; issueId: string; author?: string | null;
}): Promise<Record<string, unknown>> {
  const { run, issueId } = input;
  const result = object(run.resultJson);
  const noProviderWork = object(result.executionRecovery).providerWorkStarted === false
    || readFailedBeforeProviderTurnRecord(run.runnerProfileJson) !== null;
  if (!noProviderWork || !["cancelled", "failed", "timed_out", "interrupted"].includes(run.status)) return {};
  const context = object(run.contextSnapshot);
  if (text(context.issueId) !== issueId) return {};
  const wait = object(result.providerLimitWait);
  const quotaHeld = result.quotaInputHeld === true || (typeof wait.episodeRunId === "string" && isUuidLike(wait.episodeRunId));
  if (!quotaHeld) {
    const [agent] = await db.select({ adapterType: agents.adapterType, adapterConfig: agents.adapterConfig,
      runtimeConfig: agents.runtimeConfig }).from(agents)
      .where(and(eq(agents.companyId, run.companyId), eq(agents.id, run.agentId)));
    if (!agent || !keepsInputToOnePerson(agent)) return {};
  }
  // A parked quota wait keeps an earlier recovery's input here (provider-limit-wait.ts undatedQuotaEpisode).
  const recovered = object(wait.recoveredInput);
  const carried: Record<string, unknown> = {};

  const ids = [...new Set([...queuedCommentIdsFromRunContext(recovered), recovered.wakeCommentId, recovered.commentId,
    ...queuedCommentIdsFromRunContext(context), context.wakeCommentId, context.commentId]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id)))];
  if (ids.length) {
    const people = await db.select({ id: issueComments.id, authorUserId: issueComments.authorUserId }).from(issueComments).where(and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, ids),
      eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt), isNull(issueComments.createdByRunId),
      sql`nullif(trim(${issueComments.authorUserId}), '') is not null`));
    const own = people.filter(comment => !input.author || comment.authorUserId === input.author).map(comment => comment.id);
    const delivered = await deliveredQueuedCommentIds(db, { companyId: run.companyId, issueId, agentId: run.agentId, commentIds: own });
    const kept = ids.filter(id => own.includes(id) && !delivered.has(id));
    if (kept.length) {
      const latest = kept[kept.length - 1]!;
      Object.assign(carried, { wakeCommentIds: kept, wakeCommentId: latest, commentId: latest });
    }
  }

  const question = text(context.annotationCommentId) ? context : text(recovered.annotationCommentId) ? recovered : null;
  const asker = text(question?.annotationReactionUserId);
  if (question && question.annotationReaction === "question" && asker && (!input.author || asker === input.author) &&
      isUuidLike(String(question.annotationCommentId)) && isUuidLike(String(question.annotationThreadId))) {
    // The question is still asked: the person's reaction is live, and no completed run of this agent took it since.
    const [live] = await db.select({ id: documentAnnotationCommentReactions.id }).from(documentAnnotationCommentReactions).where(and(
      eq(documentAnnotationCommentReactions.companyId, run.companyId),
      eq(documentAnnotationCommentReactions.commentId, String(question.annotationCommentId)),
      eq(documentAnnotationCommentReactions.actorType, "user"), eq(documentAnnotationCommentReactions.actorId, asker),
      eq(documentAnnotationCommentReactions.reaction, "question"), isNull(documentAnnotationCommentReactions.removedAt),
      sql`not exists (select 1 from ${heartbeatRuns} answered where answered.company_id = ${run.companyId}
        and answered.agent_id = ${run.agentId} and answered.status = 'succeeded'
        and answered.context_snapshot->>'issueId' = ${issueId}
        and answered.context_snapshot->>'annotationCommentId' = ${String(question.annotationCommentId)}
        and answered.started_at > ${documentAnnotationCommentReactions.createdAt})`)).limit(1);
    if (live) {
      Object.assign(carried, { annotationCommentId: question.annotationCommentId, annotationThreadId: question.annotationThreadId,
        annotationReaction: "question", annotationReactionUserId: asker });
    }
  }
  return carried;
}
