import { personTraceRequest } from "../lib/comment-trace.fork.js";
import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, agents, documentAnnotationCommentReactions, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { isAntigravityAgent, isUuidLike } from "@paperclipai/shared";
import {
  DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload,
} from "../lib/queued-comment-context.js";
import { readFailedBeforeProviderTurnRecord } from "./native-runtime/failed-before-provider-turn.js";
import { deliveredQueuedCommentIds } from "./queued-comment-delivery.js";

/** The idempotency key prefix of a saved wake that holds a stopped run's undelivered input for its author. */
export const STOPPED_PRE_PROVIDER_INPUT_KEY_PREFIX = "stopped-pre-provider-input:";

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
      Object.assign(carried, { wakeCommentIds: kept, wakeCommentId: latest, commentId: latest },
        personTraceRequest(context, people.filter(comment => kept.includes(comment.id))));
    }
  }

  const question = text(context.annotationCommentId) ? context : text(recovered.annotationCommentId) ? recovered : null;
  const asker = text(question?.annotationReactionUserId);
  if (question && question.annotationReaction === "question" && asker && (!input.author || asker === input.author) &&
      isUuidLike(String(question.annotationCommentId)) && isUuidLike(String(question.annotationThreadId))) {
    if (await questionStillAsked(db, { companyId: run.companyId, agentId: run.agentId, issueId,
      annotationCommentId: String(question.annotationCommentId), asker })) {
      Object.assign(carried, { annotationCommentId: question.annotationCommentId, annotationThreadId: question.annotationThreadId,
        annotationReaction: "question", annotationReactionUserId: asker });
    }
  }
  return carried;
}

/**
 * Whether a person's annotation question is still asked: their reaction is live (a withdrawn reaction is marked
 * removed, and a deleted annotation comment takes its reactions with it), and no completed run of this agent on the
 * task took the question since.
 */
async function questionStillAsked(db: Pick<Db, "select">, input: {
  companyId: string; agentId: string; issueId: string; annotationCommentId: string; asker: string;
}): Promise<boolean> {
  const [live] = await db.select({ id: documentAnnotationCommentReactions.id }).from(documentAnnotationCommentReactions).where(and(
    eq(documentAnnotationCommentReactions.companyId, input.companyId),
    eq(documentAnnotationCommentReactions.commentId, input.annotationCommentId),
    eq(documentAnnotationCommentReactions.actorType, "user"), eq(documentAnnotationCommentReactions.actorId, input.asker),
    eq(documentAnnotationCommentReactions.reaction, "question"), isNull(documentAnnotationCommentReactions.removedAt),
    sql`not exists (select 1 from ${heartbeatRuns} answered where answered.company_id = ${input.companyId}
      and answered.agent_id = ${input.agentId} and answered.status = 'succeeded'
      and answered.context_snapshot->>'issueId' = ${input.issueId}
      and answered.context_snapshot->>'annotationCommentId' = ${input.annotationCommentId}
      and answered.started_at > ${documentAnnotationCommentReactions.createdAt})`)).limit(1);
  return Boolean(live);
}

/**
 * A saved wake of a stopped run's input, rechecked when its turn comes. The person may have withdrawn the saved
 * question while it waited: its payload without that question, or the same payload when the question is still asked
 * or the wake carries none. Its comments are rechecked by the release drain's comment liveness, as for any saved wake.
 */
export async function withoutWithdrawnSavedQuestion(db: Pick<Db, "select">, input: {
  companyId: string; agentId: string; issueId: string; payload: Record<string, unknown>;
}): Promise<Record<string, unknown>> {
  const context = object(input.payload[DEFERRED_WAKE_CONTEXT_KEY]);
  const annotationCommentId = text(context.annotationCommentId);
  if (!annotationCommentId || context.annotationReaction !== "question") return input.payload;
  const asker = text(context.annotationReactionUserId);
  if (asker && isUuidLike(annotationCommentId) && await questionStillAsked(db, { companyId: input.companyId,
    agentId: input.agentId, issueId: input.issueId, annotationCommentId, asker })) return input.payload;
  const { annotationCommentId: _id, annotationThreadId: _thread, annotationReaction: _reaction, mutation: _mutation, ...payload } =
    input.payload;
  const { annotationCommentId: _cid, annotationThreadId: _tid, annotationReaction: _r, annotationReactionUserId: _asker, ...rest } =
    context;
  return { ...payload, [DEFERRED_WAKE_CONTEXT_KEY]: { ...rest, source: "issue.comment" } };
}

/** Comments and questions an earlier saved wake already carried for this task and agent: each is carried this way once. */
async function carriedBefore(db: Pick<Db, "select">, run: StoppedRun, issueId: string): Promise<Set<string>> {
  const earlier = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    sql`${agentWakeupRequests.idempotencyKey} like ${`${STOPPED_PRE_PROVIDER_INPUT_KEY_PREFIX}%`}`,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  return new Set(earlier.flatMap(({ payload }) => [...queuedCommentIdsFromWakePayload(payload),
    ...[text(object(payload).annotationCommentId)].filter((id): id is string => id !== null)]));
}

/**
 * At release, when a saved wake from another person is promoted ahead of the stopped run, the person's undelivered
 * pre-provider input would go with the stopped run and never reach a turn. Keep each such person's input as its own
 * saved wake for that author behind the promoted run (never merged into it), so it gets exactly one later turn.
 * Each comment or question is saved this way at most once: when the run its saved wake started is stopped too, it
 * stays with that stopped run, as any stopped run's input does, so repeated stops cannot requeue it without end.
 */
export async function saveStoppedPreProviderInputForAuthor(tx: Pick<Db, "select" | "insert">, input: {
  run: StoppedRun; issueId: string; promotedByUserId: string | null; now: Date;
}): Promise<boolean> {
  if (!input.promotedByUserId) return false;
  const carried = await undeliveredPreProviderInput(tx, { run: input.run, issueId: input.issueId });
  if (!carriesInput(carried)) return false;
  const before = await carriedBefore(tx, input.run, input.issueId);
  const commentIds = queuedCommentIdsFromRunContext(carried).filter(id => !before.has(id));
  const people = commentIds.length ? await tx.select({ id: issueComments.id, authorUserId: issueComments.authorUserId })
    .from(issueComments).where(and(eq(issueComments.companyId, input.run.companyId), eq(issueComments.issueId, input.issueId),
      inArray(issueComments.id, commentIds))) : [];
  const byAuthor = new Map<string, string[]>();
  for (const id of commentIds) {
    const author = people.find(row => row.id === id)?.authorUserId;
    if (!author) continue;
    const ids = byAuthor.get(author) ?? [];
    ids.push(id);
    byAuthor.set(author, ids);
  }
  const annotationAuthor = typeof carried.annotationReactionUserId === "string" ? carried.annotationReactionUserId : null;
  const annotation = typeof carried.annotationCommentId === "string" && annotationAuthor && !before.has(carried.annotationCommentId)
    ? carried : null;
  if (annotation && annotationAuthor && !byAuthor.has(annotationAuthor)) byAuthor.set(annotationAuthor, []);
  const authors = [...byAuthor.keys()];
  // The same person's promoted wake is not the other-person case; nothing to split out.
  if (!authors.length || authors.every(author => author === input.promotedByUserId)) return false;
  let saved = false;
  for (const author of authors) {
    if (author === input.promotedByUserId) continue;
    const ids = byAuthor.get(author) ?? [];
    const mine = annotation && annotationAuthor === author ? annotation : null;
    if (!ids.length && !mine) continue;
    const context: Record<string, unknown> = {
      issueId: input.issueId, taskId: input.issueId, wakeReason: "issue_commented",
      source: mine ? "issue.document_annotation_reaction" : "issue.comment", forceFreshSession: false,
      ...personTraceRequest(carried, people.filter(comment => ids.includes(comment.id))),
      ...(mine ? { annotationCommentId: mine.annotationCommentId, annotationThreadId: mine.annotationThreadId,
        annotationReaction: mine.annotationReaction, annotationReactionUserId: author } : {}),
    };
    const basePayload: Record<string, unknown> = {
      issueId: input.issueId,
      ...(mine ? { annotationCommentId: mine.annotationCommentId, annotationThreadId: mine.annotationThreadId,
        annotationReaction: mine.annotationReaction, mutation: "annotation_reaction" } : {}),
      [DEFERRED_WAKE_CONTEXT_KEY]: context,
    };
    const payload = ids.length ? withQueuedCommentIdsInWakePayload(basePayload, ids) : basePayload;
    await tx.insert(agentWakeupRequests).values({
      companyId: input.run.companyId,
      agentId: input.run.agentId,
      source: mine ? "automation" : "issue",
      triggerDetail: mine ? "system" : "comment",
      reason: "issue_commented",
      payload,
      status: "deferred_issue_execution",
      requestedByActorType: "user",
      requestedByActorId: author,
      idempotencyKey: `${STOPPED_PRE_PROVIDER_INPUT_KEY_PREFIX}${input.run.id}:${author}:${[...ids,
        ...(mine ? [String(mine.annotationCommentId)] : [])].join(",")}`,
      requestedAt: input.now,
      updatedAt: input.now,
    });
    saved = true;
  }
  return saved;
}
