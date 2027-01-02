import { and, asc, eq, gte, inArray, isNotNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issueRelations, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { ANSWER_COMES_NEXT } from "./answers-not-brought.fork.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { projectHumanInteractionResponse } from "./execution-continuation.js";
import { issueService, listIssueDependencyReadinessMap } from "./issues.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { deliveredQueuedCommentIds } from "./queued-comment-delivery.js";
import { isVerifiedDependencyInteractionResponse, queuedInteractionId } from "./queued-interaction-response.js";

export async function listUnresolvedBlockerSummaries(
  dbOrTx: Pick<Db, "select">,
  companyId: string,
  issueId: string,
  unresolvedBlockerIssueIds: string[],
) {
  const ids = [...new Set(unresolvedBlockerIssueIds.filter(Boolean))];
  if (ids.length === 0) return [];
  return dbOrTx
    .select({
      id: issues.id,
      identifier: issues.identifier,
      title: issues.title,
      status: issues.status,
      priority: issues.priority,
      assigneeAgentId: issues.assigneeAgentId,
      assigneeUserId: issues.assigneeUserId,
    })
    .from(issueRelations)
    .innerJoin(issues, and(eq(issueRelations.issueId, issues.id), eq(issues.companyId, companyId)))
    .where(
      and(
        eq(issueRelations.companyId, companyId),
        eq(issueRelations.type, "blocks"),
        eq(issueRelations.relatedIssueId, issueId),
        inArray(issues.id, ids),
      ),
    )
    .orderBy(asc(issues.title));
}

type Scope = { companyId: string; issueId: string; agentId: string };

/** A comment id on an answer is a binding, not the whole receipt. A Pause can save it before the blocker check. */
export async function blockedAnswerReadiness(db: Db, input: Scope & { context: unknown }) {
  if (!await isVerifiedDependencyInteractionResponse(db, input)) return null;
  const { companyId, issueId, agentId } = input;
  const [task] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId),
    eq(issues.id, issueId), eq(issues.status, "blocked"), eq(issues.assigneeAgentId, agentId)));
  if (!task) return null;
  const readiness = (await listIssueDependencyReadinessMap(db, companyId, [issueId])).get(issueId);
  return readiness && !readiness.isDependencyReady ? readiness : null;
}

/** Recheck under the issue lock on promotion. Run dispatch verifies the answer again before starting it. */
export async function scopeWaitingAnswer(tx: Db, input: Scope & { context: Record<string, unknown> }) {
  const readiness = await blockedAnswerReadiness(tx, input);
  if (!readiness) return;
  const { unresolvedBlockerIssueIds, unresolvedBlockerCount } = readiness;
  Object.assign(input.context, { dependencyBlockedInteraction: true, unresolvedBlockerIssueIds, unresolvedBlockerCount,
    unresolvedBlockerSummaries: await listUnresolvedBlockerSummaries(tx, input.companyId, input.issueId, unresolvedBlockerIssueIds) });
}

/** The release already checked for other owed input (including an undelivered source comment).
 * A task reply may not be published. Instead bind the exact current answer to the opening the Runner
 * submitted and accepted, not the other opening prepared for the same run. Ambiguity leaves it owed. */
export async function heardBlockedQuestion(tx: Db, input: Scope & { runId: string; payload: Record<string, unknown> }) {
  const { companyId, issueId, agentId, runId, payload } = input;
  const id = queuedInteractionId(payload);
  if (!id || payload.interactionKind !== "ask_user_questions" || payload.interactionStatus !== "answered" ||
      !await blockedAnswerReadiness(tx, { ...input, context: payload })) return false;
  const [row] = await tx.select({
    card: issueThreadInteractions, witness: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeOpeningHumanResponses'`,
    prepared: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,task,prompt}'`,
    continuation: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,continuationPrompt}'`,
    guidance: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,initialCommunicationGuidance}'`,
    instance: heartbeatRuns.runnerInstanceId,
    session: heartbeatRuns.nativeSessionId, start: heartbeatRuns.startedAt, end: heartbeatRuns.finishedAt,
  }).from(heartbeatRuns).innerJoin(issueThreadInteractions, and(eq(issueThreadInteractions.companyId, companyId),
    eq(issueThreadInteractions.issueId, issueId), eq(issueThreadInteractions.id, id), eq(issueThreadInteractions.createdByAgentId, agentId)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "succeeded")));
  if (!row?.instance || !row.session || !row.start || !row.end || row.card.sourceRunId === runId) return false;
  const answer = projectHumanInteractionResponse(row.card);
  if (!answer) return false;

  // The provider may assign the turn id only after submission. Require a single unambiguous
  // lifecycle, including a matching start in that case. Ignore server projections without a source.
  const events = await tx.select({ type: heartbeatRunEvents.eventType, at: heartbeatRunEvents.createdAt,
    instance: heartbeatRunEvents.sourceInstanceId, seq: heartbeatRunEvents.sourceSeq,
    prp: sql<unknown>`${heartbeatRunEvents.payload}->'prpEvent'`,
  }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    eq(heartbeatRunEvents.agentId, agentId), isNotNull(heartbeatRunEvents.sourceEventId),
    inArray(heartbeatRunEvents.eventType, ["turn.submitted", "turn.started", "turn.accepted", "turn.completed",
      "turn.failed", "turn.interrupted", "turn.cancelled"]))).orderBy(heartbeatRunEvents.sourceSeq).limit(5);
  const submitted = events[0], completed = events.at(-1);
  const accepted = events.find(e => e.type === "turn.accepted");
  const turn = parseObject(accepted?.prp).turnId;
  const submission = parseObject(submitted?.prp);
  const started = events.find(e => e.type === "turn.started");
  if (submitted?.type !== "turn.submitted" || !accepted || completed?.type !== "turn.completed" ||
      typeof turn !== "string" || !turn || parseObject(parseObject(accepted.prp).payload).turnId !== turn ||
      submitted.at < row.start || submitted.at < row.card.resolvedAt! || completed.at > row.end ||
      (submission.turnId == null ? !started : submission.turnId !== turn)) return false;
  // All lifecycle events must belong to that one turn, with no other submission or terminal outcome.
  if (events.length !== (started ? 4 : 3)) return false;
  for (const event of events) {
    const prp = parseObject(event.prp);
    if (event.seq == null || event.instance !== row.instance || prp.sourceKind !== "runner" ||
        prp.runId !== runId || prp.normalizedSessionId !== row.session ||
        (event !== submitted && prp.turnId !== turn)) return false;
  }

  const text = parseObject(submission.payload).text;
  if (typeof text !== "string") return false;
  // This turn was told to leave an answer to the next one. Settled here, nobody would act on it. The note names cards by title
  // only, so beside one that waits, another answer can be told twice. That is the smaller harm.
  if (text.includes(ANSWER_COMES_NEXT)) return false;
  let opening: Record<string, unknown>;
  try { opening = parseObject(JSON.parse(text)); } catch { return false; }
  const witness = parseObject(row.witness);
  const revision = nativeSha256(answer);
  if (opening.schema === "paperclip.native-continuation.v1") {
    return parseObject(witness.resume)[id] === revision && typeof row.continuation === "string" && row.continuation.includes(id) &&
      opening.events === row.continuation;
  }
  const actual = parseObject(opening.task).prompt;
  const { prepared, guidance } = row;
  return opening.schema === "paperclip.native-model-envelope.v3" && parseObject(witness.bootstrap)[id] === revision &&
    typeof prepared === "string" && prepared.includes(id) && (actual === prepared || (typeof guidance === "string" && guidance.length > 0 &&
      actual === `${guidance}\n\n${prepared}`));
}

/** The turn, among all that ended since the answer, that read it. A request can be made after that turn: the server fell before
 * it could ask, or the agent was paused. If the request also carries a comment that no turn has received, it stays owed. */
export async function turnThatHeardAnswer(tx: Db, input: Scope & { payload: Record<string, unknown>; commentIds?: string[] }) {
  const { companyId, issueId, agentId, payload } = input;
  const id = queuedInteractionId(payload);
  if (!id || payload.interactionKind !== "ask_user_questions" || payload.resumeIntent === true || payload.carriedQuestionCommentIds) return null;
  const turns = await tx.select({ run: heartbeatRuns }).from(heartbeatRuns)
    .innerJoin(issueThreadInteractions, and(eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.id, id),
      gte(heartbeatRuns.finishedAt, issueThreadInteractions.resolvedAt)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "succeeded")))
    .orderBy(asc(heartbeatRuns.finishedAt)).limit(20);
  if (turns.length === 0) return null;
  const named = [payload.sourceCommentId, payload.commentId, payload.wakeCommentId, ...(Array.isArray(payload.wakeCommentIds) ? payload.wakeCommentIds : [])];
  const commentIds = [...new Set([...named.filter((value): value is string => typeof value === "string"), ...queuedCommentIdsFromWakePayload(payload),
    ...input.commentIds ?? []])];
  if (commentIds.length && (await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId, commentIds })).size < commentIds.length) return null;
  for (const { run } of turns) if (await heardBlockedQuestion(tx, { ...input, runId: run.id })) return run;
  return null;
}

/** The task was blocked after the answer's run was queued, so the run has no scope and is refused. The answer goes back in
 * line, and leaves it with the scope. A run that has the scope is never returned here, so this cannot go round. */
export async function returnAnswerRefusedByBlock(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string, errorCode: string, now: Date) {
  const context = parseObject(run.contextSnapshot);
  const id = queuedInteractionId(context);
  if (errorCode !== "issue_not_in_progress" || !id || !run.wakeupRequestId || context.dependencyBlockedInteraction === true
    || run.resultJson?.firstTurnDispatchCommitted || parseObject(run.usageJson?.budgetDispatch).handedOffAt) return null;
  if (!await blockedAnswerReadiness(tx, { companyId: run.companyId, issueId, agentId: run.agentId, context })) return null;
  const [returned] = await tx.update(agentWakeupRequests).set({
    status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null, error: null, reason: "issue_commented", updatedAt: now,
    // A request that started at once may not have kept its context. The line reads it from there.
    payload: sql`jsonb_build_object(${DEFERRED_WAKE_CONTEXT_KEY}::text, ${JSON.stringify(context)}::jsonb) || ${agentWakeupRequests.payload}`,
  }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.idempotencyKey, `question-response:${id}`),
    inArray(agentWakeupRequests.status, ["queued", "claimed"]))).returning({ id: agentWakeupRequests.id });
  if (returned) await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: returned.id });
  return returned?.id ?? null;
}

type DecidedCard = { companyId: string; issueId: string; interactionId: string };
const decidedCard = async (tx: Pick<Db, "select">, card: DecidedCard) => (await tx.select({ card: issueThreadInteractions, assigneeAgentId: issues.assigneeAgentId })
  .from(issueThreadInteractions).innerJoin(issues, and(eq(issues.id, issueThreadInteractions.issueId), eq(issues.companyId, issueThreadInteractions.companyId)))
  .where(and(eq(issueThreadInteractions.id, card.interactionId), eq(issueThreadInteractions.companyId, card.companyId), eq(issueThreadInteractions.issueId, card.issueId))))[0];
const isYes = (card: { status: string; kind: string }) => card.status === "accepted" && ["request_confirmation", "request_checkbox_confirmation"].includes(card.kind);

/** A person's yes ordered work from the task's own agent, and waited behind a turn that then finished the task while another one blocks it. Like the answer to a
 * question, it opens the task and gets its turn there. Not for a reviewed tool call, which was carried out with the yes itself. */
export async function yesGoesOnWhileBlocked(tx: Pick<Db, "select">, input: DecidedCard) {
  const row = await decidedCard(tx, input);
  if (!row || !isYes(row.card)) return false;
  const { card, assigneeAgentId } = row;
  return ["wake_assignee", "wake_assignee_on_accept"].includes(card.continuationPolicy) && card.resolvedByUserId !== null && card.resolvedByAgentId === null
    && card.createdByAgentId !== null && card.createdByAgentId === assigneeAgentId && !parseObject(card.payload).toolAction;
}

/** A person's waiting decision was called off, because its finished task still waits for another one. The task says so once, or it vanishes without a word.
 * Not for a question, whose answer has a delivery of its own, which can still bring it, nor for a reviewed tool call, which has been carried out. */
export async function tellAnswerStartedNothing(tx: Db, input: DecidedCard) {
  const { companyId, issueId } = input, row = await decidedCard(tx, input), clientRequestId = `confirmation-ended:${input.interactionId}`;
  if (!row || row.card.kind === "ask_user_questions" || parseObject(row.card.payload).toolAction) return;
  const [told] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    eq(issueComments.authorType, "system"), eq(issueComments.clientRequestId, clientRequestId))).limit(1);
  if (told) return;
  const what = isYes(row.card) ? "Your yes wasn't carried out" : "No turn was started for your answer";
  await issueService(tx).addComment(issueId, `${what}: the task was already Done, and it still waits for another task. Write here if something should still be done.`,
    {}, { authorType: "system", clientRequestId }, tx);
}
