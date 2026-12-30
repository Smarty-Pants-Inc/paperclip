import { and, desc, eq, inArray, isNotNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import { PERSON_STOP_ANSWER_HOLD } from "../lib/person-stop-answer-hold.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { cutByTheSystem, unansweredHandedInputs } from "./conversation-owed-input.js";
import { readProviderAttemptOutcome } from "./native-runtime/provider-attempt-outcome.js";

/**
 * Ours: the cards whose answer (or yes, or no) a person gave and no turn has brought to the agent yet, because the run that carried it failed
 * before the provider began. A server that dies leaves the chat's session in an unclear state, and the first start on another server is refused.
 * A person's messages come again after such a start. Their answer to a card does only here: every later turn of the task looks, whatever it
 * was started by. Only runs since the last turn that worked count, and no card from before the conversation was started anew.
 */
export async function answersNotBrought(db: Db, input: { companyId: string; issueId: string; agentId: string; runId: string }): Promise<{ cardIds: string[]; messageIds: string[] }> {
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, code: heartbeatRuns.errorCode, bySystem: cutByTheSystem(sql`${heartbeatRuns.resultJson}`), cardId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'interactionId'`,
    context: sql<Record<string, unknown>>`jsonb_build_object('wakeCommentIds', ${heartbeatRuns.contextSnapshot}->'wakeCommentIds', 'carried', ${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds')` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`,
      sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select own.created_at, own.id from heartbeat_runs own where own.company_id = ${input.companyId}::uuid and own.id = ${input.runId}::uuid)`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(20);
  const failed = new Set<string>(), messages = new Set<string>();
  for (const run of runs) {
    if (run.id === input.runId) continue;
    if (!["failed", "timed_out", "interrupted", "cancelled"].includes(run.status)) break;
    if (await readProviderAttemptOutcome(db, { companyId: input.companyId, runId: run.id, sinceSeq: 0 }) !== "provider_not_started") break;
    // A run that did not start because the person had parked the task counts as well: their answer goes on when the task does. So does one
    // that the server itself cancelled.
    if (!run.cardId || (run.status === "cancelled" && run.code !== "issue_not_in_progress" && !run.bySystem)) continue;
    failed.add(run.cardId);
    // What the card held was read in the turn that asked. It stays that turn's input, which the next reply answers.
    for (const id of [...queuedCommentIdsFromRunContext(run.context), ...queuedCommentIdsFromRunContext({ wakeCommentIds: run.context.carried })]) messages.add(id);
  }
  const retried = await cardOfRetriedTurn(db, input);
  if (retried) failed.add(retried);
  if (!failed.size) return { cardIds: [], messageIds: [] };
  const cards = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).innerJoin(issues, eq(issues.id, issueThreadInteractions.issueId)).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
    inArray(sql`${issueThreadInteractions.id}::text`, [...failed]), isNotNull(issueThreadInteractions.resolvedByUserId),
    // A rejected question is a skip, not an answer the next turn can bring.
    or(and(eq(issueThreadInteractions.kind, "ask_user_questions"), eq(issueThreadInteractions.status, "answered")),
      and(inArray(issueThreadInteractions.kind, ["request_confirmation", "request_checkbox_confirmation"]),
        inArray(issueThreadInteractions.status, ["accepted", "rejected"]))),
    sql`${issueThreadInteractions.payload}->'toolAction' is null`,
    sql`not exists (select 1 from issue_comments boundary where boundary.company_id = ${issues.companyId} and boundary.id = ${issues.conversationBoundaryCommentId}
      and boundary.created_at >= ${issueThreadInteractions.createdAt})`)).orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id);
  return { cardIds: cards.map(card => card.id), messageIds: messages.size ? await unansweredHandedInputs(db, input.companyId, input.issueId, [...messages]) : [] };
}

/**
 * Ours: the card of a fallen turn that the person's Retry takes up. The Retry starts a new session, which never heard the answer, so the
 * retried run is followed back, through its automatic retry, to the run that brought the card. A turn that worked on the way ends the search.
 */
async function cardOfRetriedTurn(db: Pick<Db, "select">, input: { companyId: string; issueId: string; agentId: string; runId: string }) {
  let id: string | null = input.runId;
  for (let step = 0; id && step < 8; step++) {
    const [run]: Array<{ status: string; usedSince: boolean; reason: string | null; cardId: string | null; before: string | null }> = await db.select({ status: heartbeatRuns.status,
      usedSince: sql<boolean>`exists (select 1 from heartbeat_runs later where later.company_id = ${input.companyId}::uuid and later.agent_id = ${input.agentId}::uuid
        and later.context_snapshot->>'issueId' = ${input.issueId} and later.status = 'succeeded' and later.created_at > ${heartbeatRuns}.created_at)`,
      reason: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'wakeReason'`,
      cardId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'interactionId'`,
      before: sql<string | null>`coalesce(${heartbeatRuns.contextSnapshot}->>'previousRunId', ${heartbeatRuns.contextSnapshot}#>>'{nativeStatusRetry,sourceRunId}')` })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
        sql`${heartbeatRuns.id}::text = ${id}`, sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`));
    if (!run || (step && !["failed", "timed_out", "interrupted", "cancelled"].includes(run.status))) return null;
    // A turn that worked since then, beside the line of retries, has had the answer.
    if (step && run.cardId) return run.usedSince ? null : run.cardId;
    // Only the person's Retry leads back: an automatic retry resumes the session that has the answer.
    id = step || run.reason === "task_retry" || run.reason === "retry_failed_run" ? run.before : null;
  }
  return null;
}

/**
 * Ours: said to a turn that starts while a person's answer to a card waits behind it for a turn of its own. Without it the agent only knows that it has
 * asked, and can write that nobody has answered. The answer itself stays with its own turn, so it is told once.
 * Not one that a Stop holds: it gets no turn of its own. It comes with its author's next message, and until then the agent isn't told of it.
 */
export async function answersOnTheWay(db: Pick<Db, "select">, input: { companyId: string; issueId: string; agentId: string }): Promise<string | null> {
  const cards = await db.select({ title: issueThreadInteractions.title }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
    isNotNull(issueThreadInteractions.resolvedByUserId), inArray(issueThreadInteractions.status, ["answered", "accepted", "rejected"]),
    sql`exists (select 1 from ${agentWakeupRequests} waiting where waiting.company_id = ${input.companyId} and waiting.agent_id = ${input.agentId}
      and waiting.status in ('deferred_issue_execution', 'queued') and waiting.payload->>'interactionId' = ${issueThreadInteractions.id}::text
      and waiting.payload#>>'{executionWait,reason}' is distinct from ${PERSON_STOP_ANSWER_HOLD})`,
  )).orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id).limit(5);
  if (!cards.length) return null;
  const names = cards.map(card => JSON.stringify((card.title ?? "").trim().slice(0, 200) || "untitled")).join(", ");
  return `Paperclip note, not from the person: they have already answered ${cards.length > 1 ? "these cards" : "this card"} of yours: ${names}. `
    + "The answer comes to you by itself in the next turn. Don't write that it is still open, don't ask it again, and leave what depends on it to that turn.";
}
