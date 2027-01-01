// Chat messages from starts that fell before their first turn. Admission and preparation both hold the issue lock.
import { and, asc, desc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, type issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext } from "../../lib/queued-comment-context.js";
import { inUuidArray } from "../../database-id-filter.js";
import { cancelledByResourceGate, nativeTurnWorkSql } from "../pre-dispatch-execution-evidence.js";
import { NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND } from "./native-turn-budget.js";
import { currentConversationCommentCondition } from "../agent-conversations.js";
import { taskAttemptCondition } from "../task-retry-eligibility.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { isReattachmentLoss } from "../heartbeat/restart-interrupted-turn.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";

type Row = Record<string, unknown>;
const record = (value: unknown): Row => value && typeof value === "object" && !Array.isArray(value) ? value as Row : {};
const FELL = ["failed", "timed_out", "interrupted"], LIVE = ["queued", "running", "scheduled_retry"];
// Stop, cancellation fences and holds take precedence even if a resource wait raced with them.
const STOPS = ["personStop", "personStopHeld", "startupCancellation", "cancelledByUserId", "cancelledByActorType", "treeHoldSuppression", "pauseStop"] as const;
const PAGE_SIZE = 32, MESSAGE_REFUSALS = 5;

/** A start for a message, not a report, a card's answer or a run that sends its one request only. */
const forMessage = (context: Row) => context.wakeReason !== "chat_task_completed" && context.wakeReason !== "transient_failure_retry"
  && !context.interactionId && !context.antigravitySwarmCommentId;

type Chat = { companyId: string; issueId: string; agentId: string; userId: string; generation: number; runId?: string };

// Keep the database timestamp intact; a JS Date would lose rows within the same millisecond.
function historyPage(tx: Pick<Db, "select">, { companyId, issueId, agentId, runId }: Chat, before?: { at: string; id: string }) {
  return tx.select({ at: sql<string>`${heartbeatRuns.createdAt}::text`, id: heartbeatRuns.id, status: heartbeatRuns.status, person: heartbeatRuns.responsibleUserId, error: heartbeatRuns.error,
    mode: heartbeatRuns.runtimeMode, startedAt: heartbeatRuns.startedAt, retryOf: heartbeatRuns.retryOfRunId, errorCode: heartbeatRuns.errorCode,
    deferred: cancelledByResourceGate("heartbeat_runs"),
    context: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["wakeReason", "interactionId", "antigravitySwarmCommentId", "conversationSessionGeneration",
      "wakeCommentId", "wakeCommentIds", "firstTurnQueuedInput"]),
    result: heartbeatRunJsonKeys(heartbeatRuns.resultJson, [...STOPS, "cancellation", "executionRecovery", "queuedSteeringAcknowledgements", "nativeTurnPromptRefusalCause"]),
    worked: sql<boolean>`case when heartbeat_runs.status in ('failed', 'timed_out', 'interrupted', 'cancelled') then
      ${nativeTurnWorkSql("heartbeat_runs")} or exists (select 1 from ${heartbeatRunEvents} e
        where e.company_id = heartbeat_runs.company_id and e.run_id = heartbeat_runs.id
          and (e.event_type = 'run.result.proposed' or (e.event_type = 'adapter.invoke' and heartbeat_runs.runtime_mode <> 'native')))
      else true end`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId),
    eq(heartbeatRuns.agentId, agentId), taskAttemptCondition(), runId ? ne(heartbeatRuns.id, runId) : undefined,
    before ? sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (${before.at}::timestamptz, ${before.id}::uuid)` : undefined))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(PAGE_SIZE);
}

/** One history rule for fresh admission, promotion and opening a previously saved run.
 * Reports and other writers can span any number of pages. Only a turn for this person
 * or the session boundary ends the search. The caller checks the live comment author. */
export async function unheardChatMessageIds(tx: Pick<Db, "select">, chat: Chat): Promise<string[]> {
  const { companyId, issueId, agentId, userId: person, generation } = chat;
  const refusals = new Map<string, number>(), had = new Set<string>(), batches: string[][] = [];
  let before: { at: string; id: string } | undefined;
  pages: for (;;) {
    const runs = await historyPage(tx, chat, before);
    for (const row of runs) {
      const from = record(row.context), result = record(row.result), claimed = record(from.firstTurnQueuedInput);
      if (from.conversationSessionGeneration != null && from.conversationSessionGeneration !== generation) break pages;
      const ids = [...new Set([...queuedCommentIdsFromRunContext(from), from.wakeCommentId,
        ...(claimed.runId === row.id && Array.isArray(claimed.commentIds) ? claimed.commentIds : []),
        ...Object.keys(record(result.queuedSteeringAcknowledgements))])].filter((id): id is string => typeof id === "string" && isUuidLike(id));
      // A system resource deferral cancels the attempt, not its input. A live retry below
      // still owns those IDs; if it falls before dispatch, the next message can bring them.
      const stopped = STOPS.some(key => result[key] != null) || (result.cancellation != null && !row.deferred);
      // A native run commits its first turn before it sends anything. Before a run is native, only its own record says that no work began.
      if (row.person === person && (FELL.includes(row.status) || row.deferred) && !stopped && !row.worked && !isReattachmentLoss(row.error) &&
          (row.mode === "native" || record(result.executionRecovery).providerWorkStarted === false)) {
        batches.push(ids);
        // Only a refusal of the newest message identifies the offending input. A setup
        // failure or an oversized prompt as a whole says nothing about any one carried ID.
        const newest = from.wakeCommentId;
        if (!row.retryOf && row.errorCode === NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND &&
            record(result.nativeTurnPromptRefusalCause).kind === "newest_message" && typeof newest === "string") {
          refusals.set(newest, (refusals.get(newest) ?? 0) + 1);
        }
        continue;
      }
      // The server's own next start was withdrawn before it began: what it was for is still in the fallen one.
      if (row.status === "cancelled" && !row.startedAt && !stopped) continue;
      for (const id of ids) had.add(id);
      // The person's last start that had a turn had brought all that was unheard until then.
      if (row.person === person && forMessage(from) && !stopped && row.status !== "cancelled" && !LIVE.includes(row.status)) break pages;
    }
    if (runs.length < PAGE_SIZE) break;
    before = runs.at(-1)!;
  }
  const named = [...new Set(batches.reverse().flat())].filter(id => (refusals.get(id) ?? 0) < MESSAGE_REFUSALS && !had.has(id));
  if (!named.length) return [];
  // A message that still waits on a request of its own gets its turn from that one.
  const waiting = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId), isNull(agentWakeupRequests.runId),
    inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`));
  const owned = new Set(waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
  return named.filter(id => !owned.has(id));
}

/** The run's context with the unheard messages before its own, or null when there are none. The run's own message stays the
 * last one: what the agent may do for the person is read from it, and from its request, which isn't touched. */
export async function withUnheardMessages(tx: Pick<Db, "select">, issue: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect,
  context: Row): Promise<Row | null> {
  const person = issue.conversationUserId, last = context.wakeCommentId, { companyId, agentId } = run;
  if (!person || run.responsibleUserId !== person || typeof last !== "string" || !isUuidLike(last) || !forMessage(context) ||
      run.resultJson?.firstTurnDispatchCommitted) return null;
  const own = queuedCommentIdsFromRunContext(context);
  const named = await unheardChatMessageIds(tx, { companyId, issueId: issue.id, agentId, userId: person,
    generation: issue.conversationSessionGeneration, runId: run.id });
  const candidates = named.filter(id => id !== last && !own.includes(id));
  if (!candidates.length) return null;
  const delivered = await deliveredQueuedCommentIds(tx, { companyId, issueId: issue.id, agentId, commentIds: candidates });
  const unheard = candidates.filter(id => !delivered.has(id));
  if (!unheard.length) return null;

  const carried = queuedCommentIdsFromRunContext({ wakeCommentIds: context.carriedQuestionCommentIds }).filter(isUuidLike);
  const saved = (await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issue.id), inUuidArray(issueComments.id, [...new Set([...unheard, ...carried, last])]),
    eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, person), isNull(issueComments.authorAgentId), isNull(issueComments.createdByRunId),
    isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration), sql`btrim(${issueComments.body}) <> '/new'`,
    currentConversationCommentCondition())).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).map(row => row.id);
  // This start is for somebody else's words, or for a message that is gone.
  if (!saved.includes(last) || !saved.some(id => unheard.includes(id))) return null;
  const before = saved.filter(id => id !== last), rest = own.filter(id => id !== last && !before.includes(id));
  return { ...withQueuedCommentIdsInRunContext(context, [...before, ...rest, last]), carriedQuestionCommentIds: [...new Set([...before, ...carried])] };
}

/** Whether a later start in the chat has this fallen run's message with it. The caller holds the task's lock, as that start did
 * when it took the message: of the two, the one that comes second sees the other. Planned as well, the message would be answered twice. */
export async function laterStartHasMessage(tx: Pick<Db, "select">, run: typeof heartbeatRuns.$inferSelect, issueId: string) {
  const commentId = run.contextSnapshot?.wakeCommentId;
  if (typeof commentId !== "string") return false;
  // A lost controller's bounded retry is the fallback if the carrier itself never gets a turn.
  // Promotion checks the carrier under the issue lock, including a Stop that handed the input back.
  if (run.errorCode === "process_lost" && run.runtimeMode === "legacy" &&
      record(run.resultJson?.executionRecovery).providerWorkStarted === false) return false;
  const [later] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.agentId, run.agentId), ne(heartbeatRuns.id, run.id),
    sql`${heartbeatRuns.createdAt} >= ${run.createdAt.toISOString()}::timestamptz and exists (select 1 from issues chat where chat.company_id = ${run.companyId} and chat.id = ${issueId} and chat.conversation_agent_id = ${run.agentId})`,
    sql`${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds' ? ${commentId}`,
    // One that was withdrawn before it began leaves the message where it was, unless the person stopped it.
    sql`(${heartbeatRuns.status} <> 'cancelled' or ${heartbeatRuns.startedAt} is not null or coalesce(${heartbeatRuns.resultJson} ? 'personStop', false))`)).limit(1);
  return !!later;
}
