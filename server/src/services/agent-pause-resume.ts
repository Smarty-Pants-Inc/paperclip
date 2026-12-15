import { and, asc, eq, gt, inArray, isNull, ne, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { isAgentStatusInvokable, isUuidLike } from "@paperclipai/shared";
import { parseObject } from "../adapters/utils.js";
import { currentConversationCommentCondition } from "./agent-conversations.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext } from "../lib/queued-comment-context.js";
import { deliveredQueuedCommentIds } from "./queued-comment-delivery.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { ISSUE_TREE_RESUME_EXECUTABLE_STATUSES } from "./issue-tree-control.js";
import { logger } from "../middleware/logger.js";

type Wakeup = (agentId: string, opts: {
  source: "assignment";
  triggerDetail: "system";
  reason: string;
  payload: Record<string, unknown>;
  requestedByActorType: "system";
  requestedByActorId: string;
  idempotencyKey: string;
  contextSnapshot: Record<string, unknown>;
}) => Promise<unknown>;

/** A Pause older than this is not restarted by a later Resume. */
const RESUME_LOOKBACK = sql`interval '7 days'`;

export function agentPauseResumeWakeKey(runId: string) {
  return `agent-pause-resume:${runId}`;
}

const runIssueId = sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')`;

/**
 * A person's agent Pause of a live Pi turn stops only that turn (pause-turn-before-cancel.ts): the run
 * succeeds through its result, and its task waits as a person's Stop leaves it. The Pause meant "not
 * now", not "stop this work", so once the agent can run again, restart the work that turn was doing,
 * once, as a task Pause's Resume does (issue-tree-resume.ts). The agent's Resume and the stopped run's
 * end both call this, so neither order loses the restart; a claim on the run keeps it to one.
 *
 * Skipped: a turn a person's Stop (or a task Pause) ended, a task that moved on (a newer run, another
 * assignee, a closed or blocked task), and an agent that is still held.
 */
export async function resumeAgentPauseTurnStops(db: Db, input: { companyId: string; agentId: string; runId?: string }, wakeup: Wakeup) {
  const [agent] = await db.select({ status: agents.status, holds: agents.lifecycleHolds }).from(agents)
    .where(and(eq(agents.id, input.agentId), eq(agents.companyId, input.companyId)));
  if (!agent || !isAgentStatusInvokable(agent.status) || (agent.holds ?? []).length > 0) return;
  const stopped = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt, issueId: runIssueId,
    resultJson: heartbeatRuns.resultJson, contextSnapshot: heartbeatRuns.contextSnapshot, responsibleUserId: heartbeatRuns.responsibleUserId })
    .from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      input.runId ? eq(heartbeatRuns.id, input.runId) : undefined,
      eq(heartbeatRuns.status, "succeeded"),
      sql`${heartbeatRuns.createdAt} > now() - ${RESUME_LOOKBACK}`,
      sql`${heartbeatRuns.resultJson} ? 'pauseTurnStop'`,
      sql`not (${heartbeatRuns.resultJson} ? 'personStop')`,
      sql`not (${heartbeatRuns.resultJson} ? 'treeHoldTurnStop')`,
      sql`not (${heartbeatRuns.resultJson} ? 'agentPauseResume')`,
    ));
  for (const run of stopped) {
    if (!run.issueId) continue;
    const [issue] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId,
      assigneeUserId: issues.assigneeUserId, hiddenAt: issues.hiddenAt }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), sql`${issues.id}::text = ${run.issueId}`));
    if (!issue || issue.assigneeAgentId !== input.agentId || issue.assigneeUserId || issue.hiddenAt
      || !ISSUE_TREE_RESUME_EXECUTABLE_STATUSES.includes(issue.status)) continue;
    // Work that went on after the stop (a person's message answered, another restart) owns the task now.
    const [newer] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.companyId), sql`${runIssueId} = ${run.issueId}`,
      ne(heartbeatRuns.id, run.id), gt(heartbeatRuns.createdAt, run.createdAt))).limit(1);
    if (newer || await getExecutionBlocker(db, input.companyId, run.issueId)) continue;
    const scope = { companyId: input.companyId, agentId: input.agentId, issueId: run.issueId, runId: run.id };
    // The claim names the opening the restart carries: that run's own ids then no longer count as its delivery.
    let carried = await pauseAckOnlyOpening(db, { ...scope, resultJson: run.resultJson, contextSnapshot: run.contextSnapshot,
      responsibleUserId: run.responsibleUserId });
    const claimedAt = new Date().toISOString();
    const [claimed] = await db.update(heartbeatRuns).set({
      resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ agentPauseResume: { claimedAt,
        ...(carried.length ? { carriedCommentIds: carried } : {}) } })}::jsonb`,
    }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId),
      sql`not (${heartbeatRuns.resultJson} ? 'agentPauseResume')`)).returning({ id: heartbeatRuns.id });
    if (!claimed) continue;
    if (carried.length) carried = await stillOwedOpening(db, scope, carried);
    const key = agentPauseResumeWakeKey(run.id);
    let failure: unknown;
    try {
      await wakeup(input.agentId, {
        source: "assignment",
        triggerDetail: "system",
        reason: "agent_pause_resumed",
        payload: { issueId: run.issueId, interruptedRunId: run.id, ...(carried.length ? { commentId: carried.at(-1) } : {}) },
        requestedByActorType: "system",
        requestedByActorId: "system",
        idempotencyKey: key,
        // interruptedRunId tells the next turn that this run was cut short (execution-continuation.ts).
        // An opening the stopped turn never answered rides as the restart's own message (wakeCommentId, commentId,
        // wakeCommentIds), so admission takes it as a person's message, not as a bare restart of a waiting chat.
        contextSnapshot: withQueuedCommentIdsInRunContext({ issueId: run.issueId, taskId: run.issueId,
          wakeReason: "agent_pause_resumed", source: "agent.pause_resume", interruptedRunId: run.id }, carried),
      });
    } catch (error) {
      // Handled below: no saved wake means the claim is released for a later Resume or run end.
      failure = error;
    }
    const [receipt] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.idempotencyKey, key), ne(agentWakeupRequests.status, "skipped"))).limit(1);
    if (receipt) continue;
    // Admission can skip the restart without a row (a bare wake of a waiting chat, a stale carried opening): an
    // expected outcome, logged so it can be counted. A failure logs only the error's class and code: a database
    // error's message can carry the query's bound values.
    const failureCode = failure !== null && typeof failure === "object" && "code" in failure
      && typeof (failure as { code?: unknown }).code === "string" ? (failure as { code: string }).code : undefined;
    logger.warn({ runId: run.id, issueId: run.issueId, agentId: input.agentId, carriedCommentIds: carried,
      outcome: failure === undefined ? "skipped" : "failed",
      ...(failure === undefined ? { reason: "restart wake not admitted" }
        : { errorClass: failure instanceof Error ? failure.name : typeof failure, ...(failureCode ? { errorCode: failureCode } : {}) }) },
      "agent pause resume: the restart was not saved; its claim is released");
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'agentPauseResume'` })
      .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId),
        sql`${heartbeatRuns.resultJson}->'agentPauseResume'->>'claimedAt' = ${claimedAt}`));
  }
}

const prp = sql`${heartbeatRunEvents.payload}->'prpEvent'`;

/**
 * The only item kinds (item.started, item.completed) a Pi turn that a Pause stopped before any answer records after
 * the run's first turn.started, read from recorded live Pi runs: the provider's input item of the opening
 * (userMessage), the model's reasoning (reasoning), the interrupt's acknowledgement (interrupt_acknowledgement) and
 * Pi's stop item (agentMessage, allowed only as the turn's `<turn>:stopped` final). Closed by default: the Runner
 * passes any provider item through as its own kind, so any other kind, or an item with no kind, is work on the input
 * (a tool call, a delegation, a kind a newer provider or driver adds, a finished model request's usage, the model's
 * progress text) and blocks the carry. Not allowed either, as no recorded stopped Pi turn has them: plan, sleep,
 * hookPrompt (a hook can run commands), review and compaction items.
 */
const STOPPED_TURN_ITEM_KINDS: ReadonlySet<string> = new Set(["userMessage", "reasoning", "interrupt_acknowledgement",
  "agentMessage"]);
const runnerEvent = (runId: string) => sql`${heartbeatRunEvents.protocolSchemaVersion} in (1, 2, 3) and ${prp} @> jsonb_build_object(
  'schema', 'paperclip.prp.event.v' || ${heartbeatRunEvents.protocolSchemaVersion}, 'schemaVersion', ${heartbeatRunEvents.protocolSchemaVersion},
  'sourceKind', 'runner', 'runId', ${runId}::text)`;

/**
 * The person's opening that a manual Pause's interrupt stopped before any answer, proven by the run's own
 * records, never by the reply's text or by events that are absent: a manual-only Pause (pauseStop) whose
 * turn stop (pauseTurnStop) the run's one turn acknowledged after the press (its interrupt_acknowledgement
 * item), and whose only final reply and presented comment are that turn's stop item (<turn>:stopped), presented as
 * created, or as reused when the reused comment is this run's own comment of the stop item's text. Any
 * other turn, final reply, presented comment or tool run is work on the input: nothing is carried. A tool run is
 * any tool.execution.* record. After the run's first turn.started every item started or completed must be of a kind
 * such a stopped turn records (STOPPED_TURN_ITEM_KINDS), its agentMessage only the stop item itself; any other item
 * blocks the carry, even without a tool.execution.* record of it. A sub-agent's own items reach the run only as a
 * harness.diagnostic of its notification classified `descendant`; any such record is work on the input too. The ids
 * are the run's own opening ids, re-read as the chat owner's current, undeleted messages of this session.
 *
 * Not another turn: the Runner's own startup diagnostics (harness.diagnostic, code provider_startup_ownership)
 * recorded before the run's first turn.started. No provider turn exists yet, so they carry a provisional turn id
 * (the executor's run identity `turn-<runId>`, or the transport's `turn_lab_<hex>`), not a turn's work.
 */
async function pauseAckOnlyOpening(db: Db, run: { companyId: string; agentId: string; issueId: string; runId: string;
  resultJson: unknown; contextSnapshot: unknown; responsibleUserId: string | null }): Promise<string[]> {
  const result = parseObject(run.resultJson), stop = parseObject(result.pauseStop), shown = parseObject(result.presentationDecision);
  const pressedAt = parseObject(result.pauseTurnStop).requestedAt;
  if (JSON.stringify(stop.holds) !== '["manual"]' || stop.companyPauseReason != null || typeof pressedAt !== "string"
    || shown.schema !== "paperclip.run_presentation_decision.v1" || shown.commentAction !== "create" && shown.commentAction !== "reuse"
    || shown.chosenSource !== "final_agent_message" || typeof shown.sourceEventId !== "string" || typeof shown.commentId !== "string") return [];
  const events = await db.select({ type: heartbeatRunEvents.eventType, sourceEventId: heartbeatRunEvents.sourceEventId,
    at: heartbeatRunEvents.createdAt, turn: sql<string | null>`${prp}->>'turnId'`, item: sql<string | null>`${prp}->>'itemId'`,
    kind: sql<string | null>`${prp}#>>'{payload,kind}'`, text: sql<string | null>`${prp}#>>'{payload,text}'`, channel: sql<string | null>`${prp}#>>'{payload,channel}'`,
    status: sql<string | null>`${prp}#>>'{payload,status}'`, code: sql<string | null>`${prp}#>>'{payload,code}'`,
    classification: sql<string | null>`${prp}#>>'{payload,classification}'`,
    runner: sql<boolean>`coalesce(${runnerEvent(run.runId)}, false)` })
    .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.runId)))
    .orderBy(asc(heartbeatRunEvents.seq));
  const firstTurn = events.findIndex(event => event.runner && event.type === "turn.started");
  const startup = new Set(firstTurn < 0 ? [] : events.slice(0, firstTurn).filter(event => event.runner
    && event.type === "harness.diagnostic" && event.code === "provider_startup_ownership"));
  const marker = events.find(event => event.runner && event.type === "item.completed" && event.sourceEventId === shown.sourceEventId);
  const turn = marker?.turn;
  const isFinal = (event: (typeof events)[number]) => event.type === "item.completed" && event.channel === "final"
    && (event.kind === "agentMessage" || event.kind === "assistant_message");
  if (!marker || !turn || marker.item !== `${turn}:stopped` || !isFinal(marker)
    || events.some(event => event.turn && event.turn !== turn && !startup.has(event)) || events.some(event => event !== marker && isFinal(event))
    || events.some(event => event.type.startsWith("tool.execution."))
    || events.some(event => event.type === "harness.diagnostic" && event.classification === "descendant")
    || events.some((event, index) => index > firstTurn && (event.type === "item.started" || event.type === "item.completed")
      && (event.kind === null || !STOPPED_TURN_ITEM_KINDS.has(event.kind) || event.kind === "agentMessage" && event !== marker))
    || !events.some(event => event.runner && event.turn === turn && event.type === "item.completed"
      && event.kind === "interrupt_acknowledgement" && event.status === "acknowledged" && event.at >= new Date(pressedAt))) return [];
  const presented = await db.select({ id: issueComments.id, body: issueComments.body, authorAgentId: issueComments.authorAgentId })
    .from(issueComments).where(and(eq(issueComments.companyId, run.companyId),
    sql`${issueComments.issueId}::text = ${run.issueId}`, eq(issueComments.createdByRunId, run.runId), isNull(issueComments.deletedAt)));
  if (presented.length !== 1 || presented[0]!.id !== shown.commentId) return [];
  // A "reuse" is carried only for the stop comment this run created itself: the committed-response presenter can post
  // the stop item as the run's comment before live completion resolves it, which then records reuse of that comment.
  if (shown.commentAction === "reuse" && (presented[0]!.authorAgentId !== run.agentId || typeof marker.text !== "string"
    || presented[0]!.body.trim() !== marker.text.trim())) return [];
  const context = parseObject(run.contextSnapshot);
  const ids = [...new Set([...queuedCommentIdsFromRunContext(context), context.wakeCommentId])]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id));
  return ids.length ? stillOwedOpening(db, run, ids, { generation: context.conversationSessionGeneration, responsibleUserId: run.responsibleUserId }) : [];
}

/**
 * The carried ids the restart still owes, in sent order. Re-checked at the claim and under the issue lock
 * when the restart is admitted (heartbeat/queue.ts): the task's agent, the chat's owner and session are
 * unchanged, each message is current and undeleted, no newer run of the task exists, no saved receipt of the
 * task carries it (one owner per message) and no run delivered it apart from the stopped run itself.
 */
export async function stillOwedOpening(db: Pick<Db, "select">, run: { companyId: string; agentId: string; issueId: string; runId: string },
  ids: string[], expected?: { generation: unknown; responsibleUserId: string | null }): Promise<string[]> {
  const [source] = expected ? [] : await db.select({ context: heartbeatRuns.contextSnapshot, responsibleUserId: heartbeatRuns.responsibleUserId,
    createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId)));
  const generation = expected ? expected.generation : parseObject(source?.context).conversationSessionGeneration;
  const responsibleUserId = expected ? expected.responsibleUserId : source?.responsibleUserId ?? null;
  const [issue] = await db.select({ assignee: issues.assigneeAgentId, conversationAgentId: issues.conversationAgentId,
    conversationUserId: issues.conversationUserId, conversationSessionGeneration: issues.conversationSessionGeneration }).from(issues)
    .where(and(eq(issues.companyId, run.companyId), sql`${issues.id}::text = ${run.issueId}`));
  const person = issue?.conversationUserId ?? responsibleUserId;
  if (!issue || !person || issue.assignee !== run.agentId || issue.conversationAgentId && (issue.conversationAgentId !== run.agentId
    || generation !== issue.conversationSessionGeneration)) return [];
  const [newer] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
    sql`${runIssueId} = ${run.issueId}`, ne(heartbeatRuns.id, run.runId),
    sql`${heartbeatRuns.createdAt} > (select source_run.created_at from heartbeat_runs source_run where source_run.id = ${run.runId})`)).limit(1);
  if (newer) return [];
  const comments = (await db.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, run.companyId), sql`${issueComments.issueId}::text = ${run.issueId}`, inArray(issueComments.id, ids),
    eq(issueComments.authorUserId, person), eq(issueComments.authorType, "user"), isNull(issueComments.authorAgentId),
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration),
    sql`btrim(${issueComments.body}) <> '/new'`, currentConversationCommentCondition(),
  )).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).map(comment => comment.id);
  const pending = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${run.issueId}`));
  const owned = new Set(pending.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
  const delivered = await deliveredQueuedCommentIds(db, { companyId: run.companyId, issueId: run.issueId, agentId: run.agentId,
    commentIds: comments.filter(id => !owned.has(id)), exceptCarriedByRunId: run.runId });
  return comments.filter(id => !owned.has(id) && !delivered.has(id));
}
