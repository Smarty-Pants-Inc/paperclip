import { and, asc, eq, inArray, isNotNull, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issueThreadInteractions, issues, nativeRunFinalizations,
  type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { claimedAdapterType } from "./conversation-continuation.js";
import { executionStartedEventPredicate } from "./pre-dispatch-execution-evidence.js";
import { readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";
import { queuedCommentIdsFromWakePayload, returnedWakeCardClose, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { releaseSteer, returnedByPersonStop, saveReturnedCardClose } from "./steered-wake-release.js";
import { logger } from "../middleware/logger.js";
import { postgresErrorCode, retryTransientLockContention } from "./transient-lock-contention.js";
import { notifyDeferredWakesForIssue } from "./deferred-execution-notifications.js";
import { deliveredQueuedCommentIds } from "./queued-comment-delivery.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { settleCancelledLegacyPreparation } from "./legacy-execution-recovery.js";
import { readTaskRetryIntent } from "./task-retry.js";
import { deferredWorkIntentWait } from "./work-intent-outbox.js";
import { answerCustody } from "./question-response-delivery.js";
import { interruptKeys } from "./person-stop-result.js";

const asRecord = (value: unknown): Record<string, unknown> | null => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
type Run = typeof heartbeatRuns.$inferSelect;
type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
export type PersonStop = { pressedAt: string; userId: string | null };

/** A message the person typed in Paperclip. A chat channel (GitHub, Slack, email...) posts its inbound message as
 * the Paperclip user it is linked to, which can be the stopper; that message was never in their input box, so a
 * Stop never sends it there. It is handled like another person's message (chat-channels.ts sets sourceChannel). */
const typedInPaperclip = () => sql<boolean>`coalesce(${issueComments.metadata}->>'sourceChannel', '') = ''`;

/** Keep each source's order, including explicit queue reorders. Across sources,
 * use send order, not receipt arrival order: Steer can take a later queued item.
 * The running max makes a message wait behind its own source's earlier slots.
 * Each returned id keeps its send time in `returnedSentAt`: the composer deletes a
 * returned comment once its text is in the box, so a later merge cannot read it. */
export function mergePersonStopReturned(ids: readonly string[], source: "queued" | "provider" = "queued") {
  const added = sql`${JSON.stringify(ids)}::jsonb`;
  const known = sql`coalesce(${heartbeatRuns.resultJson}#>'{personStop,returnedSentAt}', '{}'::jsonb)`;
  return sql`(with provider as (
      select id, min(position) as position, 1 as source
      from jsonb_array_elements_text(coalesce(${heartbeatRuns.resultJson}#>'{personStop,returnedProvider}', '[]'::jsonb)
        || ${source === "provider" ? added : sql`'[]'::jsonb`}) with ordinality as entries(id, position)
      group by id
    ), queued as (
      select id, min(position) as position, 0 as source
      from jsonb_array_elements_text(coalesce(${heartbeatRuns.resultJson}#>'{personStop,returned}', '[]'::jsonb)
        || ${source === "queued" ? added : sql`'[]'::jsonb`}) with ordinality as entries(id, position)
      where not exists (select 1 from provider where provider.id = entries.id)
      group by id
    ), timed as (
      select input.id, input.position, input.source,
        coalesce(${issueComments.createdAt}, (${known}->>input.id)::timestamptz) as sent_at
      from (select * from queued union all select * from provider) input
      -- A stored id that is not a UUID has no comment; it must not fail the whole Stop update.
      left join ${issueComments} on ${issueComments.id} = case when input.id ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
          then input.id::uuid end
        and ${issueComments.companyId} = ${heartbeatRuns.companyId}
    ), ordered as (
      select id, position, source, sent_at,
        max(sent_at) over (partition by source order by position) as head_sent_at
      from timed
    ) select jsonb_build_object('returned', coalesce(jsonb_agg(id order by head_sent_at, source, position), '[]'::jsonb))
      || case when count(*) filter (where source = 1) > 0
        then jsonb_build_object('returnedProvider', jsonb_agg(id order by position) filter (where source = 1))
        else '{}'::jsonb end
      || jsonb_build_object('returnedSentAt', ${known}
        || coalesce(jsonb_object_agg(id, sent_at) filter (where sent_at is not null), '{}'::jsonb))
    from ordered)`;
}

const queuedStopWakes = (stopped: { companyId: string; agentId: string; issueId: string }) => and(
  eq(agentWakeupRequests.companyId, stopped.companyId), eq(agentWakeupRequests.agentId, stopped.agentId),
  inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"]), isNull(agentWakeupRequests.runId),
  sql`${agentWakeupRequests.payload}->>'issueId' = ${stopped.issueId}`);

/** A routed Stop's order (THE RULE's, with the product's "task, queue, run" inside it): coordinator,
 * issue, then the task's queued wakes of this agent in id order in one statement, then the run, then
 * the run's own bound wake. It never holds the run while it waits for a queued wake. Returns the ids it
 * locked: the Stop works on these and takes no second set; a wake that starts to match later belongs to
 * a later transaction. */
export async function lockQueuedStopWakes(tx: Tx, stopped: { companyId: string; agentId: string; issueId: string }) {
  return (await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(queuedStopWakes(stopped))
    .orderBy(agentWakeupRequests.id).for("update")).map(row => row.id);
}

/** Comments a recorded send has in flight to the session (a routed steer reserved for sending, or an
 * automatic steer recorded before its send) are not handed back: their outcome is not known yet. */
function sendingCommentIds(result: unknown) {
  const value = asRecord(result);
  const routed = Array.isArray(value?.nativeSteeringCommands) ? value.nativeSteeringCommands : [];
  const automatic = Array.isArray(value?.automaticSteeringSends) ? value.automaticSteeringSends : [];
  return [...routed.filter(command => asRecord(command)?.state === "pending" && asRecord(command)?.reserved === true)
    .map(command => asRecord(asRecord(command)?.input)?.commentId),
  ...automatic.filter(send => asRecord(send)?.state === "pending").map(send => asRecord(send)?.commentId)]
    .filter((id): id is string => typeof id === "string");
}

/** Ours: the request of a person's answer to a card is an answer, not a message that waits. It names the message its card was about, which an
 * earlier turn had: a Stop gives neither back. Other messages that ride on it do go back; the answer stays and starts its turn. */
function waitingInput(payload: unknown) {
  const wake = asRecord(payload), ids = queuedCommentIdsFromWakePayload(payload);
  const answer = wake?.mutation === "interaction" && typeof wake.interactionId === "string" && ["answered", "accepted", "rejected"].includes(String(wake.interactionStatus));
  return { answer, ids: answer ? ids.filter(id => id !== wake.sourceCommentId) : ids };
}

/** Seam 0247: the person's messages still QUEUED behind a stopped turn (never delivered) go back with the Stop, beside 0237's.
 * Issue -> run -> wake input, inside the caller's transaction. A routed Stop (lockedWakeIds) has already
 * locked issue, its queued wakes and the run in that order; it works on those wakes only. */
export async function returnQueuedStopInput(tx: Tx, stopped: { id: string; companyId: string; agentId: string; issueId: string },
  { userId, pressedAt }: { userId: string; pressedAt: string }, options: { cutoff?: "press"; lockedWakeIds?: string[] } = {}) {
  const { id: runId, issueId } = stopped;
  await tx.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.id, issueId), eq(issues.companyId, stopped.companyId))).for("no key update");
  // A routed Stop keeps the run's key lock weaker than event inserts need (it never changes the run's key).
  const [run] = await tx.select({ result: heartbeatRuns.resultJson, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))
    .for(options.lockedWakeIds ? "no key update" : "update");
  // A task Pause routes its Pi turn interrupt through Stop delivery in split mode, but Pause is not Stop:
  // never convert unread answers into Stop holds or return queued messages to the composer.
  if (typeof asRecord(run?.result?.treeHoldTurnStop)?.holdId === "string") return;
  await answerCustody.hold(tx, { ...stopped, runId }, pressedAt);
  const wakes = options.lockedWakeIds
    ? options.lockedWakeIds.length ? await tx.select().from(agentWakeupRequests).where(and(inArray(agentWakeupRequests.id, options.lockedWakeIds),
      queuedStopWakes(stopped))).orderBy(agentWakeupRequests.id) : []
    : await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, stopped.companyId),
      eq(agentWakeupRequests.agentId, stopped.agentId), inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"]),
      isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).orderBy(agentWakeupRequests.id).for("update", { skipLocked: true });
  // A message this run already received (an acknowledged steer) stays in the thread (product rule). One sent after the press is a new message, not returned.
  const received = Object.keys(asRecord(asRecord(run?.result)?.queuedSteeringAcknowledgements) ?? {}) // stock's first-turn receipt: sealed into its first prompt
    .concat(readFirstTurnQueuedInputReceipt({ id: runId, contextSnapshot: run?.context })?.commentIds ?? [])
    .concat(options.lockedWakeIds ? sendingCommentIds(run?.result) : []);
  // An answer's receipt names the delivered comment that prompted its question: that comment is not queued input,
  // and handing it back must never cancel the answer. A wake that gave held messages back with their card's close still
  // carries those messages.
  const messageWakes = wakes.filter(wake => asRecord(wake.payload)?.mutation !== "interaction" || waitingInput(wake.payload).answer || returnedWakeCardClose(wake.payload));
  // Keep UUID lock order; the stable sort retains it for equal request times.
  const orderedWakes = [...messageWakes].sort((a, b) => a.requestedAt.getTime() - b.requestedAt.getTime());
  const ids = orderedWakes.flatMap(wake => waitingInput(wake.payload).ids).filter(id => !received.includes(id));
  const eligible = new Set(ids.length ? (await tx.select({ id: issueComments.id }).from(issueComments)
    .where(and(inArray(issueComments.id, ids), eq(issueComments.authorUserId, userId), typedInPaperclip(), isNull(issueComments.deletedAt),
      // A routed press with its own record keeps its own cutoff; otherwise the run's first press's.
      sql`${issueComments.createdAt} <= coalesce(${options.cutoff === "press" ? null : asRecord(run?.result?.personStop)?.requestedAt ?? null}, ${pressedAt})::timestamptz`))).map(row => row.id) : []);
  const mine = ids.map(id => id.toLowerCase()).filter(id => eligible.has(id));
  if (!mine.length) return;
  for (const wake of messageWakes) { const waiting = waitingInput(wake.payload); if (!waiting.ids.some(id => mine.includes(id))) continue;
    const left = queuedCommentIdsFromWakePayload(wake.payload).filter(id => !mine.includes(id)), now = new Date();
    // The wake that gave the person's held messages back carries their card's close, which is not one of the messages: it gets its own wake.
    if (!left.length) await saveReturnedCardClose(tx as unknown as Db, wake, "issue.person_stop");
    await tx.update(agentWakeupRequests).set(left.length || waiting.answer ? { payload: withQueuedCommentIdsInWakePayload(wake.payload, left), updatedAt: now }
      : { status: "cancelled", finishedAt: now, updatedAt: now }).where(eq(agentWakeupRequests.id, wake.id)); }
  await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(jsonb_set(${heartbeatRuns.resultJson}, '{personStop}',
    (${heartbeatRuns.resultJson}->'personStop') || ${mergePersonStopReturned(mine)}), ${heartbeatRuns.resultJson})` }).where(eq(heartbeatRuns.id, runId));
}

/** A Stop on a run that fell and waits to be taken up again, after an Interrupt: as on a live run, it takes the Interrupt's place and its messages back. */
export async function takeBackInterruptOfFallenRun(db: Db, fallen: Pick<Run, "id" | "companyId" | "agentId" | "nativeIssueId">, { userId, pressedAt }: PersonStop) {
  const issueId = fallen.nativeIssueId;
  if (!issueId || !userId) return;
  await db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, fallen.companyId))).for("no key update");
    const lockedWakeIds = await lockQueuedStopWakes(tx, { companyId: fallen.companyId, agentId: fallen.agentId, issueId });
    const [stopped] = await tx.update(heartbeatRuns).set({ resultJson: sql`(${heartbeatRuns.resultJson} - ${interruptKeys})
      || jsonb_build_object('personStop', ${JSON.stringify({ requestedAt: pressedAt, userId })}::jsonb)` }).where(and(eq(heartbeatRuns.id, fallen.id),
      eq(heartbeatRuns.companyId, fallen.companyId), eq(heartbeatRuns.status, "failed"), sql`${heartbeatRuns.resultJson}->>'queuedCommentInterruptQueueId' is not null`,
      sql`${heartbeatRuns.resultJson}->'cancelledByActorType' is null`)).returning({ id: heartbeatRuns.id });
    if (stopped) await returnQueuedStopInput(tx, { id: fallen.id, companyId: fallen.companyId, agentId: fallen.agentId, issueId }, { userId, pressedAt }, { lockedWakeIds });
  });
}

/** The caller holds the issue then the run. Record a board Stop on the original Task Retry
 * attempt while it still owns the claim. The typed failure receipt can land later; only its
 * renewal gate reads this mark. This is not input hand-back or cancellation of another run. */
export async function recordRetirementRetryStop(tx: Tx, task: Pick<typeof issues.$inferSelect, "id" | "executionRunId" | "assigneeAgentId"> | undefined,
  run: Run, stop: PersonStop): Promise<Run | null> {
  if (!task || task.executionRunId !== run.id || task.assigneeAgentId !== run.agentId ||
      run.status !== "failed" || run.runtimeMode !== "native" || run.scopeKind !== "issue" ||
      run.issueId !== task.id || run.nativeIssueId !== task.id || run.contextSnapshot?.issueId !== task.id) return null;
  const explicit = asRecord(run.contextSnapshot.explicitUserContinuation);
  const requestId = explicit?.taskRetryRequestId;
  if (typeof requestId !== "string" || !isUuidLike(requestId) || explicit?.commentId !== null ||
      explicit.failedRunId || explicit.queuedCommentInterruptId || explicit.queuedCommentRequestId) return null;
  const [wake] = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, requestId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.status, "coalesced"),
    eq(agentWakeupRequests.source, "on_demand"), eq(agentWakeupRequests.triggerDetail, "manual"),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`,
  ));
  const intent = readTaskRetryIntent(wake?.payload);
  if (!wake?.requestedByActorId || !wake.idempotencyKey?.startsWith("task-retry:") || intent?.strategy !== "continue" ||
      intent.sourceRunId !== explicit.previousRunId || intent.actorId !== wake.requestedByActorId || intent.generationId !== wake.id ||
      intent.initiatedBy || intent.boardMessageOrigin || intent.chatActionId || intent.queuedChatRequestId || intent.canonicalIntentId) return null;
  if (run.resultJson?.retirementRetryStop) return run;
  const [stopped] = await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
    || ${JSON.stringify({ retirementRetryStop: { requestedAt: stop.pressedAt, userId: stop.userId } })}::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id))).returning();
  return stopped ?? null;
}

/** Shared with first-turn admission: issue -> run -> wake input, never run -> issue.
 * Issue serialization must permit event persistence's FK KEY SHARE; no issue key changes. */
export async function settleStartupStop(db: Db, existing: Run, stop: PersonStop, lockedWakeIds?: string[], recordRetryStop = false) {
  const { pressedAt } = stop, runId = existing.id;
  return db.transaction(async tx => {
    const issueId = existing.nativeIssueId ?? existing.issueId ?? asRecord(existing.contextSnapshot)?.issueId;
    const [task] = typeof issueId === "string" ? await tx.select({ id: issues.id, executionRunId: issues.executionRunId, assigneeAgentId: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, existing.companyId))).for("no key update") : [];
    const [current] = await tx.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, existing.companyId), eq(heartbeatRuns.id, runId))).for("update");
    if (!current || current.status === "queued") return null;
    if (recordRetryStop) await recordRetirementRetryStop(tx, task, current, stop);
    const terminal = ["failed", "cancelled", "timed_out", "interrupted", "succeeded"].includes(current.status);
    // A running native Pi process/session is not delivery of its first input.
    // Keep generic and terminal absence-of-work safeguards unchanged.
    const nativePi = !terminal && current.status === "running" && current.runtimeMode === "native" &&
      asRecord(asRecord(asRecord(current.runnerProfileJson)?.nativeExecutionInput)?.provider)?.kind === "pi_rpc";
    if ((!nativePi && (current.processPid || current.processGroupId || current.processStartedAt ||
        asRecord(asRecord(current.usageJson)?.budgetDispatch)?.handedOffAt)) || readFirstTurnQueuedInputReceipt(current) ||
        Object.keys(asRecord(current.resultJson?.queuedSteeringAcknowledgements) ?? {}).length) return null;
    const stillPreparing = current.runtimeMode === "legacy" && !current.runtimeModeResolvedAt &&
      current.executionStage === "preparing" && claimedAdapterType(current) === "paperclip_runner" &&
      asRecord(current.runnerProfileJson)?.nativeExecutionInput == null;
    if (!terminal && current.status !== "running") return null;
    const [started] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, runId), nativePi ? sql`${heartbeatRunEvents.eventType} like 'turn.%'` :
        or(executionStartedEventPredicate(), inArray(heartbeatRunEvents.eventType,
          ["turn.started", "turn.completed", "turn.failed", "turn.cancelled", "turn.interrupted"])))).limit(1);
    const [finalization] = await tx.select({ resultId: nativeRunFinalizations.resultId })
      .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).limit(1);
    // Durable dispatch/turn evidence owns this decision. Never call session
    // capabilities/snapshot (provider I/O) with issue/run ownership locked.
    if (current.resultJson?.firstTurnDispatchCommitted || started || finalization?.resultId) return null;
    const returned = await returnWakeComments(tx as unknown as Db, current, stop, true, lockedWakeIds);
    if (terminal && !returned && !current.resultJson?.personStop) return null;
    await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
      startupCancellation: { requestedAt: pressedAt, beforeNativeSelection: stillPreparing },
      cancelledByActorType: "user", cancelledByUserId: stop.userId,
    })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    const [settled] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return settled;
  });
}

/** A person's Stop of a run still waiting in line: the messages that woke it go back to them. */
export async function stopQueuedRun(db: Db, queued: Run, stop: PersonStop) {
  await returnWakeComments(db, queued, stop);
  // The run can start between the request's read and that write, which then matches no row. Settle the same
  // press as a Stop before the first turn, in the routed Stop's lock order: issue, its queued wakes, then the run.
  // Only a running run with no cancellation recorded qualifies. A run that something else ended (a retry took
  // its input) or already fenced (a budget pause, even while it still runs) keeps that settlement and its input.
  // A deadlock that PostgreSQL resolves by rolling this transaction back replays the whole transaction.
  const issueId = queued.nativeIssueId ?? queued.issueId ?? asRecord(queued.contextSnapshot)?.issueId;
  if (typeof issueId !== "string") return;
  await retryTransientLockContention(() => db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, queued.companyId))).for("no key update");
    const lockedWakeIds = await lockQueuedStopWakes(tx, { companyId: queued.companyId, agentId: queued.agentId, issueId });
    const [current] = await tx.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, queued.companyId), eq(heartbeatRuns.id, queued.id))).for("no key update");
    const result = asRecord(current?.resultJson);
    if (current?.status !== "running" || result?.personStop || result?.startupCancellation || result?.cancellation) return;
    await settleStartupStop(tx as unknown as Db, current, stop, lockedWakeIds);
  }), 3, { shouldRetry: error => postgresErrorCode(error) === "40P01" });
}

/**
 * Gives each message of a chat receipt that a Stop has just given input back to, whose own chat receipt the channel coalesced
 * into it while both waited (`coalescedIntoWakeupRequestId`), back to that own receipt: the chat's owner admits a receipt with
 * its own message only (chat-channels/inbound/wakeups.ts), so a message left on another's receipt would never get a run. Each
 * reopened receipt is marked as given back by this run, so it absorbs nothing and is admitted in its saved order after the
 * ones before it. A moved message is kept off the old receipt. One left with none of its messages is cancelled, as a Steer of
 * all its messages leaves it, without the moved ids: a receipt that still waited before the release would otherwise hold them
 * a second time.
 * Returns each moved message's own receipt id. The caller holds the issue lock and these wakes' row locks.
 */
async function splitMergedChatReceipt(tx: Pick<Db, "select" | "update">, input: { companyId: string; runId: string;
  receipt: typeof agentWakeupRequests.$inferSelect; now: Date }) {
  const moved = new Map<string, string>();
  const { receipt: before } = input;
  if (before.idempotencyKey?.startsWith("chat-inbound:") !== true) return moved;
  const [host] = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, before.id),
    eq(agentWakeupRequests.companyId, input.companyId)));
  if (!host || host.status !== "deferred_issue_execution" || host.runId) return moved;
  const held = queuedCommentIdsFromWakePayload(host.payload);
  const own = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, input.companyId),
    eq(agentWakeupRequests.agentId, host.agentId), eq(agentWakeupRequests.status, "coalesced"), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`,
    sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${host.id}`))
    .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
  for (const receipt of own) {
    const commentId = asRecord(receipt.payload)?.wakeCommentId;
    if (typeof commentId !== "string" || !held.includes(commentId) || moved.has(commentId)) continue;
    const kept = { ...(asRecord(receipt.payload) ?? {}) };
    delete kept.coalescedIntoWakeupRequestId;
    await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null, error: null,
      updatedAt: input.now, payload: withQueuedCommentIdsInWakePayload({ ...kept, steeredWakeReleasedFromRun: input.runId }, [commentId]) })
      .where(and(eq(agentWakeupRequests.id, receipt.id), eq(agentWakeupRequests.companyId, input.companyId)));
    moved.set(commentId, receipt.id);
  }
  if (!moved.size) return moved;
  const rest = held.filter(id => !moved.has(id));
  await tx.update(agentWakeupRequests).set(rest.length
    ? { updatedAt: input.now, payload: withQueuedCommentIdsInWakePayload(host.payload, rest) }
    : { status: "cancelled", finishedAt: before.status === "cancelled" ? before.finishedAt : input.now, error: before.error,
      updatedAt: input.now, payload: withQueuedCommentIdsInWakePayload(before.payload,
        queuedCommentIdsFromWakePayload(before.payload).filter(id => !moved.has(id)), { preserveSource: true }) })
    .where(and(eq(agentWakeupRequests.id, host.id), eq(agentWakeupRequests.companyId, input.companyId)));
  return moved;
}

/** The task's wake that has this message already, for another run or still waiting for one. The message is given back to no second one. */
export function wakeCarrying(wakes: Array<typeof agentWakeupRequests.$inferSelect>, runId: string, commentId: string, wakeId?: unknown) {
  return wakes.find(wake => (wake.payload?.mutation !== "interaction" || returnedWakeCardClose(wake.payload))
    && (wake.id === wakeId || queuedCommentIdsFromWakePayload(wake.payload).includes(commentId))
    && (wake.runId ? wake.runId !== runId : ["queued", "deferred_issue_execution"].includes(wake.status)));
}

/** Fork: these wakes without those of the task's earlier runs that are over. When such a run fell before its turn, its wake still names a
 * message that this run got later. Nobody brings the message from there, so that wake keeps back no message of this run. */
export async function withoutEarlierRuns(tx: Pick<Db, "select">, run: Pick<Run, "id" | "companyId">, wakes: Array<typeof agentWakeupRequests.$inferSelect>) {
  const others = [...new Set(wakes.flatMap(wake => wake.runId && wake.runId !== run.id ? [wake.runId] : []))];
  if (!others.length) return wakes;
  const earlier = new Set((await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
    inArray(heartbeatRuns.id, others), isNotNull(heartbeatRuns.finishedAt),
    sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select own.created_at, own.id from heartbeat_runs own where own.company_id = ${run.companyId} and own.id = ${run.id})`)))
    .map(({ id }) => id));
  return wakes.filter(wake => !wake.runId || !earlier.has(wake.runId));
}

/**
 * Gives a message that was steered into this run and never read back to the receipt it came on; null when it came on none.
 * A channel's message was steered into this run on its own chat receipt: the verified inbound delivery's id, conversation,
 * provider and source (github/inbound-steering.ts coalesces that receipt into the run; a person's Steer cancels it, with
 * the provider's ACK naming it). It goes back to that receipt, as a run's end releases an unanswered steer
 * (steered-wake-release.ts): the chat's own owner admits it again with that identity and in its saved order. A plain comment
 * wake would lose the identity, and a later message could join an earlier one's run and be lost with its stale request.
 * The caller holds the task's and the run's row and those of the task's `wakes`, and records the release on the run
 * (`steeredWakeReleases`), which keeps the run from counting the message delivered.
 */
export async function returnSteeredToOwnReceipt(tx: Parameters<Parameters<Db["transaction"]>[0]>[0], input: { companyId: string; runId: string;
  commentId: string; acknowledgement: unknown; wakes: Array<typeof agentWakeupRequests.$inferSelect>; now: Date }): Promise<string | null> {
  const { companyId, runId, commentId, wakes, now } = input;
  const ack = asRecord(input.acknowledgement);
  const queueId = ack?.status === "acknowledged" && typeof ack.queueId === "string" ? ack.queueId : null;
  // The ACK-linked receipt a Steer left (cancelled, or still waiting with other messages), given back as a run's end does.
  const acked = queueId ? wakes.find(wake => wake.id === queueId && !wake.runId
    && ["cancelled", "deferred_issue_execution"].includes(wake.status)) : undefined;
  const released = acked ? await releaseSteer(tx, { companyId, runId, queueId: acked.id, commentId, now }) : null;
  // A merged receipt holds other messages whose own receipts the channel coalesced into it; the chat's owner admits
  // it with its own message alone. Each of them goes back to its own receipt, or it is never admitted.
  if (released && acked) return (await splitMergedChatReceipt(tx, { companyId, runId, receipt: acked, now })).get(commentId) ?? released;
  const receipt = wakes.find(wake => wake.runId === runId && wake.status === "coalesced"
    && wake.idempotencyKey?.startsWith("chat-inbound:") === true
    && (wake.id === queueId || queuedCommentIdsFromWakePayload(wake.payload).includes(commentId)
      || asRecord(wake.payload)?.wakeCommentId === commentId));
  if (!receipt) return null;
  const kept = { ...(asRecord(receipt.payload) ?? {}) };
  delete kept.githubSteering;
  await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null, error: null,
    updatedAt: now, payload: { ...kept, steeredWakeReleasedFromRun: runId } })
    .where(and(eq(agentWakeupRequests.id, receipt.id), eq(agentWakeupRequests.companyId, companyId)));
  return receipt.id;
}

/**
 * An Interrupt ends the turn to send its queue. The steered messages Pi hands back unused go out with that queue, in the order they were written, each
 * still its author's own. Returns null when the queue no longer waits (the person took it back, or pressed Stop after the Interrupt): the hand-back then
 * follows Stop's rules. Otherwise the ids that queue now holds; a queue that takes no other message (a card's answer, a channel's receipt) holds none.
 * The caller holds the issue and the run.
 */
async function joinInterruptQueue(tx: Tx, input: { companyId: string; agentId: string; issueId: string; queueId: unknown;
  returned: { id: string; typed: boolean; createdAt: Date }[]; joined: Record<string, unknown> }): Promise<Set<string> | null> {
  const { queueId, companyId, agentId, issueId } = input;
  if (typeof queueId !== "string" || !isUuidLike(queueId)) return null;
  // A replay after the queue went out finds what the first hand-back joined to it.
  const before = new Set(input.returned.filter(comment => input.joined[comment.id] === queueId).map(comment => comment.id));
  const [queue] = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, queueId),
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null`)).for("update");
  if (!queue) return before.size ? before : null;
  const waiting = queuedCommentIdsFromWakePayload(queue.payload);
  if (!waiting.length || queue.idempotencyKey?.startsWith("chat-inbound:")) return new Set();
  const delivered = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId, commentIds: input.returned.map(comment => comment.id) });
  const steers = input.returned.filter(comment => comment.typed && !delivered.has(comment.id) && !waiting.includes(comment.id));
  if (steers.length) {
    const written = new Map((await tx.select({ id: issueComments.id, at: issueComments.createdAt }).from(issueComments)
      .where(and(inArray(issueComments.id, waiting), eq(issueComments.companyId, companyId)))).map(row => [row.id, row.at.getTime()]));
    // The queue keeps its own order, a person's reorder included: each steer goes before the first message written after it.
    const ids = [...waiting];
    for (const steer of steers) {
      written.set(steer.id, steer.createdAt.getTime());
      const at = ids.findIndex(id => (written.get(id) ?? 0) > steer.createdAt.getTime());
      ids.splice(at < 0 ? ids.length : at, 0, steer.id);
    }
    await tx.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(queue.payload, ids), updatedAt: new Date() })
      .where(and(eq(agentWakeupRequests.id, queue.id), eq(agentWakeupRequests.companyId, companyId)));
  }
  return new Set([...waiting, ...steers.map(steer => steer.id)]);
}

/** A provider's clear_queue receipt cannot move the person's click cutoff. */
export async function settleProviderReturnedStopInput(db: Db, run: Run, returnedIds: string[]) {
  const issueId = run.nativeIssueId ?? run.issueId ?? asRecord(run.contextSnapshot)?.issueId;
  if (typeof issueId !== "string") return;
  await db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId))).for("no key update");
    // With routed Stops, the task's queued wakes come before the run (THE RULE's order).
    if (crossProcessWorkEnabled()) await lockQueuedStopWakes(tx, { companyId: run.companyId, agentId: run.agentId, issueId });
    const [current] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId))).for("update");
    const stop = asRecord(current?.resultJson?.personStop);
    // tracker #25601: a manual Pause interrupts the turn with Stop's interrupt, so Pi hands the steered
    // messages back too. Pause is not Stop: none goes back to the input box. Each person message waits as
    // one the paused agent refused (as native-predispatch-input.ts saves), and the Resume sends it once.
    const paused = typeof stop?.requestedAt !== "string" && typeof asRecord(current?.resultJson?.pauseTurnStop)?.requestedAt === "string";
    // Fork: the watchdog's interrupt of a stalled turn. Nothing goes back to an input box either: the next run, which the
    // task's decision owes, takes the messages up.
    const stalled = !paused && typeof stop?.requestedAt !== "string" && typeof asRecord(current?.resultJson?.stallTurnStop)?.turnId === "string";
    if (!current || (typeof stop?.requestedAt !== "string" && !paused && !stalled)) return;
    const ids = [...new Set(returnedIds.filter(isUuidLike))];
    const handedBack = ids.length ? await tx.select({ id: issueComments.id, authorUserId: issueComments.authorUserId, typed: typedInPaperclip(), createdAt: issueComments.createdAt,
      beforePress: paused || stalled ? sql<boolean>`false` : sql<boolean>`${issueComments.createdAt} <= ${stop?.requestedAt}::timestamptz` }).from(issueComments).where(and(inArray(issueComments.id, ids),
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "user"),
      isNull(issueComments.deletedAt))) : [];
    const sent = paused || !stop?.sendsQueue ? null : await joinInterruptQueue(tx, { companyId: run.companyId, agentId: run.agentId, issueId,
      queueId: asRecord(stop.sendsQueue)?.queueId, returned: handedBack, joined: asRecord(current.resultJson?.personStopReadmitted) ?? {} });
    const comments = handedBack.filter(comment => !sent?.has(comment.id));
    // A task Pause (a subtree pause hold) ends the turn with Stop's interrupt. Unlike a Stop, nothing goes
    // back to the input box: every person message Pi hands back is held on the run and sent with the
    // Resume's restart of this work (issue-tree-resume.ts), so nobody has to send it again. While the hold
    // is active a saved wake would be cancelled, so the run, not a wake, keeps them.
    if (typeof stop?.requestedAt === "string" && typeof asRecord(current.resultJson?.treeHoldTurnStop)?.holdId === "string") {
      const delivered = await deliveredQueuedCommentIds(tx, { companyId: run.companyId, issueId, agentId: run.agentId,
        commentIds: comments.map(comment => comment.id) });
      const known = new Set(comments.map(comment => comment.id.toLowerCase()));
      const held = ids.map(id => id.toLowerCase()).filter(id => known.has(id) && !delivered.has(id));
      const saved = Array.isArray(current.resultJson?.treeHoldReturned)
        ? (current.resultJson.treeHoldReturned as unknown[]).filter((id): id is string => typeof id === "string") : [];
      const merged = [...new Set([...saved, ...held])];
      // The run row is locked above; Pi's order is kept, and a replay adds nothing.
      if (merged.length > saved.length) await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
        jsonb_build_object('treeHoldReturned', ${JSON.stringify(merged)}::jsonb)` }).where(eq(heartbeatRuns.id, run.id));
      // Pause is not Stop: return direct steered answers to fallback_queued and carried answers to their
      // original hold timestamp so Resume delivers them without a new Send.
      if (ids.length) {
        await answerCustody.hold(tx, { companyId: run.companyId, agentId: run.agentId, issueId, runId: run.id },
          stop.requestedAt, ids, { pause: true });
      }
      return;
    }
    const eligible = new Set(comments.filter(comment => !sent && comment.beforePress && comment.typed && comment.authorUserId === stop?.userId)
      .map(comment => comment.id));
    const mine = ids.map(id => id.toLowerCase()).filter(id => eligible.has(id));
    // Fork: the interrupt of a stalled turn can have saved these messages for the next run just before this Stop. They
    // are in the person's input box now, so no wake keeps them.
    if (mine.length) for (const wake of await tx.select().from(agentWakeupRequests).where(queuedStopWakes({ companyId: run.companyId, agentId: run.agentId, issueId }))
      .orderBy(asc(agentWakeupRequests.id)).for("update")) {
      const saved = queuedCommentIdsFromWakePayload(wake.payload), left = saved.filter(id => !mine.includes(id.toLowerCase())), now = new Date();
      if (left.length !== saved.length) await tx.update(agentWakeupRequests).set(left.length
        ? { payload: withQueuedCommentIdsInWakePayload(wake.payload, left), updatedAt: now }
        : { status: "cancelled", finishedAt: now, updatedAt: now })
        .where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, run.companyId)));
    }
    // Only the stopper's own earlier messages, typed in Paperclip, go back to their input box. Another person's
    // earlier message, or a channel's (a GitHub review request posted as the stopper's linked account), was
    // steered into the stopped turn too: it is admitted again like a later one, never dropped.
    const readmit = comments.filter(comment => !comment.beforePress || !eligible.has(comment.id));
    // The issue lock serializes admission and replay. Lock only this issue's
    // wakes, once, in id order; never sweep an agent's other issues under it.
    const wakes = readmit.length ? await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    )).orderBy(asc(agentWakeupRequests.id)).for("update") : [];
    const delivered = await deliveredQueuedCommentIds(tx, { companyId: run.companyId, issueId, agentId: run.agentId,
      commentIds: readmit.map(comment => comment.id) });
    // Fork: a message that an earlier Stop gave back is its person's to send again. The run's row is locked above.
    if (stalled) for (const id of await returnedByPersonStop(tx, run.companyId, readmit.map(comment => comment.id))) delivered.add(id);
    const carriers = stalled ? await withoutEarlierRuns(tx, run, wakes) : wakes;
    const readmittedKey = paused ? "pauseReturnedReadmitted" : stalled ? "stallReturnedReadmitted" : "personStopReadmitted";
    const readmitted = { ...(asRecord(current.resultJson?.[readmittedKey]) ?? {}) };
    for (const comment of handedBack) if (sent?.has(comment.id)) readmitted[comment.id] = asRecord(stop?.sendsQueue)?.queueId;
    const releases = { ...(asRecord(current.resultJson?.steeredWakeReleases) ?? {}) };
    const acknowledgements = asRecord(current.resultJson?.queuedSteeringAcknowledgements) ?? {};
    const pauseReturned: typeof comments = [];
    for (const comment of readmit) {
      if (delivered.has(comment.id)) continue;
      const queued = wakeCarrying(carriers, run.id, comment.id, readmitted[comment.id]);
      if (queued) { readmitted[comment.id] = queued.id; continue; }
      if (paused) { pauseReturned.push(comment); continue; }
      // A channel's message goes back to its own chat receipt.
      if (!comment.typed) {
        const now = new Date();
        const wakeId = await returnSteeredToOwnReceipt(tx, { companyId: run.companyId, runId: run.id, commentId: comment.id,
          acknowledgement: acknowledgements[comment.id], wakes, now });
        if (wakeId) {
          readmitted[comment.id] = wakeId;
          if (!releases[comment.id]) releases[comment.id] = { wakeId, at: now.toISOString(), ...(stalled ? {} : { personStop: true }) };
          continue;
        }
      }
      if (stalled) { pauseReturned.push(comment); continue; }
      // A marker is custody, not proof of an answer: a cancelled/skipped/failed
      // unbound wake can be replaced. A wake bound to another run is never
      // re-admitted, including while its provider receipt is still in flight.
      const payload = withQueuedCommentIdsInWakePayload({ issueId, _paperclipWakeContext: {
        issueId, wakeReason: "issue_commented", wakeCommentId: comment.id, forceFreshSession: false,
      } }, [comment.id]);
      const [wake] = await tx.insert(agentWakeupRequests).values({ companyId: run.companyId, agentId: run.agentId,
        source: "issue", triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: comment.authorUserId, payload,
        idempotencyKey: `person-stop-postpress:${run.id}:${comment.id}` }).returning({ id: agentWakeupRequests.id });
      readmitted[comment.id] = wake.id;
    }
    // An answer that rode a returned message comes back with it: held for the message's next admission.
    // A readmitted carrier (such as another person's Stop) keeps its original hold date so the readmitted
    // message still authorizes its answer on promotion.
    // Fork: nor is the interrupt of a stalled turn a Stop. The next run takes the answer, as it takes a message.
    const handedBackAt = paused ? asRecord(current.resultJson?.pauseTurnStop)?.requestedAt
      : stalled ? asRecord(current.resultJson?.stallTurnStop)?.requestedAt : stop?.requestedAt;
    if (typeof handedBackAt === "string" && ids.length) {
      await answerCustody.hold(tx, { companyId: run.companyId, agentId: run.agentId, issueId, runId: run.id }, handedBackAt, ids,
        paused || stalled ? { pause: true } : { readmitted: readmit.map(comment => comment.id) });
    }
    const pausedWait = deferredWorkIntentWait("agent.not_invokable", "Agent is not invokable in its current state. Your message is saved.",
      { status: "paused", reason: "paused" });
    // Pause is not Stop. Its returned input remains eligible for Resume.
    if (paused || stalled) for (const id of ids.map(id => id.toLowerCase()).filter(id => !comments.some(comment => comment.id === id) && !readmitted[id])) {
      const [spent] = await tx.select({ wake: agentWakeupRequests }).from(agentWakeupRequests).innerJoin(issueThreadInteractions, and(
        eq(issueThreadInteractions.id, id), eq(issueThreadInteractions.companyId, run.companyId), eq(issueThreadInteractions.issueId, issueId),
        eq(issueThreadInteractions.kind, "ask_user_questions"), eq(issueThreadInteractions.status, "answered"))).where(and(
        eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
        eq(agentWakeupRequests.idempotencyKey, `question-response:${id}`), eq(agentWakeupRequests.status, "cancelled"),
        isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).for("update", { of: agentWakeupRequests });
      if (!spent) continue;
      const reservations = { ...(asRecord(spent.wake.payload?.queuedSteeringReservations) ?? {}) };
      delete reservations[id];
      await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", finishedAt: null, error: null, updatedAt: new Date(),
        payload: { ...spent.wake.payload, queuedSteeringReservations: reservations, executionWait: paused ? pausedWait : undefined } })
        .where(and(eq(agentWakeupRequests.id, spent.wake.id), eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.status, "cancelled")));
      readmitted[id] = spent.wake.id;
    }
    if (paused || stalled) {
      // One saved message per person, in the order Pi handed them back: the page shows them together as
      // held, and the Resume's one wake adopts every saved message of the task (heartbeat/queue.ts).
      const ordered = ids.map(id => id.toLowerCase()).flatMap(id => pauseReturned.filter(comment => comment.id === id));
      for (const author of new Set(ordered.map(comment => comment.authorUserId))) {
        const theirs = ordered.filter(comment => comment.authorUserId === author).map(comment => comment.id);
        const payload = withQueuedCommentIdsInWakePayload({ issueId, _paperclipWakeContext: {
          issueId, wakeReason: "issue_commented", forceFreshSession: false },
          // Fork: after a stall no Resume comes. The end of this run gives the message to the next one.
          ...(stalled ? {} : {
          // savedAtPauseStop keeps the Resume's claim on it when a later admission rewrites the wait's
          // reason, as for the Pause's own hand-back (native-predispatch-input.ts).
          executionWait: deferredWorkIntentWait("agent.not_invokable", "Agent is not invokable in its current state. Your message is saved.",
            { status: "paused", reason: "paused", savedAtPauseStop: true }) }) }, theirs);
        const [wake] = await tx.insert(agentWakeupRequests).values({ companyId: run.companyId, agentId: run.agentId,
          source: "issue", triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution",
          requestedByActorType: "user", requestedByActorId: author, payload,
          idempotencyKey: `${stalled ? "stall" : "pause"}-returned:${run.id}:${theirs[0]}` }).returning({ id: agentWakeupRequests.id });
        for (const id of theirs) readmitted[id] = wake.id;
      }
      await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
        ${JSON.stringify({ [readmittedKey]: readmitted, ...(stalled && Object.keys(releases).length ? { steeredWakeReleases: releases } : {}) })}::jsonb` })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
    } else await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
      ${Object.keys(releases).length ? sql`jsonb_build_object('steeredWakeReleases', ${JSON.stringify(releases)}::jsonb) ||` : sql``}
      jsonb_build_object('personStopReadmitted', ${JSON.stringify(readmitted)}::jsonb, 'personStop',
        (${heartbeatRuns.resultJson}->'personStop') || ${mergePersonStopReturned(mine, "provider")})` })
      .where(eq(heartbeatRuns.id, run.id));
    if (Object.keys(readmitted).length) await notifyDeferredWakesForIssue(tx, { companyId: run.companyId, issueId });
  });
}

/** No executor ever claimed a scheduled retry, so none will confirm a person's Stop on it.
 * Confirm it here with the product's own evidence check; otherwise the task stays held for it. */
export async function confirmNeverStartedStop(db: Db, run: Run) {
  return (await settleCancelledLegacyPreparation(db, { run, providerDispatchStarted: false })) ?? run;
}

/** A failed start's scheduled retry is that start's own automatic work: a person's Stop on the start takes it too. */
export async function withdrawScheduledRetry(db: Db, stopped: Pick<Run, "id" | "companyId">,
  cancel: (retryRunId: string) => Promise<Run | null | undefined>) {
  const [retry] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, stopped.companyId), eq(heartbeatRuns.retryOfRunId, stopped.id),
    eq(heartbeatRuns.status, "scheduled_retry"))).limit(1);
  const cancelled = retry ? await cancel(retry.id) : null;
  return cancelled?.status === "cancelled" ? confirmNeverStartedStop(db, cancelled) : null;
}

/** lockedWakeIds: a routed Stop already holds the task's queued wakes; it takes no others (its run's own
 * bound wake still comes after the run, as here). */
export async function returnWakeComments(target: Db, run: Run, { pressedAt, userId }: PersonStop, settleWakeInput = false, lockedWakeIds?: string[]) {
  if (!userId || typeof asRecord(run.resultJson?.treeHoldTurnStop)?.holdId === "string") return;
  const runId = run.id, context = asRecord(run.contextSnapshot), issueId = run.nativeIssueId ?? run.issueId ?? context?.issueId;
  // A Stop before the provider took the turn holds the answers this run would have carried, as a live Stop does.
  if (typeof issueId === "string") await answerCustody.hold(target, { companyId: run.companyId, agentId: run.agentId, issueId, runId }, pressedAt);
  const contextIds = (value: unknown) => { const object = asRecord(value);
    return [...new Set([...(Array.isArray(object?.wakeCommentIds) ? object.wakeCommentIds : []), object?.wakeCommentId, object?.commentId]
      .filter((id): id is string => typeof id === "string" && isUuidLike(id)))]; };
  const wakeIds = (payload: unknown) => [...new Set([...queuedCommentIdsFromWakePayload(payload),
    ...contextIds(asRecord(payload)?._paperclipWakeContext), ...contextIds(payload)])];
  if (settleWakeInput && typeof issueId === "string") await answerCustody.hold(target, {
    companyId: run.companyId, agentId: run.agentId, issueId, runId }, pressedAt);
  const wakes = settleWakeInput ? await target.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    or(eq(agentWakeupRequests.runId, run.id), ...(run.wakeupRequestId ? [eq(agentWakeupRequests.id, run.wakeupRequestId)] : []),
      and(isNull(agentWakeupRequests.runId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${typeof issueId === "string" ? issueId : null}`,
        lockedWakeIds ? lockedWakeIds.length ? inArray(agentWakeupRequests.id, lockedWakeIds) : sql`false` : undefined)),
  )).orderBy(asc(agentWakeupRequests.id)).for("update") : [];
  const received = Object.keys(asRecord(run.resultJson?.queuedSteeringAcknowledgements) ?? {})
    .concat(readFirstTurnQueuedInputReceipt(run)?.commentIds ?? []);
  // Keep UUID lock order; the stable sort retains it for equal request times.
  // As in returnQueuedStopInput, never hand back or prune an answer's source comment. Other messages that ride on an answer
  // which still waits for its own turn do go back; the stopped run's own answer is left to its custody.
  const waitingAnswerWake = (wake: typeof wakes[number]) => !wake.runId && wake.id !== run.wakeupRequestId && waitingInput(wake.payload).answer;
  const returnable = (wake: typeof wakes[number]) => waitingAnswerWake(wake) ? waitingInput(wake.payload).ids : wakeIds(wake.payload);
  const orderedWakes = wakes.filter(wake => wake.payload?.mutation !== "interaction" || waitingAnswerWake(wake) || returnedWakeCardClose(wake.payload))
    .sort((a, b) => a.requestedAt.getTime() - b.requestedAt.getTime());
  const ids = [...new Set([...contextIds(context), ...orderedWakes.flatMap(returnable)])].filter(id => !received.includes(id));
  const eligible = new Set(ids.length ? (await target.select({ id: issueComments.id }).from(issueComments).where(and(
    inArray(issueComments.id, ids), eq(issueComments.companyId, run.companyId),
    ...(typeof issueId === "string" ? [eq(issueComments.issueId, issueId)] : []), eq(issueComments.authorUserId, userId),
    isNull(issueComments.deletedAt), sql`${issueComments.createdAt} <= coalesce(
      (select result_json#>>'{personStop,requestedAt}' from ${heartbeatRuns} where id = ${runId}), ${pressedAt})::timestamptz`))).map(row => row.id) : []);
  const mine = ids.map(id => id.toLowerCase()).filter(id => eligible.has(id));
  for (const wake of orderedWakes) {
    const original = wakeIds(wake.payload);
    if (!returnable(wake).some(id => mine.includes(id))) continue;
    const left = original.filter(id => !mine.includes(id)), now = new Date();
    // As in returnQueuedStopInput, a waiting answer still needs its turn after its last message goes back.
    // A cancelled card's close gets its own wake. Never keep the stopped run's own wake for an answer.
    const waitingAnswer = waitingAnswerWake(wake);
    if (!left.length && !wake.runId) await saveReturnedCardClose(target, wake, "issue.person_stop");
    await target.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(wake.payload, left),
      ...(left.length || waitingAnswer ? {} : { status: "cancelled", finishedAt: now }), updatedAt: now }).where(eq(agentWakeupRequests.id, wake.id));
  }
  if (mine.length || run.status === "running" || (settleWakeInput && run.resultJson?.personStop)) await target.update(heartbeatRuns).set({ resultJson:
    sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('personStop',
      ${JSON.stringify({ requestedAt: pressedAt, userId })}::jsonb || coalesce(${heartbeatRuns.resultJson}->'personStop', '{}'::jsonb) ||
      ${mergePersonStopReturned(mine)})` })
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, run.status))).returning({ id: heartbeatRuns.id }).then(rows => {
      if (!rows.length) logger.info({ runId }, "Run changed while returning stopped input; returning current Stop state");
    });
  return mine.length;
}
