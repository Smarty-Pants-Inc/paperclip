import { notifyDeliveryWork, DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { notifyNativeResponsePresentation } from "./native-response-presentation-notifications.js";
import { readNativeResponsePresentationCandidates } from "./native-runtime/native-response-presentation-query.js";
import { and, asc, desc, eq, gt, gte, inArray, isNotNull, isNull, lte, ne, sql, type SQL } from "drizzle-orm";
import { agents, agentWakeupRequests, chatCompletionDeliveries as deliveries, chatTaskHandoffs as handoffs,
  heartbeatRunEvents, heartbeatRuns, issueComments, issueDocuments, issueRecoveryActions, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import { extractIssueReferenceMatches } from "@paperclipai/shared";
import { appendHeartbeatRunEventBatch } from "./heartbeat-run-events.js";
import { heartbeatRunJsonKeys } from "./heartbeat/run-json-keys.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { issueReadSqlCondition } from "./authorization.js";
import { conflict, forbidden, notFound } from "../errors.js";
import { parseNativeExecutionInput } from "../vendor/paperclip-runner/index.js";
import { NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES } from "./native-runtime/saved-work-under-way.fork.js";
import { isPreDispatchExecutionWaitVerified } from "./pre-dispatch-execution-wait.js";
import type { NativeRestartRecoveryClaim } from "./native-runtime/native-restart-recovery.js";
import { isPiChatStartupModelRejection, readPiChatTerminalAttempt } from "./native-runtime/pi-chat-model-retry.js";
import { FIRST_TURN_QUEUED_INPUT_KEY } from "./native-runtime/first-turn-queued-input.js";
import { taskAttemptCondition } from "./task-retry-eligibility.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./native-runtime/stopped-follower.js";
import { runContextWithRedactionHistory } from "./run-secret-redaction.js";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";

export const CHAT_COMPLETION_WAKE_REASON = "chat_task_completed";
/** Run event: the conversation agent read its handed-off task after it was done. */
export const COMPLETED_HANDOFF_READ_EVENT = "chat_handoff.completed_read";
const MAX_ATTEMPTS = 5;
const LEASE_MS = 60_000;
type Issue = typeof issues.$inferSelect;
type Run = typeof heartbeatRuns.$inferSelect;
type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Connection = Db | Tx;
const pending = ["pending", "queued"] as const;
const activeRuns = ["queued", "scheduled_retry", "running"];
/** The columns existingChatCompletionReply and acknowledgeChatCompletionReply read. Fork: whether the turn was started with its
 * reports, and which message joined it, too. A function: the key's own file may still be loading when this one is. */
const completionReplyRunColumns = () => ({
  id: heartbeatRuns.id,
  companyId: heartbeatRuns.companyId,
  agentId: heartbeatRuns.agentId,
  contextSnapshot: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["chatCompletionDeliveryIds", "chatCompletionUpdates", FIRST_TURN_QUEUED_INPUT_KEY]),
});
function ids(run: { contextSnapshot: { chatCompletionDeliveryIds?: unknown } | null }): string[] {
  const value = run.contextSnapshot?.chatCompletionDeliveryIds;
  return Array.isArray(value) ? value.filter((v): v is string => typeof v === "string") : [];
}

export class ChatCompletionSupersededError extends Error {
  readonly code = "chat_completion_superseded";
  constructor() {
    super("chat_completion_superseded");
    this.name = "ChatCompletionSupersededError";
  }
}

/** #23884: the conversation's latest attempt is a PERSON's turn (never a completion report) that has not reached the
 * provider yet (queued, or running with no provider-work event), or a person's Pi chat turn the provider refused at
 * startup for its model, which waits on the person (choose a model and Retry, or send again). A report woken now would
 * be saved behind that turn without its input, or start on the refused model on top of it, and either takes over its
 * Retry. The report stays in its outbox (HELD_FOR_TURN) until that turn ends (releaseHeldChatCompletionReports).
 * Other agents keep the busy queue's ordinary deferral. */
async function conversationTurnHoldsReport(db: Connection, input: { companyId: string; conversationId: string; agentId: string }) {
  // Only a Pi chat agent's turn can be refused at startup for its model (isPiChatStartupModelRejection).
  const [agent] = await db.select({ adapterType: agents.adapterType, adapterConfig: agents.adapterConfig }).from(agents)
    .where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId)));
  if (agent?.adapterType !== "paperclip_runner" || agent.adapterConfig?.provider !== "pi_rpc") return false;
  // Select-level SQL renders Drizzle columns unqualified, which a correlated subquery would bind to its own table:
  // the outer run is named explicitly.
  const [latest] = await db.select({ run: heartbeatRuns, person: sql<boolean>`"heartbeat_runs"."context_snapshot"->'chatCompletionDeliveryIds' is null
      and ("heartbeat_runs"."context_snapshot" ? 'wakeCommentId' or exists (select 1 from agent_wakeup_requests asked
        where asked.company_id = "heartbeat_runs"."company_id" and asked.id = "heartbeat_runs"."wakeup_request_id"
          and asked.requested_by_actor_type = 'user'))`,
    providerWork: sql<boolean>`exists (select 1 from heartbeat_run_events work where work.company_id = "heartbeat_runs"."company_id"
      and work.run_id = "heartbeat_runs"."id" and work.event_type in (${sql.join(PROVIDER_WORK_EVENT_TYPES.map(type => sql`${type}`), sql`, `)}))`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId), taskAttemptCondition(),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
      ${heartbeatRuns.contextSnapshot}->>'issueId') = ${input.conversationId}`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (!latest?.person) return false;
  if (activeRuns.includes(latest.run.status)) return !latest.providerWork;
  if (latest.run.errorCode !== "native_provider_model_rejected") return false;
  const provider = latest.run.runnerProfileJson?.nativeExecutionInput as { provider?: { kind?: unknown } } | undefined;
  return isPiChatStartupModelRejection(latest.run, typeof provider?.provider?.kind === "string" ? provider.provider.kind : null,
    await readPiChatTerminalAttempt(db, latest.run));
}

const HELD_FOR_TURN = "chat_completion_held";
/** Fork: a day's limit is a wait, not a failed try, whether it met the wake or the run before its start. */
const atDailyLimit = (reason: string | null | undefined) => reason?.startsWith("heartbeat.daily_") === true;
const nextDay = () => new Date(new Date().setUTCHours(24, 0, 0, 0));

/** The conversation's turn ended (any outcome). A report held for it goes now, as a deferred wake would be promoted at
 * run end, instead of after its claim lease. Only deliveries this hold marked are released; backoff stays. */
export async function releaseHeldChatCompletionReports(db: Db, input: { companyId: string; conversationId: string }) {
  await db.transaction(async tx => {
    const released = await tx.update(deliveries).set({ nextAttemptAt: new Date(), error: null }).where(and(
      eq(deliveries.companyId, input.companyId), inArray(deliveries.status, [...pending]), isNull(deliveries.targetRunId),
      eq(deliveries.error, HELD_FOR_TURN), sql`"chat_completion_deliveries"."task_id" in (select held.task_id from chat_task_handoffs held
        where held.conversation_id = ${input.conversationId})`)).returning({ id: deliveries.id });
    // The delivery worker is signalled only from inside the transaction that made the work due.
    if (released.length) await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatCompletion);
  });
}

/** A save can finish before the lease expires. Only the refusal receipt knows what held this wake. */
function refusedForFileRecovery(wake: typeof agentWakeupRequests.$inferSelect) {
  const wait = wake.payload?.executionWait as { savedWorkUnderWay?: unknown } | undefined;
  return wake.status === "skipped" && !wake.runId && wake.reason === "execution_reconciliation_required"
    && wait?.savedWorkUnderWay === true;
}

/** The report was queued behind a turn whose files then could not be saved. The new save hold refused its run before the start:
 * the same wait as a refused wake. It can't repeat without another failed save, because the hold now refuses the wake itself. */
async function cancelledForFileRecovery(db: Connection, run: typeof heartbeatRuns.$inferSelect | undefined) {
  const holdId = (run?.resultJson?.executionWait as { recoveryActionId?: unknown } | undefined)?.recoveryActionId;
  if (!run || typeof holdId !== "string" || !await isPreDispatchExecutionWaitVerified(db as Db, run)) return false;
  return (await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, run.companyId),
    eq(issueRecoveryActions.id, holdId), inArray(issueRecoveryActions.cause, [...NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES]))).limit(1)).length > 0;
}

/** Human-confirmed suggestions use the same durable audience as native create_task.
 * The source must be read/authorized by the caller; ownership and generation are
 * rechecked under the creation transaction so reset chats cannot receive new work. */
export async function lockAcceptedChatHandoffSource(tx: Connection, input: {
  companyId: string; conversationId: string; sessionGeneration: number;
  userId?: string | null; agentId?: string | null;
}) {
  const [source] = await tx.select().from(issues).where(and(eq(issues.id, input.conversationId),
    eq(issues.companyId, input.companyId))).for("update");
  if (!source?.conversationAgentId) throw notFound("Originating conversation not found");
  if (source.conversationSessionGeneration !== input.sessionGeneration) {
    throw conflict("The originating conversation was reset; request a new task suggestion");
  }
  if (input.userId ? source.conversationUserId !== input.userId : source.conversationAgentId !== input.agentId) {
    throw forbidden("Task handoff requires the originating conversation's participant");
  }
  return source;
}

export async function recordAcceptedChatHandoff(tx: Connection, task: Issue, source: Issue) {
  if (!source.conversationAgentId || source.companyId !== task.companyId || task.conversationAgentId) {
    throw forbidden("Task handoff requires an execution task in the originating conversation's company");
  }
  await tx.insert(handoffs).values({ taskId: task.id, companyId: task.companyId,
    conversationId: source.id, agentId: source.conversationAgentId,
    sessionGeneration: source.conversationSessionGeneration }).onConflictDoNothing();
}

export async function recordChatHandoff(tx: Connection, task: Issue, actorRunId: string | null | undefined) {
  if (!actorRunId || task.conversationAgentId || !task.createdByAgentId) return;
  const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, actorRunId),
    eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.agentId, task.createdByAgentId)));
  const sourceId = run?.nativeIssueId ?? run?.contextSnapshot?.issueId;
  if (typeof sourceId !== "string" || sourceId === task.id) return;
  const [source] = await tx.select().from(issues).where(and(eq(issues.id, sourceId), eq(issues.companyId, task.companyId)));
  if (!source?.conversationAgentId || source.conversationAgentId !== run.agentId ||
    source.conversationSessionGeneration !== run.contextSnapshot?.conversationSessionGeneration) return;
  await recordAcceptedChatHandoff(tx, task, source);
}

/** Must run on the same transaction as status projection (including native arbitration). */
export async function recordChatCompletion(tx: Connection, before: Issue, after: Issue): Promise<boolean> {
  if (before.status === after.status) return false;
  await tx.update(deliveries).set({ status: "superseded" }).where(and(eq(deliveries.taskId, after.id),
    eq(deliveries.companyId, after.companyId), inArray(deliveries.status, [...pending])));
  if (after.status !== "done") return false;
  const [handoff] = await tx.select().from(handoffs).where(and(eq(handoffs.taskId, after.id), eq(handoffs.companyId, after.companyId)));
  if (!handoff) return false;
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatCompletion);
  await tx.insert(deliveries).values({ companyId: after.companyId, taskId: after.id, statusVersion: after.statusVersion }).onConflictDoNothing();
  return true;
}

async function loadAudience(tx: Connection, deliveryId: string) {
  const [row] = await tx.select({ delivery: deliveries, handoff: handoffs, task: issues }).from(deliveries)
    .innerJoin(handoffs, and(eq(handoffs.taskId, deliveries.taskId), eq(handoffs.companyId, deliveries.companyId)))
    .innerJoin(issues, and(eq(issues.id, deliveries.taskId), eq(issues.companyId, deliveries.companyId)))
    .where(eq(deliveries.id, deliveryId));
  if (!row) return null;
  const [source] = await tx.select().from(issues).where(and(eq(issues.id, row.handoff.conversationId), eq(issues.companyId, row.handoff.companyId)));
  return { ...row, source };
}
function sameConversation(row: NonNullable<Awaited<ReturnType<typeof loadAudience>>>) {
  return row.source?.conversationAgentId === row.handoff.agentId &&
    row.source.conversationSessionGeneration === row.handoff.sessionGeneration;
}
function current(row: NonNullable<Awaited<ReturnType<typeof loadAudience>>>) {
  return row.task.status === "done" && !["superseded", "exhausted"].includes(row.delivery.status) && sameConversation(row);
}

async function taskResult(tx: Connection, task: Issue) {
  // Never copy worker-authored titles, comments or document bodies into the
  // source agent's instructions. These links and lifecycle facts are generated
  // by the server; the saved work remains on its normal access-controlled task.
  const documents = await tx.select({ id: issueDocuments.documentId }).from(issueDocuments)
    .where(and(eq(issueDocuments.companyId, task.companyId), eq(issueDocuments.issueId, task.id))).limit(1);
  // A bounded receipt projection gives the coordinator actual verdicts to link,
  // rather than asking it to infer whether the worker's prose needs another review.
  // These are historical decisions on their named versions, not publication authority.
  const reviews = await tx.select().from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, task.companyId), eq(issueThreadInteractions.issueId, task.id),
    inArray(issueThreadInteractions.kind, ["request_confirmation", "request_item_verdicts"]),
    inArray(issueThreadInteractions.status, ["accepted", "answered"]),
  )).orderBy(desc(issueThreadInteractions.resolvedAt), desc(issueThreadInteractions.id)).limit(20);
  const recordedOutputDecisions = reviews.flatMap(review => {
    const payload = review.payload as Record<string, any>, result = (review.result ?? {}) as Record<string, any>;
    const candidates = review.kind === "request_confirmation" ? [{ target: payload.target, outcome: "approve", human: Boolean(review.resolvedByUserId) && !review.resolvedByAgentId }]
      : (Array.isArray(result.items) ? result.items : []).map((item: any) => ({
        target: (Array.isArray(payload.items) ? payload.items : []).find((entry: any) => entry.id === item.id)?.target ?? payload.target,
        outcome: item.verdict, human: Boolean(item.resolvedByUserId) && !item.resolvedByAgentId,
      }));
    return candidates.filter(candidate => candidate.human && ["approve", "reject", "defer"].includes(candidate.outcome) &&
      candidate.target && ["issue_document", "issue_attachment"].includes(candidate.target.type) &&
      (!candidate.target.issueId || candidate.target.issueId === task.id) && candidate.target.key !== "plan")
      .map(candidate => ({ interactionId: review.id, outcome: candidate.outcome,
        target: candidate.target.type === "issue_document"
          ? { type: "issue_document", key: candidate.target.key, revisionId: candidate.target.revisionId }
          : { type: "issue_attachment", attachmentId: candidate.target.attachmentId, assetId: candidate.target.assetId, sha256: candidate.target.sha256 },
        url: `/issues/${task.identifier ?? task.id}#interaction-${review.id}` }));
  }).slice(0, 30);
  return { id: task.id, identifier: task.identifier, status: task.status,
    completedAt: task.completedAt, url: `/issues/${task.identifier ?? task.id}`,
    hasSavedDocuments: documents.length > 0, recordedOutputDecisions };
}

/** A completed onboarding parent still owes the result of its own child handoff.
 * This permits a reporting turn without reopening Done or reviving cancellation. */
export async function isCompletedOnboardingHandoffWake(db: Connection, input: {
  companyId: string; issueId: string; agentId: string; reason: string | null;
  contextSnapshot: { completedChildIssueId?: unknown };
}) {
  if (input.reason !== "issue_children_completed" || typeof input.contextSnapshot.completedChildIssueId !== "string") return false;
  const [source] = await db.select().from(issues).where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId)));
  if (source?.originKind !== "onboarding_first_task" || source.status !== "done" || source.assigneeAgentId !== input.agentId) return false;
  const children = await db.select({ id: issues.id, status: issues.status }).from(issues)
    .where(and(eq(issues.companyId, input.companyId), eq(issues.parentId, source.id)));
  return children.some(child => child.id === input.contextSnapshot.completedChildIssueId && child.status === "done") &&
    children.every(child => ["done", "cancelled"].includes(child.status));
}

type HandoffReader = { companyId: string; agentId: string; runId: string };
type HandoffTask = { id: string; status: string; statusVersion?: number | null };

/** A comment read counts only in the originating chat turn while this completion is still owed. */
export async function recordHandoffCommentRead(db: Db, input: HandoffReader & { task: HandoffTask }) {
  const { task } = input;
  if (task.status !== "done" || typeof task.statusVersion !== "number") return;
  const [owed] = await db.select({ taskId: handoffs.taskId }).from(handoffs)
    .innerJoin(deliveries, and(eq(deliveries.companyId, handoffs.companyId), eq(deliveries.taskId, handoffs.taskId)))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, handoffs.companyId), eq(heartbeatRuns.agentId, handoffs.agentId),
      eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.status, "running"),
      sql`${boundRunIssueIdSql()} = ${handoffs.conversationId}::text`,
      sql`${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration' = to_jsonb(${handoffs.sessionGeneration})`))
    .where(and(eq(handoffs.taskId, task.id), eq(handoffs.companyId, input.companyId), eq(handoffs.agentId, input.agentId),
      inArray(deliveries.status, [...pending]), lte(deliveries.statusVersion, task.statusVersion))).limit(1);
  if (owed) await appendCompletedHandoffReads(db, input, [task]);
}

/** Records that the conversation agent read a handed-off task in its done state. The
 * completion turn uses this to recognize a completion that an earlier reply reported. */
export async function recordCompletedHandoffRead(db: Db, input: HandoffReader & { task: HandoffTask }) {
  await recordCompletedHandoffReads(db, { ...input, tasks: [input.task] });
}

/** One lookup and one event append statement for a batch; payloads stay compatible with single reads. */
export async function recordCompletedHandoffReads(db: Db, input: HandoffReader & { tasks: readonly HandoffTask[] }) {
  const completed = input.tasks.filter(task => task.status === "done" && typeof task.statusVersion === "number");
  if (!completed.length) return;
  const rows = await db.select({ taskId: handoffs.taskId }).from(handoffs)
    .where(and(inArray(handoffs.taskId, completed.map(task => task.id)), eq(handoffs.companyId, input.companyId), eq(handoffs.agentId, input.agentId)));
  const matching = new Set(rows.map(row => row.taskId));
  await appendCompletedHandoffReads(db, input, completed.filter(task => matching.has(task.id)));
}

async function appendCompletedHandoffReads(db: Db, input: HandoffReader, tasks: readonly HandoffTask[]) {
  await appendHeartbeatRunEventBatch(db, tasks.map(task => ({
    companyId: input.companyId, runId: input.runId, agentId: input.agentId,
    eventType: COMPLETED_HANDOFF_READ_EVENT, stream: "system", level: "info",
    payload: { taskId: task.id, statusVersion: task.statusVersion },
  })));
}

/** A reply in this conversation already reported this completion when a turn of the same
 * agent read the task done for this completion and then linked the task in its reply. */
async function earlierCompletionReply(tx: Connection, row: NonNullable<Awaited<ReturnType<typeof loadAudience>>>, runId: string | null) {
  const { task, handoff, delivery } = row;
  if (!task.completedAt || !task.identifier) return null;
  // A reopen supersedes this delivery and a new completion gets a higher status
  // version, so any done read at or after this version belongs to this completion,
  // including after an owner change that advanced the version while still done.
  const readThisCompletion = sql`exists (select 1 from ${heartbeatRunEvents} handoff_read
    join ${heartbeatRuns} answer_run on answer_run.company_id = handoff_read.company_id and answer_run.id = handoff_read.run_id
    where handoff_read.company_id = ${handoff.companyId} and handoff_read.run_id = ${issueComments.createdByRunId}
      and handoff_read.event_type = ${COMPLETED_HANDOFF_READ_EVENT} and handoff_read.payload->>'taskId' = ${task.id}
      and (handoff_read.payload->>'statusVersion')::bigint >= ${delivery.statusVersion}
      and handoff_read.created_at <= ${issueComments.createdAt}
      -- A failed turn's text reports nothing, however it reads: a note can link the task it is still checking.
      and answer_run.status not in ('failed', 'timed_out')
      -- A progress link is not a report. A later reply from the same run can still report the task.
      and not exists (select 1 from jsonb_each(case when jsonb_typeof(answer_run.result_json->'semanticToolReceipts') = 'object'
        then answer_run.result_json->'semanticToolReceipts' else '{}'::jsonb end) progress
        where progress.value->>'operationId' = 'report_progress' and progress.value#>>'{result,commentId}' = ${issueComments.id}::text))`;
  const replies = await tx.select({ id: issueComments.id, body: issueComments.body }).from(issueComments).where(and(
    eq(issueComments.companyId, handoff.companyId), eq(issueComments.issueId, handoff.conversationId),
    eq(issueComments.authorAgentId, handoff.agentId), isNull(issueComments.deletedAt),
    isNotNull(issueComments.createdByRunId), runId ? ne(issueComments.createdByRunId, runId) : undefined,
    gte(issueComments.createdAt, task.completedAt), readThisCompletion,
    // Prose shown beside a card is display only: it reports no completion.
    sql`coalesce(${issueComments.clientRequestId}, '') not like ${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX + '%'}`,
  )).orderBy(asc(issueComments.createdAt), asc(issueComments.id)).limit(20);
  const identifier = task.identifier.toUpperCase();
  return replies.find(reply => extractIssueReferenceMatches(reply.body)
    .some(match => match.identifier.toUpperCase() === identifier))?.id ?? null;
}

/** Marks one delivery delivered by the earlier reply that already reported it. */
async function deliverByEarlierReply(tx: Connection, row: NonNullable<Awaited<ReturnType<typeof loadAudience>>>, runId: string | null) {
  const reportedBy = await earlierCompletionReply(tx, row, runId);
  if (!reportedBy) return false;
  // An earlier turn already told the person; repeating it would post the same news twice.
  await tx.update(deliveries).set({ status: "delivered", responseCommentId: reportedBy, error: null })
    .where(and(eq(deliveries.id, row.delivery.id), inArray(deliveries.status, [...pending])));
  return true;
}

/** Before a completion wake becomes a run: settles every undispatched completion of this
 * conversation that an earlier reply already reported. True only when at least one was
 * reported and none is left for a completion turn, so the wake needs no run at all. */
export async function settleReportedChatCompletions(tx: Connection, input: { companyId: string; conversationId: string; agentId: string }) {
  const [source] = await tx.select().from(issues).where(and(eq(issues.id, input.conversationId), eq(issues.companyId, input.companyId))).for("update");
  if (!source || source.conversationAgentId !== input.agentId) return false;
  const rows = await tx.select({ id: deliveries.id }).from(deliveries).innerJoin(handoffs, eq(handoffs.taskId, deliveries.taskId))
    .where(and(eq(deliveries.companyId, input.companyId), eq(handoffs.conversationId, source.id), eq(handoffs.agentId, input.agentId),
      eq(handoffs.sessionGeneration, source.conversationSessionGeneration), inArray(deliveries.status, [...pending]), isNull(deliveries.targetRunId)))
    .orderBy(asc(deliveries.createdAt)).limit(21);
  if (rows.length === 0 || rows.length > 20) return false;
  let reported = 0, remaining = 0;
  for (const { id } of rows) {
    const row = await loadAudience(tx, id);
    if (!row || !current(row)) {
      await tx.update(deliveries).set({ status: "superseded" }).where(eq(deliveries.id, id));
      continue;
    }
    if (await deliverByEarlierReply(tx, row, null)) reported++; else remaining++;
  }
  return reported > 0 && remaining === 0;
}

/** Only server-owned same-run reattachment can reuse a durable admitted input.
 * Caller wake context and a lease owner alone are not admission evidence. */
function admittedCompletionReattach(run: Run, claim?: NativeRestartRecoveryClaim): boolean {
  if (run.runtimeMode !== "native" || run.status !== "running" || claim?.runId !== run.id ||
      (claim.kind !== "reattach_remote_runner" && claim.kind !== "reattach_existing_runner") ||
      ids(run).length === 0 || !Array.isArray(run.contextSnapshot?.chatCompletionUpdates) ||
      run.contextSnapshot.chatCompletionUpdates.length === 0) return false;
  try {
    const frozen = parseNativeExecutionInput(run.runnerProfileJson?.nativeExecutionInput);
    return frozen.binding.runId === run.id && frozen.binding.companyId === run.companyId &&
      frozen.binding.agentId === run.agentId && frozen.binding.issueId === run.contextSnapshot?.issueId &&
      frozen.binding.issueId === run.nativeIssueId && frozen.session.normalizedSessionId === run.nativeSessionId;
  } catch {
    return false;
  }
}

/** Freeze once at turn start. Reattachment reuses the admitted input and reply receipts;
 * it must neither reselect delivered completions nor absorb later pending completions.
 * The caller still validates the conversation generation/ownership before dispatch. */
export async function prepareChatCompletionTurn(db: Db, run: Run, restartRecovery?: NativeRestartRecoveryClaim): Promise<Run> {
  const issueId = run.contextSnapshot?.issueId;
  if (typeof issueId !== "string" || admittedCompletionReattach(run, restartRecovery)) return run;
  return db.transaction(async tx => {
    const [source] = await tx.select().from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, run.companyId))).for("update");
    if (!source) return run;
    if (source.originKind === "onboarding_first_task" && run.contextSnapshot?.wakeReason === "issue_children_completed") {
      const children = await tx.select().from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.parentId, source.id), eq(issues.status, "done"))).orderBy(issues.createdAt).limit(20);
      const contextSnapshot = { ...run.contextSnapshot, onboardingCompletion: true,
        chatCompletionUpdates: await Promise.all(children.map(child => taskResult(tx, child))) };
      await tx.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory(contextSnapshot) }).where(eq(heartbeatRuns.id, run.id));
      return { ...run, contextSnapshot };
    }
    const initialIds = ids(run);
    // Only completion wakes absorb pending events; ordinary user turns retain their existing input.
    if (initialIds.length === 0 && run.contextSnapshot?.wakeReason !== CHAT_COMPLETION_WAKE_REASON) return run;
    if (run.contextSnapshot?.conversationSessionGeneration !== source.conversationSessionGeneration) throw new ChatCompletionSupersededError();
    const rows = await tx.select({ delivery: deliveries }).from(deliveries).innerJoin(handoffs, eq(handoffs.taskId, deliveries.taskId))
      .where(and(eq(deliveries.companyId, run.companyId), eq(handoffs.conversationId, issueId),
        eq(handoffs.agentId, run.agentId), eq(handoffs.sessionGeneration, source.conversationSessionGeneration),
        inArray(deliveries.status, [...pending]),
        sql`(${deliveries.targetRunId} is null or ${deliveries.targetRunId} = ${run.id})`))
      .orderBy(asc(deliveries.createdAt)).limit(20);
    const updates: Awaited<ReturnType<typeof taskResult>>[] = [];
    const accepted: string[] = [];
    const reported: string[] = [];
    for (const { delivery } of rows) {
      const row = await loadAudience(tx, delivery.id);
      if (!row || !current(row)) {
        await tx.update(deliveries).set({ status: "superseded" }).where(eq(deliveries.id, delivery.id));
        continue;
      }
      if (await deliverByEarlierReply(tx, row, run.id)) {
        reported.push(delivery.id);
        continue;
      }
      accepted.push(delivery.id); updates.push(await taskResult(tx, row.task));
      await tx.update(deliveries).set({ status: "queued", targetRunId: run.id }).where(eq(deliveries.id, delivery.id));
    }
    if (accepted.length === 0 && reported.length > 0) {
      const contextSnapshot = { ...run.contextSnapshot, chatCompletionDeliveryIds: [], chatCompletionAlreadyReported: reported };
      await tx.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory(contextSnapshot) }).where(eq(heartbeatRuns.id, run.id));
      return { ...run, contextSnapshot };
    }
    if (accepted.length === 0) throw new ChatCompletionSupersededError();
    const contextSnapshot = { ...run.contextSnapshot, chatCompletionDeliveryIds: accepted, chatCompletionUpdates: updates };
    await tx.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory(contextSnapshot) }).where(eq(heartbeatRuns.id, run.id));
    return { ...run, contextSnapshot };
  });
}

/** True when every completion this turn was woken for had already been reported. */
export function chatCompletionAlreadyReported(run: Run) {
  const reported = run.contextSnapshot?.chatCompletionAlreadyReported;
  return Array.isArray(reported) && reported.length > 0 && ids(run).length === 0;
}

export function chatCompletionInstruction(context: Record<string, unknown>) {
  if (!Array.isArray(context.chatCompletionUpdates) || !context.chatCompletionUpdates.length) return "";
  return `\n\nDelegated work has completed. Tell the user in this conversation what finished and provide access using the supplied task links. Report completion only for the tasks listed in this update; other tasks receive their own completion updates. Use the recorded status and result locations; do not repeat a promise to do work that is already Done. Do not start more work, change these tasks, or create duplicate review requests. Reuse and link the task’s existing canonical review/decision; completion updates are notifications, not fresh quality-review authority. recordedOutputDecisions are human verdicts on the exact versions shown. Link them instead of re-requesting review of those versions; do not treat approval as permission to publish. A separate explicit user request may authorize a new review. Keep opaque IDs and hashes out of your visible reply. The following JSON contains server-recorded lifecycle facts and result locations:\n${JSON.stringify(context.chatCompletionUpdates)}`;
}

/** Called under the comment transaction, before insertion. An event can publish only once. Fork: a report the turn was
 * started with stays its report when the task is opened again meanwhile. The answer is posted all the same, and
 * acknowledgeChatCompletionReply returns the tasks whose news has changed. A report set aside before its turn stays unsaid. */
export async function existingChatCompletionReply(tx: Connection, runId: string, issueId: string) {
  const [run] = await tx.select(completionReplyRunColumns()).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  if (!run || ids(run).length === 0) return null;
  const rows = await tx.select().from(deliveries).where(and(eq(deliveries.companyId, run.companyId), inArray(deliveries.id, ids(run))));
  const admitted = Array.isArray(run.contextSnapshot?.chatCompletionUpdates) && run.contextSnapshot.chatCompletionUpdates.length > 0;
  let left = 0;
  for (const delivery of rows) {
    // Match the status writer's task-first lock order, then reload the outbox
    // row so a concurrent reopen cannot leave us with its pre-commit snapshot.
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, delivery.taskId), eq(issues.companyId, run.companyId))).for("update");
    const row = await loadAudience(tx, delivery.id);
    // A task that was deleted meanwhile took its report with it. The answer about the others stays.
    if (!row && admitted) continue;
    left += 1;
    if (!row || row.source?.id !== issueId || row.handoff.agentId !== run.agentId || !sameConversation(row) ||
      !admitted && !current(row)) throw new ChatCompletionSupersededError();
    if (row.delivery.responseCommentId) {
      const [comment] = await tx.select().from(issueComments).where(and(eq(issueComments.id, row.delivery.responseCommentId), eq(issueComments.issueId, issueId)));
      if (comment) return comment;
    }
    if (!["queued", "superseded"].includes(row.delivery.status) || row.delivery.targetRunId !== runId) throw new ChatCompletionSupersededError();
  }
  if (!admitted && rows.length !== ids(run).length) throw new ChatCompletionSupersededError();
  // Only a report's receipt says that this reply also answered the person's message that joined the turn. With no report left the
  // message would be answered a second time, so this reply is refused and the message gets the one answer of its own.
  const joined = run.contextSnapshot?.[FIRST_TURN_QUEUED_INPUT_KEY] as { runId?: unknown; commentIds?: unknown } | undefined;
  if (!left && joined?.runId === run.id && Array.isArray(joined.commentIds) && joined.commentIds.length) throw new ChatCompletionSupersededError();
  return null;
}
/** Of the texts a turn saved, the one that may settle its report: the first that links a reported task, else the
 * first. A message that joined the turn can be answered before the report is written. */
export async function reportingReply<T extends { text: string }>(tx: Connection, runId: string, replies: T[]): Promise<T> {
  const [run] = await tx.select({ updates: sql<Array<{ identifier?: string | null }> | null>`${heartbeatRuns.contextSnapshot}->'chatCompletionUpdates'` })
    .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  const reported = new Set((run?.updates ?? []).flatMap(update => update.identifier ? [update.identifier.toUpperCase()] : []));
  return replies.find(reply => extractIssueReferenceMatches(reply.text)
    .some(match => reported.has(match.identifier.toUpperCase()))) ?? replies[0]!;
}

/** The opening reply owns only the frozen input; later steering requires explicit attribution.
 * Returns the reported tasks that were opened again before this reply. */
export async function acknowledgeChatCompletionReply(tx: Connection, runId: string, commentId: string, answers?: string[]) {
  const [run] = await tx.select({ ...completionReplyRunColumns(),
    updates: sql<Array<{ identifier?: string | null }> | null>`${heartbeatRuns.contextSnapshot}->'chatCompletionUpdates'`,
    joined: sql<boolean>`coalesce(jsonb_path_exists(${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements',
      '$.* ? (@.status == "acknowledged")'), false)`,
  }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  let reported = answers ?? (run ? ids(run) : []);
  // A message that joined the report's turn can draw the text to itself. Then only a task the text links is
  // reported; the others stay queued, and the delivery's own repeat reports them.
  if (!answers && run?.joined && reported.length) {
    const [comment] = await tx.select({ body: issueComments.body }).from(issueComments)
      .where(and(eq(issueComments.id, commentId), eq(issueComments.companyId, run.companyId)));
    const linked = new Set(extractIssueReferenceMatches(comment?.body ?? "").map(match => match.identifier.toUpperCase()));
    // The frozen updates are in the order of the delivery ids (prepareChatCompletionTurn).
    reported = reported.filter((_, index) => {
      const identifier = run.updates?.[index]?.identifier;
      return !identifier || linked.has(identifier.toUpperCase());
    });
  }
  if (!run || !reported.length) return [];
  const mine = reportsOfRun(run, reported);
  await setReopenedReportsAside(tx, mine);
  const reopened = await reopenedTasksForReader(tx, run.companyId, mine);
  await tx.update(deliveries).set({ status: "delivered", responseCommentId: commentId, error: null })
    .where(and(mine, eq(deliveries.status, "queued"),
      // A failed turn's text, a first note for example, reports nothing: the delivery's own repeat does.
      sql`not exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.id} = ${runId} and ${heartbeatRuns.status} in ('failed', 'timed_out'))`));
  // A report that was set aside stays so. It only keeps the answer that told of it, which is posted once.
  await tx.update(deliveries).set({ responseCommentId: commentId }).where(and(mine, eq(deliveries.status, "superseded")));
  return reopened;
}

/** Fork: this run's own reports, in its own company. */
const reportsOfRun = (run: Pick<Run, "id" | "companyId">, reported: string[]) => and(eq(deliveries.companyId, run.companyId),
  eq(deliveries.targetRunId, run.id), inArray(sql<string>`${deliveries.id}::text`, reported))!;
/** Fork: a task can be opened again just as its report joins the turn. The report then still says 'queued', though its news has changed. */
async function setReopenedReportsAside(tx: Connection, mine: SQL) {
  await tx.update(deliveries).set({ status: "superseded" }).where(and(mine, eq(deliveries.status, "queued"),
    sql`exists (select 1 from ${issues} where ${issues.companyId} = ${deliveries.companyId} and ${issues.id} = ${deliveries.taskId} and ${issues.status} <> 'done')`));
}

/** Fork: how long after its end a run's answer about a task that was opened again may still be posted by the repair pass. */
const REOPENED_ANSWER_WINDOW_MS = 24 * 60 * 60_000;
const REOPENED_ANSWER_TOO_OLD = "reopened_report_answer_too_old";
/** Fork: true when the repair pass finds such an answer too late: it would read as said today. The run keeps the reason, and the
 * pass leaves it alone from then on. The page goes on showing the run as before. Ask only with an answer in hand that isn't
 * posted yet: a run that has none left to post isn't refused anything. */
export async function leavesOldReopenedAnswer(tx: Connection, run: Pick<Run, "id" | "companyId" | "agentId" | "contextSnapshot" | "resultJson" | "finishedAt">) {
  const reported = ids(run as Run);
  if (!reported.length || !run.finishedAt || run.finishedAt.getTime() > Date.now() - REOPENED_ANSWER_WINDOW_MS) return false;
  const mine = reportsOfRun(run, reported);
  await setReopenedReportsAside(tx, mine);
  const found = await tx.select({ status: deliveries.status, responseCommentId: deliveries.responseCommentId }).from(deliveries)
    .where(and(eq(deliveries.companyId, run.companyId), inArray(sql<string>`${deliveries.id}::text`, reported)));
  // A report whose task was deleted is gone, and as outdated as one that was set aside.
  if (found.length === reported.length && !found.some(report => report.status === "superseded" && !report.responseCommentId)) return false;
  if ((run.resultJson?.responsePublication as { state?: unknown } | undefined)?.state === "failed") return true;
  const now = new Date().toISOString();
  await tx.update(heartbeatRuns).set({ updatedAt: new Date(), resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
    responsePublication: { schema: "paperclip.native_response_publication.v1", state: "failed", attempts: 0, firstAttemptAt: now, lastAttemptAt: now,
      lastReason: "publication_refused", lastError: null, nextAttemptAt: null, reasonCode: REOPENED_ANSWER_TOO_OLD, failedAt: now } })}::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  await appendHeartbeatRunEventBatch(tx as Db, [{ companyId: run.companyId, runId: run.id, agentId: run.agentId, eventType: "lifecycle",
    stream: "system", level: "warn", message: "The run's answer was not posted", payload: { reason: REOPENED_ANSWER_TOO_OLD } }]);
  return true;
}

/** Fork: the reported tasks that were opened again, as far as the chat's own person may see them. */
async function reopenedTasksForReader(tx: Connection, companyId: string, mine: SQL) {
  const rows = await tx.select({ taskId: deliveries.taskId, conversationId: handoffs.conversationId }).from(deliveries)
    .innerJoin(handoffs, and(eq(handoffs.taskId, deliveries.taskId), eq(handoffs.companyId, deliveries.companyId)))
    // Told once: a report that already has its answer brings no second line.
    .where(and(mine, eq(deliveries.status, "superseded"), isNull(deliveries.responseCommentId)))
    .orderBy(asc(deliveries.createdAt), asc(deliveries.id));
  if (!rows[0]) return [];
  const { conversationId } = rows[0], taskIds = rows.map(row => row.taskId);
  const [chat] = await tx.select({ person: issues.conversationUserId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, conversationId)));
  if (!chat?.person) return [];
  const tasks = await tx.select({ id: issues.id, identifier: issues.identifier }).from(issues).where(and(eq(issues.companyId, companyId),
    inArray(issues.id, taskIds), ne(issues.status, "cancelled"), await issueReadSqlCondition(tx, { type: "board", userId: chat.person })));
  return tasks.sort((a, b) => taskIds.indexOf(a.id) - taskIds.indexOf(b.id));
}

export const REOPENED_REPORT_NOTICE_KEY_PREFIX = "reopened-report-notice:";
/** Fork: the server's fixed line under an answer whose tasks were opened again while the agent wrote it. Like the
 * card-wait line (chat-card-wait-notice.ts) it names its run only in its key, so no reader takes it for the run's answer. */
export function reopenedReportNotice(runId: string, tasks: { id: string; identifier: string | null }[], under: Date) {
  const names = tasks.map(task => task.identifier ? `[${task.identifier}](/issues/${task.identifier})` : "The task");
  const last = names.pop();
  return { body: `${names.length ? `${names.join(", ")} and ${last} have` : `${last} has`} been opened again since.`,
    options: { authorType: "system" as const, clientRequestId: `${REOPENED_REPORT_NOTICE_KEY_PREFIX}${runId}`,
      createdAt: new Date(under.getTime() + 1),
      presentation: { kind: "system_notice" as const, tone: "info" as const, title: "Opened again", detailsDefaultOpen: true,
        density: "compact" as const } } };
}

export function chatCompletionDeliveryService(db: Db, heartbeat: { wakeup(agentId: string, options: {
  source: "automation"; triggerDetail: "system"; reason: string; idempotencyKey: string; allowRunCoalescing: boolean;
  requestedByActorType: "system"; requestedByActorId: string; payload: Record<string, unknown>; contextSnapshot: Record<string, unknown>;
}): Promise<{ id: string } | null> }) {
  async function deliver(id: string): Promise<void> {
    // Lease outbox work before leaving the transaction; recovery reuses the same wake key.
    const claimed = await db.update(deliveries).set({ nextAttemptAt: new Date(Date.now() + LEASE_MS) })
      .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending]), lte(deliveries.nextAttemptAt, new Date())))
      .returning().then(rows => rows[0]);
    if (!claimed) return;
    const key = `chat-completion:${id}:${claimed.attempts}`;
    const sameDelivery = and(eq(deliveries.id, id), eq(deliveries.companyId, claimed.companyId),
      inArray(deliveries.status, [...pending]), eq(deliveries.statusVersion, claimed.statusVersion),
      claimed.targetRunId ? eq(deliveries.targetRunId, claimed.targetRunId) : isNull(deliveries.targetRunId));
    const sameNumber = eq(deliveries.attempts, claimed.attempts);
    const ownsLease = eq(deliveries.nextAttemptAt, claimed.nextAttemptAt);
    const ownClaim = and(sameDelivery, sameNumber, ownsLease);
    const sameClaim = and(ownClaim, gt(deliveries.nextAttemptAt, sql`clock_timestamp()`));
    // A refused wake and a run refused before dispatch both give back the number. Only the worker
    // that wrote the delivery can release its key, in the same transaction.
    const releaseKey = (tx: Tx) => tx.update(agentWakeupRequests).set({ idempotencyKey: null }).where(and(
      eq(agentWakeupRequests.companyId, claimed.companyId), eq(agentWakeupRequests.idempotencyKey, key)));
    try {
      const row = await loadAudience(db, id);
      if (!row || !current(row)) {
        await db.update(deliveries).set({ status: "superseded" }).where(eq(deliveries.id, id)); return;
      }
      const [agent] = await db.select().from(agents).where(and(eq(agents.id, row.handoff.agentId), eq(agents.companyId, claimed.companyId)));
      if (!agent || ["paused", "terminated"].includes(agent.status)) return;
      const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, claimed.companyId), eq(agentWakeupRequests.idempotencyKey, key)));
      const runId = claimed.targetRunId ?? wakes.find(w => w.runId)?.runId;
      if (runId) {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        if (run && activeRuns.includes(run.status)) return;

        const presentationDeadline = run?.runtimeMode === "native" && run.status === "succeeded" && run.finishedAt
          ? run.finishedAt.getTime() + MAX_ATTEMPTS * LEASE_MS : null;
        if (run && presentationDeadline !== null && Date.now() < presentationDeadline) {
          const scope = { companyId: claimed.companyId, issueId: row.handoff.conversationId,
            runId: run.id, agentId: row.handoff.agentId };
          const deferred = await db.transaction(async tx => {


            const [response] = await readNativeResponsePresentationCandidates(tx, scope);
            if (!response || Date.now() >= presentationDeadline) return false;
            await notifyNativeResponsePresentation(tx, scope);
            const updated = await tx.update(deliveries).set({ nextAttemptAt: new Date(Math.min(presentationDeadline, Math.max(
              claimed.nextAttemptAt.getTime(), response.nextAttemptAt?.getTime() ?? 0,
            ))) }).where(and(eq(deliveries.id, id), eq(deliveries.companyId, claimed.companyId),
              eq(deliveries.status, "queued"), eq(deliveries.targetRunId, run.id),
              eq(deliveries.statusVersion, claimed.statusVersion), eq(deliveries.attempts, claimed.attempts),
              eq(deliveries.nextAttemptAt, claimed.nextAttemptAt))).returning({ id: deliveries.id });
            return updated.length > 0;
          });
          if (deferred) return;
        }
        const capped = run?.status === "cancelled" && !run.startedAt && atDailyLimit(run.errorCode);
        const costsNothing = capped || await cancelledForFileRecovery(db, run);
        const advanced = await db.transaction(async tx => {
          const [task] = await tx.select({ status: issues.status }).from(issues)
            .where(and(eq(issues.id, claimed.taskId), eq(issues.companyId, claimed.companyId))).for("update");
          if (task?.status !== "done") return false;
          const [latest] = await tx.select({ id: deliveries.id }).from(deliveries).where(sameClaim).for("update");
          if (!latest) return false;
          await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatCompletion);
          const updated = await tx.update(deliveries).set({ status: !costsNothing && claimed.attempts + 1 >= MAX_ATTEMPTS ? "exhausted" : "pending",
            attempts: claimed.attempts + (costsNothing ? 0 : 1), targetRunId: null, nextAttemptAt: capped ? nextDay() : new Date(),
            error: run?.error ?? "Completion turn ended without a reply" }).where(sameClaim).returning({ id: deliveries.id });
          if (costsNothing && updated.length) await releaseKey(tx);
          return updated.length > 0;
        });

        if (advanced && !capped && (costsNothing || claimed.attempts + 1 < MAX_ATTEMPTS)) await deliver(id);
        return;
      }
      const held = { companyId: claimed.companyId, conversationId: row.handoff.conversationId, agentId: row.handoff.agentId };
      // A report saved behind a turn the provider then refused for its model waits on no drain: the refusal holds it.
      // Retire only that report-only receipt; the delivery takes a new key below and stays in its outbox.
      if (wakes.length && wakes.every(w => w.status === "deferred_issue_execution" && !w.runId)
          && await conversationTurnHoldsReport(db, held)) {
        await db.update(agentWakeupRequests).set({ status: "skipped", error: "chat_completion_held", finishedAt: new Date(),
          updatedAt: new Date() }).where(and(eq(agentWakeupRequests.companyId, claimed.companyId),
          eq(agentWakeupRequests.idempotencyKey, key), eq(agentWakeupRequests.status, "deferred_issue_execution"),
          isNull(agentWakeupRequests.runId)));
        return;
      }
      if (wakes.some(w => ["queued", "claimed", "deferred_issue_execution", "coalesced"].includes(w.status))) return;
      if (wakes.length) {
        // Ordinary terminal receipts advance the attempt. A save refusal and a day's limit reuse the same number.
        const dailyCap = wakes.some(w => atDailyLimit(w.reason));
        const costsNothing = dailyCap || wakes.some(refusedForFileRecovery);
        await db.transaction(async tx => {
          const updated = await tx.update(deliveries).set({ attempts: claimed.attempts + (costsNothing ? 0 : 1), targetRunId: null,
            status: !costsNothing && claimed.attempts + 1 >= MAX_ATTEMPTS ? "exhausted" : "pending",
            nextAttemptAt: dailyCap ? nextDay() : new Date(Date.now() + LEASE_MS), error: wakes[0].reason ?? "Completion wake did not start" })
            .where(sameClaim).returning({ id: deliveries.id });
          if (costsNothing && updated.length) await releaseKey(tx);
        });
        return;
      }
      // The fifth failure can arrive after takeover, and its replacement can disappear before
      // settling it. The next owner closes it without sending a sixth wake. An older server counted a
      // day's limit too, and a held turn then wrote over that reason: neither is a failed try.
      if (claimed.attempts >= MAX_ATTEMPTS && claimed.error && !atDailyLimit(claimed.error) && claimed.error !== HELD_FOR_TURN) {
        await db.update(deliveries).set({ status: "exhausted" }).where(ownClaim);
        return;
      }
      // One undispatched head per conversation. Its turn absorbs the remaining
      // events at admission; events arriving after admission need a later turn.
      const siblings = await db.select({ delivery: deliveries, run: heartbeatRuns }).from(deliveries)
        .innerJoin(handoffs, eq(handoffs.taskId, deliveries.taskId))
        .leftJoin(heartbeatRuns, eq(heartbeatRuns.id, deliveries.targetRunId))
        .where(and(eq(deliveries.companyId, claimed.companyId), eq(handoffs.conversationId, row.handoff.conversationId),
          eq(handoffs.sessionGeneration, row.handoff.sessionGeneration), inArray(deliveries.status, [...pending])))
        .orderBy(asc(deliveries.createdAt), asc(deliveries.id));
      if (siblings.some(s => s.run && activeRuns.includes(s.run.status) &&
        !Array.isArray(s.run.contextSnapshot?.chatCompletionUpdates))) return;
      if (siblings.find(s => !s.delivery.targetRunId)?.delivery.id !== id) return;
      // An earlier reply already reported this completion: no wake and no run.
      // The next undispatched sibling becomes the head on the following pass.
      if (await deliverByEarlierReply(db, row, null)) {
        await notifyDeliveryWork(db, DELIVERY_QUEUES.chatCompletion);
        return;
      }
      // Stays pending and marked; the turn's end releases it (releaseHeldChatCompletionReports), its lease otherwise.
      if (await conversationTurnHoldsReport(db, held)) {
        await db.update(deliveries).set({ error: HELD_FOR_TURN }).where(and(eq(deliveries.id, id),
          inArray(deliveries.status, [...pending]), isNull(deliveries.targetRunId), eq(deliveries.nextAttemptAt, claimed.nextAttemptAt)));
        return;
      }
      const run = await heartbeat.wakeup(row.handoff.agentId, {
        source: "automation", triggerDetail: "system", reason: CHAT_COMPLETION_WAKE_REASON, idempotencyKey: key, allowRunCoalescing: false,
        requestedByActorType: "system", requestedByActorId: "chat_completion_delivery",
        payload: { issueId: row.handoff.conversationId, chatCompletionDeliveryIds: [id] },
        contextSnapshot: { issueId: row.handoff.conversationId, taskId: row.handoff.conversationId,
          wakeReason: CHAT_COMPLETION_WAKE_REASON, chatCompletionDeliveryIds: [id], conversationSessionGeneration: row.handoff.sessionGeneration },
      });
      if (!run) {
        const receipts = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
          .where(and(eq(agentWakeupRequests.companyId, claimed.companyId), eq(agentWakeupRequests.idempotencyKey, key)));
        if (!receipts.length) throw new Error("Completion wake returned no run or durable receipt");
      }
      if (run) await db.update(deliveries).set({ targetRunId: run.id, status: "queued" })
        .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending]), sql`${deliveries.targetRunId} is null`));
    } catch (error) {
      const receipts = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, claimed.companyId), eq(agentWakeupRequests.idempotencyKey, key)));
      const message = error instanceof Error ? error.message : String(error);
      if (receipts.length) {
        await db.update(deliveries).set({ error: message }).where(ownClaim);
        return;
      }
      // Workers sharing one wake key share one try. Count its failure once even after takeover,
      // without changing the other worker's lease or target. Only the owner can close the report,
      // including when its predecessor has just counted the last try.
      const next = claimed.attempts + 1;
      const last = next >= MAX_ATTEMPTS;
      await db.update(deliveries).set({ error: message, attempts: next,
        ...(last ? { status: sql`case when ${ownsLease} then 'exhausted' else ${deliveries.status} end` } : {}) })
        .where(and(sameDelivery, last ? sql`(${sameNumber} or (${ownsLease} and ${deliveries.attempts} = ${next}))` : sameNumber));
    }
  }
  async function sweepPending(scope?: { companyId: string; taskId: string }) {
    const due = await db.select({ id: deliveries.id }).from(deliveries)
      .where(and(inArray(deliveries.status, [...pending]), lte(deliveries.nextAttemptAt, new Date()),
        ...(scope ? [eq(deliveries.companyId, scope.companyId), eq(deliveries.taskId, scope.taskId)] : [])))
      .orderBy(asc(deliveries.nextAttemptAt)).limit(100);
    for (const row of due) await deliver(row.id);
  }
  async function hasPending() {
    return (await db.select({ id: deliveries.id }).from(deliveries)
      .where(inArray(deliveries.status, [...pending])).limit(1)).length > 0;
  }
  return { deliver, sweepPending, hasPending };
}
