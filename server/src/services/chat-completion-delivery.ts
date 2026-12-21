import { notifyDeliveryWork, DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { notifyNativeResponsePresentation } from "./native-response-presentation-notifications.js";
import { readNativeResponsePresentationCandidates } from "./native-runtime/native-response-presentation-query.js";
import { and, asc, desc, eq, gte, inArray, isNotNull, isNull, lte, ne, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, chatCompletionDeliveries as deliveries, chatTaskHandoffs as handoffs,
  heartbeatRunEvents, heartbeatRuns, issueComments, issueDocuments, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import { extractIssueReferenceMatches } from "@paperclipai/shared";
import { appendHeartbeatRunEventBatch } from "./heartbeat-run-events.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { conflict, forbidden, notFound } from "../errors.js";
import { parseNativeExecutionInput } from "../vendor/paperclip-runner/index.js";
import type { NativeRestartRecoveryClaim } from "./native-runtime/native-restart-recovery.js";
import { isPiChatStartupModelRejection, readPiChatTerminalAttempt } from "./native-runtime/pi-chat-model-retry.js";
import { taskAttemptCondition } from "./task-retry-eligibility.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./native-runtime/stopped-follower.js";
import { runContextWithRedactionHistory } from "./run-secret-redaction.js";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";
import { readRunCancellation } from "./run-cancellation.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { chatCompletionExhaustedNoticeKey } from "./chat-completion-notice.js";
import { preparedStatement } from "./prepared-statements.js";
import type { ActivityPublication } from "./activity-log.js";
import { logger } from "../middleware/logger.js";

export const CHAT_COMPLETION_WAKE_REASON = "chat_task_completed";
/** Run event: the conversation agent read its handed-off task after it was done. */
export const COMPLETED_HANDOFF_READ_EVENT = "chat_handoff.completed_read";
const MAX_ATTEMPTS = 5;
const LEASE_MS = 60_000;
const MAX_CANCEL_REQUEUES = 5;
const PARKED_AFTER_CANCEL = "chat_completion_parked_after_cancel";
const PARK_AFTER_CANCELS_MS = 24 * 60 * 60_000;
type Issue = typeof issues.$inferSelect;
type Run = typeof heartbeatRuns.$inferSelect;
type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Connection = Db | Tx;
const pending = ["pending", "queued"] as const;
const activeRuns = ["queued", "scheduled_retry", "running"];
function ids(run: Run): string[] {
  const value = run.contextSnapshot?.chatCompletionDeliveryIds;
  return Array.isArray(value) ? value.filter((v): v is string => typeof v === "string") : [];
}
function completionWakeKey(id: string, attempts: number, cancelRequeues: number) {
  return cancelRequeues > 0 ? `chat-completion:${id}:${attempts}:r${cancelRequeues}` : `chat-completion:${id}:${attempts}`;
}
/** A parked report waits for independent chat activity, guard clearance, or its deadline. */
function notParked() {
  return sql`coalesce(${deliveries.error}, '') <> ${PARKED_AFTER_CANCEL}`;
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

/** A cancel from a person, guard, or newer person turn is not the agent ending its
 * turn without a reply, so it must not spend one of the report's five attempts.
 * Agents' own cancellations and natural ends still count. */
function isNonAgentCancelledRun(run: Run): boolean {
  if (run.status !== "cancelled" || run.errorCode === "chat_completion_superseded") return false;
  const cancellation = readRunCancellation(run.resultJson);
  if (cancellation?.initiator.type === "agent") return false;
  if (cancellation?.expected && ["operator", "queued_message", "control_plane", "shutdown"].includes(cancellation.source)) {
    return true;
  }
  if (cancellation?.source === "operator" || cancellation?.source === "queued_message") return true;
  const result = run.resultJson ?? {};
  const actor = result.cancelledByActorType ?? result.interruptedByActorType;
  if (actor === "user" || actor === "board") return true;
  if (typeof result.queuedCommentInterruptQueueId === "string") return true;
  return run.errorCode === "operator_interrupted" || run.errorCode === "agent_paused";
}

const endedRunStatusStatement = preparedStatement((db: Db) =>
  db.select().from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, sql.placeholder("endedRunId")),
      eq(heartbeatRuns.companyId, sql.placeholder("companyId"))))
    .prepare("chat_completion_release_ended_run"));

/** A parked report is released by independent chat activity (a person's message or a completed turn),
 * not by every run end; another completion report's guard cancellation must keep the park. */
async function runReleasesParkedReport(db: Db, companyId: string, endedRunId: string | undefined): Promise<boolean> {
  if (!endedRunId) return false;
  const [run] = await endedRunStatusStatement(db).execute({ endedRunId, companyId });
  if (!run) return false;
  // A turn in this conversation that is not a completion report is a person's message or another turn settling.
  if (ids(run).length === 0) return true;
  // A completion turn that finished without cancellation cleared the guard that cancelled earlier runs.
  return run.status === "succeeded";
}

/** The conversation's turn ended. A held report goes now, as a deferred wake would be promoted at run end.
 * A parked report is released only once by independent chat activity; backoff stays. */
export async function releaseHeldChatCompletionReports(db: Db, input: { companyId: string; conversationId: string; endedRunId?: string }) {
  const releaseParked = await runReleasesParkedReport(db, input.companyId, input.endedRunId);
  await db.transaction(async tx => {
    const released = await tx.update(deliveries).set({ nextAttemptAt: new Date(), error: null }).where(and(
      eq(deliveries.companyId, input.companyId), inArray(deliveries.status, [...pending]), isNull(deliveries.targetRunId),
      inArray(deliveries.error, releaseParked ? [HELD_FOR_TURN, PARKED_AFTER_CANCEL] : [HELD_FOR_TURN]),
      sql`"chat_completion_deliveries"."task_id" in (select held.task_id from chat_task_handoffs held
        where held.conversation_id = ${input.conversationId})`)).returning({ id: deliveries.id });
    // The delivery worker is signalled only from inside the transaction that made the work due.
    if (released.length) await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatCompletion);
  });
}

/** Guard clearance (an agent pause lifted) releases each parked report for that agent once. */
export async function releaseParkedChatCompletionReportsForAgent(db: Db, input: { companyId: string; agentId: string }) {
  await db.transaction(async tx => {
    const released = await tx.update(deliveries).set({ nextAttemptAt: new Date(), error: null }).where(and(
      eq(deliveries.companyId, input.companyId), inArray(deliveries.status, [...pending]), isNull(deliveries.targetRunId),
      eq(deliveries.error, PARKED_AFTER_CANCEL),
      sql`"chat_completion_deliveries"."task_id" in (select held.task_id from chat_task_handoffs held
        where held.company_id = ${input.companyId} and held.agent_id = ${input.agentId})`)).returning({ id: deliveries.id });
    if (released.length) await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatCompletion);
  });
}

/** An expired park is never retried again: it becomes exhausted like a spent report and shows the notice.
 * The expiry and its notice commit together, and a report no longer owned by the conversation's
 * current generation is superseded instead of warning in a new conversation. */
async function expireParkedDelivery(db: Db, id: string): Promise<void> {
  try {
    const publications = await db.transaction(async tx => {
      const audience = await lockDeliveryAudience(tx, id);
      const [claimed] = await tx.select({ id: deliveries.id }).from(deliveries)
        .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending]), isNull(deliveries.targetRunId),
          eq(deliveries.error, PARKED_AFTER_CANCEL))).for("update");
      if (!claimed) return [];
      if (!audience || !audienceCurrent(audience)) {
        await tx.update(deliveries).set({ status: "superseded", targetRunId: null })
          .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending]), isNull(deliveries.targetRunId),
            eq(deliveries.error, PARKED_AFTER_CANCEL)));
        return [];
      }
      if (await deliverByEarlierReply(tx, audience, null)) return [];
      const updated = await tx.update(deliveries).set({ status: "exhausted", targetRunId: null })
        .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending]), isNull(deliveries.targetRunId),
          eq(deliveries.error, PARKED_AFTER_CANCEL))).returning({ id: deliveries.id });
      if (!updated.length) return [];
      return insertChatCompletionExhaustedNotice(tx, id);
    });
    await publishChatCompletionActivity(publications);
  } catch (err) {
    logger.warn({ err, deliveryId: id }, "chat completion exhausted notice failed; expiry will retry");
  }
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
  if (!source) return { ...row, source, pendingReset: false };
  // A /new saved before its turn is dispatched already closes this session:
  // an old report must not warn in the new conversation after the boundary moves.
  const [pendingReset] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, row.handoff.companyId), eq(issueComments.issueId, row.handoff.conversationId),
    isNotNull(issueComments.authorUserId), isNull(issueComments.deletedAt),
    isNull(issueComments.conversationSessionGeneration),
    sql`btrim(${issueComments.body}) = '/new'`,
  )).limit(1);
  return { ...row, source, pendingReset: Boolean(pendingReset) };
}
/** The handoff task and the conversation still own this report's audience. */
function audienceCurrent(row: NonNullable<Awaited<ReturnType<typeof loadAudience>>>) {
  return row.task.status === "done" && !row.pendingReset &&
    row.source?.conversationAgentId === row.handoff.agentId &&
    row.source.conversationSessionGeneration === row.handoff.sessionGeneration;
}
function current(row: NonNullable<Awaited<ReturnType<typeof loadAudience>>>) {
  return audienceCurrent(row) && !["superseded", "exhausted"].includes(row.delivery.status);
}

/** One global lock order everywhere: conversation issue row first, then the
 * handoff task issue row, then the outbox delivery row. Reply publication
 * (issues.addComment / the native finalizer) also locks the conversation first. */
async function lockConversationThenTask(tx: Connection, companyId: string, conversationId: string, taskId: string) {
  await tx.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.id, conversationId), eq(issues.companyId, companyId))).for("update");
  if (taskId !== conversationId) await tx.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.id, taskId), eq(issues.companyId, companyId))).for("update");
}

async function lockDeliveryAudience(tx: Connection, deliveryId: string) {
  const initial = await loadAudience(tx, deliveryId);
  if (!initial) return null;
  await lockConversationThenTask(tx, initial.handoff.companyId, initial.handoff.conversationId, initial.task.id);
  return loadAudience(tx, deliveryId);
}

async function publishChatCompletionActivity(publications: ActivityPublication[]) {
  if (!publications.length) return;
  const { publishActivity } = await import("./activity-log.js");
  for (const publication of publications) publishActivity(publication);
}

/** An exhausted report is never dropped silently: tell the person in the chat, once per delivery.
 * Runs inside the transaction that commits the exhaustion, under its audience locks. */
async function insertChatCompletionExhaustedNotice(tx: Connection, deliveryId: string): Promise<ActivityPublication[]> {
  const row = await loadAudience(tx, deliveryId);
  if (!row || !audienceCurrent(row)) return [];
  const { issueService } = await import("./issues.js");
  const { logActivity } = await import("./activity-log.js");
  const publications: ActivityPublication[] = [];
  const key = chatCompletionExhaustedNoticeKey(deliveryId);
  const label = row.task.identifier
    ? `[${row.task.identifier}](/issues/${row.task.identifier})`
    : "the completed task";
  const body = `The completion report for ${label} was not delivered after five attempts. Open the task to read the result.`;
  const [existing] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, row.handoff.companyId), eq(issueComments.issueId, row.handoff.conversationId),
    eq(issueComments.authorType, "system"), eq(issueComments.clientRequestId, key),
    isNull(issueComments.deletedAt))).limit(1);
  if (existing) return publications;
  const notice = await issueService(tx as unknown as Db).addComment(row.handoff.conversationId, body, {}, {
    authorType: "system",
    clientRequestId: key,
    presentation: {
      ...systemNoticePresentation({ tone: "warning", title: "Completion report not delivered" }),
      detailsDefaultOpen: true,
    },
  }, tx);
  await logActivity(tx as unknown as Db, {
    companyId: row.handoff.companyId, actorType: "system", actorId: "chat_completion_delivery",
    action: "issue.comment_added", entityType: "issue", entityId: row.handoff.conversationId,
    details: { commentId: notice.id, source: "chat_completion_exhausted", taskId: row.task.id },
  }, publications);
  return publications;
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
  contextSnapshot: Record<string, unknown>;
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
        inArray(deliveries.status, [...pending]), notParked(),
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

/** Called under the comment transaction, before insertion. An event can publish only once. */
export async function existingChatCompletionReply(tx: Connection, runId: string, issueId: string) {
  const [run] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  if (!run || ids(run).length === 0) return null;
  const rows = await tx.select().from(deliveries).where(and(eq(deliveries.companyId, run.companyId), inArray(deliveries.id, ids(run))));
  // Global lock order: conversation issue first, then handoff task issue, then delivery row.
  await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, run.companyId))).for("update");
  for (const delivery of rows) {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, delivery.taskId), eq(issues.companyId, run.companyId))).for("update");
    const row = await loadAudience(tx, delivery.id);
    if (!row || row.source?.id !== issueId || row.handoff.agentId !== run.agentId || !current(row)) throw new Error("chat_completion_superseded");
    if (row.delivery.responseCommentId) {
      const [comment] = await tx.select().from(issueComments).where(and(eq(issueComments.id, row.delivery.responseCommentId), eq(issueComments.issueId, issueId)));
      if (comment) return comment;
    }
    if (row.delivery.status !== "queued" || row.delivery.targetRunId !== runId) throw new Error("chat_completion_superseded");
  }
  if (rows.length !== ids(run).length) throw new Error("chat_completion_superseded");
  return null;
}
/** The opening reply owns only the frozen input; later steering requires explicit attribution. */
export async function acknowledgeChatCompletionReply(tx: Connection, runId: string, commentId: string, answers?: string[]) {
  let reported = answers;
  if (!reported) {
    const [run] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    reported = run ? ids(run) : [];
  }
  if (!reported.length) return;
  await tx.update(deliveries).set({ status: "delivered", responseCommentId: commentId, error: null })
    .where(and(eq(deliveries.targetRunId, runId), eq(deliveries.status, "queued"),
      inArray(sql<string>`${deliveries.id}::text`, reported)));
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
    if (claimed.error === PARKED_AFTER_CANCEL) {
      await expireParkedDelivery(db, id);
      return;
    }
    const key = completionWakeKey(id, claimed.attempts, claimed.cancelRequeues);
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
        const outcome = await db.transaction(async tx => {
          const audience = await lockDeliveryAudience(tx, id);
          if (!audience || audience.task.status !== "done") return { advanced: false, requeue: false, exhausted: false, publications: [] as ActivityPublication[] };
          const sameClaim = and(eq(deliveries.id, id), eq(deliveries.companyId, claimed.companyId),
            inArray(deliveries.status, [...pending]), eq(deliveries.statusVersion, claimed.statusVersion),
            eq(deliveries.attempts, claimed.attempts),
            eq(deliveries.cancelRequeues, claimed.cancelRequeues),
            eq(deliveries.nextAttemptAt, claimed.nextAttemptAt),
            claimed.targetRunId ? eq(deliveries.targetRunId, claimed.targetRunId) : isNull(deliveries.targetRunId));
          const [latest] = await tx.select({ id: deliveries.id }).from(deliveries).where(sameClaim).for("update");
          if (!latest) return { advanced: false, requeue: false, exhausted: false, publications: [] as ActivityPublication[] };
          const [latestRun] = await tx.select().from(heartbeatRuns).where(and(
            eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, claimed.companyId)));
          if (latestRun && isNonAgentCancelledRun(latestRun)) {
            const cancelRequeues = claimed.cancelRequeues + 1;
            const parked = cancelRequeues >= MAX_CANCEL_REQUEUES;
            const updated = await tx.update(deliveries).set({
              status: "pending", targetRunId: null, attempts: claimed.attempts, cancelRequeues,
              nextAttemptAt: parked ? new Date(Date.now() + PARK_AFTER_CANCELS_MS) : new Date(),
              error: parked ? PARKED_AFTER_CANCEL : null,
            }).where(sameClaim).returning({ id: deliveries.id });
            if (updated.length && !parked) await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatCompletion);
            return { advanced: updated.length > 0, requeue: updated.length > 0 && !parked, exhausted: false, publications: [] as ActivityPublication[] };
          }
          await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatCompletion);
          const exhausted = claimed.attempts + 1 >= MAX_ATTEMPTS;
          if (exhausted) {
            if (!audienceCurrent(audience)) {
              const superseded = await tx.update(deliveries).set({ status: "superseded", targetRunId: null })
                .where(sameClaim).returning({ id: deliveries.id });
              return { advanced: superseded.length > 0, requeue: false, exhausted: false, publications: [] as ActivityPublication[] };
            }
            if (await deliverByEarlierReply(tx, audience, null)) {
              return { advanced: true, requeue: false, exhausted: false, publications: [] as ActivityPublication[] };
            }
          }
          const updated = await tx.update(deliveries).set({
            status: exhausted ? "exhausted" : "pending",
            attempts: claimed.attempts + 1, targetRunId: null, nextAttemptAt: new Date(),
            error: run?.error ?? "Completion turn ended without a reply",
          }).where(sameClaim).returning({ id: deliveries.id });
          const publications = updated.length && exhausted ? await insertChatCompletionExhaustedNotice(tx, id) : [];
          return { advanced: updated.length > 0, requeue: updated.length > 0 && !exhausted, exhausted: updated.length > 0 && exhausted, publications };
        });
        await publishChatCompletionActivity(outcome.publications);
        if (outcome.requeue) await deliver(id);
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
        // Terminal receipts must advance the key; reusing them collides forever.
        const dailyCap = wakes.some(w => w.reason?.startsWith("heartbeat.daily_"));
        const next = new Date(Date.now() + LEASE_MS);
        if (dailyCap) next.setUTCHours(24, 0, 0, 0);
        const exhausted = !dailyCap && claimed.attempts + 1 >= MAX_ATTEMPTS;
        const publications = await db.transaction(async tx => {
          const audience = await lockDeliveryAudience(tx, id);
          const [latest] = await tx.select({ id: deliveries.id }).from(deliveries)
            .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending]))).for("update");
          if (!latest) return [];
          if (!audience || !audienceCurrent(audience)) {
            await tx.update(deliveries).set({ status: "superseded", targetRunId: null })
              .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending])));
            return [];
          }
          if (exhausted && await deliverByEarlierReply(tx, audience, null)) return [];
          const updated = await tx.update(deliveries).set({ attempts: claimed.attempts + 1, targetRunId: null,
            status: exhausted ? "exhausted" : "pending",
            nextAttemptAt: next, error: wakes[0].reason ?? "Completion wake did not start" })
            .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending])))
            .returning({ id: deliveries.id });
          return updated.length && exhausted ? insertChatCompletionExhaustedNotice(tx, id) : [];
        });
        await publishChatCompletionActivity(publications);
        return;
      }
      // One undispatched head per conversation. Its turn absorbs the remaining
      // events at admission; events arriving after admission need a later turn.
      const siblings = await db.select({ delivery: deliveries, run: heartbeatRuns }).from(deliveries)
        .innerJoin(handoffs, eq(handoffs.taskId, deliveries.taskId))
        .leftJoin(heartbeatRuns, eq(heartbeatRuns.id, deliveries.targetRunId))
        .where(and(eq(deliveries.companyId, claimed.companyId), eq(handoffs.conversationId, row.handoff.conversationId),
          eq(handoffs.sessionGeneration, row.handoff.sessionGeneration), inArray(deliveries.status, [...pending]), notParked()))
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
      const exhausted = receipts.length === 0 && claimed.attempts + 1 >= MAX_ATTEMPTS;
      let publications: ActivityPublication[] = [];
      try {
        publications = await db.transaction(async tx => {
          const audience = await lockDeliveryAudience(tx, id);
          const [latest] = await tx.select({ id: deliveries.id }).from(deliveries)
            .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending]))).for("update");
          if (!latest) return [];
          if (!audience || !audienceCurrent(audience)) {
            await tx.update(deliveries).set({ status: "superseded", targetRunId: null })
              .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending])));
            return [];
          }
          if (exhausted && await deliverByEarlierReply(tx, audience, null)) return [];
          const updated = await tx.update(deliveries).set({ error: error instanceof Error ? error.message : String(error),
            ...(receipts.length ? {} : { attempts: claimed.attempts + 1,
              status: exhausted ? "exhausted" as const : "pending" as const }) })
            .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending])))
            .returning({ id: deliveries.id });
          return updated.length && exhausted ? insertChatCompletionExhaustedNotice(tx, id) : [];
        });
      } catch (transactionError) {
        // Exhaustion and its notice commit together. If that transaction cannot
        // commit, keep the report pending instead of losing it or marking it spent.
        logger.warn({ err: transactionError, deliveryId: id }, "chat completion error transaction failed; keeping report pending");
        await db.update(deliveries).set({ error: error instanceof Error ? error.message : String(error),
          ...(receipts.length ? {} : { attempts: claimed.attempts + 1, status: "pending" as const }) })
          .where(and(eq(deliveries.id, id), inArray(deliveries.status, [...pending])));
      }
      await publishChatCompletionActivity(publications);
    }
  }
  async function sweepPending(scope?: { companyId: string; taskId: string }) {
    const now = new Date();
    const scopeFilter = scope ? [eq(deliveries.companyId, scope.companyId), eq(deliveries.taskId, scope.taskId)] : [];
    // A parked report is never eligible for a new wake. Past its deadline it is exhausted instead.
    const expired = await db.select({ id: deliveries.id }).from(deliveries)
      .where(and(inArray(deliveries.status, [...pending]), eq(deliveries.error, PARKED_AFTER_CANCEL),
        isNull(deliveries.targetRunId), lte(deliveries.nextAttemptAt, now), ...scopeFilter))
      .orderBy(asc(deliveries.nextAttemptAt)).limit(100);
    for (const row of expired) await expireParkedDelivery(db, row.id);
    const due = await db.select({ id: deliveries.id }).from(deliveries)
      .where(and(inArray(deliveries.status, [...pending]), notParked(), lte(deliveries.nextAttemptAt, new Date()),
        ...scopeFilter))
      .orderBy(asc(deliveries.nextAttemptAt)).limit(100);
    for (const row of due) await deliver(row.id);
  }
  let parkedDeadline: number | null = null;
  async function hasPending() {
    const now = Date.now();
    const [parked] = await db.select({ at: deliveries.nextAttemptAt }).from(deliveries)
      .where(and(inArray(deliveries.status, [...pending]), eq(deliveries.error, PARKED_AFTER_CANCEL),
        isNull(deliveries.targetRunId)))
      .orderBy(asc(deliveries.nextAttemptAt)).limit(1);
    // An overdue parked report just failed its notice write: back off before
    // expiry tries again. A future park keeps its exact deadline.
    parkedDeadline = parked ? (parked.at.getTime() <= now ? now + LEASE_MS : parked.at.getTime()) : null;
    return (await db.select({ id: deliveries.id }).from(deliveries)
      .where(and(inArray(deliveries.status, [...pending]), notParked(),
        lte(deliveries.nextAttemptAt, new Date(now)))).limit(1)).length > 0;
  }
  const nextRunAt = () => parkedDeadline;
  return { deliver, sweepPending, hasPending, nextRunAt };
}
