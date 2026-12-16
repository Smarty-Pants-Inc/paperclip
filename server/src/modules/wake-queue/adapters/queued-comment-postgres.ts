import { notifyStrandedAgentStatus } from "../../../services/live-run-recovery-notifications.js";
import { assertAgentInteraction } from "../../../services/agent-interaction-policy.js";
import { crossProcessWorkEnabled } from "../../../services/cross-process-work.js";
import { nativeSteeringReserved } from "../../../services/native-runtime/native-steering-delivery.js";
import { notifyExecutionRunWork } from "../../../services/execution-control-notifications.js";
import { notifyStatusCardIssueChange } from "../../../services/status-card-notifications.js";
import { notifyExternalAgentSettlement } from "../../external-agents/index.js";
import { notifyNativeStatusReassessment } from "../../../services/native-status-reassessment-notifications.js";
import { notifyUnsafeWorkspaceExportRecovery } from "../../../services/unsafe-workspace-export-notifications.js";
import { notifyCancelledWorkspacePreservation } from "../../../services/cancelled-workspace-preservation-notifications.js";
import { notifyInstructionCollection } from "../../../services/instruction-collection-notifications.js";
import { notifyChatInboundWakeNotices } from "../../../services/chat-inbound-wake-notice-notifications.js";
import { notifyChatRunMilestones } from "../../../services/chat-run-milestone-notifications.js";
import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { isConversationReset } from "../../../services/agent-conversations.js";
import type { Db } from "@paperclipai/db";
import { agentWakeupRequests, agents, connectionIntentDeliveries, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import type { IssueComment, IssueQueuedCommentQueue } from "@paperclipai/shared";
import {
  buildQueuedCommentQueueSnapshot,
  decideQueuedCommentQueueSteering,
  queuedCommentIdsFromWakePayload,
  withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload,
} from "../../../services/issue-queued-comment-queue.js";
import { ownWorkRunContextFromWakePayload, queuedCommentIdsFromRunContext } from "../../../lib/queued-comment-context.js";
import { logActivity as persistActivityLogRow, type ActivityPublication } from "../../../services/activity-log.js";
import { decideQueuedCommentReorder, decideQueuedCommentWakeLookup } from "../domain/policy.js";
import { WAKE_DISPATCH_SLOT } from "../dispatch-order.js";
import { isChatDispatchRevision, lockChatDispatchGroup } from "./chat-dispatch-group.js";
import { markAutomaticHolds, readBoardQueuedComments } from "./queued-comment-board-postgres.js";
import { queuedInteractionEntry, queuedInteractionId, readQueuedInteractionResponse } from "../../../services/queued-interaction-response.js";
import { firstTurnClaimedCommentIds, firstTurnQueuedCommentIds, firstTurnWakeColumns } from "../../../services/native-runtime/first-turn-queued-input.js";
import { parseObject, readNonEmptyString } from "../domain/values.js";
import { QueuedCommentMutationError, type ReorderQueuedCommentsInput, type ReorderQueuedCommentsResult } from "../application/queued-comment-use-cases.js";
import type {
  LockedQueuedCommentState,
  QueuedCommentActor,
  QueuedCommentActivityLogInput,
  QueuedCommentActivityPublication,
  QueuedCommentIssueContext,
  QueuedCommentIssueLockWriter,
  QueuedCommentQueueTransaction,
  QueuedCommentRunRow,
  QueuedCommentWakeRow,
} from "../application/queued-comment-ports.js";

type WakeRow = typeof agentWakeupRequests.$inferSelect;
type RunRow = typeof heartbeatRuns.$inferSelect;

function toWakeRow(row: WakeRow): QueuedCommentWakeRow {
  return { id: row.id, agentId: row.agentId, status: row.status, runId: row.runId, payload: parseObject(row.payload) };
}

function toRunRow(row: Pick<RunRow, "id" | "status" | "runtimeMode" | "runtimeModeResolvedAt" | "runnerProfileJson" | "contextSnapshot">
  & Partial<Pick<RunRow, "activeIdentityContextId">>): QueuedCommentRunRow {
  return { id: row.id, status: row.status, runtimeMode: row.runtimeMode,
    runtimeModeResolvedAt: row.runtimeModeResolvedAt, runnerProfileJson: row.runnerProfileJson,
    contextSnapshot: parseObject(row.contextSnapshot), activeIdentityContextId: row.activeIdentityContextId ?? null };
}

function withoutCommentId(value: unknown, commentId: string): Record<string, unknown> {
  const next = { ...parseObject(value) };
  if (Array.isArray(next.wakeCommentIds)) next.wakeCommentIds = next.wakeCommentIds.filter((id) => id !== commentId);
  for (const key of ["wakeCommentId", "commentId"]) if (next[key] === commentId) delete next[key];
  return next;
}

export type QueuedCommentQueuePostgresAdapterDeps = {
  /** `issueReferenceService(db).syncComment`; runs on the module's own transaction. */
  syncCommentReferences(commentId: string, tx: Db): Promise<void>;
  /** `issueReferenceService(db).deleteCommentSource`; runs on the module's own transaction. */
  deleteCommentReferenceSource(commentId: string, tx: Db): Promise<void>;
  /** `externalObjectService(db, opts).syncCommentSafely`; runs on the module's own transaction. */
  syncCommentExternalObjectsSafely(commentId: string, tx: Db): Promise<void>;
};

function buildTransaction(tx: Db, companyId: string, issueId: string, deps: QueuedCommentQueuePostgresAdapterDeps, wakeAgentId: string, actor: QueuedCommentActor): QueuedCommentQueueTransaction {
  // Messages the active run took into its first turn leave the visible queue
  // but stay on the wake until that turn is accepted, so a run that fails
  // before then still leaves them queued. Queue edits keep them.
  let heldByFirstTurn: string[] = [];
  return {
    async updateCommentBody({ issueId, commentId, body, updatedAt }) {
      const [existing] = await tx.select({ body: issueComments.body, chatDeliveryIntent: issueComments.chatDeliveryIntent }).from(issueComments).where(and(
        eq(issueComments.id, commentId), eq(issueComments.issueId, issueId), eq(issueComments.companyId, companyId)));
      if (!existing) return false;
      await assertAgentInteraction(tx, { companyId, actorAgentId: actor.actorType === "agent" ? actor.actorId : null,
        operation: "comment", issueId, texts: body === existing.body ? [] : [body], lock: true });
      await notifyStatusCardIssueChange(tx, companyId);
      if (!isConversationReset(existing.body) && isConversationReset(body)) {
        // An edit creating a reset boundary must not leave any previously
        // permuted wake on the wrong side of its original chronology.
        await tx.update(agentWakeupRequests)
          .set({ payload: sql`${agentWakeupRequests.payload} - ${WAKE_DISPATCH_SLOT}::text`, updatedAt })
          .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, wakeAgentId),
            eq(agentWakeupRequests.status, "deferred_issue_execution"),
            sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
            sql`${agentWakeupRequests.payload} ? ${WAKE_DISPATCH_SLOT}::text`));
      }
      const chatDeliveryIntent = existing.chatDeliveryIntent?.mode === "interrupt" && existing.chatDeliveryIntent.state === "pending"
        ? { ...existing.chatDeliveryIntent, state: "withdrawn" as const }
        : existing.chatDeliveryIntent;
      // A save that leaves the text as it was is not an edit: the comment keeps its revision, so nothing
      // treats it as input that arrived now.
      const textChanged = body !== existing.body;
      const updated = await tx
        .update(issueComments)
        .set({ body, chatDeliveryIntent, ...(textChanged ? { updatedAt } : {}) })
        .where(and(eq(issueComments.id, commentId), eq(issueComments.issueId, issueId), eq(issueComments.companyId, companyId)))
        .returning({ id: issueComments.id })
        .then((rows) => rows[0] ?? null);
      return updated !== null;
    },

    async touchIssueUpdatedAt({ issueId, updatedAt }) {
      await notifyStatusCardIssueChange(tx, companyId);
      await tx.update(issues).set({ updatedAt }).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
    },

    async updateWakeQueuedCommentIds({ wakeId, payload, ids, updatedAt }) {
      const kept = [...heldByFirstTurn.filter((id) => !ids.includes(id)), ...ids];
      const row = await tx
        .update(agentWakeupRequests)
        .set({ payload: withQueuedCommentIdsInWakePayload(payload, kept), updatedAt })
        .where(and(eq(agentWakeupRequests.id, wakeId), eq(agentWakeupRequests.companyId, companyId)))
        .returning()
        .then((rows) => rows[0]);
      return toWakeRow(row);
    },

    async updateQueueRunCommentIds({ queueRunId, contextSnapshot, ids, updatedAt, resetResponsibleUser }) {
      await notifyChatRunMilestones(tx, { companyId, issueId });
      const row = await tx
        .update(heartbeatRuns)
        .set({ contextSnapshot: withQueuedCommentIdsInRunContext(contextSnapshot, ids), updatedAt,
          ...(resetResponsibleUser ? { responsibleUserId: null } : {}) })
        .where(and(eq(heartbeatRuns.id, queueRunId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued")))
        .returning()
        .then((rows) => rows[0] ?? null);
      return row ? toRunRow(row) : null;
    },

    async removeCommentFromRunReceipts({ queueRunId, commentId, updatedAt }) {
      const receipts = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.runId, queueRunId), eq(agentWakeupRequests.status, "coalesced"))).for("update");
      for (const receipt of receipts) {
        const payload = parseObject(receipt.payload);
        const next = withoutCommentId(payload, commentId);
        if ("_paperclipWakeContext" in payload) next._paperclipWakeContext = withoutCommentId(payload._paperclipWakeContext, commentId);
        if (JSON.stringify(next) === JSON.stringify(payload)) continue;
        await tx.update(agentWakeupRequests).set({ payload: next, updatedAt })
          .where(and(eq(agentWakeupRequests.id, receipt.id), eq(agentWakeupRequests.companyId, companyId)));
      }
    },

    async deleteComment({ issueId, commentId }) {
      await notifyChatRunMilestones(tx, { companyId, issueId });
      const row = await tx
        .delete(issueComments)
        .where(and(eq(issueComments.id, commentId), eq(issueComments.issueId, issueId), eq(issueComments.companyId, companyId)))
        .returning()
        .then((rows) => rows[0] ?? null);
      return row ? (row as IssueComment) : null;
    },

    async settleSavedResponseDelivery({ interactionId, now }) {
      await tx.update(connectionIntentDeliveries).set({ deliveredAt: now }).where(and(
        eq(connectionIntentDeliveries.interactionId, interactionId),
        eq(connectionIntentDeliveries.companyId, companyId), isNull(connectionIntentDeliveries.deliveredAt)));
    },

    async cancelWake({ wakeId, reason, now }) {
      if (heldByFirstTurn.length > 0) {
        const [held] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
          .where(and(eq(agentWakeupRequests.id, wakeId), eq(agentWakeupRequests.companyId, companyId)));
        if (held) {
          await tx.update(agentWakeupRequests)
            .set({ payload: withQueuedCommentIdsInWakePayload(held.payload, heldByFirstTurn), updatedAt: now })
            .where(and(eq(agentWakeupRequests.id, wakeId), eq(agentWakeupRequests.companyId, companyId)));
          return;
        }
      }
      await notifyStrandedAgentStatus(tx, { companyId, agentId: wakeAgentId });
      await notifyChatInboundWakeNotices(tx, { companyId, issueId });
      await tx
        .update(agentWakeupRequests)
        .set({ status: "cancelled", finishedAt: now, error: reason, updatedAt: now })
        .where(and(eq(agentWakeupRequests.id, wakeId), eq(agentWakeupRequests.companyId, companyId)));
    },

    async cancelQueueRun({ queueRunId, reason, now }) {
      await notifyExecutionRunWork(tx, { companyId, runId: queueRunId });
      await notifyUnsafeWorkspaceExportRecovery(tx, { companyId, issueId });
      await notifyInstructionCollection(tx, { companyId, runId: queueRunId });
      await notifyExternalAgentSettlement(tx, { companyId, runId: queueRunId });
      await notifyCancelledWorkspacePreservation(tx, { companyId, runId: queueRunId });
      await notifyChatRunMilestones(tx, { companyId, issueId });
      const row = await tx
        .update(heartbeatRuns)
        .set({ status: "cancelled", finishedAt: now, error: reason, errorCode: "queued_comment_discarded", updatedAt: now })
        .where(and(eq(heartbeatRuns.id, queueRunId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued")))
        .returning({ id: heartbeatRuns.id })
        .then((rows) => rows[0] ?? null);
      return row ? { id: row.id } : null;
    },

    async clearExecutionLockAndTouchIssue({ issueId, executionRunId, updatedAt }) {
      await notifyNativeStatusReassessment(tx, { companyId, issueId });
      await notifyUnsafeWorkspaceExportRecovery(tx, { companyId, issueId });
      await tx
        .update(issues)
        .set({ executionRunId: null, executionAgentNameKey: null, executionLockedAt: null, updatedAt })
        .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId), eq(issues.executionRunId, executionRunId)));
    },

    async buildQueueSnapshot({ issue, actor, wake, state, queueRun, activeRun }): Promise<IssueQueuedCommentQueue> {
      const response = wake && queuedInteractionId(wake.payload)
        ? await readQueuedInteractionResponse(tx, companyId, issue.id, wake.payload)
        : null;
      const wakeCommentIds = queuedCommentIdsFromWakePayload(wake?.payload ?? null);
      const claimed = state === "deferred" ? firstTurnClaimedCommentIds(activeRun) : new Set<string>();
      if (wake) heldByFirstTurn = wakeCommentIds.filter((id) => claimed.has(id));
      const commentIds = wakeCommentIds.filter((id) => !claimed.has(id));
      const rows =
        commentIds.length > 0
          ? await tx
              .select()
              .from(issueComments)
              .where(
                and(
                  eq(issueComments.companyId, companyId),
                  eq(issueComments.issueId, issue.id),
                  inArray(issueComments.id, commentIds),
                ),
              )
          : [];
      const byId = new Map(rows.map((row) => [row.id, row]));
      const receiptEntry = response ? queuedInteractionEntry(response, actor) : null;
      const comments: Array<IssueComment | (typeof rows)[number]> = wake && queuedInteractionId(wake.payload)
        ? receiptEntry ? [receiptEntry.comment] : []
        : commentIds.flatMap((id) => {
            const row = byId.get(id);
            return row && !row.deletedAt ? [row] : [];
          });

      const assignedAgent = issue.assigneeAgentId
        ? await tx
            .select({ adapterType: agents.adapterType })
            .from(agents)
            .where(and(eq(agents.id, issue.assigneeAgentId), eq(agents.companyId, companyId)))
            .limit(1)
            .then((agentRows) => agentRows[0] ?? null)
        : null;

      // A queue mutation never delivers same-turn steering itself, so this
      // adapter never probes the live runner: it answers
      // "temporarily_unavailable" wherever the shared rule says a caller
      // may probe. Only the read path probes the live provider.
      const steering = decideQueuedCommentQueueSteering({
        state,
        queueRunRuntimeMode: queueRun?.runtimeMode ?? null,
        activeRun,
        assignedAgentAdapterType: assignedAgent?.adapterType ?? null,
        queuedCommentCount: comments.length,
      });
      const steeringDisposition: IssueQueuedCommentQueue["steeringDisposition"] =
        steering.kind === "probe" ? "temporarily_unavailable" : steering.kind;

      const queue = buildQueuedCommentQueueSnapshot({
        issueId: issue.id,
        queueId: wake?.id ?? null,
        state,
        activeRunId: activeRun?.id ?? null,
        protocol: steering.protocol,
        steeringDisposition,
        comments,
        actorType: actor.actorType,
        actorId: actor.actorId,
      });
      if (wake && queuedInteractionId(wake.payload)) {
        queue.entries = receiptEntry ? [receiptEntry] : [];
        return queue;
      }
      // Same view as the read path: what the starting run's first turn takes is sent.
      const firstTurnWake = wake && state === "deferred" && activeRun?.status === "running" && wakeCommentIds.length > 0
        ? await tx.select(firstTurnWakeColumns).from(agentWakeupRequests)
            .where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, companyId)))
            .limit(1).then((wakeRows) => wakeRows[0] ?? null)
        : null;
      const firstTurnCommentIds = wake && firstTurnWake && activeRun
        ? await firstTurnQueuedCommentIds(tx, { companyId, issueId: issue.id, runId: activeRun.id,
            wake: { ...firstTurnWake, status: wake.status, payload: wake.payload } })
        : [];
      if (firstTurnCommentIds.length > 0) queue.firstTurnCommentIds = firstTurnCommentIds;
      // An edited or discarded row keeps the same hold the read path shows.
      if (state === "deferred" && activeRun?.status === "running") await markAutomaticHolds(tx, issue, activeRun.id, wake ?? null, queue);
      return queue;
    },

    async syncCommentReferences(commentId) {
      await deps.syncCommentReferences(commentId, tx);
    },
    async deleteCommentReferenceSource(commentId) {
      await deps.deleteCommentReferenceSource(commentId, tx);
    },
    async syncCommentExternalObjectsSafely(commentId) {
      await deps.syncCommentExternalObjectsSafely(commentId, tx);
    },

    async logActivity(input: QueuedCommentActivityLogInput): Promise<QueuedCommentActivityPublication> {
      const publications: ActivityPublication[] = [];
      await persistActivityLogRow(
        tx,
        {
          companyId,
          actorType: input.actorType,
          actorId: input.actorId,
          agentId: input.agentId,
          runId: input.runId,
          agentApiKeyId: input.agentApiKeyId,
          action: input.action,
          entityType: "issue",
          entityId: input.entityId,
          details: input.details,
        },
        publications,
      );
      return publications[0];
    },
  };
}

export function createQueuedCommentIssueLockWriter(db: Db, deps: QueuedCommentQueuePostgresAdapterDeps): QueuedCommentIssueLockWriter {
  return {
    async withLockedQueue(input, fn) {
      return db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as Db;
        const companyId = input.issue.companyId;
        const issueScope = and(eq(issues.id, input.issue.id), eq(issues.companyId, companyId));

        const [chat] = isChatDispatchRevision(input.revision)
          ? await tx.select().from(issues).where(issueScope).for("update") : [];
        const group = chat && input.revision
          ? await lockChatDispatchGroup(tx, chat, { queueId: input.queueId, revision: input.revision }) : null;
        const member = group?.members.find(({ comment }) => comment.id === input.commentId);
        if (isChatDispatchRevision(input.revision) && !member) {
          throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
        }
        let binding: Pick<QueuedCommentIssueContext, "assigneeAgentId" | "executionRunId"> = chat ?? input.issue;
        if (!chat && crossProcessWorkEnabled()) {
          // Cross-process: the assignee and run bound to the issue now, under its lock.
          const [locked] = await tx.select({ assigneeAgentId: issues.assigneeAgentId, executionRunId: issues.executionRunId })
            .from(issues).where(issueScope).for("update");
          binding = locked ?? input.issue;
        } else if (!chat) await tx.select({ id: issues.id }).from(issues).where(issueScope).for("update");

        let wakeRow = member?.wake ?? await tx
          .select()
          .from(agentWakeupRequests)
          .where(
            and(
              eq(agentWakeupRequests.id, input.queueId),
              eq(agentWakeupRequests.companyId, companyId),
              binding.assigneeAgentId ? eq(agentWakeupRequests.agentId, binding.assigneeAgentId) : undefined,
            ),
          )
          .for("update")
          .limit(1)
          .then((rows) => rows[0] ?? null);

        // An assignment queued before its wake listed folded messages lists them now, under the wake and run locks.
        if (!member && wakeRow?.status === "queued" && wakeRow.runId && !queuedCommentIdsFromWakePayload(wakeRow.payload).length
          && ownWorkRunContextFromWakePayload(wakeRow.payload)) {
          const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, wakeRow.runId),
            eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.wakeupRequestId, wakeRow.id), eq(heartbeatRuns.status, "queued")))
            .for("update").limit(1);
          const ids = queuedCommentIdsFromRunContext(run?.contextSnapshot);
          if (ids.length) wakeRow = (await tx.update(agentWakeupRequests).set({ updatedAt: new Date(),
            payload: withQueuedCommentIdsInWakePayload(wakeRow.payload, ids, { preserveSource: true }) })
            .where(eq(agentWakeupRequests.id, wakeRow.id)).returning())[0] ?? wakeRow;
        }
        const wakePayload = parseObject(wakeRow?.payload);
        const lookup = decideQueuedCommentWakeLookup({
          wakePresent: wakeRow !== null,
          wakeIssueIdMatches: readNonEmptyString(wakePayload.issueId) === input.issue.id,
          hasQueuedCommentIds: queuedCommentIdsFromWakePayload(wakeRow?.payload ?? null).length > 0
            || Boolean(queuedInteractionId(wakeRow?.payload ?? null)),
          wakeStatus: wakeRow?.status ?? null,
          wakeHasRunId: Boolean(wakeRow?.runId),
        });

        if (lookup.kind === "not_pending") {
          throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
        }
        if (lookup.kind === "already_dispatching") {
          throw new QueuedCommentMutationError("queued_comment_already_dispatching", "The queued message is already being dispatched");
        }

        // Unreachable: `decideQueuedCommentWakeLookup` only returns "deferred" or "check_queue_run" when the wake row is present.
        if (!wakeRow) throw new Error("wake-queue: queued-comment lookup resolved without a wake row");

        let state: "deferred" | "queued";
        let queueRunRow: RunRow | null = null;

        if (lookup.kind === "deferred") {
          state = "deferred";
        } else {
          // check_queue_run: `wakeHasRunId` was true for this branch to have been reached.
          queueRunRow = await tx
            .select()
            .from(heartbeatRuns)
            .where(
              and(
                eq(heartbeatRuns.id, wakeRow.runId!),
                eq(heartbeatRuns.companyId, companyId),
                eq(heartbeatRuns.agentId, wakeRow.agentId),
                eq(heartbeatRuns.wakeupRequestId, wakeRow.id),
              ),
            )
            .for("update")
            .limit(1)
            .then((rows) => rows[0] ?? null);
          if (!queueRunRow || queueRunRow.status !== "queued") {
            throw new QueuedCommentMutationError(
              "queued_comment_already_dispatching",
              "The queued message is already being dispatched",
            );
          }
          state = "queued";
        }

        const activeRunId = state === "deferred" ? binding.executionRunId : null;
        const activeRunRow = group ? group.activeRun : activeRunId
          ? await tx
              .select()
              .from(heartbeatRuns)
              .where(and(eq(heartbeatRuns.id, activeRunId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "running")))
              .for("update")
              .limit(1)
              .then((rows) => rows[0] ?? null)
          : null;

        if (input.commentId && nativeSteeringReserved(activeRunRow?.resultJson, wakeRow.id, input.commentId, wakeRow.payload)) {
          throw new QueuedCommentMutationError("queued_comment_already_dispatching", "The queued message is already being dispatched");
        }
        const transaction = buildTransaction(tx, companyId, input.issue.id, deps, wakeRow.agentId, input.actor);
        const wake = toWakeRow(wakeRow);
        const queueRun = queueRunRow ? toRunRow(queueRunRow) : null;
        const activeRun = activeRunRow ? toRunRow(activeRunRow) : null;

        const queue = await transaction.buildQueueSnapshot({
          issue: input.issue,
          actor: input.actor,
          wake,
          state,
          queueRun,
          activeRun,
        });

        const locked: LockedQueuedCommentState = { wake, state, queueRun, activeRun, queue,
          savedResponse: Boolean(queuedInteractionId(wakeRow.payload)) };
        await assertAgentInteraction(tx, { companyId, actorAgentId: input.actor.actorType === "agent" ? input.actor.actorId : null,
          operation: "comment", issueId: input.issue.id, lock: true });
        if (group && chat) {
          // Edit and discard act on one receipt. Only the returned board
          // projection is aggregate; no side effect sees another wake's IDs.
          Object.assign(queue, { queueId: group.queueId, revision: group.revision });
          transaction.buildQueueSnapshot = () => readBoardQueuedComments({ executor: tx, issue: chat,
            activeRun: group.activeRun, actor: input.actor, steeringDisposition: "temporarily_unavailable" });
        }
        return fn(locked, transaction);
      });
    },
  };
}

export async function reorderChatDispatchGroup(db: Db, deps: QueuedCommentQueuePostgresAdapterDeps,
  input: ReorderQueuedCommentsInput): Promise<ReorderQueuedCommentsResult> {
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    const { id, companyId } = input.issue;
    const [issue] = await tx.select().from(issues).where(and(eq(issues.id, id), eq(issues.companyId, companyId))).for("update");
    if (!issue) throw new QueuedCommentMutationError("queued_comment_issue_not_found", "Issue not found");
    const group = await lockChatDispatchGroup(tx, issue, input);
    const currentIds = group.members.map(({ comment }) => comment.id);
    if (decideQueuedCommentReorder({ currentIds, orderedIds: input.orderedCommentIds }).kind === "mismatch") {
      throw new QueuedCommentMutationError("queued_comment_order_mismatch", "The queued message order does not match the current queue");
    }
    await assertAgentInteraction(tx, { companyId, actorAgentId: input.actor.actorType === "agent" ? input.actor.actorId : null,
      operation: "comment", issueId: id, lock: true });
    const byComment = new Map(group.members.map(member => [member.comment.id, member]));
    const reordered = input.orderedCommentIds.flatMap((commentId, i) => {
      const { wake, slot } = byComment.get(commentId)!;
      return slot === group.members[i].slot ? [] : [{ id: wake.id, slot: group.members[i].slot }];
    });
    if (reordered.length) {
      const slots = sql.join(reordered.map(({ id, slot }) => sql`when ${id}::uuid then ${slot}::jsonb`), sql` `);
      await tx.update(agentWakeupRequests).set({ updatedAt: input.now, payload: sql`jsonb_set(${agentWakeupRequests.payload},
        array[${WAKE_DISPATCH_SLOT}]::text[], case ${agentWakeupRequests.id} ${slots} end)` })
        .where(and(eq(agentWakeupRequests.companyId, companyId), inArray(agentWakeupRequests.id, reordered.map(row => row.id))));
    }
    const queue = await readBoardQueuedComments({ executor: tx, issue, activeRun: group.activeRun,
      actor: input.actor, steeringDisposition: "temporarily_unavailable" });
    const activityPublication = await buildTransaction(tx, companyId, id, deps, group.members[0].wake.agentId, input.actor).logActivity({
      actorType: input.actor.actorType, actorId: input.actor.actorId, agentId: input.actor.agentId, runId: input.actor.runId,
      agentApiKeyId: input.actor.agentApiKeyId, action: "issue.queued_comments_reordered", entityId: id,
      details: { queueId: input.queueId, revision: queue.revision, orderedCommentIds: input.orderedCommentIds },
    });
    return { queue, activityPublication };
  });
}
