import type { IssueComment } from "@paperclipai/shared";
import {
  decideQueuedCommentActorOwnsEntry,
  decideQueuedCommentReorder,
} from "../domain/policy.js";
import { QUEUED_MESSAGE_DISCARD_REASON } from "../domain/values.js";
import { DEFERRED_WAKE_CONTEXT_KEY, ownWorkRunContextFromWakePayload, queuedCommentIdsFromRunContext } from "../../../lib/queued-comment-context.js";
import type {
  QueuedCommentActivityPublication,
  QueuedCommentActor,
  QueuedCommentIssueContext,
  QueuedCommentIssueLockWriter,
  LockedQueuedCommentState,
  QueuedCommentQueueSnapshot,
  QueuedCommentQueueTransaction,
  QueuedCommentRunRow,
  QueuedCommentSteeringPort,
  QueuedCommentSteeringTransaction,
  SteerQueuedCommentInput,
} from "./queued-comment-ports.js";

export type QueuedCommentMutationErrorCode =
  | "queued_comment_not_pending"
  | "queued_comment_already_dispatching"
  | "queued_comment_stale_queue"
  | "queued_comment_stale_target"
  | "queued_comment_issue_not_found"
  | "queued_response_requires_fresh_session"
  | "steering_unsupported"
  | "steering_temporarily_unavailable"
  | "queued_comment_revision_conflict"
  | "queued_comment_order_mismatch"
  | "chat_interrupt_intent_missing";

export class QueuedCommentMutationError extends Error {
  constructor(
    readonly code: QueuedCommentMutationErrorCode,
    message: string,
  ) {
    super(message);
    this.name = "QueuedCommentMutationError";
  }
}

/** The route maps this onto the `forbidden(...)` HTTP error it threw before this move, using `message` unchanged. */
export class QueuedCommentMutationForbiddenError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "QueuedCommentMutationForbiddenError";
  }
}

export function requireQueuedCommentMutationTarget(queue: QueuedCommentQueueSnapshot, queueId: string, revision: string): void {
  if (queue.queueId !== queueId) {
    throw new QueuedCommentMutationError("queued_comment_stale_queue", "The queued message targets a stale queue");
  }
  if (queue.revision !== revision) {
    throw new QueuedCommentMutationError("queued_comment_revision_conflict", "The queued messages changed in another session");
  }
}

export type SteerQueuedCommentResult = {
  queue: QueuedCommentQueueSnapshot;
  turnId: string | null;
  duplicate: boolean;
  pending?: true;
};

function steeringTargetMessage(
  queue: QueuedCommentQueueSnapshot,
  input: SteerQueuedCommentInput,
  matchesAdmittedMessage?: (message: string) => boolean,
) {
  if (!matchesAdmittedMessage) requireQueuedCommentMutationTarget(queue, input.queueId, input.revision);
  else if (queue.queueId !== input.queueId) {
    throw new QueuedCommentMutationError("queued_comment_stale_queue", "The queued message targets a stale queue");
  }
  if (queue.protocol !== "paperclip_runner_v1") {
    throw new QueuedCommentMutationError("steering_unsupported", "This runner does not support same-turn steering");
  }
  const entry = queue.entries.find((candidate) => candidate.comment.id === input.commentId);
  if (!entry) throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
  if (matchesAdmittedMessage && !matchesAdmittedMessage(entry.comment.body)) {
    throw new QueuedCommentMutationError("queued_comment_revision_conflict", "The queued message changed after steering was recorded");
  }
  if (entry.source?.requiresFreshSession) {
    throw new QueuedCommentMutationError("queued_response_requires_fresh_session",
      "This approval needs a fresh turn. Interrupt or wait for the current turn to finish.");
  }
  return entry.comment.body;
}

export async function readSteeringTarget(
  tx: Pick<QueuedCommentSteeringTransaction<never>, "readPendingQueue" | "assertDeliveryAllowed">,
  input: SteerQueuedCommentInput,
  matchesAdmittedMessage?: (message: string) => boolean,
) {
  const message = steeringTargetMessage(await tx.readPendingQueue(), input, matchesAdmittedMessage);
  await tx.assertDeliveryAllowed();
  return message;
}

export function createSteerQueuedComment<Identity>(steering: QueuedCommentSteeringPort<Identity>) {
  return async function steerQueuedComment(input: SteerQueuedCommentInput): Promise<SteerQueuedCommentResult> {
    const identity = await steering.reserveIdentity(input);
    let attempted = false;
    try {
      return await steering.withLockedTarget(input, async (tx) => {
        const prior = tx.previousAcknowledgement;
        if (prior.status === "acknowledged" && prior.queueId === input.queueId) {
          return { queue: await tx.readReplayQueue(), duplicate: true,
            turnId: typeof prior.turnId === "string" ? prior.turnId : null };
        }

        const queue = await tx.readPendingQueue();
        const message = steeringTargetMessage(queue, input);
        await tx.assertDeliveryAllowed();
        attempted = true;
        const { turnId } = await tx.deliver(message, identity);
        const remainingIds = queue.entries.map(({ comment }) => comment.id).filter((id) => id !== input.commentId);
        const updatedQueue = await tx.acceptAcknowledgement({ identity, turnId, remainingIds });
        if (!updatedQueue) {
          throw new QueuedCommentMutationError("queued_comment_stale_target", "The queued message targets a stopped run. Your message is still queued.");
        }
        return { queue: updatedQueue, turnId, duplicate: false };
      });
    } catch (error) {
      if (identity && !steering.isDeliveryUncertain(error, attempted)) await steering.rejectIdentity(identity);
      throw error;
    }
  };
}

async function updateQueueRunCommentIdsGuarded(
  tx: QueuedCommentQueueTransaction,
  input: { queueRun: QueuedCommentRunRow | null; ids: string[]; updatedAt: Date; resetResponsibleUser?: boolean },
): Promise<QueuedCommentRunRow | null> {
  if (!input.queueRun) return null;
  const updated = await tx.updateQueueRunCommentIds({
    queueRunId: input.queueRun.id,
    contextSnapshot: input.queueRun.contextSnapshot,
    ids: input.ids,
    updatedAt: input.updatedAt,
    resetResponsibleUser: input.resetResponsibleUser,
  });
  if (!updated) {
    throw new QueuedCommentMutationError("queued_comment_already_dispatching", "The queued message is already being dispatched");
  }
  return updated;
}

export type EditQueuedCommentInput = {
  issue: QueuedCommentIssueContext;
  actor: QueuedCommentActor;
  commentId: string;
  queueId: string;
  revision: string;
  body: string;
  now: Date;
};

export type EditQueuedCommentResult = {
  queue: QueuedCommentQueueSnapshot;
  activityPublication: QueuedCommentActivityPublication;
};

function requireEditableQueue(locked: Pick<LockedQueuedCommentState, "queue" | "savedResponse">) {
  if (locked.savedResponse || locked.queue.entries.some((entry) => entry.source?.kind === "interaction")) {
    throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
  }
}

export function createEditQueuedComment(deps: { issueLock: QueuedCommentIssueLockWriter }) {
  return async function editQueuedComment(input: EditQueuedCommentInput): Promise<EditQueuedCommentResult> {
    return deps.issueLock.withLockedQueue(
      input,
      async (locked, tx) => {
        requireQueuedCommentMutationTarget(locked.queue, input.queueId, input.revision);
        requireEditableQueue(locked);
        const entry = locked.queue.entries.find((candidate) => candidate.comment.id === input.commentId);
        if (!entry) {
          throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
        }
        if (!entry.canEdit) {
          throw new QueuedCommentMutationForbiddenError("Only the queued message author can edit it");
        }

        const updated = await tx.updateCommentBody({
          issueId: input.issue.id,
          commentId: input.commentId,
          body: input.body,
          updatedAt: input.now,
        });
        if (!updated) {
          throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
        }
        await tx.touchIssueUpdatedAt({ issueId: input.issue.id, updatedAt: input.now });
        await tx.syncCommentReferences(input.commentId);
        await tx.syncCommentExternalObjectsSafely(input.commentId);

        const ids = locked.queue.entries.map((candidate) => candidate.comment.id);
        const updatedQueueRun = await updateQueueRunCommentIdsGuarded(tx, {
          queueRun: locked.queueRun,
          ids,
          updatedAt: input.now,
        });

        const queue = await tx.buildQueueSnapshot({
          issue: input.issue,
          actor: input.actor,
          wake: locked.wake,
          state: locked.state,
          queueRun: updatedQueueRun ?? locked.queueRun,
          activeRun: locked.activeRun,
        });

        const activityPublication = await tx.logActivity({
          actorType: input.actor.actorType,
          actorId: input.actor.actorId,
          agentId: input.actor.agentId,
          runId: input.actor.runId,
          agentApiKeyId: input.actor.agentApiKeyId,
          action: "issue.queued_comment_edited",
          entityId: input.issue.id,
          details: {
            commentId: input.commentId,
            queueId: input.queueId,
            revision: queue.revision,
          },
        });

        return { queue, activityPublication };
      },
    );
  };
}

export type ReorderQueuedCommentsInput = {
  issue: QueuedCommentIssueContext;
  actor: QueuedCommentActor;
  queueId: string;
  revision: string;
  orderedCommentIds: string[];
  now: Date;
};

export type ReorderQueuedCommentsResult = {
  queue: QueuedCommentQueueSnapshot;
  activityPublication: QueuedCommentActivityPublication;
};

export function createReorderQueuedComments(deps: { issueLock: QueuedCommentIssueLockWriter }) {
  return async function reorderQueuedComments(input: ReorderQueuedCommentsInput): Promise<ReorderQueuedCommentsResult> {
    return deps.issueLock.withLockedQueue(
      { issue: input.issue, actor: input.actor, queueId: input.queueId },
      async (locked, tx) => {
        requireQueuedCommentMutationTarget(locked.queue, input.queueId, input.revision);
        requireEditableQueue(locked);

        const currentIds = locked.queue.entries.map((entry) => entry.comment.id);
        const reorderDecision = decideQueuedCommentReorder({ currentIds, orderedIds: input.orderedCommentIds });
        if (reorderDecision.kind === "mismatch") {
          throw new QueuedCommentMutationError(
            "queued_comment_order_mismatch",
            "The queued message order does not match the current queue",
          );
        }

        const updatedWake = await tx.updateWakeQueuedCommentIds({
          wakeId: locked.wake.id,
          payload: locked.wake.payload,
          ids: input.orderedCommentIds,
          updatedAt: input.now,
        });
        const updatedQueueRun = await updateQueueRunCommentIdsGuarded(tx, {
          queueRun: locked.queueRun,
          ids: input.orderedCommentIds,
          updatedAt: input.now,
        });

        const queue = await tx.buildQueueSnapshot({
          issue: input.issue,
          actor: input.actor,
          wake: updatedWake,
          state: locked.state,
          queueRun: updatedQueueRun ?? locked.queueRun,
          activeRun: locked.activeRun,
        });

        const activityPublication = await tx.logActivity({
          actorType: input.actor.actorType,
          actorId: input.actor.actorId,
          agentId: input.actor.agentId,
          runId: input.actor.runId,
          agentApiKeyId: input.actor.agentApiKeyId,
          action: "issue.queued_comments_reordered",
          entityId: input.issue.id,
          details: {
            queueId: input.queueId,
            revision: queue.revision,
            orderedCommentIds: input.orderedCommentIds,
          },
        });

        return { queue, activityPublication };
      },
    );
  };
}

export type DiscardQueuedCommentInput = {
  issue: QueuedCommentIssueContext;
  actor: QueuedCommentActor;
  commentId: string;
  queueId: string;
  /** Skipped entirely when omitted, matching the comment-delete route's cancellation call site, which does not carry a revision. */
  revision?: string;
  now: Date;
  /**
   * Set only by the queue-discard route. The comment-delete route's
   * cancellation call site omits this: it already logs its own
   * `issue.comment_cancelled` row outside this use case, and this flag
   * would otherwise double-log that same discard.
   */
  logActivity?: boolean;
};

export type DiscardQueuedCommentResult = {
  /** The full deleted comment row; the comment-delete route echoes it back as its own response body. */
  deleted: IssueComment;
  queue: QueuedCommentQueueSnapshot;
  /** Set only when the discard emptied the queue and cancelled a queued run; the caller emits telemetry for it after the transaction commits. */
  cancelledRun: { id: string } | null;
  /** Set only when `input.logActivity` was true; the caller publishes it once the transaction commits. */
  activityPublication: QueuedCommentActivityPublication | null;
};

export function createDiscardQueuedComment(deps: { issueLock: QueuedCommentIssueLockWriter }) {
  return async function discardQueuedComment(input: DiscardQueuedCommentInput): Promise<DiscardQueuedCommentResult> {
    return deps.issueLock.withLockedQueue(
      input,
      async (locked, tx) => {
        if (input.revision !== undefined) {
          requireQueuedCommentMutationTarget(locked.queue, input.queueId, input.revision);
        }

        const entry = locked.queue.entries.find((candidate) => candidate.comment.id === input.commentId);
        if (!entry) {
          throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
        }
        const owns = decideQueuedCommentActorOwnsEntry({
          actorType: input.actor.actorType,
          actorId: input.actor.actorId,
          actorAgentId: input.actor.agentId,
          authorAgentId: entry.comment.authorAgentId,
          authorUserId: entry.comment.authorUserId,
        });
        const savedResponse = entry.source?.kind === "interaction";
        if (savedResponse && !(input.actor.actorType === "user" && entry.canDiscard)) {
          throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
        }
        if (!owns && !(input.actor.actorType === "user" && entry.canDiscard)) {
          throw new QueuedCommentMutationForbiddenError("Only the queued message author can discard it");
        }
        // A message the live run lists is in that run's prompt: it is too late to discard it.
        const liveRunIds = locked.state === "deferred" && !savedResponse && locked.activeRun
          ? queuedCommentIdsFromRunContext(locked.activeRun.contextSnapshot) : [];
        if (liveRunIds.includes(entry.comment.id)) {
          throw new QueuedCommentMutationError("queued_comment_already_dispatching", "The agent already received this message");
        }
        // A claim already activated the kept run's identity with this message on it, and a requeued run keeps that
        // identity: the message stays rather than leave the run with the identity of a message that is gone.
        const keepsRun = locked.queue.entries.some((candidate) => candidate.comment.id !== input.commentId)
          || ownWorkRunContextFromWakePayload(locked.wake.payload) !== null;
        if (keepsRun && locked.queueRun?.activeIdentityContextId
          && queuedCommentIdsFromRunContext(locked.queueRun.contextSnapshot).includes(input.commentId)) {
          throw new QueuedCommentMutationError("queued_comment_already_dispatching", "The run already started with this message");
        }

        let deleted: IssueComment;
        if (savedResponse) {
          deleted = entry.comment;
          await tx.settleSavedResponseDelivery({ interactionId: entry.source!.interactionId, now: input.now });
        } else {
          const row = await tx.deleteComment({ issueId: input.issue.id, commentId: input.commentId });
          if (!row) {
            throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
          }
          deleted = row;
          await tx.deleteCommentReferenceSource(input.commentId);
          await tx.syncCommentExternalObjectsSafely(input.commentId);
        }

        const remainingIds = locked.queue.entries.map((candidate) => candidate.comment.id).filter((id) => id !== input.commentId);
        // A wake with work of its own (an assignment) keeps it and its run; only its messages go.
        const ownWork = remainingIds.length === 0 ? ownWorkRunContextFromWakePayload(locked.wake.payload) : null;
        const queueBecomesEmpty = remainingIds.length === 0 && !ownWork;

        let cancelledRun: { id: string } | null = null;
        let nextWake = locked.wake;
        let nextQueueRun = locked.queueRun;

        if (queueBecomesEmpty) {
          await tx.cancelWake({
            wakeId: locked.wake.id,
            reason: QUEUED_MESSAGE_DISCARD_REASON,
            now: input.now,
          });
          if (locked.queueRun) {
            const cancelled = await tx.cancelQueueRun({
              queueRunId: locked.queueRun.id,
              reason: QUEUED_MESSAGE_DISCARD_REASON,
              now: input.now,
            });
            if (!cancelled) {
              throw new QueuedCommentMutationError(
                "queued_comment_already_dispatching",
                "The queued message is already being dispatched",
              );
            }
            cancelledRun = cancelled;
            await tx.clearExecutionLockAndTouchIssue({
              issueId: input.issue.id,
              executionRunId: locked.queueRun.id,
              updatedAt: input.now,
            });
          } else {
            await tx.touchIssueUpdatedAt({ issueId: input.issue.id, updatedAt: input.now });
          }
        } else {
          // A deferred wake starts its run later from its own context, so the assignment's reason goes back there too.
          const wakeContext = locked.wake.payload[DEFERRED_WAKE_CONTEXT_KEY] as Record<string, unknown> | undefined;
          nextWake = await tx.updateWakeQueuedCommentIds({
            wakeId: locked.wake.id,
            payload: ownWork ? { ...locked.wake.payload, [DEFERRED_WAKE_CONTEXT_KEY]: { ...wakeContext, ...ownWork } } : locked.wake.payload,
            ids: remainingIds,
            updatedAt: input.now,
          });
          nextQueueRun = await updateQueueRunCommentIdsGuarded(tx, {
            queueRun: locked.queueRun && ownWork
              ? { ...locked.queueRun, contextSnapshot: { ...locked.queueRun.contextSnapshot, ...ownWork } } : locked.queueRun,
            ids: remainingIds,
            updatedAt: input.now,
            // A discarded message's author may have become the run's responsible user. The kept run
            // resolves its identity again at claim, as if the message never came.
            resetResponsibleUser: Boolean(ownWork),
          });
          if (locked.queueRun) {
            await tx.removeCommentFromRunReceipts?.({ queueRunId: locked.queueRun.id, commentId: input.commentId, updatedAt: input.now });
          }
          await tx.touchIssueUpdatedAt({ issueId: input.issue.id, updatedAt: input.now });
        }

        const queue = await tx.buildQueueSnapshot({
          issue: input.issue,
          actor: input.actor,
          wake: queueBecomesEmpty ? null : nextWake,
          state: queueBecomesEmpty ? null : locked.state,
          queueRun: queueBecomesEmpty ? null : (nextQueueRun ?? locked.queueRun),
          activeRun: locked.activeRun,
        });

        const activityPublication = input.logActivity
          ? await tx.logActivity({
              actorType: input.actor.actorType,
              actorId: input.actor.actorId,
              agentId: input.actor.agentId,
              runId: input.actor.runId,
              agentApiKeyId: input.actor.agentApiKeyId,
              action: "issue.queued_comment_discarded",
              entityId: input.issue.id,
              details: {
                commentId: input.commentId,
                queueId: input.queueId,
                revision: queue.revision,
                cancelledRunId: cancelledRun?.id ?? null,
              },
            })
          : null;

        return { deleted, queue, cancelledRun, activityPublication };
      },
    );
  };
}
