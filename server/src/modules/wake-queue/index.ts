import type { Db, heartbeatRuns } from "@paperclipai/db";
import { forbidden } from "../../errors.js";
import {
  createIssueWakePreflightReader,
  createPostgresIssueWakeAdmission,
  createPostgresWakeQueueAdapter,
  canRecheckDeferredTask,
  FreshIssueAdmissionRollbackError,
  type IssueAdmissionDbTransaction,
  type IssueAdmissionRow,
  type IssueAdmissionTarget,
  type IssueWakeContinuationInput,
  type IssueWakeContinuationResult,
  type WakeQueuePostgresAdapterDeps,
} from "./adapters/postgres.js";
import { createQueuedCommentIssueLockWriter, reorderChatDispatchGroup } from "./adapters/queued-comment-postgres.js";
import { isChatDispatchRevision } from "./adapters/chat-dispatch-group.js";
import { closeConversationResetHold, createBoardQueuedCommentSteering, lockBoardQueuedComments, readBoardQueuedComments, sendWouldSteer } from "./adapters/queued-comment-board-postgres.js";
import { logger } from "../../middleware/logger.js";
import { answerStillBeingSaved, releaseUncoveredSteeredWakes } from "../../services/steered-wake-release.js";
import { ensureSteeredWakeRelease } from "../../services/pending-steered-wake-release.js";
import { postgresErrorCode, retryTransientLockContention } from "../../services/transient-lock-contention.js";
import type { QueuedCommentQueuePostgresAdapterDeps } from "./adapters/queued-comment-postgres.js";
import { createFreshIssueRunAdmission } from "./application/fresh-issue-run.js";
import { createWakeRecoveryAdmission } from "./application/recovery-admission.js";
import type { ActivityPublication } from "../../services/activity-log.js";
import { admitIssueWake, createIssueWakePreflight, type IssueWakeAdmissionEffects, type IssueWakeAdmissionOutcome } from "./application/issue-wake-admission.js";
import { createAdmitWakeBehindIssueExecution, createReleaseIssueExecution } from "./application/use-cases.js";
import {
  createDiscardQueuedComment,
  createEditQueuedComment,
  createReorderQueuedComments,
} from "./application/queued-comment-use-cases.js";
import type {
  IssueSnapshot,
  RecoveryEscalationPort,
  RunSnapshot,
  WakeAdmissionHeartbeatHelpers,
} from "./application/ports.js";

export type {
  IssueAttributionSnapshot,
  PostCommitEffect,
  ReleaseOutcome,
  RunSummary,
} from "./application/types.js";
export { createAutomaticGoalCommentSteering } from "./application/automatic-goal-comment-steering.js";
export { WakeQueueApplicationError } from "./application/types.js";
export { hasRetainedExternalChatRetry, returnedWakeCardClose } from "./domain/context.js";
export { QUEUED_MESSAGES_DELIVERED_REASON, isAutomaticSteeringComment, isAutomaticSteeringWake } from "./domain/policy.js";
export { closeConversationResetHold, readBoardQueuedComments };
export { createQueuedCommentSteeringAdapter, registerBoardQueuedCommentSteering } from "./adapters/queued-comment-board-postgres.js";
export { reconsiderQueuedCommentSteering, steerCommittedQueuedComment } from "./adapters/automatic-comment-steering.js";
export { QUEUED_MESSAGE_DISCARD_REASON, TERMINAL_TASK_DEFERRED_WAKE_REASON } from "./domain/values.js";
export { waitedOnSettledHoldSql } from "./adapters/postgres.js";
export { handOverWaitingStarts, isForTheHolder, KEPT_FOR_NEXT_HOLDER, NOT_ON_THEIR_ACCESS, wordsWaitBehindTheStart, worksOnTheirAccess } from "./adapters/hand-over.fork.js";
export { WAKE_DISPATCH_SLOT, wakeDispatchOrder, wakeDispatchesBefore, wakeDispatchesBeforeNewReceipt } from "./dispatch-order.js";
export type {
  IssueSnapshot,
  RunSnapshot,
  RecoveryEscalationPort,
  ReleaseRecoveryBlockedNoticeKind,
} from "./application/ports.js";
export type { ReleaseIssueExecutionInput } from "./application/use-cases.js";
export {
  QueuedCommentMutationError,
  QueuedCommentMutationForbiddenError,
  requireQueuedCommentMutationTarget,
} from "./application/queued-comment-use-cases.js";
export type {
  DiscardQueuedCommentInput,
  DiscardQueuedCommentResult,
  EditQueuedCommentInput,
  EditQueuedCommentResult,
  QueuedCommentMutationErrorCode,
  ReorderQueuedCommentsInput,
  ReorderQueuedCommentsResult,
} from "./application/queued-comment-use-cases.js";
export type {
  QueuedCommentActivityPublication,
  QueuedCommentActor,
  QueuedCommentIssueContext,
  QueuedCommentQueueSnapshot,
  SteerQueuedCommentInput,
} from "./application/queued-comment-ports.js";
export type { QueuedCommentQueuePostgresAdapterDeps } from "./adapters/queued-comment-postgres.js";

export type WakeQueueDeps = WakeQueuePostgresAdapterDeps & {
  /**
   * The four wake-admission decision helpers stay in `heartbeat.ts` today;
   * the module receives them here so it never imports the service it is
   * extracted from.
   */
  wakeAdmissionHelpers: WakeAdmissionHeartbeatHelpers;
  /** `services/recovery`'s stranded-issue escalation, called only after the release transaction commits. */
  recovery: RecoveryEscalationPort;
};

type HeartbeatRun = typeof heartbeatRuns.$inferSelect;
type LockedIssueAdmission = {
  lockedIssue: IssueAdmissionRow | null;
  lockIssue: () => Promise<IssueAdmissionRow | null>;
  prepareRecovery: ReturnType<typeof createWakeRecoveryAdmission<
    IssueWakeContinuationInput, IssueWakeContinuationResult, ReturnType<typeof createAdmitWakeBehindIssueExecution>,
    ReturnType<typeof createFreshIssueRunAdmission<HeartbeatRun>>, ActivityPublication
  >>;
};

/** Composes the issue admission and release workflows with their Postgres locks. */
export function createWakeQueue(db: Db, deps: WakeQueueDeps) {
  const issueLock = createPostgresWakeQueueAdapter(db, deps);
  const withIssueAdmission = createPostgresIssueWakeAdmission(db);
  const preflight = createIssueWakePreflight(createIssueWakePreflightReader(db));
  const releaseIssue = createReleaseIssueExecution({ issueLock, recovery: deps.recovery });

  return {
    async preflightIssueWake(input: Parameters<typeof preflight>[0]) {
      const outcome = await preflight(input);
      if (outcome.kind === "conversation_owner_required") {
        throw forbidden(`Only the conversation owner can ${outcome.action} a chat run`);
      }
      return outcome;
    },
    async recheckDeferredTask(input: { companyId: string; issueId: string; runId: string; settledRecoveryHoldId?: string }) {
      if (!await canRecheckDeferredTask(db, input)) return null;
      // Never decide admission from the unlocked read. A continuation can
      // supersede even an uncommitted failure while we wait for the task.
      // Do not claim to have settled a steer that raced the read.
      const { postCommitEffects } = await releaseIssue({
        ...input, now: new Date(), suppressImmediateRecovery: true, resumeStrandedQueue: true,
      });
      return postCommitEffects;
    },
    releaseIssueExecution: async (input: Parameters<ReturnType<typeof createReleaseIssueExecution>>[0]) => {
      // Even a pass that has to wait for the writer leaves a durable obligation. This also covers
      // a turn ended by an older server. Do not put the note in the transaction that might fail.
      const retryLock = <T>(attempt: () => Promise<T>) => retryTransientLockContention(attempt, 4, {
        shouldRetry: error => ["40P01", "55P03"].includes(postgresErrorCode(error) ?? ""),
      });
      await retryLock(() => ensureSteeredWakeRelease(db, input));
      if (input.resumeStrandedQueue && await answerStillBeingSaved(db, input)) return { outcome: { kind: "released" as const }, postCommitEffects: [] };
      let steeredWakesReleased = false;
      try { await retryLock(() => releaseUncoveredSteeredWakes(db, input)); steeredWakesReleased = true; }
      catch (err) {
        // Release the issue lock as usual, but the locked drain will not promote past the note.
        logger.warn({ err, runId: input.runId }, "could not release uncovered steered wakes");
      }
      return releaseIssue({ ...input, steeredWakesReleased });
    },
    async admitIssueWake(
      target: IssueAdmissionTarget,
      // Specialized heartbeat gates and continuation writes still use this locked transaction.
      evaluateHeartbeatPolicy: (tx: IssueAdmissionDbTransaction, admission: LockedIssueAdmission) => Promise<IssueWakeAdmissionOutcome<HeartbeatRun>>,
      effects: IssueWakeAdmissionEffects<HeartbeatRun>,
    ) {
      const { companyId, issueId } = target;
      const outcome = await admitIssueWake(() => withIssueAdmission(target, (tx, { lockedIssue, lockIssue, recovery, deferBlockedWake, reader, writer, fresh }) => {
        const admitBusy = createAdmitWakeBehindIssueExecution({ reader, writer, helpers: deps.wakeAdmissionHelpers });
        const admitFresh = createFreshIssueRunAdmission(fresh);
        return evaluateHeartbeatPolicy(tx, {
          lockedIssue,
          lockIssue,
          prepareRecovery: createWakeRecoveryAdmission(recovery, async (input: Parameters<typeof admitBusy>[0]) => {
            if (input.companyId !== companyId || input.issueId !== issueId || input.contextSnapshot.issueId !== issueId) {
              throw new Error("wake-queue: admission does not match the locked company and issue");
            }
            return admitBusy(input);
          }, async (input: Parameters<typeof admitFresh>[0]) => {
            if (input.issue.id !== issueId || input.contextSnapshot.issueId !== issueId) {
              throw new Error("wake-queue: admission does not match the locked issue");
            }
            const run = await admitFresh(input);
            if (!run && input.explicitContinuationRunId) throw new FreshIssueAdmissionRollbackError();
            return run;
          }, deferBlockedWake),
        });
      }), effects);
      // Admission has committed: cover automation/receipt arrivals after the
      // final too, without holding queue locks while interrupting the driver.
      try { await closeConversationResetHold(db, { companyId, issueId }); }
      catch (error) { logger.warn({ error, companyId, issueId }, "could not close deferred-work hold"); }
      return outcome;
    },
  };
}

export type WakeQueue = ReturnType<typeof createWakeQueue>;

/**
 * Composes the queued-comment reads and mutations with their Postgres
 * adapters. This is a separate factory
 * from `createWakeQueue` because these mutations need none of the release
 * or admission host callbacks -- only the small set of comment-reference
 * and external-object sync callbacks in `deps`, which a caller outside
 * `heartbeat.ts` (the queued-comment route) can supply directly.
 */
export function createQueuedCommentQueue(db: Db, deps: QueuedCommentQueuePostgresAdapterDeps) {
  const issueLock = createQueuedCommentIssueLockWriter(db, deps);
  const reorder = createReorderQueuedComments({ issueLock });
  return {
    readBoardQueue: readBoardQueuedComments,
    sendWouldSteer,
    lockBoardQueue: lockBoardQueuedComments,
    steerQueuedComment: createBoardQueuedCommentSteering(db, { requireQueueHead: true }),
    editQueuedComment: createEditQueuedComment({ issueLock }),
    reorderQueuedComments: (input: Parameters<typeof reorder>[0]) => isChatDispatchRevision(input.revision)
      ? reorderChatDispatchGroup(db, deps, input) : reorder(input),
    discardQueuedComment: createDiscardQueuedComment({ issueLock }),
  };
}

export type QueuedCommentQueue = ReturnType<typeof createQueuedCommentQueue>;
