import type { Db, heartbeatRuns } from "@paperclipai/db";
import { forbidden } from "../../errors.js";
import {
  createIssueWakePreflightReader,
  createPostgresIssueWakeAdmission,
  createPostgresWakeQueueAdapter,
  FreshIssueAdmissionRollbackError,
  type IssueAdmissionDbTransaction,
  type IssueAdmissionRow,
  type IssueAdmissionTarget,
  type IssueWakeContinuationInput,
  type IssueWakeContinuationResult,
} from "./adapters/postgres.js";
import { createQueuedCommentIssueLockWriter, reorderChatDispatchGroup } from "./adapters/queued-comment-postgres.js";
import { isChatDispatchRevision } from "./adapters/chat-dispatch-group.js";
import { closeConversationResetHold, createBoardQueuedCommentSteering, lockBoardQueuedComments, readBoardQueuedComments, sendWouldSteer } from "./adapters/queued-comment-board-postgres.js";
import { logger } from "../../middleware/logger.js";
import { recordSteeredWakeReleaseFailure, releaseUncoveredSteeredWakes, retryFailedSteeredWakeReleases } from "../../services/steered-wake-release.js";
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
  WakeQueueHost,
} from "./application/ports.js";

export type {
  IssueAttributionSnapshot,
  PostCommitEffect,
  ReleaseOutcome,
  RunSummary,
} from "./application/types.js";
export { createAutomaticGoalCommentSteering } from "./application/automatic-goal-comment-steering.js";
export { WakeQueueApplicationError } from "./application/types.js";
export { hasRetainedExternalChatRetry } from "./domain/context.js";
export { QUEUED_MESSAGES_DELIVERED_REASON, isAutomaticSteeringComment, isAutomaticSteeringWake } from "./domain/policy.js";
export { closeConversationResetHold, readBoardQueuedComments };
export { createQueuedCommentSteeringAdapter, registerBoardQueuedCommentSteering } from "./adapters/queued-comment-board-postgres.js";
export { reconsiderQueuedCommentSteering, steerCommittedQueuedComment } from "./adapters/automatic-comment-steering.js";
export { QUEUED_MESSAGE_DISCARD_REASON, TERMINAL_TASK_DEFERRED_WAKE_REASON } from "./domain/values.js";
export { waitedOnSettledHoldSql } from "./adapters/postgres.js";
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

export type WakeQueueDeps = {
  /** Stays in `heartbeat.ts`; resolves the responsible user for a promoted or recovery run seed. */
  resolveResponsibleUserId: WakeQueueHost["resolveResponsibleUserId"];
  /** Stays in `heartbeat.ts`; reads the routine environment context for an execution issue. */
  getRoutineEnv: WakeQueueHost["getRoutineEnv"];
  /** Stays in `heartbeat.ts`; resolves the session-before display id for a wakeup. */
  resolveSessionBeforeForWakeup: WakeQueueHost["resolveSessionBeforeForWakeup"];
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
  const issueLock = createPostgresWakeQueueAdapter(db, {
    resolveResponsibleUserId: deps.resolveResponsibleUserId,
    getRoutineEnv: deps.getRoutineEnv,
    resolveSessionBeforeForWakeup: deps.resolveSessionBeforeForWakeup,
  });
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
    releaseIssueExecution: async (input: Parameters<ReturnType<typeof createReleaseIssueExecution>>[0]) => {
      // A run that ends owes its acknowledged steered messages a reply: any that no reply covers get their cancelled wake back before the drain promotes the next one.
      try { await releaseUncoveredSteeredWakes(db, { companyId: input.companyId, runId: input.runId, now: input.now }); }
      catch (error) {
        logger.error({ error, runId: input.runId }, "could not release uncovered steered wakes");
        await recordSteeredWakeReleaseFailure(db, { companyId: input.companyId, runId: input.runId, error }).catch(markError => logger.error({ error: markError, runId: input.runId }, "could not record a steered wake release failure"));
      }
      // An earlier run's release that failed is retried at every run end, so a transient failure leaves the message without an owner only until the next one.
      await retryFailedSteeredWakeReleases(db, { companyId: input.companyId, now: input.now }).catch(error => logger.error({ error }, "could not retry failed steered wake releases"));
      return releaseIssue(input);
    },
    async admitIssueWake(
      { companyId, issueId, durableChatRequest }: IssueAdmissionTarget,
      // Specialized heartbeat gates and continuation writes still use this locked transaction.
      evaluateHeartbeatPolicy: (tx: IssueAdmissionDbTransaction, admission: LockedIssueAdmission) => Promise<IssueWakeAdmissionOutcome<HeartbeatRun>>,
      effects: IssueWakeAdmissionEffects<HeartbeatRun>,
    ) {
      const outcome = await admitIssueWake(() => withIssueAdmission({ companyId, issueId, durableChatRequest }, (tx, { lockedIssue, lockIssue, recovery, deferBlockedWake, reader, writer, fresh }) => {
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
