import { and, desc, eq, inArray, isNotNull, isNull, ne, not, or, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { inspectStagedRunAttachmentHeader, type PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { agentDirectoryPreparationWaitPredicate, noRetainedExecutionPredicate } from "../pre-dispatch-execution-evidence.js";
import { NativeCheckpointResumeRefusedError } from "./native-checkpoint-resume-stop.js";
import { agentTaskSessions, agentWakeupRequests, chatConversations, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, nativeRunFinalizations,
  nativeRunResults, nativeRunnerCheckpoints, toolInvocations, type Db } from "@paperclipai/db";
import { failedOnlyOnControllerLease } from "../continuation-cause.js";
import { onlyAfterUnfinishedRun } from "./last-saved-turn-pin.fork.js";
import { MOST_TRIES } from "./unread-saved-conversation.fork.js";
import { fellSilentAfterAttach } from "./fallen-start.fork.js";
import { failedAtRunnerStageUpload, NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { readFailedBeforeProviderTurnRecord } from "./failed-before-provider-turn.js";
import { lastClaimAt, lastStartedAt, openedAfterMade, startedAfter } from "./native-run-order.fork.js";
import { loadNativeRunnerCheckpointHeader, nativeRunnerNeverAuthenticated } from "./native-runner-checkpoint.js";
import { attachmentNeverLeft } from "./undelivered-attachment.fork.js";
import { readNativeRunnerRetirement } from "./native-runner-retirement.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { readProviderAttemptOutcome } from "./provider-attempt-outcome.js";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
type Reader = Pick<Db, "select">;
// The startup proof also reads distinct execution events on the caller's transaction.
type AttemptReader = Pick<Db, "select" | "selectDistinct">;
type Source = { companyId: string; runId: string; issueId?: string; agentId?: string };
type Purpose = "resume" | "legacy" | "publish";
/** `preview`: only asked for the page. It locks nothing. */
type Opening = Required<Source> & { retry?: "task" | "detail"; preview?: boolean };

function providerWork(input: Source) {
  return sql<boolean>`exists (select 1 from ${heartbeatRunEvents} where company_id = ${input.companyId} and run_id = ${input.runId}
      and (event_type like 'turn.%' or event_type like 'tool.%' or event_type like 'item.%'
        or event_type in ('provider.event', 'provider.rpc_result', 'run.result.proposed')))
      or exists (select 1 from ${nativeRunResults} where company_id = ${input.companyId} and run_id = ${input.runId})
      or exists (select 1 from ${toolInvocations} where company_id = ${input.companyId} and run_id = ${input.runId})`;
}

/** A failure of this run, not just its last attempt. Missing usage/acceptance is not a proof:
 * require a before-turn receipt or a controller that never acquired this run's authority. */
export async function preTurnFailure(db: Reader, input: Source & { personRetry?: boolean; preview?: boolean; /** The record a Retry was bound to. */ pinned?: Record<string, unknown> }, purpose: Purpose = "resume"): Promise<Proved | null> {
  const source = await inspectPreTurnFailure(db, input, purpose);
  return source && "stopPending" in source ? null : source;
}

/** Named, so that a proof with its retired leases stays a type of its own. */
type Proved = Exclude<NonNullable<Awaited<ReturnType<typeof inspectPreTurnFailure>>>, { stopPending: true }>;

async function inspectPreTurnFailure(db: Reader, input: Source & { personRetry?: boolean; preview?: boolean; /** The record a Retry was bound to. */ pinned?: Record<string, unknown> }, purpose: Purpose | "settle",
  earlierCancellation?: string) {
  const [row] = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    issueId: boundRunIssueIdSql(), sessionId: heartbeatRuns.nativeSessionId, runnerInstanceId: heartbeatRuns.runnerInstanceId,
    mode: heartbeatRuns.runtimeMode, createdAt: heartbeatRuns.createdAt, sessionIdBefore: heartbeatRuns.sessionIdBefore,
    adapter: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{adapterDispatch,adapterType}'`,
    errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error,
    contextSnapshot: heartbeatRuns.contextSnapshot, person: heartbeatRuns.responsibleUserId, retryOf: heartbeatRuns.retryOfRunId,
    remote: sql<boolean>`${heartbeatRuns.runnerProfileJson}->>'remoteWorkspace' is not null`,
    adopted: sql<boolean>`${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery' is not null`,
    resultJson: heartbeatRuns.resultJson, sessionIdAfter: heartbeatRuns.sessionIdAfter,
    checkpoint: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'`,
    proof: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'failedBeforeProviderTurn'`,
    phase: nativeRunFinalizations.phase, detail: nativeRunFinalizations.failureDetail,
    retirement: nativeRunFinalizations.runnerRetirement, decisionId: nativeRunFinalizations.decisionId,
    lastRecovery: sql<unknown>`${nativeRunFinalizations.recoveryHistory}->-1`,
    inherited: sql<string | null>`${heartbeatRuns.runnerProfileJson}->>'inheritedProcessIdentityRunId'`,
    lease: nativeRunFinalizations.leaseOwner, resultId: nativeRunFinalizations.resultId,
    attempt: nativeRunFinalizations.attempt, generation: nativeRunFinalizations.controllerGeneration,
    journal: sql<boolean>`exists (select 1 from ${nativeRunnerCheckpoints}
      where company_id = ${input.companyId} and run_id = ${input.runId})`,
    worked: providerWork(input),
  }).from(heartbeatRuns).leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
    eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.issueId, heartbeatRuns.nativeIssueId)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId),
      inArray(heartbeatRuns.status, ["failed", "timed_out", "interrupted"]),
      input.issueId ? eq(boundRunIssueIdSql(), input.issueId) : undefined,
      input.agentId ? eq(heartbeatRuns.agentId, input.agentId) : undefined));
  if (!row || row.worked || row.resultId || row.sessionIdAfter || row.detail?.providerEventsExist === true) return null;
  // Fork: tried once. If the start that got the kept conversation falls too, the next one begins anew: it may be the cause.
  const opened = record(row.contextSnapshot?.preTurnRetrySession);
  if (opened.keptOnce === true && opened.receivingRunId === row.id) return null;
  // Setup can fail before clearing the previous pointer. Retry cannot undo
  // the source wake's reset, whether explicit or required by wake policy.
  const { shouldResetTaskSessionForWake } = await import("../heartbeat/run-state.js");
  // Fork: a start that was to begin anew in the place of this very record (replacePinnedSession) can still be proven to have done no work. That
  // alone lets nobody resume. To go on in the saved conversation after it, that start must have fallen before it chose one, and it must be
  // open whether a new one is needed (`stays`).
  const anew = record(row.contextSnapshot?.replacesSavedSession);
  const onlyBeganAnew = anew.receivingRunId === row.id && (input.pinned
    ? anew.lastRunId === input.pinned.lastRunId && anew.sessionId === input.pinned.sessionId : row.mode === "legacy" && anew.stays !== true);
  // A later outage can interrupt the server's own replacement before selection.
  // Only the interval check below can account for that earlier reset: it has
  // already proved the named cancellation. Still require the full bootstrap proof.
  if (shouldResetTaskSessionForWake(onlyBeganAnew ? { ...row.contextSnapshot, forceFreshSession: false } : row.contextSnapshot) &&
      !(earlierCancellation && row.mode === "legacy" && row.contextSnapshot?.previousRunId === earlierCancellation &&
        onlyAfterUnfinishedRun(row.contextSnapshot))) return null;
  // Fork: an assignment for another person than the saved conversation's opened a new one, and so does its Retry.
  const [saved] = row.issueId ? await db.select({ lastRunId: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, row.companyId), eq(agentTaskSessions.agentId, row.agentId),
    eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, row.issueId))) : [];
  if (saved) {
    const { assignedToAnotherPerson } = await import("../heartbeat/conversation-keep-rule.fork.js");
    if (await assignedToAnotherPerson(db, { companyId: row.companyId, agentId: row.agentId, lastRunId: saved.lastRunId, person: row.person,
      wakeReason: row.contextSnapshot?.wakeReason, repeats: row.retryOf ?? row.contextSnapshot?.previousRunId })) return null;
  }
  // An inconclusive remote check cannot prove this run's outcome, even on a first attempt.
  if (row.errorCode === "runner_remote_provider_verification_unavailable"
    || row.detail?.originalFailureCode === "runner_remote_provider_verification_unavailable") return null;
  const result = record(row.resultJson), bootstrap = record(result.executionRecovery);
  if (bootstrap.providerWorkStarted === true || result.firstTurnDispatchCommitted || result.nativeResult != null
    || result.personStop || result.personStopHeld || result.cancellation || result.nativeCancellation || result.retirementRetryStop
    || result.nativeExactResumeRefusal || result.cancelledByActorType === "user") return null;
  const checkpoint = record(row.checkpoint);
  if (checkpoint.activeTurnId != null || checkpoint.terminal != null || checkpoint.semanticResult != null
    || [checkpoint.terminalTurns, checkpoint.pendingRuntimeRequests].some(value => value != null && (!Array.isArray(value) || value.length))) return null;
  if (await readProviderAttemptOutcome(db, { companyId: row.companyId, runId: row.id, sinceSeq: 0 }) !== "provider_not_started") return null;
  // Before selection even a Runner has runtimeMode=legacy. Trust the adapter at claim,
  // not the agent's mutable settings. A bootstrap alone is not a session reference.
  if (row.mode === "legacy") {
    if (row.adapter !== "paperclip_runner" || row.sessionId || row.journal || row.checkpoint || !row.issueId
      || bootstrap.kind !== "bootstrap" || bootstrap.providerWorkStarted !== false) return null;
    const task = { ...row, issueId: row.issueId };
    const saved = await savedTaskSession(db, task) ?? await resetSincePinned(db, task, input.pinned);
    if (!saved?.lastRunId || await startedAfter(db, { companyId: row.companyId, runId: row.id, otherRunId: saved.lastRunId }) || (row.sessionIdBefore && saved.displayId !== undefined && saved.displayId !== row.sessionIdBefore)) return null;
    return { ...row, sessionId: saved.sessionId };
  }
  if (row.mode !== "native") return null;
  // Fork: after settlement only the restart selector can pass the upload barrier.
  // The older unpinned receipt reader checks its original pointer separately.
  // The run itself asks to publish ("publish"): it can write its end down after that settlement, and still took nothing over.
  if (failedAtRunnerStageUpload(row)) return purpose === "resume" && result.freshContinuationSupersededAt ? null : row;
  if (failedOnlyOnControllerLease(row)) return row;
  if (!row.issueId || !row.sessionId || !row.runnerInstanceId || row.lease || row.adopted
    || (row.phase !== "terminal_failure" && row.phase !== "retryable_failure")) return null;
  // This module is also loaded from the queue's startup graph.
  const { SESSION_CANNOT_CONTINUE_CODES } = await import("./retry-keeps-session.js");
  if (SESSION_CANNOT_CONTINUE_CODES.has(row.errorCode ?? "") || row.errorCode === "native_provider_process_crashed"
    || row.errorCode === "native_provider_model_rejected") return null;
  if (row.errorCode === "native_checkpoint_resume_refused") {
    // A second press, never the refused receiver itself, can select the
    // later committed writer of that same conversation. No provider refusal.
    const pin = record(row.contextSnapshot?.preTurnRetrySession);
    if (!input.personRetry || pin.receivingRunId !== row.id || !pin.failedStartId || pin.sessionId !== row.sessionId || row.journal
      || row.detail?.beforeFirstTurn !== true || row.detail.providerEventsExist !== false
      || row.detail.originalFailureCode !== row.errorCode || !await laterPublication(db, { ...row, issueId: row.issueId }, pin, !input.preview)) return null;
  }
  if (readFailedBeforeProviderTurnRecord({ failedBeforeProviderTurn: row.proof })) return row;
  // Fork: the server wrote, as this start fell, that no Runner had been asked for. The computer's stop doesn't count: it comes
  // after the end of the run or never, and that end and the next start must hear the same answer. But not when this start found
  // out that the state of the conversation's last Runner is gone from the sandbox, or is another one's: the next one would fall there again.
  if (row.detail?.noRunnerAskedFor === true && row.detail.beforeFirstTurn === true) {
    if (row.detail.runnerStateInSandbox === "gone" || row.error === "Plugin Runner checkpoint identity mismatch") return null;
    return ["native_session_interrupted", "native_continuation_requires_reconciliation"].includes(row.errorCode ?? "")
      && row.phase === "terminal_failure" && !row.journal && (row.attempt ?? 2) <= 1 && (row.generation ?? 2) <= 1
      && !await hasNativeExecutionStartEvidence(db, row) ? { ...row, keptOnce: true as const } : null;
  }
  const beforeRegistration = !row.journal && row.detail?.beforeFirstTurn === true && row.detail.providerEventsExist === false;
  const binding = { companyId: row.companyId, issueId: row.issueId, runId: row.id };
  // Fork: do not publish a failed attach as the writer while it still owes
  // retirement. This is not permission for a successor to launch.
  if (purpose === "publish" && row.detail?.beforeFirstTurn === true && row.detail.providerEventsExist === false &&
      (beforeRegistration || await nativeRunnerNeverAuthenticated(db, binding, { runId: row.id, normalizedSessionId: row.sessionId,
        runnerInstanceId: row.runnerInstanceId }, "attach"))) return row;
  // Fork: authentication failed against this run's own undelivered
  // attachment. A local Runner must have exited; an unresolved remote
  // shutdown cannot use this route until every box confirms its stop.
  if (row.errorCode === "runner_ingress_startup_failed" && row.detail?.piSignInWait) {
    if (row.phase !== "terminal_failure" || row.decisionId || row.detail.providerEventsExist !== false ||
        !row.journal || checkpoint.cursor != null || record(checkpoint.identity).runId !== row.id ||
        !await nativeRunnerNeverAuthenticated(db, binding, { runId: row.id, normalizedSessionId: row.sessionId,
          runnerInstanceId: row.runnerInstanceId }, "attach")) return null;
    const saved = await savedTaskSession(db, { ...row, issueId: row.issueId });
    if (!saved || saved.lastRunId === row.id || saved.sessionId !== row.sessionId ||
        !saved.providerSessionId || saved.providerSessionId !== checkpoint.providerSessionId || saved.threadId !== checkpoint.sessionId ||
        (row.inherited && saved.lastRunId !== row.inherited)) return null;
    if (row.detail.piSignInWait === "process_exit") return row;
    if (row.detail.piSignInWait !== "await_remote_stop") return null;
    const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, row.companyId),
      eq(environmentLeases.heartbeatRunId, row.id)));
    if (!leases.length || !leases.every(lease => lease.issueId === row.issueId && hasRemoteTerminationReceipt(lease))) return null;
    return { ...row, retiredLeases: leases.map(l => ({ id: l.id, providerLeaseId: l.providerLeaseId })) };
  }
  // Fork: the Runner ended by itself before it listened, on every try of this run (its port was taken), and its exit is
  // confirmed; or no Runner was ever launched for it: the provider gave no answer before, or the server was killed. The journal shows that nothing was delivered: the
  // conversation is still its last writer's.
  if (row.phase === "terminal_failure" && !row.decisionId && row.detail?.providerEventsExist === false && row.journal &&
      checkpoint.cursor == null && record(checkpoint.identity).runId === row.id && (row.detail.runnerExitedBeforeSessionOpen === true ||
        await attachmentNeverLeft(db, { companyId: row.companyId, runId: row.id }))) {
    const saved = await savedTaskSession(db, { ...row, issueId: row.issueId });
    return saved?.providerSessionId && saved.sessionId === row.sessionId && saved.lastRunId !== row.id &&
      saved.providerSessionId === checkpoint.providerSessionId && saved.threadId === checkpoint.sessionId &&
      await nativeRunnerNeverAuthenticated(db, binding, { runId: row.id, normalizedSessionId: row.sessionId,
        runnerInstanceId: row.runnerInstanceId }, "attach") ? row : null;
  }
  // Fork: a retired follower can own a journal even though its Runner never
  // received the attach. Neither missing turn events nor a closed lease alone
  // proves this. Do not use the refused controller directory as a checkpoint.
  if (row.phase === "terminal_failure" && !row.decisionId && row.detail?.providerEventsExist === false &&
      ((row.journal && row.errorCode === "native_continuation_requires_reconciliation") ||
        (beforeRegistration && row.errorCode === "native_session_interrupted" && row.contextSnapshot?.preTurnRetrySession != null)) &&
      row.inherited && isUuidLike(row.inherited) && row.inherited !== row.id &&
      checkpoint.cursor == null && record(checkpoint.identity).runId === row.id) {
    if (row.journal) {
      const retired = readNativeRunnerRetirement(row.retirement, row.runnerInstanceId);
      const exit = retired?.stopEvidence;
      if (!retired || exit?.kind !== "process_exit" || !["not_running", "stopped"].includes(exit.observed) ||
          !exit.nonce || !Number.isSafeInteger(exit.pid) || exit.pid <= 0) return null;
      // An upload may fail before launch records the incarnation. Recovery can
      // then prove exit from the box's own marker. Require the startup receipt,
      // explicit null (not corrupt identity) and the stopped lease as well.
      if (retired.incarnation
        ? exit.nonce !== retired.incarnation.nonce || exit.pid !== retired.incarnation.pid
        : record(row.retirement).incarnation !== null || row.detail.beforeFirstTurn !== true || exit.observed !== "not_running") return null;
    } else if (!beforeRegistration || row.retirement != null) return null;
    const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, row.companyId),
      eq(environmentLeases.heartbeatRunId, row.id)));
    if (!leases.length || leases.some(lease => lease.issueId !== row.issueId)) return null;
    const missing = leases.filter(lease => !hasRemoteTerminationReceipt(lease));
    // Only an outstanding remote stop can arrive later. A conflicting receipt is not a missing one.
    if (missing.length && (purpose !== "settle" || missing.some(lease => !lease.provider || lease.provider === "local" ||
        !lease.providerLeaseId || lease.metadata?.remoteExecutionTermination != null))) return null;
    const saved = await savedTaskSession(db, { ...row, issueId: row.issueId });
    // The last run on record can also be a start that fell while Pi opened the conversation: it changed nothing in it.
    const writer = saved?.lastRunId === row.inherited || saved?.lastRunId === row.id || (saved?.lastRunId != null
      && await (await import("./fallen-start.fork.js")).runFellOpeningConversation(db, { companyId: row.companyId, runId: saved.lastRunId }));
    if (!saved || !writer || saved.sessionId !== row.sessionId ||
        !saved.providerSessionId || saved.providerSessionId !== checkpoint.providerSessionId || saved.threadId !== checkpoint.sessionId) return null;
    if (!row.journal) {
      const retry = record(row.contextSnapshot?.preTurnRetrySession);
      if (retry.receivingRunId !== row.id || !samePreTurnWriter(retry, saved)) return null;
    }
    // Older servers also published the failed follower itself. Verify its
    // inherited writer independently; never infer lineage from the copied ID.
    const [parent] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, row.companyId), eq(heartbeatRuns.agentId, row.agentId), eq(heartbeatRuns.nativeIssueId, row.issueId),
      eq(heartbeatRuns.id, row.inherited), eq(heartbeatRuns.nativeSessionId, row.sessionId), eq(heartbeatRuns.status, "succeeded"),
      sql`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}' = ${saved.providerSessionId}
        and ${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,sessionId}' = ${saved.threadId}`));
    if (!parent) return null;
    if (row.journal && !await nativeRunnerNeverAuthenticated(db, binding, { runId: row.id, normalizedSessionId: row.sessionId,
      runnerInstanceId: row.runnerInstanceId }, "attach") && !await fellSilentAfterAttach(db, { ...binding, agentId: row.agentId,
      normalizedSessionId: row.sessionId, runnerInstanceId: row.runnerInstanceId })) return null;
    // Never expose this as a proof or a writer. Settlement still has to check the opening's author and pointer.
    if (missing.length) {
      const { isPendingCleanupInFlight } = await import("../environment-cleanup-state.js");
      return { ...row, stopPending: true as const, cleanupInFlight: missing.some(lease => isPendingCleanupInFlight(lease.metadata)) };
    }
    return { ...row, retiredLeases: leases.map(l => ({ id: l.id, providerLeaseId: l.providerLeaseId })) };
  }
  if (!row.journal) return beforeRegistration ? row : null;
  // Until attachment the source owns the journal. Its old commands aren't this run's.
  // Check the bounded handover header rather than loading a conversation under the task lock.
  if (row.errorCode === "runner_ingress_startup_failed" && row.detail?.providerEventsExist === false
    && typeof checkpoint.providerSessionId === "string" && typeof checkpoint.sessionId === "string") {
    const header = await loadNativeRunnerCheckpointHeader(db, binding).catch(() => null);
    const staged = header && inspectStagedRunAttachmentHeader(header);
    if (staged && staged.phase === "source_bootstrap") {
      const { sourceIdentity, targetIdentity } = staged.attachment;
      if (targetIdentity.runId === row.id && targetIdentity.normalizedSessionId === row.sessionId
        && targetIdentity.runnerInstanceId === row.runnerInstanceId && sourceIdentity.normalizedSessionId === row.sessionId
        && sourceIdentity.runId !== row.id && staged.protocolIdentity.runId === sourceIdentity.runId) {
        const [parent] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, row.companyId), eq(heartbeatRuns.agentId, row.agentId), eq(heartbeatRuns.nativeIssueId, row.issueId),
          eq(heartbeatRuns.id, sourceIdentity.runId), eq(heartbeatRuns.nativeSessionId, row.sessionId),
          eq(heartbeatRuns.runnerInstanceId, sourceIdentity.runnerInstanceId), eq(heartbeatRuns.status, "succeeded"),
          sql`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}' = ${checkpoint.providerSessionId}
            and ${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,sessionId}' = ${checkpoint.sessionId}`));
        if (parent) return row;
      }
    }
  }
  // A bootstrap journal can belong to an authenticated Runner, even without a
  // turn. It cannot authorize skipping that owner. Ordinary never-opened runs
  // still go through nativeRunNeverOpened and its lease and delivery checks.
  return null;
}

type Task = Omit<Required<Source>, "runId">;

async function savedTaskSession(db: Reader, input: Task, lockForDispatch = false) {
  const query = db.select({ id: agentTaskSessions.id, lastRunId: agentTaskSessions.lastRunId,
    sessionId: sql<string>`${agentTaskSessions.sessionParamsJson}->>'sessionId'`, driverKind: heartbeatRuns.driverKind,
    nativeSessionId: heartbeatRuns.nativeSessionId, publishedId: heartbeatRuns.sessionIdAfter,
    displayId: agentTaskSessions.sessionDisplayId, createdAt: heartbeatRuns.createdAt,
    pointerCreated: agentTaskSessions.createdAt, pointerUpdated: agentTaskSessions.updatedAt,
    providerSessionId: sql<string>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}'`,
    threadId: sql<string>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,sessionId}'` })
    .from(agentTaskSessions).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, agentTaskSessions.companyId),
      eq(heartbeatRuns.agentId, agentTaskSessions.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
      eq(heartbeatRuns.id, agentTaskSessions.lastRunId)))
    .where(and(eq(agentTaskSessions.companyId, input.companyId),
      eq(agentTaskSessions.agentId, input.agentId), eq(agentTaskSessions.taskKey, input.issueId),
      eq(agentTaskSessions.adapterType, "paperclip_runner"),
      sql`not exists (select 1 from ${chatConversations} where company_id = ${input.companyId} and issue_id = ${input.issueId})`));
  const [pointer] = await (lockForDispatch ? query.for("share", { of: agentTaskSessions }) : query);
  if (!pointer?.lastRunId || !pointer.sessionId) return null;
  // Older task writers only published a display id. It binds the decision, but
  // never supplies the missing checkpoint: the provider gate still needs both IDs.
  if (!pointer.nativeSessionId) return pointer.publishedId === pointer.sessionId ? pointer : null;
  return pointer.nativeSessionId === pointer.sessionId && pointer.threadId && pointer.providerSessionId && pointer.driverKind ? pointer : null;
}

/** Fork: somebody reset the conversation that a Retry in line was bound to: no record is there any more. What the pin says of it, written under
 * the task lock at the press, then stands for it. That proves nothing about a record that is there, and lets nobody resume. */
async function resetSincePinned(db: Reader, task: Task, pin: Record<string, unknown> | undefined) {
  if (!pin || typeof pin.lastRunId !== "string" || !isUuidLike(pin.lastRunId) || typeof pin.sessionId !== "string") return null;
  const [left] = await db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, task.companyId),
    eq(agentTaskSessions.agentId, task.agentId), eq(agentTaskSessions.taskKey, task.issueId), eq(agentTaskSessions.adapterType, "paperclip_runner"), namesConversation()));
  return left ? null : { lastRunId: pin.lastRunId, sessionId: pin.sessionId, displayId: undefined };
}

async function laterPublication(db: Reader, task: Task, pin: Record<string, unknown>, lock: boolean) {
  const saved = await savedTaskSession(db, task, lock);
  if (!saved?.lastRunId || saved.id !== pin.id || saved.nativeSessionId !== pin.sessionId || saved.lastRunId === pin.lastRunId ||
      typeof pin.lastRunId !== "string" || !isUuidLike(pin.lastRunId)) return false;
  const [next] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(
    eq(nativeRunFinalizations.companyId, task.companyId), eq(nativeRunFinalizations.issueId, task.issueId),
    eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.phase, "committed")))
    .where(and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.id, saved.lastRunId),
      sql`exists (select 1 from heartbeat_runs prior where prior.company_id = ${task.companyId}
        and prior.agent_id = ${task.agentId} and prior.native_issue_id = ${task.issueId} and prior.id = ${pin.lastRunId}
        and prior.native_session_id = ${saved.sessionId} and prior.finished_at <= ${heartbeatRuns.startedAt}
        and prior.runner_profile_json#>>'{sessionCheckpoint,sessionId}' = ${saved.threadId}
        and prior.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}' = ${saved.providerSessionId})`));
  return !!next;
}

type PreTurnWriter = { id: string; lastRunId: string | null; sessionId: string; driverKind: string | null;
  /** Fork: the earliest start that failed since. Only for a preview; a wake never carries it. */
  firstFailedStartId?: string };

/** Narrow the next run, never authorize it. Pin the writer, not provider identifiers in wake context. */
export async function preTurnRetrySession(db: AttemptReader, input: Opening, lockWriter = false, fromScheduler = false): Promise<PreTurnWriter | null> {
  const decision = await openingDecision(db, input, "resume", lockWriter, fromScheduler);
  return decision && "stopPending" in decision ? null : decision;
}

/** Only continuation settlement can defer the decision. All retry and dispatch readers still require proof now. */
export function preTurnSessionDecision(db: AttemptReader, input: Required<Source>) {
  return openingDecision(db, input, "settle", true, false);
}

async function openingDecision(db: AttemptReader, input: Opening, purpose: "resume" | "settle", lockWriter: boolean, fromScheduler: boolean) {
  const source = await inspectPreTurnFailure(db, { ...input, personRetry: !!input.retry }, purpose);
  if (!source) return null;
  // A remote lease with no corresponding remote workspace cannot promise
  // a local directory to task Retry. Leave its isolation decision intact.
  if (input.retry === "task" && source.error === "runner_remote_process_identity_unavailable" && !source.remote) {
    const [remote] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, source.id),
      ne(environmentLeases.provider, "local"))).limit(1);
    if (remote) return null;
  }
  // Fork: the restart lane checks the effective person at preparation. A
  // pre-selection process loss has no checkpoint of its own to pin over it.
  if (fromScheduler && source.mode === "legacy" && source.errorCode === "process_lost") return null;
  // Fork: a failed opening may already carry somebody else's instruction.
  // Only the interrupted person's own comments qualify for this exception, and
  // what an agent wrote in a run, whoever that run worked for: this same start
  // was let in with it, for this person. Nobody can edit an agent's comment.
  const context = source.contextSnapshot;
  const ids = [...new Set([...queuedCommentIdsFromRunContext(context), context?.wakeCommentId, context?.commentId]
    .filter((id): id is string => typeof id === "string" && !!id))];
  if (ids.length) {
    if (!source.person || !ids.every(isUuidLike)) return null;
    const own = await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), inArray(issueComments.id, ids),
      or(and(eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, source.person)),
        and(eq(issueComments.authorType, "agent"), isNotNull(issueComments.createdByRunId))),
      isNull(issueComments.deletedAt)));
    if (own.length !== ids.length) return null;
  }
  const saved = await savedTaskSession(db, input, lockWriter);
  // The writer was claimed before this failed start, whichever of the two was made first.
  if (!saved?.lastRunId || await startedAfter(db, { companyId: input.companyId, runId: source.id, otherRunId: saved.lastRunId }) || (source.sessionId && source.sessionId !== saved.sessionId)) return null;
  if ("stopPending" in source) return { stopPending: true as const, cleanupInFlight: source.cleanupInFlight };
  // Fork: a keep that its receiver could only refuse is no keep. That includes a pointer that names the fallen start itself.
  const keptOnce = "keptOnce" in source;
  const writer = { id: saved.id, lastRunId: saved.lastRunId, sessionId: saved.sessionId, driverKind: saved.driverKind, ...(keptOnce ? { keptOnce } : {}) };
  const chain = input.retry || keptOnce ? await failedStartChain(db, input, { ...writer, failedStartId: source.id }, undefined, input.preview) : null;
  if ((input.retry || keptOnce) && !chain) return null;
  return input.preview && chain ? { ...writer, firstFailedStartId: chain.first } : writer;
}

/** Before writer pins, a controller interruption or a refused stage upload could record this keep.
 * Under the task lock, recover the ID only from an unchanged pointer that
 * predates that attempt and agrees with its recorded conversation. */
export async function legacyPreTurnWriter(db: Reader, input: Required<Source>) {
  const source = await preTurnFailure(db, input, "legacy");
  if (!source || source.mode !== "native" || !source.sessionId ||
      !(failedOnlyOnControllerLease(source) || failedAtRunnerStageUpload(source))) return null;
  const saved = await savedTaskSession(db, input, true);
  const checkpoint = record(source.checkpoint);
  if (!saved?.nativeSessionId || saved.nativeSessionId !== source.sessionId || saved.createdAt >= source.createdAt
    || saved.pointerCreated >= source.createdAt || saved.pointerUpdated >= source.createdAt
    || checkpoint.sessionId !== saved.threadId || checkpoint.providerSessionId !== saved.providerSessionId) return null;
  return { id: saved.id, lastRunId: saved.lastRunId, sessionId: saved.sessionId, driverKind: saved.driverKind };
}

export function samePreTurnWriter(expected: unknown, current: Awaited<ReturnType<typeof preTurnRetrySession>>) {
  const pin = record(expected);
  return current !== null && pin.id === current.id && pin.lastRunId === current.lastRunId
    && pin.sessionId === current.sessionId && pin.driverKind === current.driverKind;
}

// Fork: a claim is not a launch. Only a settled cancellation with positive
// startup or predecessor-wait proof may be crossed. A late turn still wins.
async function cancelledBeforeLaunch(db: AttemptReader, binding: Task, runId: string) {
  const { companyId, agentId, issueId } = binding;
  const [row] = await db.select({ run: heartbeatRuns, coordinator: nativeRunFinalizations,
    worked: providerWork({ companyId, runId }) }).from(heartbeatRuns)
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId),
      eq(boundRunIssueIdSql(), issueId), eq(heartbeatRuns.status, "cancelled")));
  if (!row || row.worked || !row.run.finishedAt || row.run.sessionIdAfter || row.run.resultJson?.firstTurnDispatchCommitted ||
      record(row.run.resultJson?.executionRecovery).providerWorkStarted === true || row.coordinator?.resultId ||
      row.coordinator?.failureDetail?.providerEventsExist === true) return false;
  const { isCancelledNativeStartup } = await import("../cancelled-native-startup.js");
  const { nativeRunOnlyWaitedForPredecessor } = await import("../native-local-process-stop.js");
  return await isCancelledNativeStartup(db as Db, row.run, row.coordinator ?? undefined) ||
    await nativeRunOnlyWaitedForPredecessor(db as Db, { companyId, runId });
}

// Fork: a person's Retry or a recorded recovery can skip several failed
// starts. Check the whole interval, not just the failure nearest the press.
async function failedStartChain(db: AttemptReader, binding: Task, pin: Record<string, unknown>, receiverId?: string, preview = false) {
  if (typeof pin.failedStartId !== "string" || !isUuidLike(pin.failedStartId)) return null;
  const newest = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, conversation: heartbeatRuns.nativeSessionId,
    finishedAt: heartbeatRuns.finishedAt, openedLater: openedAfterMade(pin.failedStartId),
    // Its last claim. One that was put back into the queue keeps its first start time. A claim record from after its end was written anew.
    claimedAt: sql<Date | null>`case when ${lastClaimAt()} <= ${heartbeatRuns.finishedAt} then ${lastClaimAt()} else ${heartbeatRuns.startedAt} end`.mapWith(heartbeatRuns.startedAt),
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId),
    eq(boundRunIssueIdSql(), binding.issueId), receiverId ? ne(heartbeatRuns.id, receiverId) : undefined,
    // A cancelled queue entry without any execution is not a failed start.
    // Exclude it before the limit, both at the press and on the worker.
    not(and(eq(heartbeatRuns.status, "cancelled"), isNull(heartbeatRuns.runnerInstanceId), noRetainedExecutionPredicate())!)))
    .orderBy(desc(lastStartedAt()), desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(NATIVE_RESUME_CANDIDATE_WINDOW + MOST_TRIES); // A wait for the saved conversation can make so many more.
  // Fork: read again while its receiver already stands, a keep looks back from the fallen start and stays the same.
  const rows = pin.keptOnce === true && !receiverId
    ? newest.slice(Math.max(0, newest.findIndex(row => row.id === pin.failedStartId))) : newest;
  // Fork: an older controller could publish the quarantined attachment
  // itself. Its proved, never-authenticated follower counts as a failed
  // start, not a writer. Do not change the pointer the receiver must match.
  let writer = pin.lastRunId;
  if (typeof writer === "string" && rows.some(row => row.id === writer && row.status === "failed")) {
    const follower = await preTurnFailure(db, { ...binding, runId: writer, preview });
    if (follower?.errorCode === "native_continuation_requires_reconciliation" && follower.journal &&
        "retiredLeases" in follower && follower.inherited && follower.sessionId === pin.sessionId) writer = follower.inherited;
  }
  const attempts: typeof rows = [];
  // Fork: another conversation of the task can have answered since this one's last turn, for example when the task got two starts at once.
  // If that answer was over before the failed start was last claimed, that start chose this conversation all the same. So the answer is neither a
  // failed start nor the writer. Whether the task still names this conversation is checked separately, against the pointer.
  const failedStartClaimedAt = rows.find(row => row.id === pin.failedStartId)?.claimedAt;
  let sinceOtherAnswer = Infinity;
  for (const row of rows) {
    if (row.status === "cancelled" && await cancelledBeforeLaunch(db, binding, row.id)) continue;
    if (row.openedLater) return null;
    if (row.status === "succeeded" && row.id !== writer && row.conversation && row.conversation !== pin.sessionId
      && row.finishedAt && failedStartClaimedAt && row.finishedAt < failedStartClaimedAt) {
      sinceOtherAnswer = Math.min(sinceOtherAnswer, attempts.length);
      continue;
    }
    attempts.push(row);
    if (row.id === writer || row.status === "succeeded") break;
  }
  // At the press, stop scanning failed starts at the last success. Its
  // publication can still be in flight. On the worker it MUST be the verified writer.
  const end = attempts.findIndex(row => row.id === writer || row.status === "succeeded");
  if (receiverId && attempts[end]?.id !== writer) return null;
  if (end < 1 || attempts[0]?.id !== pin.failedStartId) return null;
  let earlierSignInMiss = false;
  const portTakenEarlier: string[] = [];
  for (const [index, { id }] of attempts.slice(0, end).entries()) {
    if (!index && !receiverId) continue;
    const failed = await preTurnFailure(db, { ...binding, runId: id, preview, personRetry: pin.personRetry === true && id === pin.failedStartId, pinned: pin });
    // Fork: a start that was itself to begin a new conversation in the place of this one has a session of its own.
    const replacing = record(failed?.contextSnapshot?.replacesSavedSession), anew = replacing.receivingRunId === id && replacing.sessionId === pin.sessionId;
    if (!failed || (failed.sessionId && failed.sessionId !== pin.sessionId && !anew)) return null;
    // Fork: count a proved miss anywhere in this stretch, even after a transfer refusal. An answer in between shows that the box was reached.
    if (index < sinceOtherAnswer && id !== pin.failedStartId && failed.sessionId === pin.sessionId && failed.detail?.piSignInWait === "await_remote_stop" &&
        "retiredLeases" in failed) earlierSignInMiss = true;
    const box = index < sinceOtherAnswer && id !== pin.failedStartId && portTakenIn(failed.lastRecovery);
    if (box) portTakenEarlier.push(box);
  }
  return { first: attempts[end - 1]!.id, earlierSignInMiss, portTakenEarlier };
}

/** Fork: only silence speaks against a box: no connection, or nothing heard on it until the time was over. A 502 or 504 is
 * silence too: the provider's edge found nothing listening in the box. Any other status, 429 for one, is the edge's own
 * refusal, and a Runner that said hello or hung up is there. */
export function silentRunnerSignIn(signInProgress: unknown): boolean {
  const { outcome, stage, httpStatus, closeCode } = record(signInProgress);
  return outcome === "deadline" && (stage === null || stage === "endpoint_dialed") && closeCode === undefined
    && (httpStatus === undefined || httpStatus === 502 || httpStatus === 504);
}

/** Fork: how often this run's own Runner was started in its box and nothing was heard from it. */
export function missedRunnerSignIns(recoveryHistory: ReadonlyArray<unknown> | null | undefined): number {
  return (recoveryHistory ?? []).filter(entry => record(entry).reason === "runner_ingress_startup_failed" &&
    silentRunnerSignIn(record(entry).runnerIngressSignIn)).length;
}

/** Fork: the Runner ended because something else held its port. Its own last words say so: its saved state also lists those of its
 * earlier starts, and the same code is on other refusals of the way in. The same words stand before every cause, and only 98, "address
 * in use" on Linux, says that somebody holds the port. */
export const saysPortTaken = (message: string): boolean =>
  /^paperclip-runnerd: runner_ingress_bind_conflict: failed to bind listener: [^\n]*\(os error 98\)/m.test(message);

/** Fork: the sandbox in which this failure of a run met a taken port. Null: it was another failure, or no failure. */
export function portTakenIn(recoveryEntry: unknown): string | null {
  const { providerLeaseId } = record(record(recoveryEntry).runnerPortTaken);
  return typeof providerLeaseId === "string" ? providerLeaseId : null;
}

// Fork: one stopped opening can be a brief outage. A second run that
// could not connect to this very conversation must not return that box
// to service. A person's message is not progress; a new writer is.
export async function repeatedSignInMiss(db: AttemptReader, binding: Required<Source>,
  writer: NonNullable<Awaited<ReturnType<typeof preTurnRetrySession>>>, receiverId?: string) {
  const chain = await failedStartChain(db, binding, { ...writer, failedStartId: binding.runId }, receiverId);
  return chain?.earlierSignInMiss === true;
}

/** Fork: an earlier start of this saved conversation, since its last turn, also ended on the taken port of this sandbox. */
export async function portTakenBefore(db: AttemptReader, binding: Required<Source>, box: string): Promise<boolean> {
  const writer = await preTurnRetrySession(db, binding);
  const chain = writer && await failedStartChain(db, binding, { ...writer, failedStartId: binding.runId });
  return chain?.portTakenEarlier.includes(box) === true;
}

// Fork: a scheduled directory wait copies the old receiver's context; a setup
// replacement need not copy it at all. Only its actual parent can pass on the
// restriction. A failed setup adds a start to prove; a cancelled wait does not.
export async function replacementRetryPin(db: Db, task: Task, parentId: string, receiverId: string) {
  const [parent] = await db.select({ status: heartbeatRuns.status,
    pin: sql<unknown>`${heartbeatRuns.contextSnapshot}->'preTurnRetrySession'` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.agentId, task.agentId),
      eq(boundRunIssueIdSql(), task.issueId), eq(heartbeatRuns.id, parentId), eq(heartbeatRuns.runtimeMode, "legacy"),
      sql`${heartbeatRuns.contextSnapshot}#>'{preTurnRetrySession,personRetry}' = 'true'::jsonb`,
      sql`(${agentDirectoryPreparationWaitPredicate()} or (${heartbeatRuns.status} = 'failed'
        and ${heartbeatRuns.resultJson}#>>'{executionRecovery,kind}' = 'bootstrap'))`));
  if (!parent) return null;
  const pin = record(parent.pin);
  if (pin.receivingRunId !== parentId || typeof pin.failedStartId !== "string" || !isUuidLike(pin.failedStartId)) return { refused: true };
  return { ...pin, failedStartId: parent.status === "failed" ? parentId : pin.failedStartId, receivingRunId: receiverId };
}

/** Fork: a server reset for a withdrawn or blocked start. Check only at opening:
 * neither a bare retry link nor a copied wake can authorize a saved session. */
export async function unbegunStartWriter(db: Db, binding: Required<Source>, context: Record<string, unknown>,
  person: string, writerId: string, sessionId: string) {
  const { companyId, agentId, issueId, runId } = binding;
  const { FRESH_CONTINUATION_SCHEMA } = await import("../fresh-continuation-fallback.js");
  const actionId = context.recoveryActionId;
  const input = record(context.savedInputFreshContinuation);
  const source = context.previousRunId;
  if (typeof source !== "string" || !isUuidLike(source)) return false;
  if (actionId != null && (typeof actionId !== "string" || !isUuidLike(actionId))) return false;
  if (!actionId && (input.schema !== FRESH_CONTINUATION_SCHEMA || input.sourceRunId !== source)) return false;
  const [action] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    eq(issueRecoveryActions.returnOwnerAgentId, agentId), eq(issueRecoveryActions.status, "resolved"),
    eq(issueRecoveryActions.outcome, "restored"),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}
      and ${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${source}`,
    actionId ? and(eq(issueRecoveryActions.id, actionId),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,delivery}' = 'recorded'
        and ${issueRecoveryActions.evidence}->>'continuationRunId' = ${runId}`)
      : sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,delivery}' = 'saved_input'
        and ${issueRecoveryActions.evidence}->>'continuationDelivery' = 'not_requested'`)).limit(1);
  if (!action) return false;
  const saved = await savedTaskSession(db, binding);
  if (saved?.lastRunId !== writerId || saved.nativeSessionId !== sessionId) return false;
  const rows = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, code: heartbeatRuns.errorCode,
    person: heartbeatRuns.responsibleUserId, agent: heartbeatRuns.agentId,
    withdrawnBy: sql<string | null>`${heartbeatRuns.resultJson}->>'supersededByUserId'`,
    reset: sql<boolean>`${heartbeatRuns.contextSnapshot}->>'forceFreshSession' = 'true'`,
    serverOnly: sql<boolean>`${heartbeatRuns.contextSnapshot}->>'freshOnlyAfterUnfinishedRun' = 'true'`,
    unclaimed: sql<boolean>`${heartbeatRuns.finishedAt} is not null and ${heartbeatRuns.runnerInstanceId} is null
      and ${heartbeatRuns.resultJson}->>'firstTurnDispatchCommitted' is distinct from 'true'
      and ${heartbeatRuns.resultJson}#>>'{executionRecovery,providerWorkStarted}' is distinct from 'true'
      and ${noRetainedExecutionPredicate()}`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(boundRunIssueIdSql(), issueId),
    ne(heartbeatRuns.id, runId))).orderBy(desc(lastStartedAt()), desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id))
    .limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  const end = rows.findIndex(row => row.id === writerId);
  if (end < 1 || rows[end]?.status !== "succeeded" || rows[0]?.id !== source || rows[0].status !== "cancelled") return false;
  let earlierCancellation: string | undefined;
  for (const row of rows.slice(0, end).reverse()) {
    if (row.agent !== agentId || row.person !== person) return false;
    if (row.status === "cancelled") {
      // A blocked replacement that already owed a reset cannot undo that
      // earlier decision. A second withdrawal must account for both people.
      if (!row.unclaimed || row.code !== rows[0].code || (row.reset && !row.serverOnly)) return false;
      if (row.code === "scheduled_retry_superseded") {
        if (row.withdrawnBy !== person) return false; // including pre-upgrade rows without attribution
      } else if (row.code !== "issue_dependencies_blocked" || row.reset) return false;
      earlierCancellation = row.id;
    } else {
      const failed = await inspectPreTurnFailure(db, { ...binding, runId: row.id }, "resume", earlierCancellation);
      // A Stop that is still pending is no proof either.
      if (!failed || "stopPending" in failed || failed.sessionId !== sessionId) return false;
    }
  }
  const { nativeSessionLineage } = await import("../managed-ai-session-personal-use.js");
  const lineage = await nativeSessionLineage(db, { companyId, agentId, nativeSessionId: sessionId });
  return lineage.persons.length === 1 && lineage.persons[0] === person &&
    lineage.runs.every(run => run.taskId === issueId && run.actors.every(actor => actor === person));
}

// Recheck under the claim lock and again when the opening is prepared.
// Losing proof of no work must take the exact-resume refusal path. A new
// author instead requires a new conversation for this same input.
export async function checkPreTurnOpening(db: Db, binding: Required<Source>, responsibleUserId: string | null,
  context: Record<string, unknown>) {
  const pin = record(context.preTurnRetrySession);
  if (!pin.failedStartId || pin.receivingRunId !== binding.runId || pin.refused) return false;
  const verifiedRetrySourceId = (await failedStartChain(db, binding, pin, binding.runId))?.first;
  if (!verifiedRetrySourceId && pin.keptOnce !== true) {
    context.preTurnRetrySession = { ...pin, refused: true };
    return true;
  }
  // Fork: a conversation kept once whose proof is gone isn't refused. This start begins anew, as without the keep.
  if (verifiedRetrySourceId) {
    const { restartInputChangesPerson } = await import("../fresh-continuation-fallback.js");
    if (!await restartInputChangesPerson(db, { ...binding, responsibleUserId, context, verifiedRetrySourceId })) return false;
  }
  delete context.preTurnRetrySession;
  context.forceFreshSession = true;
  return true;
}

/** Fork: the conversation was kept once, and its folder was given up since: something else may have written into it. The
 * conversation can only be opened there, so this start begins a new one instead of refusing itself. */
export async function keptOnceInAnotherFolder(db: Reader, companyId: string, pin: Record<string, unknown>, remoteCwd: string | null): Promise<boolean> {
  if (pin.keptOnce !== true || typeof pin.lastRunId !== "string" || !isUuidLike(pin.lastRunId) || !remoteCwd) return false;
  const [writer] = await db.select({ folder: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,workingDirectory}'` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, pin.lastRunId)));
  return !!writer?.folder?.startsWith("/") && writer.folder !== remoteCwd;
}

// Fork: a new conversation's own start can write a record before its turn, for its goal. That one names no run and no conversation, and is not another.
const namesConversation = () => or(isNotNull(agentTaskSessions.lastRunId), sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' is not null`);

// Fork: a message, or a Retry, can be bound to a saved conversation that its run can't go on in. The run then begins a new one, but it may
// replace only the record that it was bound to. `replacesSavedSession` names that as the pin did: row, last writer and session. Compare the row
// itself. A new conversation needs nothing from that writer's run, so a checkpoint that is gone does not matter here. A record that somebody
// reset does not either: nothing came in its place that could be lost.
async function recordStillReplaceable(db: AttemptReader, task: Task, saved: Record<string, unknown>, lockForDispatch = false) {
  if (![saved.id, saved.lastRunId].every(id => typeof id === "string" && isUuidLike(id)) || typeof saved.sessionId !== "string") return false;
  const query = db.select({ id: agentTaskSessions.id, lastRunId: agentTaskSessions.lastRunId,
    sessionId: sql<string | null>`${agentTaskSessions.sessionParamsJson}->>'sessionId'` }).from(agentTaskSessions)
    .where(and(eq(agentTaskSessions.companyId, task.companyId), eq(agentTaskSessions.agentId, task.agentId),
      eq(agentTaskSessions.taskKey, task.issueId), eq(agentTaskSessions.adapterType, "paperclip_runner"), namesConversation()));
  return (await (lockForDispatch ? query.for("share") : query))
    .every(row => row.id === saved.id && row.lastRunId === saved.lastRunId && row.sessionId === saved.sessionId);
}

/** The start that a run tries again. A copied context can still name an older one, so the run's own link comes first. */
function triedAgain(retryOfRunId: string | null, context: Record<string, unknown>) {
  const id = [retryOfRunId, context.retryOfRunId, context.previousRunId].find(value => typeof value === "string");
  return typeof id === "string" && isUuidLike(id) ? id : null;
}

const inputIds = (context: Record<string, unknown>) => [...new Set([...queuedCommentIdsFromRunContext(context), context.wakeCommentId, context.commentId]
  .filter((id): id is string => typeof id === "string"))];

/** Whether somebody asked for one of these runs. The server's own Retry acts in a user's name, and says so on its receipt. */
async function askedAnew(db: Reader, companyId: string, runIds: string[]) {
  const [asked] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    inArray(agentWakeupRequests.runId, runIds), eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`not exists (select 1 from agent_wakeup_requests receipt where receipt.company_id = ${companyId} and receipt.run_id = ${agentWakeupRequests.runId}
      and receipt.payload#>>'{taskRetry,initiatedBy}' in ('restart_recovery', 'provider_limit_reset'))`)).limit(1);
  return !!asked;
}

/** Fork: every lane that tries a failed start again (a reconciled execution, a scheduled retry, a replacement, the server's own Retry) makes
 * its own context, and most of them know nothing of the record. So a run asks the starts that it tries again. What it finds holds while
 * none of them had a turn admitted and the server by itself tries the same input. A new message, or a Retry that somebody pressed, is
 * judged afresh. Returns only the record. Whether this run goes on there, replacePinnedSession decides anew: what an earlier try could not go
 * on in can fit again by now. A Retry gets its pin back as well, and with it every check that the pin stands for. */
export async function carryReplacedSession(db: Db, binding: Required<Source>, run: { retryOfRunId: string | null; openedSessionId: string | null },
  context: Record<string, unknown>) {
  const inherited = record(context.replacesSavedSession), own = inherited.receivingRunId === binding.runId;
  if (own && (inherited.admitted || run.openedSessionId)) return null;
  const saved = own ? inherited : await recordOfEarlierTries(db, binding, run.retryOfRunId, context);
  delete context.replacesSavedSession;
  // The context of a try that waited, or of this run itself before it was prepared again, still says that it was to begin anew.
  if (inherited.receivingRunId && inherited.stays !== true) delete context.forceFreshSession;
  if (saved?.stays === true) context.forceFreshSession = true;
  const pin = record(context.preTurnRetrySession);
  // At its claim a run can have got a pin that only names the writer. That one doesn't ask whether somebody else has written since.
  if (saved?.failedStartId && saved.keptOnce !== true && context.forceFreshSession !== true && !run.openedSessionId && !(pin.receivingRunId === binding.runId && pin.failedStartId))
    context.preTurnRetrySession = conditionOf(saved, binding.runId);
  return saved;
}

async function recordOfEarlierTries(db: Db, binding: Required<Source>, retryOfRunId: string | null, context: Record<string, unknown>) {
  const field = (name: string) => sql<unknown>`${heartbeatRuns.contextSnapshot}->${name}`;
  const tries = [binding.runId];
  let found: { saved: Record<string, unknown>; since: string[] } | null = null, failed: string | null = null;
  for (let next = triedAgain(retryOfRunId, context), input = inputIds(context); next && !tries.includes(next);) {
    const [run] = await db.select({ id: heartbeatRuns.id, retryOfRunId: heartbeatRuns.retryOfRunId, status: heartbeatRuns.status,
      admitted: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb, false)`,
      context: sql<Record<string, unknown>>`jsonb_build_object('wakeCommentIds', ${field("wakeCommentIds")}, 'wakeCommentId', ${field("wakeCommentId")},
        'commentId', ${field("commentId")}, 'retryOfRunId', ${field("retryOfRunId")}, 'previousRunId', ${field("previousRunId")},
        'replacesSavedSession', ${field("replacesSavedSession")}, 'preTurnRetrySession', ${field("preTurnRetrySession")})`,
    }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId),
      eq(boundRunIssueIdSql(), binding.issueId), eq(heartbeatRuns.id, next)));
    if (!run) break;
    const own = (value: unknown) => record(value).receivingRunId === run.id ? record(value) : null;
    const condition = own(run.context.replacesSavedSession), pin = own(run.context.preTurnRetrySession), before = inputIds(run.context);
    if (run.admitted || condition?.admitted || !input.every(id => before.includes(id))) break;
    const open = pin && !pin.refused && !pin.resumes ? pin : null;
    // A Retry has to prove the newest start that failed. One that only waited was cancelled, and failedStartChain passes over it once it is proven.
    if (run.status !== "cancelled") failed ??= run.id;
    if (condition || open) found = { saved: { ...(condition ?? open)!, ...((condition ?? open)!.failedStartId && failed ? { failedStartId: failed } : {}) }, since: [...tries] };
    if (condition || pin?.resumes) break;
    tries.push(run.id);
    next = triedAgain(run.retryOfRunId, run.context);
    input = before;
  }
  return !found || await askedAnew(db, binding.companyId, found.since) ? null : found.saved;
}

/** What a run is bound to. Without its own proof a Retry stays refused: assertReplacesSavedSession asks for it. Not of a conversation kept
 * once (checkPreTurnOpening). */
const conditionOf = ({ id, lastRunId, sessionId, driverKind, failedStartId, personRetry, keptOnce }: Record<string, unknown>, receivingRunId: string) =>
  ({ id, lastRunId, sessionId, driverKind, ...(failedStartId && keptOnce !== true ? { failedStartId, personRetry } : {}), receivingRunId });

/** Fork: call this once the general check has said whether the run goes on in the saved conversation. If it does not, a pin demands what
 * cannot be, and the message would wait until somebody acts. The run then need not go on there, but the record stays a condition until a
 * turn is admitted. Where another record has taken its place, the pin stands, and with it the refusal. */
export async function replacePinnedSession(db: Db, binding: Required<Source>, openedSessionId: string | null, context: Record<string, unknown>,
  goesOn: boolean, undecided: Record<string, unknown> | null) {
  const own = record(context.preTurnRetrySession), pinned = own.receivingRunId === binding.runId && !own.refused;
  if (goesOn) {
    // A later try then knows that this start left nothing undecided.
    if (pinned) context.preTurnRetrySession = { ...own, resumes: true };
    // What is saved now fits, but another record can have come in the place of the one that the message waited for. So that one stays a
    // condition here too, until a turn is admitted.
    if (undecided) context.replacesSavedSession ??= conditionOf(undecided, binding.runId);
    return;
  }
  // A next try can be pinned anew, to what is saved by then. The first of its starts says what the message waited for.
  const saved = undecided ?? (pinned ? own : null);
  if (!saved || context.replacesSavedSession != null || (context.preTurnRetrySession != null && !pinned)) return;
  // A start that had already opened the conversation when the server stopped goes on under its pin.
  if (openedSessionId === saved.sessionId || (pinned && !await recordStillReplaceable(db, binding, saved))) return;
  delete context.preTurnRetrySession;
  // `stays`: a new conversation was due already, because somebody asked for it or somebody else has written. So it is for the next try, whatever
  // the settings are by then.
  context.replacesSavedSession = { ...conditionOf(saved, binding.runId), ...(context.forceFreshSession === true ? { stays: true } : {}) };
  context.forceFreshSession = true;
}

/** Fork: a newer writer, another record, or late work of a failed start that a Retry skips can withdraw the start of the new conversation until
 * its first turn is admitted. */
export async function assertReplacesSavedSession(db: AttemptReader, binding: Required<Source>, replaces: unknown, stage?: "dispatch") {
  const saved = record(replaces);
  const lostProof = stage === "dispatch" && saved.failedStartId && !await failedStartChain(db, binding, saved, binding.runId);
  if (saved.receivingRunId !== binding.runId || lostProof || !await recordStillReplaceable(db, binding, saved, stage === "dispatch")) {
    throw new NativeCheckpointResumeRefusedError("pre_turn_resume_refused", "The saved conversation changed before a new one could replace it.");
  }
}

/** This restriction never supplies a session. Selection must already have rebound the same saved
 * thread, and Reset Sessions or a newer writer can still withdraw it before Runner admission. */
export async function assertPreTurnRetrySession(db: AttemptReader, binding: Required<Source>,
  saved: unknown, checkpoint: PersistedNativeSession | null | undefined, stage?: "dispatch") {
  const pin = record(saved);
  const pointer = await savedTaskSession(db, binding, stage === "dispatch");
  const lostProof = stage === "dispatch" && pin.failedStartId && !await failedStartChain(db, binding, pin, binding.runId);
  if (pin.refused || lostProof || !pointer || !pointer.nativeSessionId || !pointer.threadId || !pointer.providerSessionId || pin.receivingRunId !== binding.runId
    || pointer.id !== pin.id || pointer.lastRunId !== pin.lastRunId || pointer.sessionId !== pin.sessionId
    || !checkpoint || checkpoint.identity.sessionId !== pin.sessionId || checkpoint.sessionId !== pointer.threadId
    || checkpoint.providerSessionId !== pointer.providerSessionId || checkpoint.providerRecoveryPolicy !== "same_session_only") {
    throw new NativeCheckpointResumeRefusedError("pre_turn_resume_refused", "The saved conversation could not be resumed after the failed start.");
  }
}
