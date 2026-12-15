import { randomUUID } from "node:crypto";
import { mkdir, readdir, rename } from "node:fs/promises";
import path from "node:path";
import { and, desc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import {
  agentWakeupRequests,
  executionWorkspaces,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  type Db,
} from "@paperclipai/db";
import {
  NATIVE_LOSS_CANDIDATE_UNUSABLE,
  NATIVE_MIDTURN_BOX_LOSS_KEY,
  deduplicateInterruptedInputs,
  electMidTurnRecoveryOutcome,
  formatMidTurnAgentNotice,
  formatMidTurnPersonNotice,
  proveMidTurnBoxLoss,
  readConversationGeneration,
  readNativeMidTurnBoxLoss,
  recordMidTurnBoxLossDisposition,
  type CandidateArtifactVerifier,
  type InterruptedInputRecord,
  type NativeMidTurnBoxLossDisposition,
  type RejectedLossCandidate,
} from "./native-midturn-loss.js";
import {
  abandonMidTurnLostWorkspaceEpoch,
  type AbandonMidTurnWorkspaceResult,
} from "./native-midturn-workspace.js";
import { logActivity } from "../activity-log.js";
import { accountingForScheduledRetry, executionRetryAttemptCount } from "../execution-recovery-attempt.js";
import { notifyIssueAttentionRetentionWork } from "../retention-work-notifications.js";
import { notifyScheduledRetryDispatch } from "../run-dispatch-notifications.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";

export type QuarantineMidTurnControllerResult = {
  quarantined: boolean;
  quarantineDir: string | null;
  movedEntries: string[];
};

/**
 * Controller quarantine:
 * Preserves B's retired hot controller state (`control-plane/` and `authority-epochs/` rotation
 * archives) out of the active `stateRoot` into a sibling quarantine directory BEFORE rehydrating
 * R's authenticated DB checkpoint into `stateRoot`. Never deletes raw evidence; a crash after
 * quarantine can rehydrate cleanly from R's pinned Postgres checkpoint.
 */
export async function quarantineRetiredMidTurnControllerRoot(
  stateRoot: string,
  lostRunId: string,
): Promise<QuarantineMidTurnControllerResult> {
  const entries = await readdir(stateRoot).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return [];
    throw error;
  });
  const toMove = entries.filter(name => name === "control-plane" || name === "authority-epochs");
  if (toMove.length === 0) {
    return { quarantined: false, quarantineDir: null, movedEntries: [] };
  }
  const quarantineDir = path.join(stateRoot, `.midturn-quarantine-${lostRunId.slice(0, 12)}-${Date.now()}`);
  await mkdir(quarantineDir, { recursive: true, mode: 0o700 });
  const movedEntries: string[] = [];
  for (const name of toMove) {
    await rename(path.join(stateRoot, name), path.join(quarantineDir, name));
    movedEntries.push(name);
  }
  return { quarantined: true, quarantineDir, movedEntries };
}

export type SettleMidTurnBoxLossResult =
  | {
      settled: true;
      disposition: NativeMidTurnBoxLossDisposition;
      workspaceAbandonment: AbandonMidTurnWorkspaceResult | null;
      personNotice: string;
      agentNotice: string;
    }
  | { settled: false; reason: string };

/**
 * M7: Collects all interrupted inputs for a lost run — wake comment, queued continuation comments
 * from `contextSnapshot`, and applied steers from `heartbeat_run_events` (`turn.steered` / `turn.steer`).
 */
export async function collectInterruptedInputsForLostRun(
  db: Db,
  input: {
    companyId: string;
    lostRunId: string;
    contextSnapshot: unknown;
    extra?: readonly InterruptedInputRecord[];
  },
): Promise<InterruptedInputRecord[]> {
  const collected: InterruptedInputRecord[] = [...(input.extra ?? [])];
  const ctx =
    input.contextSnapshot && typeof input.contextSnapshot === "object"
      ? (input.contextSnapshot as Record<string, unknown>)
      : {};
  if (typeof ctx.wakeCommentId === "string" && ctx.wakeCommentId.length > 0) {
    collected.push({ kind: "wake", id: ctx.wakeCommentId });
  }
  const wake =
    ctx.paperclipWake && typeof ctx.paperclipWake === "object"
      ? (ctx.paperclipWake as Record<string, unknown>)
      : {};
  if (Array.isArray(wake.comments)) {
    for (const c of wake.comments) {
      if (c && typeof c === "object" && typeof (c as Record<string, unknown>).id === "string") {
        collected.push({ kind: "queued", id: String((c as Record<string, unknown>).id) });
      }
    }
  }
  if (Array.isArray(ctx.queuedCommentIds)) {
    for (const id of ctx.queuedCommentIds) {
      if (typeof id === "string" && id.length > 0) {
        collected.push({ kind: "queued", id });
      }
    }
  }
  const steerEvents = await db
    .select({
      id: heartbeatRunEvents.id,
      seq: heartbeatRunEvents.seq,
      payload: heartbeatRunEvents.payload,
    })
    .from(heartbeatRunEvents)
    .where(
      and(
        eq(heartbeatRunEvents.companyId, input.companyId),
        eq(heartbeatRunEvents.runId, input.lostRunId),
        inArray(heartbeatRunEvents.eventType, ["turn.steered", "turn.steer"]),
      ),
    );
  for (const ev of steerEvents) {
    const p = ev.payload && typeof ev.payload === "object" ? (ev.payload as Record<string, unknown>) : {};
    const steerId =
      typeof p.commentId === "string" && p.commentId.length > 0
        ? p.commentId
        : typeof p.steerId === "string" && p.steerId.length > 0
          ? p.steerId
          : `steer-${ev.id}`;
    collected.push({ kind: "steer", id: steerId, sourceSeq: ev.seq });
  }
  return deduplicateInterruptedInputs(collected);
}

/**
 * M2: Idempotently posts or updates the server-owned person notice on the task thread,
 * keyed by lost run B (`clientRequestId = "midturn-box-loss:<lostRunId>"`).
 * Updates in-place if a later reselection changes the outcome (zero duplicate notices).
 */
export async function upsertMidTurnPersonNoticeComment(
  db: Db,
  input: {
    companyId: string;
    issueId: string;
    lostRunId: string;
    existingNoticeId: string | null;
    body: string;
    conversationSessionGeneration: number;
  },
): Promise<string> {
  const clientRequestId = `midturn-box-loss:${input.lostRunId}`;
  const targetId =
    input.existingNoticeId ??
    (
      await db
        .select({ id: issueComments.id })
        .from(issueComments)
        .where(
          and(
            eq(issueComments.companyId, input.companyId),
            eq(issueComments.issueId, input.issueId),
            eq(issueComments.clientRequestId, clientRequestId),
          ),
        )
        .limit(1)
    )[0]?.id ??
    null;

  if (targetId) {
    await db
      .update(issueComments)
      .set({ body: input.body, updatedAt: new Date() })
      .where(and(eq(issueComments.id, targetId), eq(issueComments.companyId, input.companyId)));
    return targetId;
  }

  const [inserted] = await db
    .insert(issueComments)
    .values({
      companyId: input.companyId,
      issueId: input.issueId,
      authorType: "system",
      createdByRunId: input.lostRunId,
      clientRequestId,
      conversationSessionGeneration: input.conversationSessionGeneration,
      body: input.body,
      presentation: {
        kind: "system_notice",
        tone: "warning",
        title: "Machine lost mid-turn",
        density: "compact",
        detailsDefaultOpen: false,
      },
    })
    .returning({ id: issueComments.id });
  await logActivity(db, {
    companyId: input.companyId,
    actorType: "system",
    actorId: "native-midturn-recovery",
    action: "issue.comment_added",
    entityType: "issue",
    entityId: input.issueId,
    runId: input.lostRunId,
    details: { commentId: inserted!.id, reason: "midturn_box_loss_notice" },
  });
  return inserted!.id;
}

/**
 * Mid-turn box loss settlement producer:
 * Proves mid-turn box loss on B, elects the newest complete save in B's session lineage,
 * holds B's row lock across disposition write + idempotent person notice upsert + notice-id
 * writeback (preventing duplicate system notices under concurrent settles), and idempotently
 * abandons B's dirty remote workspace epoch.
 */
export async function settleMidTurnBoxLoss(
  db: Db,
  input: {
    companyId: string;
    issueId: string;
    lostRunId: string;
    workspaceId?: string | null;
    workspaceEpoch?: number | null;
    interruptedInputs?: readonly InterruptedInputRecord[];
    excludedNoWorkRunIds?: readonly string[];
    previouslyRejected?: readonly RejectedLossCandidate[];
    verifyCandidate?: CandidateArtifactVerifier;
    personNoticeId?: string | null;
    nextMessageAlreadySaved?: boolean;
  },
): Promise<SettleMidTurnBoxLossResult> {
  const proof = await proveMidTurnBoxLoss(db, {
    companyId: input.companyId,
    issueId: input.issueId,
    runId: input.lostRunId,
    workspaceEpoch: input.workspaceEpoch,
  });
  if (!proof.proven) {
    return { settled: false, reason: proof.reason };
  }

  const { run, allocation } = proof;
  const existingDisposition = readNativeMidTurnBoxLoss(run.runnerProfileJson);
  const generation = readConversationGeneration(run.contextSnapshot);
  const priorRejected: RejectedLossCandidate[] = [];
  if (existingDisposition) {
    if (existingDisposition.outcome.kind === "rewind" || existingDisposition.outcome.kind === "history") {
      priorRejected.push(...existingDisposition.outcome.rejectedCandidates);
    }
  }
  const mergedRejectedMap = new Map<string, RejectedLossCandidate>();
  for (const r of [...priorRejected, ...(input.previouslyRejected ?? [])]) {
    mergedRejectedMap.set(r.runId, r);
  }
  const previouslyRejected = [...mergedRejectedMap.values()];

  const election = await electMidTurnRecoveryOutcome(db, {
    companyId: input.companyId,
    issueId: input.issueId,
    agentId: run.agentId,
    lostRunId: run.id,
    lostSessionId: run.nativeSessionId,
    conversationSessionGeneration: generation,
    beforeCreatedAt: run.createdAt,
    previouslyRejected,
    verifyCandidate: input.verifyCandidate,
  });

  const checkpoint =
    run.runnerProfileJson && typeof run.runnerProfileJson === "object"
      ? ((run.runnerProfileJson as Record<string, unknown>).sessionCheckpoint as Record<string, unknown> | undefined)
      : undefined;
  const lostProviderSessionId =
    typeof checkpoint?.providerSessionId === "string"
      ? checkpoint.providerSessionId
      : typeof checkpoint?.sessionId === "string"
        ? checkpoint.sessionId
        : null;

  const interruptedInputs = await collectInterruptedInputsForLostRun(db, {
    companyId: input.companyId,
    lostRunId: run.id,
    contextSnapshot: run.contextSnapshot,
    extra: [...(existingDisposition?.interruptedInputs ?? []), ...(input.interruptedInputs ?? [])],
  });

  // Hold B's row lock across disposition record, person-notice upsert, and personNoticeId writeback
  // so concurrent settles serialize cleanly and never insert duplicate system comments.
  const { disposition, personNotice } = await db.transaction(async (tx) => {
    const txDb = tx as unknown as Db;
    const [lockedRun] = await tx
      .select({ runnerProfileJson: heartbeatRuns.runnerProfileJson })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId)))
      .for("update")
      .limit(1);
    const lockedExisting = readNativeMidTurnBoxLoss(lockedRun?.runnerProfileJson) ?? existingDisposition;

    let recorded = await recordMidTurnBoxLossDisposition(txDb, {
      companyId: input.companyId,
      issueId: input.issueId,
      agentId: run.agentId,
      conversationSessionGeneration: generation,
      lostRunId: run.id,
      lostSessionId: run.nativeSessionId,
      lostProviderSessionId,
      lostRunnerInstanceId: run.runnerInstanceId,
      allocation,
      interruptedInputs,
      logicalPredecessorRunId: election.logicalPredecessorRunId,
      excludedLostRunIds: [run.id],
      excludedNoWorkRunIds: [
        ...new Set([
          ...(lockedExisting?.excludedNoWorkRunIds ?? []),
          ...(input.excludedNoWorkRunIds ?? []),
        ]),
      ],
      outcome: election.outcome,
      personNoticeId: input.personNoticeId ?? lockedExisting?.personNoticeId ?? null,
      consumedByRunId: lockedExisting?.consumedByRunId ?? null,
    });

    const noticeBody = formatMidTurnPersonNotice(recorded, {
      nextMessageAlreadySaved: input.nextMessageAlreadySaved,
    });

    const postedNoticeId = await upsertMidTurnPersonNoticeComment(txDb, {
      companyId: input.companyId,
      issueId: input.issueId,
      lostRunId: run.id,
      existingNoticeId: recorded.personNoticeId,
      body: noticeBody,
      conversationSessionGeneration: generation,
    });
    if (postedNoticeId !== recorded.personNoticeId) {
      recorded = await recordMidTurnBoxLossDisposition(txDb, {
        ...recorded,
        personNoticeId: postedNoticeId,
      });
    }
    return { disposition: recorded, personNotice: noticeBody };
  });

  const workspaceAbandonment = input.workspaceId
    ? await abandonMidTurnLostWorkspaceEpoch(db, {
        companyId: input.companyId,
        issueId: input.issueId,
        workspaceId: input.workspaceId,
        lostRunId: run.id,
      })
    : null;

  return {
    settled: true,
    disposition,
    workspaceAbandonment,
    personNotice,
    agentNotice: formatMidTurnAgentNotice(disposition),
  };
}

/**
 * M5: Called when restore or provider open proves the currently elected candidate R's bytes are
 * unusable (`native_loss_candidate_unusable`). Records R in `previouslyRejected`, re-elects a
 * strictly older candidate (or `history`/`first`), bumps disposition version, and updates the
 * posted person notice in-place so the next attempt never loops on the same bad R.
 */
export async function reselectMidTurnLossAfterCandidateUnusable(
  db: Db,
  input: {
    companyId: string;
    issueId: string;
    lostRunId: string;
    failedCandidateRunId: string;
    component: RejectedLossCandidate["component"];
    reason: RejectedLossCandidate["reason"];
    nextMessageAlreadySaved?: boolean;
  },
): Promise<SettleMidTurnBoxLossResult> {
  return settleMidTurnBoxLoss(db, {
    companyId: input.companyId,
    issueId: input.issueId,
    lostRunId: input.lostRunId,
    previouslyRejected: [
      {
        runId: input.failedCandidateRunId,
        component: input.component,
        reason: input.reason,
      },
    ],
    nextMessageAlreadySaved: input.nextMessageAlreadySaved,
  });
}

const MIDTURN_RESELECT_MAX_SUCCESSOR_RUNS = 8;

/**
 * Materializes a new successor run C2 (status `scheduled_retry`, `retryOfRunId = C.id`) for the
 * same saved input after C failed terminally with `native_loss_candidate_unusable`. Because C's
 * `piHistoryBranchBinding` is write-once immutable (bound to rejected candidate R1), scheduling
 * a fresh run C2 guarantees C2 gets a clean binding pointing at the newly elected candidate R2
 * (or `history`/`first`) without ever mutating C or re-driving C against a stale binding.
 */
export async function materializeMidTurnReselectedSuccessorRun(
  db: Db,
  input: {
    companyId: string;
    issueId: string;
    agentId: string;
    failedRunId: string;
    lostRunId: string;
  },
): Promise<{ successorRunId: string; alreadyScheduled: boolean } | null> {
  return db.transaction(async (tx) => {
    const [run] = await tx
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, input.companyId),
          eq(heartbeatRuns.id, input.failedRunId),
          eq(heartbeatRuns.agentId, input.agentId),
          eq(heartbeatRuns.nativeIssueId, input.issueId),
        ),
      )
      .for("update");
    if (!run || run.runtimeMode !== "native" || nativeRunHasStopRequest(run.resultJson)) {
      return null;
    }

    const [existing] = await tx
      .select({ id: heartbeatRuns.id })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, input.companyId),
          eq(heartbeatRuns.retryOfRunId, run.id),
        ),
      )
      .limit(1);
    if (existing) {
      return { successorRunId: existing.id, alreadyScheduled: true };
    }

    const attempt = executionRetryAttemptCount(run, NATIVE_LOSS_CANDIDATE_UNUSABLE) + 1;
    if (attempt > MIDTURN_RESELECT_MAX_SUCCESSOR_RUNS) {
      return null;
    }

    const now = new Date();
    const successorRunId = randomUUID();
    const priorContext =
      run.contextSnapshot && typeof run.contextSnapshot === "object"
        ? { ...(run.contextSnapshot as Record<string, unknown>) }
        : {};
    delete priorContext.forceFreshSession;
    const contextSnapshot: Record<string, unknown> = {
      ...priorContext,
      issueId: input.issueId,
      taskId: input.issueId,
      retryOfRunId: run.id,
      retryReason: NATIVE_LOSS_CANDIDATE_UNUSABLE,
      wakeReason: NATIVE_LOSS_CANDIDATE_UNUSABLE,
      midTurnLossReselectLostRunId: input.lostRunId,
      scheduledRetryAttempt: attempt,
      scheduledRetryAt: now.toISOString(),
      executionRetryAccounting: accountingForScheduledRetry(run, NATIVE_LOSS_CANDIDATE_UNUSABLE, attempt),
    };

    await notifyIssueAttentionRetentionWork(tx as unknown as Db, {
      companyId: input.companyId,
      issueId: input.issueId,
      runId: run.id,
    });
    await notifyScheduledRetryDispatch(tx as unknown as Db, {
      companyId: input.companyId,
      runId: run.id,
    });

    const [wake] = await tx
      .insert(agentWakeupRequests)
      .values({
        companyId: run.companyId,
        agentId: run.agentId,
        source: "automation",
        triggerDetail: "system",
        reason: NATIVE_LOSS_CANDIDATE_UNUSABLE,
        status: "queued",
        runId: successorRunId,
        idempotencyKey: `midturn-loss-reselect:${run.companyId}:${run.id}`,
        requestedByActorType: "system",
        requestedByActorId: "native_midturn_recovery",
        payload: contextSnapshot,
      })
      .returning({ id: agentWakeupRequests.id });

    await tx.insert(heartbeatRuns).values({
      id: successorRunId,
      companyId: run.companyId,
      agentId: run.agentId,
      invocationSource: "automation",
      triggerDetail: "system",
      status: "scheduled_retry",
      responsibleUserId: run.responsibleUserId,
      wakeupRequestId: wake!.id,
      retryOfRunId: run.id,
      scheduledRetryReason: NATIVE_LOSS_CANDIDATE_UNUSABLE,
      scheduledRetryAttempt: attempt,
      scheduledRetryAt: now,
      error: "Previous mid-turn recovery candidate was unusable; retrying with newly elected save.",
      errorCode: NATIVE_LOSS_CANDIDATE_UNUSABLE,
      contextSnapshot,
    });

    return { successorRunId, alreadyScheduled: false };
  });
}

/**
 * Atomic failure-transaction helper (mirrors `materializeNativeResumeRefusedContinuation`):
 * Runs candidate reselection + successor run C2 materialization inside a Postgres savepoint of
 * C's terminal failure transaction. Returns `{ successorRunId, alreadyScheduled }` ONLY when both
 * reselection and C2 creation succeeded; returns `null` (rolling back only the savepoint) on
 * reselection failure, `settled: false`, stop request, or retry cap, so the caller falls through
 * to the standard board-owned `blocked` projection with zero silent stalls.
 */
export async function attemptMidTurnReselectSuccessorInTx(
  tx: Db,
  input: {
    companyId: string;
    issueId: string;
    agentId: string;
    failedRunId: string;
    lostRunId: string;
    failedCandidateRunId: string;
    component: RejectedLossCandidate["component"];
    reason: RejectedLossCandidate["reason"];
  },
): Promise<{ successorRunId: string; alreadyScheduled: boolean } | null> {
  try {
    return await tx.transaction(async (sp) => {
      const spDb = sp as unknown as Db;
      const reselected = await reselectMidTurnLossAfterCandidateUnusable(spDb, {
        companyId: input.companyId,
        issueId: input.issueId,
        lostRunId: input.lostRunId,
        failedCandidateRunId: input.failedCandidateRunId,
        component: input.component,
        reason: input.reason,
        nextMessageAlreadySaved: true,
      });
      if (!reselected.settled) return null;
      return materializeMidTurnReselectedSuccessorRun(spDb, {
        companyId: input.companyId,
        issueId: input.issueId,
        agentId: input.agentId,
        failedRunId: input.failedRunId,
        lostRunId: input.lostRunId,
      });
    });
  } catch {
    return null;
  }
}

/**
 * K1(a) production entry point: checks the newest terminal failed native pi_rpc run on
 * `(companyId, issueId, agentId)` that does not yet carry a `nativeMidTurnBoxLoss` disposition;
 * if it proves mid-turn box loss, settles it (disposition + dirty workspace epoch abandonment).
 */
export async function settleUnsettledMidTurnBoxLossForScope(
  db: Db,
  scope: { companyId: string; issueId: string; agentId: string },
): Promise<SettleMidTurnBoxLossResult | null> {
  const recentRuns = await db
    .select({
      id: heartbeatRuns.id,
      status: heartbeatRuns.status,
      contextSnapshot: heartbeatRuns.contextSnapshot,
      runnerProfileJson: heartbeatRuns.runnerProfileJson,
    })
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.companyId, scope.companyId),
        eq(heartbeatRuns.agentId, scope.agentId),
        eq(heartbeatRuns.nativeIssueId, scope.issueId),
        eq(heartbeatRuns.runtimeMode, "native"),
        eq(heartbeatRuns.driverKind, "pi_rpc"),
        isNotNull(heartbeatRuns.finishedAt),
      ),
    )
    .orderBy(desc(heartbeatRuns.finishedAt), desc(heartbeatRuns.createdAt))
    .limit(10);

  for (const candidate of recentRuns) {
    // Stop at any already-succeeded run or already-settled loss disposition.
    if (candidate.status === "succeeded") return null;
    if (
      candidate.runnerProfileJson &&
      typeof candidate.runnerProfileJson === "object" &&
      NATIVE_MIDTURN_BOX_LOSS_KEY in (candidate.runnerProfileJson as Record<string, unknown>)
    ) {
      return null;
    }
    if (!["failed", "interrupted", "timed_out"].includes(candidate.status)) continue;

    const [ws] = await db
      .select({ id: executionWorkspaces.id })
      .from(executionWorkspaces)
      .where(
        and(
          eq(executionWorkspaces.companyId, scope.companyId),
          eq(executionWorkspaces.sourceIssueId, scope.issueId),
          sql`${executionWorkspaces.metadata}->'remoteWorkspace'->>'writerRunId' = ${candidate.id}`,
        ),
      )
      .limit(1);

    const wakeCommentId =
      candidate.contextSnapshot && typeof candidate.contextSnapshot === "object"
        ? (candidate.contextSnapshot as Record<string, unknown>).wakeCommentId
        : undefined;

    const settled = await settleMidTurnBoxLoss(db, {
      companyId: scope.companyId,
      issueId: scope.issueId,
      lostRunId: candidate.id,
      workspaceId: ws?.id ?? null,
      interruptedInputs:
        typeof wakeCommentId === "string" && wakeCommentId.length > 0
          ? [{ kind: "wake", id: wakeCommentId }]
          : [],
    });
    if (settled.settled) return settled;
  }
  return null;
}
