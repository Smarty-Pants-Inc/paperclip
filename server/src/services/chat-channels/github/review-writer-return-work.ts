import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray, or, sql } from "drizzle-orm";
import { agentWakeupRequests, chatActions, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { crashPoint } from "@paperclipai/shared/crash-points";
import { logger } from "../../../middleware/logger.js";
import { githubReviewReturnRead, type GitHubReviewReturnReadResult } from "../../chat-github-client.js";
import { issueExecutionReadiness } from "../../heartbeat/issue-execution-readiness.js";
import { isHeartbeatRunTerminalStatus } from "../../heartbeat/run-lifecycle.js";
import type { WakeupOptions } from "../../heartbeat/run-preparation.js";
import { NATIVE_RUN_PAYLOAD_TOO_LARGE } from "../../native-runtime/native-run-payload-too-large.js";
import { revalidateReturn } from "./review-writer-return-revalidate.js";
import {
  REVIEW_RETURN_CONTEXT_KEY, REVIEW_RETURN_MAX_ATTEMPTS, REVIEW_RETURN_WAKE_REASON, REVIEW_WRITER_RETURN_KIND,
  annotateReviewReturn, isReviewReturnDelivered, isReviewReturnOpen, openReviewReturnAttempt, readReviewReturnAdmissionError, reviewReturnWakeKey,
  inReviewReturnPhase, reviewReturnTraceValue, settleReviewReturn, throwReviewReturnDecision,
  type ReviewReturnResult, type ReviewReturnRow, type ReviewReturnTerminalReason,
} from "./review-writer-return.js";

type Heartbeat = { wakeup: (agentId: string, opts: WakeupOptions) => Promise<unknown> };

const LEASE_MS = 60_000;
const POLL_ADMITTED_MS = 10_000;
const PARK_MS = 30_000;
const ERROR_BACKOFF_MS = 60_000;

const later = (ms: number) => new Date(Date.now() + ms).toISOString();

/**
 * The review-writer return worker. The ledger row is the outbox; every pass
 * reads source, order, authority, owner and recipient from the database, then
 * the writer's readiness, and only then mints and makes the two GitHub reads.
 * Admission, the claim and the seal re-check the same things in their own
 * transactions. A row ends in exactly one end state.
 */
export function reviewWriterReturnService(db: Db, options: { heartbeat: Heartbeat; fetchImpl?: typeof fetch }) {
  /** A ledger write: in the caller's tagged transaction, or in its own transaction tagged "settle". */
  const ledger = <T>(row: ReviewReturnRow, q: Db | undefined, work: (tx: Db) => Promise<T>) =>
    q ? work(q) : inReviewReturnPhase(db, row.id, "settle", work);
  async function park(row: ReviewReturnRow, reason: string, extra: Partial<ReviewReturnResult> = {}, delayMs = PARK_MS, q?: Db) {
    await ledger(row, q, tx => settleReviewReturn(tx, row, { state: "parked", reason, nextAttemptAt: later(delayMs), ...extra }));
  }
  async function end(row: ReviewReturnRow, state: ReviewReturnTerminalReason, reason?: string, extra: Partial<ReviewReturnResult> = {}, q?: Db) {
    await ledger(row, q, tx => settleReviewReturn(tx, row, { state, reason: reason ?? state, ...extra }));
    logger.info({ returnId: row.id, state, reason }, "review return ended");
  }

  /** Admitted and sealed attempts: delivery is the sealed receipt plus an accepted turn after it. */
  function reconcileRun(row: ReviewReturnRow) {
    return inReviewReturnPhase(db, row.id, "recovery", tx => reconcileRunIn(tx, row));
  }
  async function reconcileRunIn(db: Db, row: ReviewReturnRow) {
    const result = row.result!;
    let runId = result.runId ?? null;
    if (!runId && result.wakeId) {
      const [wake] = await db.select({ runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.id, result.wakeId), eq(agentWakeupRequests.companyId, row.companyId))).limit(1);
      runId = wake?.runId ?? null;
    }
    const [run] = runId ? await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, row.companyId))).limit(1) : [];
    if (!run) return readmit(row, "run_missing", {}, true, db);
    if (result.state === "sealed" && result.sealedAt) {
      const [accepted] = await db.select({ createdAt: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.companyId, row.companyId),
        inArray(heartbeatRunEvents.eventType, ["turn.accepted", "turn.started"]),
        sql`${heartbeatRunEvents.createdAt} >= ${result.sealedAt}::timestamptz - interval '1 second'`,
      )).orderBy(asc(heartbeatRunEvents.createdAt)).limit(1);
      if (accepted) {
        crashPoint("review_return.worker.after_accepted_before_settle");
        const state = result.noticeOnly === true || (result.included ?? 0) === 0 ? "notice_only"
          : (result.included ?? 0) < (result.total ?? 0) ? "delivered_partial" : "delivered_full";
        await settleReviewReturn(db, row, { state, acceptedAt: new Date(accepted.createdAt).toISOString(),
          acknowledged: "unknown", followUp: "pending", nextAttemptAt: later(POLL_ADMITTED_MS) });
        logger.info({ returnId: row.id, runId: run.id, state }, "review return delivered");
        return;
      }
    }
    if (!isHeartbeatRunTerminalStatus(run.status)) {
      await db.update(chatActions).set({ result: sql`${chatActions.result} || ${JSON.stringify({ nextAttemptAt: later(POLL_ADMITTED_MS) })}::jsonb` })
        .where(eq(chatActions.id, row.id));
      return;
    }
    // The run ended before an accepted turn.
    if (run.errorCode === NATIVE_RUN_PAYLOAD_TOO_LARGE && !result.halfBudget)
      return readmit(row, "payload_too_large", { halfBudget: true }, false, db);
    return readmit(row, `run_${run.status}`, {}, true, db);
  }

  /**
   * After delivery: once the delivering run ends, record whether its accepted
   * result cites `review-return:<id>` (acknowledged; otherwise unknown, never
   * inferred). A run that ended after acceptance without success gets one
   * continuation, unless the task already has a successor run; if that fails
   * too the ledger stops and the task's own watchdog owns it.
   */
  async function followUp(row: ReviewReturnRow) {
    const result = row.result!;
    // The reads and any final note, in one transaction tagged "recovery".
    const owner = await inReviewReturnPhase(db, row.id, "recovery", async (tx) => {
      const runIds = [result.runId, result.continuationRunId].filter((id): id is string => typeof id === "string");
      const runs = runIds.length ? await tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, createdAt: heartbeatRuns.createdAt })
        .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, row.companyId), inArray(heartbeatRuns.id, runIds))) : [];
      if (runs.some(run => !isHeartbeatRunTerminalStatus(run.status)))
        return void await annotateReviewReturn(tx, row, { nextAttemptAt: later(POLL_ADMITTED_MS) });
      const [cited] = runIds.length ? await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, row.companyId), inArray(heartbeatRunEvents.runId, runIds),
        eq(heartbeatRunEvents.eventType, "run.result.accepted"),
        sql`(jsonb_path_exists(${heartbeatRunEvents.payload}, '$.prpEvent.payload.result.evidence[*].ref ? (@ starts with $ref)',
              jsonb_build_object('ref', ${`review-return:${row.id}`}::text))
          or jsonb_path_exists(${heartbeatRunEvents.payload}, '$.prpEvent.payload.result.completionClaim.criteria[*].evidenceRefs[*] ? (@ starts with $ref)',
              jsonb_build_object('ref', ${`review-return:${row.id}`}::text)))`,
      )).limit(1) : [];
      const delivering = runs.find(run => run.id === result.runId);
      const failed = delivering && delivering.status !== "succeeded";
      if (cited || !failed || result.continuationRunId || !result.owner)
        return void await annotateReviewReturn(tx, row, { acknowledged: cited ? "yes" : "unknown", followUp: "done",
          ...(failed && result.continuationRunId ? { continuation: "attempted" } : {}), nextAttemptAt: null });
      // One continuation, unless the task already continues in a successor run.
      const [successor] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, row.companyId),
        sql`(${heartbeatRuns.nativeIssueId} = ${result.owner.issueId} or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${result.owner.issueId})`,
        sql`${heartbeatRuns.createdAt} > ${delivering!.createdAt}`,
      )).limit(1);
      if (successor) return void await annotateReviewReturn(tx, row, { acknowledged: "unknown", followUp: "done",
        continuation: "task_successor", continuationRunId: successor.id, nextAttemptAt: null });
      const readiness = await issueExecutionReadiness(tx, { companyId: row.companyId, issueId: result.owner.issueId, agentId: result.owner.agentId });
      if (!readiness.ready) return void await annotateReviewReturn(tx, row, { nextAttemptAt: later(PARK_MS) });
      return result.owner;
    });
    if (!owner) return;
    // The continuation's own admission transaction carries the same tag.
    const run = await options.heartbeat.wakeup(owner.agentId, {
      source: "automation", triggerDetail: "system", reason: "github_review_return_continuation",
      idempotencyKey: `github-review-return-continuation:${row.id}`,
      requestedByActorType: "system", requestedByActorId: "github-review-return",
      payload: { issueId: owner.issueId, returnId: row.id },
      contextSnapshot: { issueId: owner.issueId, taskKey: owner.issueId, wakeReason: "github_review_return_continuation",
        reviewReturnContinuation: { returnId: row.id, previousRunId: result.runId } },
      issueStateGuard: { assigneeAgentId: owner.agentId, statuses: ["todo", "in_progress", "in_review"] },
      reviewReturnTrace: reviewReturnTraceValue(row.id, "recovery"),
    }).catch((error: unknown) => { logger.warn({ err: error, returnId: row.id }, "review return continuation not admitted"); return null; });
    const continuationRunId = (run as { id?: string } | null)?.id ?? null;
    return inReviewReturnPhase(db, row.id, "recovery", tx => annotateReviewReturn(tx, row, continuationRunId
      ? { continuationRunId, continuation: "admitted", nextAttemptAt: later(POLL_ADMITTED_MS) }
      : { acknowledged: "unknown", followUp: "done", continuation: "not_admitted", nextAttemptAt: null }));
  }

  async function readmit(row: ReviewReturnRow, reason: string, extra: Partial<ReviewReturnResult> = {}, counts = true, q?: Db) {
    const failedRuns = Number(row.result?.failedRuns ?? 0) + (counts ? 1 : 0);
    if (failedRuns >= REVIEW_RETURN_MAX_ATTEMPTS) return end(row, "delivery_failed", reason, { failedRuns }, q);
    await ledger(row, q, tx => settleReviewReturn(tx, row, { state: "parked", reason, failedRuns, nextAttemptAt: later(0), runId: null, ...extra }));
  }

  function readOutcome(outcome: GitHubReviewReturnReadResult, row: ReviewReturnRow):
    { kind: "ok" } | { kind: "wait"; reason: string; delayMs?: number } | { kind: "terminal"; reason: ReviewReturnTerminalReason; why: string } {
    switch (outcome.outcome) {
      case "ok":
        if (outcome.checkRun.headSha !== row.payload.headSha) return { kind: "terminal", reason: "stale_head", why: "check_head" };
        if (outcome.pull.headSha !== row.payload.headSha) return { kind: "terminal", reason: "stale_head", why: "pull_head" };
        if (outcome.pull.state !== "open" || outcome.pull.merged) return { kind: "terminal", reason: "stale_head", why: "pull_closed" };
        if (outcome.pull.baseRepositoryId !== row.payload.repositoryId) return { kind: "terminal", reason: "connection_changed", why: "repository" };
        return { kind: "ok" };
      case "authority_changed":
        return { kind: "terminal", reason: outcome.field === "resourceEnabled" ? "disabled" : "connection_changed", why: `authority:${outcome.field}` };
      case "refused": {
        const [kind, reason] = outcome.reason.split(":", 2);
        return kind === "wait" ? { kind: "wait", reason: reason ?? "recheck" }
          : { kind: "terminal", reason: (reason ?? "connection_changed") as ReviewReturnTerminalReason, why: `recheck:${outcome.before}` };
      }
      case "unavailable": return { kind: "terminal", reason: "connection_changed", why: `unavailable:${outcome.before}` };
      case "scope_mismatch": return { kind: "terminal", reason: "connection_changed", why: "scope_mismatch" };
      case "github_failed":
        return outcome.retryable ? { kind: "wait", reason: `github_${outcome.operation}`, delayMs: ERROR_BACKOFF_MS }
          : outcome.providerStatus === 404 || outcome.providerStatus === 422
            ? { kind: "terminal", reason: "stale_head", why: `unreadable:${outcome.operation}` }
            : { kind: "terminal", reason: "delivery_failed", why: `github:${outcome.operation}:${outcome.providerStatus ?? "none"}` };
      case "invalid_response": return { kind: "terminal", reason: "delivery_failed", why: `invalid_response:${outcome.operation}` };
      case "invalid_input": return { kind: "terminal", reason: "delivery_failed", why: "invalid_input" };
    }
  }

  async function drain(row: ReviewReturnRow) {
    // 1. Database gates: source, order, authority, owner, recipient.
    const preflight = await inReviewReturnPhase(db, row.id, "source", async tx => {
      const decision = await revalidateReturn(tx, { companyId: row.companyId, returnId: row.id, gate: "preflight" });
      if (decision.kind === "ok" && !row.result?.owner)
        await annotateReviewReturn(tx, row, { owner: decision.value.owner });
      return decision;
    });
    if (preflight.kind === "wait") return park(row, preflight.reason, { waitingOnRunId: preflight.waitingOnRunId ?? null });
    if (preflight.kind === "terminal") return end(row, preflight.reason, String(preflight.detail?.why ?? preflight.reason));
    const { owner, issueStatusVersion } = preflight.value;

    // 2. Readiness, before any GitHub request.
    const { readiness, ownPredecessor } = await inReviewReturnPhase(db, row.id, "readiness", async tx => {
      const readiness = await issueExecutionReadiness(tx, { companyId: row.companyId, issueId: owner.issueId, agentId: owner.agentId });
      // A hold left by this return's own failed attempt is the ledger's to settle, in its admission.
      const ownPredecessor = !readiness.ready && readiness.waitingOnRunId
        && await openReviewReturnAttempt(tx, { companyId: row.companyId, runId: readiness.waitingOnRunId, returnId: row.id });
      return { readiness, ownPredecessor };
    });
    if (!readiness.ready && !ownPredecessor) return park(row, readiness.reason, { waitingOnRunId: readiness.waitingOnRunId, owner });

    // 3. Freshness: the read-only token, the check run, then the pull last.
    if (!row.payload.checkId) return end(row, "delivery_failed", "check_missing");
    const read = await githubReviewReturnRead(db, {
      companyId: row.companyId, endpointId: row.endpointId, resourceId: row.payload.resourceId,
      repository: row.payload.repository, pullNumber: row.payload.pullNumber, checkRunId: row.payload.checkId,
      bound: row.payload.authority!, returnId: row.id,
      recheck: async (tx) => {
        // Inside the read's own tagged transaction.
        const decision = await revalidateReturn(tx as unknown as Db, { companyId: row.companyId, returnId: row.id, gate: "preflight",
          trace: false });
        return decision.kind === "ok" ? null : `${decision.kind}:${decision.reason}`;
      },
    }, options.fetchImpl ?? fetch);
    const attempt = Number(row.result?.attempt ?? 0) + 1;
    const requests = [...(row.result?.requests ?? []), ...read.requests.map(request => ({ attempt, ...request }))];
    const verdict = readOutcome(read, row);
    if (verdict.kind === "wait") return park(row, verdict.reason, { requests }, verdict.delayMs);
    if (verdict.kind === "terminal") return end(row, verdict.reason, verdict.why, { requests });

    // 4. Admission, with a pre-assigned receipt id for this attempt.
    const wakeId = randomUUID();
    let predecessorSettled = false;
    const requestedAt = new Date();
    await inReviewReturnPhase(db, row.id, "settle", tx =>
      settleReviewReturn(tx, row, { state: row.result!.state, attempt, wakeId, runId: null, requests, owner, issueStatusVersion }));
    crashPoint("review_return.worker.after_wake_id_before_admission");
    try {
      await options.heartbeat.wakeup(owner.agentId, {
        source: "automation",
        triggerDetail: "system",
        reason: REVIEW_RETURN_WAKE_REASON,
        idempotencyKey: reviewReturnWakeKey(row.id, attempt),
        requestedByActorType: "system",
        requestedByActorId: "github-review-return",
        payload: { issueId: owner.issueId, mutation: REVIEW_RETURN_WAKE_REASON, returnId: row.id },
        contextSnapshot: {
          issueId: owner.issueId, taskKey: owner.issueId, wakeReason: REVIEW_RETURN_WAKE_REASON, source: REVIEW_RETURN_WAKE_REASON,
          [REVIEW_RETURN_CONTEXT_KEY]: {
            returnId: row.id, attempt, reviewId: row.payload.reviewId, headSha: row.payload.headSha,
            assessmentDigest: row.payload.assessmentDigest, findingsTotal: row.payload.findingsTotal,
          },
        },
        allowRunCoalescing: false,
        durableReviewReturnRequest: {
          returnId: row.id, attempt, companyId: row.companyId, agentId: owner.agentId, issueId: owner.issueId,
          wakeupRequestId: wakeId, requestedAt, expectedIssueStatusVersion: issueStatusVersion,
          authorize: async (tx) => {
            const decision = await revalidateReturn(tx, { companyId: row.companyId, returnId: row.id, gate: "admission",
              attempt, expectedIssueStatusVersion: issueStatusVersion });
            if (decision.kind !== "ok") throwReviewReturnDecision(decision);
          },
          onPredecessorSettled: () => { predecessorSettled = true; },
          onAdmitted: async (tx, receipt) => {
            await settleReviewReturn(tx, row, { state: "admitted", runId: receipt.runId, wakeId, attempt,
              admittedAt: new Date().toISOString(), nextAttemptAt: later(POLL_ADMITTED_MS) });
          },
        },
      });
    } catch (error) {
      const refusal = readReviewReturnAdmissionError(error);
      if (refusal?.kind === "wait") return park(row, refusal.reason, { waitingOnRunId: refusal.waitingOnRunId ?? null });
      if (refusal?.kind === "terminal") return end(row, refusal.reason, "admission");
      logger.warn({ err: error, returnId: row.id }, "review return admission failed");
      return park(row, "admission_error", {}, ERROR_BACKOFF_MS);
    }
    const [after] = await inReviewReturnPhase(db, row.id, "settle", tx =>
      tx.select({ result: chatActions.result }).from(chatActions).where(eq(chatActions.id, row.id)).limit(1));
    if ((after?.result as ReviewReturnResult | null)?.state !== "admitted")
      return predecessorSettled ? park(row, "predecessor_settled", {}, 0) : park(row, "not_admitted");
  }

  async function processOne(row: ReviewReturnRow) {
    const state = row.result?.state;
    if (isReviewReturnDelivered(state) && row.result?.followUp === "pending") return followUp(row);
    if (!isReviewReturnOpen(state)) return;
    if (state === "admitted" || state === "sealed") return reconcileRun(row);
    if (Date.parse(row.payload.expiresAt) <= Date.now()) return end(row, "expired");
    return drain(row);
  }

  const openRows = and(
    eq(chatActions.kind, REVIEW_WRITER_RETURN_KIND),
    or(
      and(eq(chatActions.status, "received"), sql`coalesce(${chatActions.result}->>'final', 'false') <> 'true'`),
      // Delivered rows follow their run to record acknowledgment and continuation.
      and(eq(chatActions.status, "processed"), sql`${chatActions.result}->>'followUp' = 'pending'`),
    ),
  );

  return {
    async sweepPending(signal?: AbortSignal) {
      const candidates = await db.select({ id: chatActions.id }).from(chatActions).where(and(openRows,
        sql`coalesce((${chatActions.result}->>'nextAttemptAt')::timestamptz, now()) <= now()`,
        sql`coalesce((${chatActions.result}->>'leaseExpiresAt')::timestamptz, now() - interval '1 second') < now()`,
      )).orderBy(asc(chatActions.createdAt)).limit(25);
      let examined = 0;
      for (const candidate of candidates) {
        if (signal?.aborted) break;
        // Claim a short lease so competing drains never process one row twice.
        const [claimed] = await inReviewReturnPhase(db, candidate.id, "settle", tx => tx.update(chatActions).set({
          result: sql`${chatActions.result} || ${JSON.stringify({ leaseExpiresAt: later(LEASE_MS) })}::jsonb`,
        }).where(and(eq(chatActions.id, candidate.id), openRows,
          sql`coalesce((${chatActions.result}->>'leaseExpiresAt')::timestamptz, now() - interval '1 second') < now()`,
        )).returning());
        if (!claimed) continue;
        examined++;
        try { await processOne(claimed as ReviewReturnRow); }
        catch (error) {
          logger.warn({ err: error, returnId: claimed.id }, "review return pass failed");
          await inReviewReturnPhase(db, claimed.id, "settle", tx => settleReviewReturn(tx, claimed as ReviewReturnRow, {
            state: ((claimed.result as ReviewReturnResult | null)?.state ?? "received") as ReviewReturnResult["state"],
            nextAttemptAt: later(ERROR_BACKOFF_MS),
          })).catch(() => undefined);
        } finally {
          await inReviewReturnPhase(db, claimed.id, "settle", tx => tx.update(chatActions)
            .set({ result: sql`${chatActions.result} - 'leaseExpiresAt'` }).where(eq(chatActions.id, claimed.id))).catch(() => undefined);
        }
      }
      return { examined };
    },
    async hasPending() {
      return (await db.select({ id: chatActions.id }).from(chatActions).where(openRows).limit(1)).length > 0;
    },
  };
}
