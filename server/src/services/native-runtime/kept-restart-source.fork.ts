// Fork: a fresh continuation revokes the old run's write authority. Its
// decision can still give ONE successor read access to the saved checkpoint.
import { isDeepStrictEqual } from "node:util";
import { and, desc, eq, inArray, sql, notInArray } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { agentTaskSessions, agentWakeupRequests, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions,
  nativeRunFinalizations, type Db } from "@paperclipai/db";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../../agent-run-cancellation.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { FRESH_CONTINUATION_SCHEMA } from "../recovery/continuation-ledger.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { nativeSha256 } from "./canonical.js";
import { lastStartedAt } from "./native-run-order.fork.js";
import { readProviderAttemptOutcome } from "./provider-attempt-outcome.js";

// The exact stored error, not a substring in provider output.
const RUNNER_STAGE_UPLOAD_REFUSED = /^Boat (?:signed upload failed(?:: the transfer was refused|: deadline reached)?|private staging upload failed\.)$/;

export function failedAtRunnerStageUpload(run: { errorCode: string | null; error?: string | null }): boolean {
  return run.errorCode === "native_session_interrupted" && RUNNER_STAGE_UPLOAD_REFUSED.test(run.error ?? "");
}

const record = (v: unknown): Record<string, unknown> => v && typeof v === "object" && !Array.isArray(v) ? v as Record<string, unknown> : {};
type Source = Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "agentId" | "id" | "nativeIssueId" | "nativeSessionId" | "errorCode" | "status">;
type SavedWake = { id: string; author: string; ids: string[] };
export const NATIVE_RESUME_CANDIDATE_WINDOW = 32;
// A previously settled task can have several losses before the first
// automatic recovery decision. Unlike a new burst, there are no older
// decision receipts to walk. The worker must re-prove every failed attempt.
type SettledPin = { held: true; stage: true; wake?: never; stopped?: never; pointerId: string; writerId: string; writerDigest: string;
  sessionId: string; uploads: string[]; digest: string };
type Pin = SettledPin | {
  held?: never;
  pointerId: string; lastRunId: string; writerId: string; sessionId: string; stage: boolean;
  sourceDigest: string; writerDigest: string; uploads: string[]; wake?: SavedWake; acceptedTransport?: true;
  events: { run: string; last: string; count: number }[];
  /** Starts among the uploads that a person's Stop ended before they did anything. */ stopped?: string[];
};

// Fork: the provider accepted the opening, then its notification channel
// died. Only the lease's later stop receipt, not the failure, proves exit.
// Check at both the release decision and the exact successor's selection.
async function stoppedAcceptedTransport(db: Pick<Db, "select">, source: Source) {
  const { id: runId, companyId, nativeIssueId: issueId } = source;
  if (!issueId) return false;
  const [failure] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.issueId, issueId), eq(nativeRunFinalizations.phase, "terminal_failure"),
      eq(nativeRunFinalizations.failureCode, "native_provider_terminal_failed"),
      sql`${nativeRunFinalizations.leaseOwner} is null and ${nativeRunFinalizations.resultId} is null
        and ${nativeRunFinalizations.failureDetail} @> '{"originalFailureCode":"notification_transport_failed",
          "providerSessionEstablished":true,"providerEventsExist":true}'::jsonb`))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.driverKind, "pi_rpc"), eq(heartbeatRuns.errorCode, "native_provider_terminal_failed"),
      sql`${heartbeatRuns.error} ~ '\\mrunner_process_termination_unconfirmed\\M'
        and ${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb
        and ${heartbeatRuns.resultJson}->'nativeExactResumeRefusal' is null`));
  if (!failure || await readProviderAttemptOutcome(db, { companyId, runId, sinceSeq: 0 }) === "provider_not_started") return false;
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    eq(environmentLeases.heartbeatRunId, runId)));
  return leases.length > 0 && leases.every(lease => lease.issueId === issueId && hasRemoteTerminationReceipt(lease));
}

/** Record identities and digests only. A later event is not part of the turn
 * the system settled. Lifecycle and accounting updates are not provider work. */
export async function pinKeptRestart(db: Db, source: Source, checkpoint: unknown, stage: boolean,
  wake?: SavedWake, remaining = NATIVE_RESUME_CANDIDATE_WINDOW): Promise<Pin | undefined> {
  const { companyId, agentId, nativeIssueId: issueId, nativeSessionId: sessionId } = source;
  if (!issueId || !sessionId || source.status !== "failed" || !checkpoint || (stage && remaining < 2)) return;
  const failed = alias(heartbeatRuns, "interrupted");
  const runBefore = async (passOver: string[]) => (await db.select({ id: agentTaskSessions.id, lastRunId: agentTaskSessions.lastRunId,
    previousId: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error, mode: heartbeatRuns.runtimeMode,
    samePerson: sql<boolean>`${heartbeatRuns.responsibleUserId} is not distinct from ${failed.responsibleUserId}`,
    checkpoint: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'`,
    superseded: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ? ${FRESH_CONTINUATION_SUPERSEDED_KEY}, false)`,
    phase: nativeRunFinalizations.phase, result: nativeRunFinalizations.resultId,
  }).from(agentTaskSessions).innerJoin(failed, and(eq(failed.companyId, companyId), eq(failed.agentId, agentId),
    eq(failed.id, source.id), eq(failed.nativeIssueId, issueId), eq(failed.nativeSessionId, sessionId),
    eq(failed.runtimeMode, "native"), eq(failed.status, "failed"),
    sql`${failed.contextSnapshot}->>'forceFreshSession' is distinct from 'true'`))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, sessionId),
      // The run that was claimed before the refused start, not the one made before it.
      stage ? sql`${heartbeatRuns.id} <> ${failed.id} and ${lastStartedAt()} < ${lastStartedAt(sql.raw('"interrupted"'))}` : eq(heartbeatRuns.id, source.id),
      passOver.length ? notInArray(heartbeatRuns.id, passOver) : undefined))
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId),
      eq(agentTaskSessions.taskKey, issueId), eq(agentTaskSessions.adapterType, "paperclip_runner"),
      sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${sessionId}`))
    .orderBy(desc(lastStartedAt()), desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1))[0];
  let pointer = await runBefore([]);
  // A start that a person stopped before it did anything left the conversation as it found it.
  const stopped: string[] = [];
  if (stage && pointer?.status === "cancelled") {
    const { stoppedStartDidNothing } = await import("./stopped-start-proof.fork.js");
    while (pointer?.status === "cancelled" && stopped.length < remaining
      && await stoppedStartDidNothing(db, { companyId, agentId, issueId, normalizedSessionId: sessionId, runId: pointer.previousId })) {
      stopped.push(pointer.previousId);
      pointer = await runBefore(stopped);
    }
  }
  if (!pointer || pointer.mode !== "native" || !pointer.lastRunId) return;
  const saved = record(pointer.checkpoint), staged = record(checkpoint);
  for (const [id, data] of [[source.id, staged], [pointer.previousId, saved]] as const) {
    const identity = record(data.identity);
    if (identity.companyId !== companyId || identity.agentId !== agentId || identity.issueId !== issueId || identity.runId !== id ||
      identity.sessionId !== sessionId || typeof data.sessionId !== "string" || !data.sessionId ||
      typeof data.providerSessionId !== "string" || !data.providerSessionId) return;
  }
  let writerId = pointer.previousId;
  let writerDigest = nativeSha256(saved);
  const uploads = stage ? [source.id] : [];
  if (stage) {
    if (staged.activeTurnId != null || staged.terminal != null || staged.cursor != null || staged.semanticResult != null ||
      (Array.isArray(staged.pendingRuntimeRequests) && staged.pendingRuntimeRequests.length) ||
      ["backendKind", "driverKind", "sessionId", "providerSessionId"].some(key => staged[key] !== saved[key]) ||
      await readProviderAttemptOutcome(db, { companyId, runId: source.id, sinceSeq: 0 }) !== "provider_not_started") return;
    if (pointer.superseded) {
      // Another upload failed in the same burst. This run must itself be the
      // exact delivery of that earlier keep. Never skip a mixed failure.
      const prior = await readKeptRestart(db, { companyId, agentId, issueId, currentRunId: source.id, normalizedSessionId: sessionId },
        { companyId, agentId, id: pointer.previousId, nativeIssueId: issueId, nativeSessionId: sessionId,
          status: pointer.status, errorCode: pointer.errorCode, runnerProfileJson: { sessionCheckpoint: saved } }, remaining - 1);
      if (!prior?.stage || prior.pointerId !== pointer.id) return;
      writerId = prior.writerId;
      writerDigest = prior.writerDigest;
      uploads.push(...prior.uploads);
      stopped.push(...prior.stopped ?? []);
    } else if (pointer.status === "failed" && pointer.phase === "terminal_failure" && pointer.samePerson && failedAtRunnerStageUpload(pointer)) {
      // Another upload failed in the same burst, and the person wrote before the server had decided. That message took its place.
      const prior = await pinKeptRestart(db, { companyId, agentId, id: pointer.previousId, nativeIssueId: issueId, nativeSessionId: sessionId,
        status: pointer.status, errorCode: pointer.errorCode }, saved, true, undefined, remaining - 1);
      if (prior?.pointerId !== pointer.id) return;
      writerId = prior.writerId;
      writerDigest = prior.writerDigest;
      uploads.push(...prior.uploads);
      stopped.push(...prior.stopped ?? []);
    } else if (pointer.phase !== "committed" || !pointer.result) return;
  } else if (writerId !== source.id || wake) return;
  if (pointer.lastRunId !== writerId && !uploads.includes(pointer.lastRunId)) return;
  const acceptedTransport = source.errorCode === "native_provider_terminal_failed";
  if (acceptedTransport && (stage || !await stoppedAcceptedTransport(db, source))) return;
  const events = await checkpointEvents(db, companyId, [source.id, writerId]);
  if (stage && events.some(event => event.run === source.id)) return;
  return { pointerId: pointer.id, lastRunId: pointer.lastRunId, writerId, sessionId, stage, events, uploads,
    writerDigest, sourceDigest: nativeSha256(staged), ...(wake ? { wake } : {}), ...(stopped.length ? { stopped } : {}),
    ...(acceptedTransport ? { acceptedTransport: true as const } : {}) };
}

export function checkpointEvents(db: Db, companyId: string, runIds: string[]) {
  return db.select({ run: heartbeatRunEvents.runId,
    last: sql<string>`max(${heartbeatRunEvents.id})::text`, count: sql<number>`count(*)::int`,
  }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
    inArray(heartbeatRunEvents.runId, runIds),
    sql`${heartbeatRunEvents.eventType} ~ '^(harness|session|provider|turn|item|tool)\\.'`))
    .groupBy(heartbeatRunEvents.runId).orderBy(heartbeatRunEvents.runId);
}

/** The selector, not an untrusted context hint, binds the exact receiving run
 * through its primary receipt. A later ordinary Send is not this successor. */
export async function readKeptRestart(db: Db, input: { companyId: string; agentId: string; issueId: string;
  normalizedSessionId: string; currentRunId?: string }, source: Source & { runnerProfileJson: { sessionCheckpoint: unknown } },
  remaining = NATIVE_RESUME_CANDIDATE_WINDOW): Promise<Pin | undefined> {
  const { companyId, agentId, issueId, currentRunId } = input;
  if (!currentRunId || currentRunId === source.id || source.nativeSessionId !== input.normalizedSessionId) return;
  const [delivery] = await db.select({ action: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence,
    context: heartbeatRuns.contextSnapshot, retryOf: heartbeatRuns.retryOfRunId, user: heartbeatRuns.responsibleUserId,
    wake: agentWakeupRequests.id, kind: agentWakeupRequests.requestedByActorType, actor: agentWakeupRequests.requestedByActorId,
    key: agentWakeupRequests.idempotencyKey, payload: agentWakeupRequests.payload,
  }).from(heartbeatRuns).innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
    eq(agentWakeupRequests.runId, currentRunId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`))
    .innerJoin(issueRecoveryActions, and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, agentId), eq(issueRecoveryActions.status, "resolved"),
      eq(issueRecoveryActions.ownerType, "system"), eq(issueRecoveryActions.outcome, "restored"),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${source.id}`,
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,keptCheckpoint,sessionId}' = ${input.normalizedSessionId}`))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, currentRunId),
      remaining < NATIVE_RESUME_CANDIDATE_WINDOW ? eq(heartbeatRuns.status, "failed") : inArray(heartbeatRuns.status, ["queued", "running"]),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${source.id}`)).limit(1);
  if (!delivery) return;
  const { context, action, evidence } = delivery;
  const fresh = record(evidence.freshContinuation), pin = fresh.keptCheckpoint as Pin | undefined;
  if (!pin || fresh.schema !== FRESH_CONTINUATION_SCHEMA || fresh.session !== "kept" || fresh.failureCode !== source.errorCode ||
    context?.forceFreshSession === true || pin.sessionId !== input.normalizedSessionId) return;
  if (fresh.delivery === "recorded") {
    if (pin.wake || evidence.continuationDelivery !== "delivered" || evidence.continuationRunId !== currentRunId ||
      evidence.continuationSupersededByRun === true || delivery.payload?.recoveryActionId !== action ||
      context?.recoveryActionId !== action || context.source !== "execution.reconciled" || delivery.retryOf !== source.id ||
      delivery.kind !== "system" || delivery.actor !== "execution-recovery" || delivery.key !== `execution-reconciliation:${action}`) return;
  } else if (fresh.delivery === "saved_input" && pin.stage && pin.wake) {
    if (evidence.continuationDelivery !== "not_requested" || !pin.wake.ids?.length || delivery.wake !== pin.wake.id ||
      delivery.kind !== "user" || delivery.actor !== pin.wake.author || delivery.user !== pin.wake.author ||
      record(context?.savedInputFreshContinuation).sourceRunId !== source.id ||
      !isDeepStrictEqual(queuedCommentIdsFromWakePayload(delivery.payload), pin.wake.ids) ||
      !isDeepStrictEqual(queuedCommentIdsFromRunContext(context), pin.wake.ids)) return;
  } else return;
  // Recheck settlement here; the selector also checks the standard negative
  // evidence (no result, controller checkpoint, provider work or opened turn).
  const [live] = await db.select({ error: heartbeatRuns.error, errorCode: heartbeatRuns.errorCode })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.issueId, issueId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, source.id),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId),
      sql`${heartbeatRuns.resultJson}->>${FRESH_CONTINUATION_SUPERSEDED_KEY} = ${fresh.recordedAt}`,
      sql`${nativeRunFinalizations.leaseOwner} is null`,
      pin.stage ? sql`${nativeRunFinalizations.phase} = 'terminal_failure'
        and ${nativeRunFinalizations.resultId} is null and ${heartbeatRuns.sessionIdAfter} is null
        and ${heartbeatRuns.resultJson}->>'firstTurnDispatchCommitted' is distinct from 'true'
        and ${heartbeatRuns.runnerProfileJson}#>>'{nativeControllerRecovery,schema}' is null`
        : inArray(nativeRunFinalizations.phase, ["committed", "terminal_failure"])));
  if (!live || live.errorCode !== source.errorCode) return;
  if (pin.held) {
    if (fresh.trigger !== "held_recovery" || fresh.delivery !== "recorded" || typeof fresh.recordedAt !== "string") return;
    const { untouchedWriter } = await import("./person-retry-checkpoint.fork.js");
    const proof = await untouchedWriter(db, { companyId, agentId, issueId, sourceId: source.id,
      runId: currentRunId, supersededAt: fresh.recordedAt, held: true });
    return proof && isDeepStrictEqual({ ...proof, held: true, stage: true }, pin) ? pin : undefined;
  }
  if (failedAtRunnerStageUpload(live) !== pin.stage) return;
  const verified = await pinKeptRestart(db, source, source.runnerProfileJson.sessionCheckpoint, pin.stage, pin.wake, remaining);
  return isDeepStrictEqual(verified, pin) ? verified : undefined;
}
