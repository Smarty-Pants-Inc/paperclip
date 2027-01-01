// Fork: a fresh continuation revokes the old run's write authority. Its
// decision can still give ONE successor read access to the saved checkpoint.
import { isDeepStrictEqual } from "node:util";
import { and, desc, eq, inArray, isNotNull, isNull, ne, notInArray, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions,
  nativeRunFinalizations, statusDecisions, type Db } from "@paperclipai/db";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../../agent-run-cancellation.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { FRESH_CONTINUATION_SCHEMA } from "../recovery/continuation-ledger.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { nativeSha256 } from "./canonical.js";
import { lastStartedAt } from "./native-run-order.fork.js";
import { readProviderAttemptOutcome } from "./provider-attempt-outcome.js";
import { isRunnerStageUploadFailure } from "../../vendor/paperclip-runner/index.js";

/** The watchdog stopped the run because its turn made no progress (services/stalled-turn.fork.ts). */
export const RUN_STALLED_CODE = "run_stalled";
/** The holds of such a stop (services/stalled-turn.fork.ts). They say what becomes of the conversation, so only a person's
 * message, a Retry, a handover or the stop itself ends them. The sweep of executions that cannot be recovered leaves them alone. */
export const STALL_HOLD_CAUSES = ["stalled_conversation_kept", "stalled_stop_unsettled"] as const;
export const stoppedAsStalled = (run: { status: string; errorCode: string | null }) => run.status === "cancelled" && run.errorCode === RUN_STALLED_CODE;
/** Whose conversation a run is: the person it was launched for, as its hold names them. A steer from someone else moves the run's responsible user, never this record. */
export const launchedForSql = sql<string | null>`${heartbeatRuns.contextSnapshot} #>> '{paperclipSecretIdentity,responsibleUserId}'`;

export function failedAtRunnerStageUpload(run: { errorCode: string | null; error?: string | null }): boolean {
  return run.errorCode === "native_session_interrupted" && isRunnerStageUploadFailure(run.error ?? "");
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
  // A stalled run is cancelled by the system, not failed.
  const stalled = stoppedAsStalled(source);
  if (!issueId || !sessionId || (source.status !== "failed" && !stalled) || !checkpoint || (stage && remaining < 2)) return;
  const failed = alias(heartbeatRuns, "interrupted");
  const runBefore = async (passOver: string[]) => (await db.select({ id: agentTaskSessions.id, lastRunId: agentTaskSessions.lastRunId,
    previousId: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error, mode: heartbeatRuns.runtimeMode,
    samePerson: sql<boolean>`${heartbeatRuns.responsibleUserId} is not distinct from ${failed.responsibleUserId}`,
    checkpoint: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'`,
    superseded: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ? ${FRESH_CONTINUATION_SUPERSEDED_KEY}, false)`,
    phase: nativeRunFinalizations.phase, result: nativeRunFinalizations.resultId,
  }).from(agentTaskSessions).innerJoin(failed, and(eq(failed.companyId, companyId), eq(failed.agentId, agentId),
    eq(failed.id, source.id), eq(failed.nativeIssueId, issueId), eq(failed.nativeSessionId, sessionId),
    eq(failed.runtimeMode, "native"), eq(failed.status, source.status),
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
  // A message may wait behind a stalled run, and one message goes on from it.
  } else if (writerId !== source.id || (wake && !stalled)) return;
  // A run whose turn hung published nothing at its end: the task's pointer still names an earlier run of this session.
  if (pointer.lastRunId !== writerId && !uploads.includes(pointer.lastRunId) && !(stalled && await isEarlierRunOfSession(db, source, pointer.lastRunId))) return;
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

async function isEarlierRunOfSession(db: Pick<Db, "select">, source: Source, runId: string) {
  const later = alias(heartbeatRuns, "stalled");
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(later, and(
    eq(later.companyId, source.companyId), eq(later.id, source.id))).where(and(
    eq(heartbeatRuns.companyId, source.companyId), eq(heartbeatRuns.agentId, source.agentId), eq(heartbeatRuns.id, runId),
    eq(heartbeatRuns.nativeIssueId, source.nativeIssueId!), eq(heartbeatRuns.nativeSessionId, source.nativeSessionId!),
    sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (${later.createdAt}, ${later.id})`)).limit(1);
  return Boolean(run);
}

/** The saved point of a stalled run's conversation, where its hold can promise it: none when nothing of it can be opened any more. */
export async function pinStalledConversation(db: Db, run: typeof heartbeatRuns.$inferSelect): Promise<Pin | undefined> {
  const point = await pinKeptRestart(db, run, run.runnerProfileJson?.sessionCheckpoint, false);
  return point && !await (await import("./last-saved-turn.fork.js")).stalledTurnLeftNothing(db, run) ? point : undefined;
}

/**
 * A person's message goes on from a stalled run's hold. The hold pinned the saved point when the run ended; the message
 * keeps the conversation only when that point is unchanged, and only for the person whose conversation it is. The pin
 * is then bound to this message and its author, and the stopped run loses its write authority, as at every kept restart.
 * Returns the evidence of the decision, or null when the message starts a new conversation. Call it in the transaction
 * that admits the message's run and settles the hold.
 */
export async function keepStalledConversation(tx: Db, input: { companyId: string; issueId: string; agentId: string;
  runId: string; hold: Record<string, unknown>; author: string; commentId: string }) {
  const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.id, input.runId)));
  if (!run || !stalledStopProven(run) || record(run.contextSnapshot?.paperclipSecretIdentity).responsibleUserId !== input.author) return null;
  const point = await pinStalledConversation(tx, run);
  // A server that went between the proven stop and its pin leaves the point to this message.
  const held = record(input.hold.stalledConversation ?? { person: input.author, keptCheckpoint: point });
  const pin = held.keptCheckpoint as Pin | undefined;
  if (!pin || held.person !== input.author || !isDeepStrictEqual(point, pin)) return null;
  const recordedAt = new Date().toISOString();
  await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
    || ${JSON.stringify({ [FRESH_CONTINUATION_SUPERSEDED_KEY]: recordedAt })}::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, run.id)));
  return { freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: run.id, trigger: "person_message", failureCode: run.errorCode,
    delivery: STALL_HOLD_DELIVERY, session: "kept", recordedAt,
    keptCheckpoint: { ...pin, wake: { id: input.commentId, author: input.author, ids: [input.commentId] } } } };
}
const STALL_HOLD_DELIVERY = "stall_hold_message";

/**
 * The hold of this stalled run that ended when a person set the task going, with the point it had pinned. In a sandbox the recovery of
 * the run's files still holds the task then, so no run started, and the next message is the first that can go on from that point.
 */
export async function stallHoldEndedBefore(tx: Db, input: { companyId: string; issueId: string; agentId: string; runId: string }) {
  const [hold] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId), eq(issueRecoveryActions.returnOwnerAgentId, input.agentId), eq(issueRecoveryActions.status, "cancelled"),
    eq(issueRecoveryActions.cause, "stalled_conversation_kept"), sql`${issueRecoveryActions.evidence}->>'runId' = ${input.runId}`,
    sql`${issueRecoveryActions.evidence}#>'{stalledConversation,keptCheckpoint}' is not null`))
    .orderBy(desc(issueRecoveryActions.createdAt), desc(issueRecoveryActions.id)).limit(1).for("update");
  return hold;
}

type StoppedRun = { status: string; errorCode: string | null; finishedAt: Date | null; resultJson: Record<string, unknown> | null };
/** When a stalled run's stop is over in any case: above every wait of that stop, for a server that went in between. Null
 * for any other run, and once the run says how its stop ended. */
export function stalledStopOverBy(run: StoppedRun): number | null {
  return stoppedAsStalled(run) && run.finishedAt !== null && !record(run.resultJson?.stallTurnStop).settlement ? run.finishedAt.getTime() + STALLED_STOP_BOUND_MS : null;
}
const STALLED_STOP_BOUND_MS = 3 * 60_000;

/** The watchdog's cancellation of this stalled run is on record, and the run still runs. After its server went, nobody finishes that stop. */
export function leftInStalledStop(run: Pick<StoppedRun, "status" | "resultJson">): boolean {
  const attempts = record(run.resultJson?.stallTurnStop).cancelAttempts;
  return run.status === "running" && Array.isArray(attempts) && attempts.length > 0 && record(run.resultJson?.startupCancellation).errorCode === RUN_STALLED_CODE;
}
/** What the restart recovery answers for such a run (finishLeftStalledStop). */
export const STALLED_STOP_LEFT = "stalled_stop_left_by_its_server";

/** A stalled run's stop is still under way: whether its conversation can go on is not decided yet, so a message waits. Until
 * the run says how its stop ended, that holds for each record of the run. A proven stop then still has its point to pin,
 * on its own hold: any other record of the run, such as the save of its files, has no part in that. */
export function stalledStopUnderWay(run: StoppedRun, action: { cause: string; evidence: Record<string, unknown> }) {
  const pinning = stoppedAsStalled(run) && (STALL_HOLD_CAUSES as readonly string[]).includes(action.cause) && !action.evidence.stalledConversation
    && record(record(run.resultJson?.stallTurnStop).settlement).settled === true && run.finishedAt !== null
    ? run.finishedAt.getTime() + STALLED_STOP_BOUND_MS : null;
  return (stalledStopOverBy(run) ?? pinning ?? 0) > Date.now();
}

/** A stalled run whose stop is proven: the Runner settled its shutdown, or the provider itself ended the turn. */
export const stalledStopProven = (run: Pick<StoppedRun, "status" | "errorCode" | "resultJson">) =>
  stoppedAsStalled(run) && record(record(run.resultJson?.stallTurnStop).settlement).settled === true;

/** Whether every message that a run carries is from this person or from no person. The words count too, not only who sent them on. */
export async function wroteAllMessages(db: Pick<Db, "select">, companyId: string, context: Record<string, unknown>, person: string | null): Promise<boolean> {
  const ids = [...new Set([...queuedCommentIdsFromRunContext(context), context.wakeCommentId, context.commentId])].filter((id): id is string => typeof id === "string" && id.length > 0);
  if (!ids.length) return true;
  const written = await db.select({ by: issueComments.authorUserId }).from(issueComments).where(and(eq(issueComments.companyId, companyId), inArray(issueComments.id, ids)));
  return written.every(({ by }) => by === null || by === person);
}

/** A handover ends the task's hold, not the privacy of the conversation. When the task comes back,
 * the task pointer can still name the run *before* the stall. Check the last writer of this agent's
 * own session, not the latest run of the task (which can be another agent's). */
export async function stalledSessionNeedsReset(db: Db, input: {
  companyId: string; agentId: string; issueId: string; sessionId: string; currentRunId: string; person: string | null; context: Record<string, unknown>;
}) {
  const { companyId, agentId, issueId, sessionId } = input;
  const [last] = await db.select({
    id: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode,
    stalled: sql<boolean>`${heartbeatRuns.resultJson} ? 'stallTurnStop'`,
    owner: launchedForSql,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
    eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, sessionId), ne(heartbeatRuns.id, input.currentRunId),
    sql`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint' <> 'null'::jsonb`,
    // A start that fell before its turn left the conversation as the stall did, and it is still the same person's.
    or(notInArray(heartbeatRuns.status, ["failed", "cancelled", "interrupted", "timed_out"]), sql`${heartbeatRuns.resultJson} ? 'stallTurnStop'`,
      sql`exists (select 1 from heartbeat_run_events turn where turn.company_id = heartbeat_runs.company_id and turn.run_id = heartbeat_runs.id and turn.event_type ~ '^turn[.]')`)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (!last?.stalled) return false;
  const otherPerson = !input.person || input.person !== last.owner || !await wroteAllMessages(db, companyId, input.context, last.owner);
  if (!stoppedAsStalled(last)) {
    if (!otherPerson) return false;
    const [held] = await db.select({ id: statusDecisions.id }).from(statusDecisions).where(and(
      eq(statusDecisions.companyId, companyId), eq(statusDecisions.issueId, issueId), eq(statusDecisions.runId, last.id),
      eq(statusDecisions.reasonCode, "stalled_conversation_kept"))).limit(1);
    return !!held;
  }
  if (otherPerson) return true;
  // An explicit continuation has its own pin check at selection. A handover cancelled the old hold;
  // the original person can still use the same point, but not a replacement or an unproven stop.
  const [hold] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    eq(issueRecoveryActions.returnOwnerAgentId, agentId), eq(issueRecoveryActions.status, "cancelled"),
    inArray(issueRecoveryActions.cause, [...STALL_HOLD_CAUSES]), sql`${issueRecoveryActions.evidence}->>'runId' = ${last.id}`)).limit(1);
  if (!hold) return false;
  const held = record(hold.evidence.stalledConversation);
  if (held.person !== input.person || !held.keptCheckpoint) return true;
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, last.id)));
  return !run || !stalledStopProven(run) || !isDeepStrictEqual(held.keptCheckpoint,
    await pinKeptRestart(db, run, run.runnerProfileJson?.sessionCheckpoint, false));
}

/** Whether this message was admitted to go on in the conversation of the stalled run before it. */
export async function stalledConversationKeptFor(db: Pick<Db, "select">, input: { companyId: string; runId: string; userId: string; commentId: string }) {
  const [kept] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
    eq(issueRecoveryActions.status, "resolved"), sql`${issueRecoveryActions.evidence}->'freshContinuation' @> ${JSON.stringify({ sourceRunId: input.runId,
      delivery: STALL_HOLD_DELIVERY, session: "kept", keptCheckpoint: { wake: { id: input.commentId, author: input.userId } } })}::jsonb`)).limit(1);
  return Boolean(kept);
}

/**
 * Why a message after a stalled run starts a new conversation although the old one had a saved point: it is not from the
 * person whose conversation that is. The task has one saved conversation, and the new one takes its place, so this
 * promises no way back. Null for every other fresh start.
 */
export async function stalledConversationOfSomeoneElse(db: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "contextSnapshot">) {
  const stalledRunId = record(run.contextSnapshot?.explicitUserContinuation).previousRunId;
  if (typeof stalledRunId !== "string") return null;
  const [hold] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.cause, "stalled_conversation_kept"),
    sql`${issueRecoveryActions.evidence}->>'runId' = ${stalledRunId}`,
    sql`${issueRecoveryActions.evidence}#>>'{explicitUserContinuation,runId}' = ${run.id}`)).limit(1);
  const person = record(hold?.evidence.stalledConversation).person;
  if (typeof person !== "string" || record(hold!.evidence.explicitUserContinuation).actorId === person) return null;
  const [user] = await db.select({ name: authUsers.name }).from(authUsers).where(eq(authUsers.id, person)).limit(1);
  return `this message is from someone other than the person the stopped run was working for${user?.name?.trim() ? ` (${user.name.trim()})` : ""}`;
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
  if (stoppedAsStalled(source) !== (fresh.delivery === STALL_HOLD_DELIVERY)) return;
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
  } else if (fresh.delivery === STALL_HOLD_DELIVERY && pin.wake && stoppedAsStalled(source)) {
    // The run that was admitted for this message, with no other person's input beside it.
    const admitted = record(evidence.explicitUserContinuation), explicit = record(context?.explicitUserContinuation);
    const inputs = queuedCommentIdsFromRunContext(context);
    // The pin identifies the person's authorizing comment, not the last item in the
    // batch. A colleague may add a comment after admission, before the run starts.
    const { author, id } = pin.wake;
    if (pin.stage || !author || !isDeepStrictEqual(pin.wake.ids, [id]) || !inputs.includes(id) ||
      admitted.runId !== currentRunId || admitted.previousRunId !== source.id || admitted.actorId !== author ||
      admitted.commentId !== id || explicit.previousRunId !== source.id || explicit.commentId !== id ||
      delivery.kind !== "user" || delivery.actor !== author || delivery.user !== author ||
      delivery.payload?.commentId !== inputs.at(-1) ||
      !isDeepStrictEqual(queuedCommentIdsFromWakePayload(delivery.payload), inputs)) return;
    // Null user alone proves nothing: unlinked channel senders are system comments.
    // The pin itself must still belong to the person, never to an agent.
    const messages = await db.select({ id: issueComments.id }).from(issueComments)
      .leftJoin(agents, and(eq(agents.companyId, companyId), eq(agents.id, issueComments.authorAgentId)))
      .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
        inArray(issueComments.id, inputs), isNull(issueComments.deletedAt), or(
          and(eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, author),
            isNull(issueComments.authorAgentId), isNull(issueComments.createdByRunId)),
          and(ne(issueComments.id, id), eq(issueComments.authorType, "agent"), isNull(issueComments.authorUserId),
            isNotNull(agents.id), ne(agents.id, agentId)),
        )));
    if (messages.length !== inputs.length) return;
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
      // A steer can change the stopped run's current responsible user, never its launch identity.
      fresh.delivery === STALL_HOLD_DELIVERY ? and(
        eq(heartbeatRuns.status, "cancelled"),
        sql`${heartbeatRuns.resultJson} #> '{stallTurnStop,settlement,settled}' = 'true'::jsonb`,
        sql`${heartbeatRuns.contextSnapshot} #>> '{paperclipSecretIdentity,responsibleUserId}' = ${delivery.user}`,
      ) : undefined,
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
