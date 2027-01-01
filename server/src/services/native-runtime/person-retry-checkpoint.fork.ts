// Fork: only the person-requested Retry may withdraw its own forced reset.
// This never makes an ineligible writer selectable or authorizes another run.
import { and, desc, eq, inArray, ne, sql } from "drizzle-orm";
import { agentWakeupRequests, chatConversations, heartbeatRuns, nativeRunFinalizations,
  nativeRunnerCheckpoints, nativeRunResults, type Db } from "@paperclipai/db";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../../agent-run-cancellation.js";
import { failedOnlyOnControllerLease } from "../continuation-cause.js";
import { createHeartbeatRunState } from "../heartbeat/run-state.js";
import { remoteExecutionHasStopped } from "../remote-execution-termination.js";
import { nativeSha256 } from "./canonical.js";
import { checkpointEvents, failedAtRunnerStageUpload, NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { lastStartedAt, openedAfterMade } from "./native-run-order.fork.js";
import { readProviderAttemptOutcome } from "./provider-attempt-outcome.js";

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

type Binding = { companyId: string; agentId: string; issueId: string; sourceId: string; actor: string; runId: string };

/** Called first under the issue lock, after the queue has bound the receipt,
 * then again on the worker. A supersession is never a person's permission. */
export async function personRetryCheckpoint(db: Db, binding: Binding, lostBeforeSelection = false) {
  const { companyId, agentId, issueId, sourceId, actor, runId } = binding;
  const [receipt] = await db.select({ id: agentWakeupRequests.id, reason: agentWakeupRequests.reason,
    taskRetry: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId'`, retryOf: heartbeatRuns.retryOfRunId,
  }).from(heartbeatRuns).innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
    eq(agentWakeupRequests.runId, runId), eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, actor),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.responsibleUserId, actor),
      lostBeforeSelection ? eq(heartbeatRuns.status, "failed") : inArray(heartbeatRuns.status, ["queued", "running"]),
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${sourceId}`,
      sql`not exists (select 1 from ${chatConversations} where ${chatConversations.companyId} = ${companyId} and ${chatConversations.issueId} = ${issueId})`));
  if (!receipt) return;
  if (receipt.reason === "task_retry" && receipt.taskRetry) {
    const [intent] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.runId, runId),
      eq(agentWakeupRequests.id, receipt.taskRetry), eq(agentWakeupRequests.requestedByActorType, "user"),
      eq(agentWakeupRequests.requestedByActorId, actor), eq(agentWakeupRequests.reason, "task_retry"),
      sql`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}' = ${sourceId}`,
      sql`${agentWakeupRequests.payload}#>>'{taskRetry,initiatedBy}' is null`));
    if (!intent) return;
  } else if (receipt.reason !== "retry_failed_run" || receipt.retryOf !== sourceId) return;

  const proof = await untouchedWriter(db, { companyId, agentId, issueId, sourceId, runId });
  // The proof lists every loss back to the writer, newest first. They
  // need not be linked by a retry receipt: two independent starts can fail.
  return proof ? { writerId: proof.writerId, writerDigest: proof.writerDigest, writerEventsDigest: proof.writerEventsDigest,
    firstLossId: proof.uploads.at(-1), digest: nativeSha256({ binding, receipt, proof }) } : undefined;
}

/** A Retry interrupted before selection still has the old-worker reset.
 * Only its own server-issued comparison can distinguish it from a real reset. */
export async function lostBeforeRetrySelection(db: Db, companyId: string, runId: string) {
  const [lost] = await db.select({ agentId: heartbeatRuns.agentId, actor: heartbeatRuns.responsibleUserId,
    issueId: heartbeatRuns.issueId, context: heartbeatRuns.contextSnapshot,
    pin: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'personRetryCheckpoint'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId),
    eq(heartbeatRuns.status, "failed"), eq(heartbeatRuns.runtimeMode, "native"),
    sql`${heartbeatRuns.nativeSessionId} is null and ${heartbeatRuns.runnerProfileJson}->>'nativeExecutionInput' is null
      and ${heartbeatRuns.runnerProfileJson}->>'sessionCheckpoint' is null
      and ${heartbeatRuns.resultJson}->>'firstTurnDispatchCommitted' is distinct from 'true'
      and ${heartbeatRuns.resultJson}->>'personStop' is null`));
  const sourceId = lost?.context?.previousRunId;
  if (!lost?.issueId || !lost.actor || typeof sourceId !== "string" || !object(lost.pin).digest) return false;
  const binding = { companyId, runId, agentId: lost.agentId, issueId: lost.issueId, actor: lost.actor, sourceId };
  const checked = await personRetryCheckpoint(db, binding, true);
  if (!checked?.firstLossId || checked.digest !== object(lost.pin).digest) return false;
  // A controller handover can stop Retry before the ordinary session check.
  // Do not let the ensuing automatic turn skip that same author boundary.
  const { restartInputChangesPerson } = await import("../fresh-continuation-fallback.js");
  if (await restartInputChangesPerson(db, { companyId, agentId: lost.agentId, issueId: lost.issueId, runId,
    responsibleUserId: lost.actor, context: lost.context ?? {}, verifiedRetrySourceId: checked.firstLossId })) return false;
  const { nativeRunHasNoProviderWork } = await import("./native-session-resume.js");
  return nativeRunHasNoProviderWork(db, binding, runId, { allowDispatchHandoff: true });
}

// Fork: the only pre-launch restore steps in RemoteWorkspaceRestoreStep.
function failedAtDownload(run: { errorCode: string | null; error?: string | null }) {
  return run.errorCode === "native_session_interrupted" &&
      /^Boat signed download failed(?:: the transfer was refused|: deadline reached)?$/.test(run.error ?? "") ||
    run.errorCode === "remote_workspace_restore_failed" &&
      /^remote_workspace_restore_failed: step=(snapshot_lookup|snapshot_download|sandbox_restore);/.test(run.error ?? "");
}

/** Before the press or system decision and at dispatch, the same task must
 * name the same committed writer. The decision may have fenced its own last
 * failed attempt in between, never the writer or an unrelated attempt. */
export async function untouchedWriter(db: Db, input: Omit<Binding, "actor" | "runId"> & {
  runId?: string; supersededAt?: string; held?: boolean;
}) {
  const { companyId, agentId, issueId, sourceId, runId } = input;
  const pointer = await createHeartbeatRunState(db).getTaskSession(companyId, agentId, "paperclip_runner", issueId);
  const session = pointer?.sessionParamsJson?.sessionId;
  if (!pointer?.lastRunId || typeof session !== "string" || !session || pointer.lastRunId === sourceId) return;
  // Inspect all intervening attempts, not just the last one. The task may have
  // lost several uploads without the automatic-recovery path ever running.
  const rows = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, mode: heartbeatRuns.runtimeMode,
    session: heartbeatRuns.nativeSessionId, before: heartbeatRuns.sessionIdBefore, after: heartbeatRuns.sessionIdAfter,
    error: heartbeatRuns.error, errorCode: heartbeatRuns.errorCode, resultJson: heartbeatRuns.resultJson,
    fresh: sql<boolean>`${heartbeatRuns.contextSnapshot}->>'forceFreshSession' = 'true'`,
    checkpoint: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'`,
    recovery: sql<boolean>`${heartbeatRuns.runnerProfileJson}->>'nativeControllerRecovery' is not null`,
    phase: nativeRunFinalizations.phase, result: nativeRunFinalizations.resultId, lease: nativeRunFinalizations.leaseOwner,
    openedLater: openedAfterMade(sourceId),
  }).from(heartbeatRuns).leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId),
    eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.issueId, issueId)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), runId ? ne(heartbeatRuns.id, runId) : undefined,
      sql`coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId}) = ${issueId}`))
    .orderBy(desc(lastStartedAt()), desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  const writerIndex = rows.findIndex(row => row.id === pointer.lastRunId);
  const writer = rows[writerIndex];
  if (rows[0]?.id !== sourceId || rows.some(row => row.openedLater) || !writer || writer.mode !== "native" || writer.session !== session ||
    writer.phase !== "committed" || !writer.result || writer.resultJson?.[FRESH_CONTINUATION_SUPERSEDED_KEY] != null) return;
  const saved = object(writer.checkpoint);
  const identity = object(saved.identity);
  if (!saved.providerSessionId || !saved.sessionId || identity.sessionId !== session || identity.runId !== writer.id ||
    identity.agentId !== agentId || identity.issueId !== issueId || identity.companyId !== companyId) return;
  const failures = rows.slice(0, writerIndex);
  for (const row of failures) {
    const result = row.resultJson ?? {};
    if (row.mode !== "native" || row.status !== "failed" || row.fresh || row.phase !== "terminal_failure" || row.lease || row.result || row.after ||
      ["native_checkpoint_resume_refused", "native_continuation_requires_reconciliation", "native_provider_process_crashed"].includes(row.errorCode ?? "") ||
      row.recovery || result.personStop || result.cancelledByActorType === "user" || result.nativeExactResumeRefusal ||
      result[FRESH_CONTINUATION_SUPERSEDED_KEY] !== (row.id === sourceId ? input.supersededAt : undefined) ||
      result.firstTurnDispatchCommitted === true ||
      object(result.executionRecovery).providerWorkStarted === true) return;
    const missingIdentity = row.errorCode === "native_session_interrupted" && row.error === "runner_remote_process_identity_unavailable";
    if (missingIdentity ? !await remoteExecutionHasStopped(db, companyId, row.id)
      : !failedAtRunnerStageUpload(row) && !failedAtDownload(row) && (input.held || !failedOnlyOnControllerLease(row))) return;
    if (row.checkpoint != null) {
      const copy = object(row.checkpoint), id = object(copy.identity);
      if (row.session !== session || id.sessionId !== session || id.runId !== row.id || id.companyId !== companyId ||
        id.agentId !== agentId || id.issueId !== issueId || copy.cursor != null || copy.terminal != null || copy.activeTurnId != null ||
        copy.semanticResult != null || (Array.isArray(copy.pendingRuntimeRequests) && copy.pendingRuntimeRequests.length) ||
        ["backendKind", "driverKind", "sessionId", "providerSessionId"].some(key => copy[key] !== saved[key])) return;
    } else if (input.held || !row.before || row.before !== pointer.sessionDisplayId) return;
    if (await readProviderAttemptOutcome(db, { companyId, runId: row.id, sinceSeq: 0 }) !== "provider_not_started") return;
  }
  const ids = failures.map(row => row.id);
  // The skipped attempts must be silent, and the committed writer must
  // still end at the event frontier seen when the keep was issued.
  const events = await checkpointEvents(db, companyId, [...ids, writer.id]);
  if (events.some(event => event.run !== writer.id)) return;
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, companyId), inArray(nativeRunResults.runId, ids))).limit(1);
  const [journal] = await db.select({ id: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints).where(and(
    eq(nativeRunnerCheckpoints.companyId, companyId), inArray(nativeRunnerCheckpoints.runId, ids))).limit(1);
  if (result || journal) return;
  return { writerId: writer.id, writerDigest: nativeSha256(saved), writerEventsDigest: nativeSha256(events),
    sessionId: session, pointerId: pointer.id, uploads: ids,
    digest: nativeSha256(failures.map(row => [row.id, row.errorCode, row.error, row.checkpoint])) };
}
