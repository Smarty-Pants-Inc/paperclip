// Fork: only a proved system stall and its own fallback delivery can keep a fenced session.
import { and, eq, gt, isNull, or, sql } from "drizzle-orm";
import { agentTaskSessions, agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../agent-run-cancellation.js";
import { parseObject } from "../adapters/utils.js";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../lib/queued-comment-context.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { currentRunFailureText } from "./native-runtime/native-exact-resume-failure.js";
import { FRESH_CONTINUATION_SCHEMA } from "./recovery/continuation-ledger.js";
import { readRunCancellation } from "./run-cancellation.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Source = Pick<Run, "id" | "companyId" | "agentId" | "nativeIssueId" | "nativeSessionId" | "runtimeMode" |
  "status" | "errorCode" | "error" | "resultJson" | "runnerProfileJson">;
type SavedPoint = { nativeSessionId: string; cursor: number; digest: string };
type Refusal = { code: string; detail: string };
type Decision = { hold: true }
  | { hold: false; kept: true; refusal?: never; point: SavedPoint }
  | { hold: false; kept: false; refusal: Refusal; point: SavedPoint | null };

function systemStall(run: Source) {
  const result = run.resultJson;
  const stop = readRunCancellation(result);
  const completed = parseObject(result?.stalledRunStopCompleted);
  const attempts = parseObject(result?.stalledRunStop).attempts;
  return run.runtimeMode === "native" && run.status === "cancelled" && run.errorCode === "run_stalled"
    && stop?.source === "control_plane" && stop.expected && stop.initiator.type === "system"
    && !result?.cancelledByActorType && !result?.cancelledByUserId
    && parseObject(result?.startupCancellation).errorCode === run.errorCode
    && completed.outcome === "stopped" && typeof completed.attemptStoppedAt === "string"
    && Array.isArray(attempts) && attempts.some(a => parseObject(a).stoppedAt === completed.attemptStoppedAt);
}

// A staged rebind has no committed cursor. Never promote just that copy (or an older run's pointer).
async function publishedPoint(db: Db, run: Source, issueId: string): Promise<{ point: SavedPoint } | { refusal: Refusal }> {
  const checkpoint = parseObject(run.runnerProfileJson?.sessionCheckpoint);
  const identity = parseObject(checkpoint.identity);
  const sessionId = run.nativeSessionId;
  if (!sessionId || !checkpoint.identity)
    return { refusal: { code: "stalled_checkpoint_missing", detail: "The stopped run had no saved conversation." } };
  if (run.resultJson?.nativeExactResumeRefusal !== undefined ||
    currentRunFailureText(run)?.trim() === "native_controller_recovery_missing_evidence:retained_sandbox_binding" ||
    parseObject(run.runnerProfileJson?.nativeProviderStateUnsaved).code === "native_provider_state_incompatible")
    return { refusal: { code: "stalled_session_unavailable", detail: "The saved conversation could not be reopened." } };
  const cursor = Number(checkpoint.cursor);
  if (!isUuidLike(sessionId) || identity.runId !== run.id || identity.companyId !== run.companyId || identity.agentId !== run.agentId ||
    identity.issueId !== issueId || identity.sessionId !== sessionId || run.nativeIssueId !== issueId ||
    typeof checkpoint.sessionId !== "string" || !checkpoint.sessionId ||
    typeof checkpoint.providerSessionId !== "string" || !checkpoint.providerSessionId ||
    typeof checkpoint.cursor !== "string" || !Number.isSafeInteger(cursor) || cursor <= 0 || String(cursor) !== checkpoint.cursor)
    return { refusal: { code: "stalled_checkpoint_mismatch", detail: "No committed checkpoint matched the stopped run." } };
  // A checkpoint on the run does not mean the conversation was published to the task.
  const stoppedCreatedAt = db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  const [pointer] = await db.select({
    lastRunId: agentTaskSessions.lastRunId,
    sessionId: sql<string | null>`${agentTaskSessions.sessionParamsJson}->>'sessionId'`,
    laterRunId: heartbeatRuns.id,
  }).from(agentTaskSessions)
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.id, agentTaskSessions.lastRunId),
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
      eq(boundRunIssueIdSql(), issueId), gt(heartbeatRuns.createdAt, stoppedCreatedAt)))
    .where(and(eq(agentTaskSessions.companyId, run.companyId), eq(agentTaskSessions.agentId, run.agentId),
      eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, issueId)));
  if (pointer?.lastRunId === run.id && pointer.sessionId === sessionId)
    return { point: { nativeSessionId: sessionId, cursor, digest: nativeSha256(checkpoint) } };
  if (!pointer?.sessionId?.trim() || (pointer.lastRunId !== run.id && !pointer.laterRunId))
    return { refusal: { code: "stalled_session_not_saved", detail: "The stopped run's conversation was never saved to the task, so it cannot be resumed." } };
  return { refusal: { code: "stalled_session_pointer_mismatch", detail: "The task no longer points to the stopped run's saved conversation." } };
}

// Both carriers persist a wake bound to the successor. A copied context or a bare previousRunId is not a delivery.
// A recorded wake can reach selection before the delivery worker writes its final continuationRunId.
async function stallDelivery(db: Db, binding: { runId: string; companyId: string; agentId: string; issueId: string; sourceRunId: string }) {
  const { runId, companyId, agentId, issueId, sourceRunId } = binding;
  const [row] = await db.select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence,
    forced: sql<boolean>`${heartbeatRuns.contextSnapshot}->'forceFreshSession' = 'true'::jsonb`,
    actionId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'recoveryActionId'`,
    savedInput: sql<unknown>`${heartbeatRuns.contextSnapshot}->'savedInputFreshContinuation'`,
    actor: agentWakeupRequests.requestedByActorType,
    actorId: agentWakeupRequests.requestedByActorId, key: agentWakeupRequests.idempotencyKey,
    payload: agentWakeupRequests.payload }).from(heartbeatRuns)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.runId, heartbeatRuns.id)))
    .innerJoin(issueRecoveryActions, and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.returnOwnerAgentId, agentId),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "restored"),
      eq(issueRecoveryActions.ownerType, "system"), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${sourceRunId}`))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId),
      eq(heartbeatRuns.issueId, issueId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${sourceRunId}`)).limit(1);
  if (!row || row.evidence.runId !== sourceRunId || row.payload?.issueId !== issueId) return null;
  const fresh = parseObject(row.evidence.freshContinuation);
  if (fresh.schema !== FRESH_CONTINUATION_SCHEMA || fresh.failureCode !== "run_stalled" || !fresh.stall) return null;
  if (fresh.delivery === "saved_input") {
    const wake = parseObject(row.payload[DEFERRED_WAKE_CONTEXT_KEY]);
    const mark = parseObject(wake.savedInputFreshContinuation);
    const receipt = parseObject(row.savedInput);
    if (row.actor !== "user" || mark.schema !== FRESH_CONTINUATION_SCHEMA || mark.sourceRunId !== sourceRunId ||
      receipt.schema !== mark.schema || receipt.sourceRunId !== sourceRunId || wake.previousRunId !== sourceRunId) return null;
  } else {
    const delivered = row.evidence.continuationDelivery === "delivered" && row.evidence.continuationRunId === runId
      && !row.evidence.continuationSupersededByRun;
    const dispatching = row.evidence.continuationDelivery === "pending" && row.actor === "system" && row.actorId === "execution-recovery"
      && row.key === `execution-reconciliation:${row.id}` && row.payload.recoveryActionId === row.id;
    if (fresh.delivery !== "recorded" || row.actionId !== row.id || (!delivered && !dispatching)) return null;
  }
  const { nativeSessionId, cursor, digest } = parseObject(parseObject(fresh.stall).point);
  const point = typeof nativeSessionId === "string" && typeof cursor === "number" && Number.isSafeInteger(cursor)
    && typeof digest === "string" ? { nativeSessionId, cursor, digest } : null;
  if (typeof fresh.recordedAt !== "string" || !Number.isFinite(Date.parse(fresh.recordedAt))) return null;
  return { point, recordedAt: fresh.recordedAt, kept: fresh.session === "kept" && !row.forced };
}

async function resetSince(db: Db, companyId: string, issueId: string, at: Date) {
  const [message] = await db.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "user"),
    isNull(issueComments.deletedAt), gt(issueComments.createdAt, at))).limit(1);
  if (message) return true;
  const [success] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId)),
    eq(heartbeatRuns.status, "succeeded"), gt(heartbeatRuns.finishedAt, at))).limit(1);
  return Boolean(success);
}

/** Called under the fallback's task and run locks, before it changes workspace authority. */
export async function stalledRunSessionDecision(tx: Db, run: Run, issueId: string, now: Date,
  owned: Array<typeof issueRecoveryActions.$inferSelect>): Promise<Decision | null> {
  if (!systemStall(run)) return null;
  const { companyId, agentId } = run;
  const saved = await publishedPoint(tx, run, issueId);
  const previous = run.contextSnapshot?.previousRunId;
  const delivery = typeof previous === "string"
    ? await stallDelivery(tx, { runId: run.id, companyId, agentId, issueId, sourceRunId: previous }) : null;
  // A re-publication with the same cursor is not progress. A fresh conversation must publish
  // its own positive checkpoint; allocating a new run/session id by itself resets nothing.
  const advanced = "point" in saved && (!delivery?.point || saved.point.nativeSessionId !== delivery.point.nativeSessionId ||
    saved.point.cursor > delivery.point.cursor);
  if (!delivery || advanced || await resetSince(tx, companyId, issueId, new Date(delivery.recordedAt))) {
    return "point" in saved ? { hold: false, kept: true, point: saved.point }
      : { hold: false, kept: false, point: null, refusal: saved.refusal };
  }
  if (delivery.kept && delivery.point && run.nativeSessionId === delivery.point.nativeSessionId) {
    return { hold: false, kept: false, point: delivery.point, refusal: {
      code: "stalled_again_after_resume", detail: "The resumed conversation stalled again without a newer save." } };
  }

  // Use the existing limit hold so a person's next message can re-arm recovery. Never replace an unrelated gate.
  const { issueRecoveryActionService } = await import("./issue-recovery-actions.js");
  const { FRESH_CONTINUATION_LIMIT_REACHED_REASON, FRESH_CONTINUATION_CHECK_KEY } = await import("./fresh-continuation-eligibility.js");
  const recovery = issueRecoveryActionService(tx);
  const active = await recovery.getActiveForIssue(companyId, issueId);
  if (!active || owned.some(h => h.id === active.id)) {
    await recovery.upsertSourceScoped({ companyId, sourceIssueId: issueId, kind: "stranded_assigned_issue",
      ownerType: "board", returnOwnerAgentId: agentId, cause: FRESH_CONTINUATION_LIMIT_REACHED_REASON,
      fingerprint: `fresh-continuation-limit:${issueId}:${run.id}`, supersedeOnIdentityChange: true,
      nextAction: "The fresh conversation also stalled. Automatic recovery stopped. Review the saved work and send a message to continue (stalled_again_after_fresh).",
      evidence: { runId: run.id, reason: "stalled_again_after_fresh", [FRESH_CONTINUATION_CHECK_KEY]: {
        kind: "person_owned", reason: FRESH_CONTINUATION_LIMIT_REACHED_REASON, checks: 1, checkedAt: now.getTime(), nextCheckAt: null } } });
  }
  return { hold: true };
}

/** Authorize only the selected reader. Neither the source nor its persisted writer fence is modified. */
export async function stalledCheckpointReader(db: Db, selected: Pick<Source, "id" | "companyId" | "agentId" | "nativeIssueId" |
  "nativeSessionId" | "runnerProfileJson">, currentRunId: string) {
  const { id, companyId, agentId, nativeIssueId: issueId } = selected;
  if (!issueId) return null;
  const delivery = await stallDelivery(db, { runId: currentRunId, companyId, agentId, issueId, sourceRunId: id });
  if (!delivery?.kept || !delivery.point || delivery.point.nativeSessionId !== selected.nativeSessionId) return null;
  const [source] = await db.select({ resultJson: heartbeatRuns.resultJson, errorCode: heartbeatRuns.errorCode,
    error: heartbeatRuns.error, status: heartbeatRuns.status, runtimeMode: heartbeatRuns.runtimeMode }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.companyId, companyId), eq(issues.id, issueId), eq(issues.assigneeAgentId, agentId),
      eq(issues.executionRunId, currentRunId), isNull(issues.assigneeUserId)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, delivery.point.nativeSessionId),
      sql`${heartbeatRuns.resultJson}->>${FRESH_CONTINUATION_SUPERSEDED_KEY} = ${delivery.recordedAt}`));
  if (!source) return null;
  const run = { ...selected, ...source };
  if (!systemStall(run)) return null;
  const saved = await publishedPoint(db, run, issueId);
  return "point" in saved && saved.point.cursor === delivery.point.cursor && saved.point.digest === delivery.point.digest
    ? currentRunId : null;
}
