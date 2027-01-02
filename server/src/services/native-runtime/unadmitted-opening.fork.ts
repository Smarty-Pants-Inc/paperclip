import { and, desc, eq, exists, inArray, isNull, ne, notExists, notInArray, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { agentTaskSessions, agentWakeupRequests, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations,
  nativeRunResults, toolInvocations, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { inspectDurablePrpCheckpointHeader, NativeProviderProcessCrashedError, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { agentRunWritesRevoked } from "../../agent-run-cancellation.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";
import { retiredReusableLeasePredecessors } from "../environment-lease-handoff.js";
import { hasConfirmedSandboxStopAndRetain } from "../sandbox-stop-and-retain.js";
import { openingWriterStamp } from "./native-harness-backup-stamp.js";
import { durableNativeHarnessStorage, NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS, verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { actsForSamePerson, messageOpeningPolicy, personsPiCrash, readKeptPiCrash } from "./native-terminal-hold.js";
import type { FallenOpening } from "./runner-authority-collision.fork.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";

export const STARTUP_UNADMITTED = "provider startup ownership remains unadmitted";
type Binding = Pick<NativeExecutionInput["binding"], "companyId" | "agentId" | "issueId" | "runId">;
type Pin = { writerId: string; fallenId: string; leaseId: string; providerLeaseId: string; backupId: string; manifestSha256: string };

// This is still the first crash. The second Runner refused even to start a provider.
// Use the normal stop-and-retain and exact crash delivery, not a fresh session.
export class UnadmittedOpening extends NativeProviderProcessCrashedError {
  constructor(readonly pin: Pin, readonly session: { nativeSessionId: string; sessionId: string; providerSessionId: string }) {
    super(STARTUP_UNADMITTED);
  }
}

async function refusedAttach(db: Db, binding: Binding, opening: FallenOpening) {
  const journal = await loadNativeRunnerCheckpoint(db, binding);
  if (!journal || journal.predecessor || journal.workCommandIds.length !== 1) return false;
  const identity = inspectDurablePrpCheckpointHeader(journal.records.get("header") ?? "");
  if (!identity || identity.runId !== binding.runId || identity.normalizedSessionId !== opening.writer.normalizedSessionId ||
      identity.environmentLeaseId !== opening.writer.environmentLeaseId || identity.runnerInstanceId !== opening.writer.runnerInstanceId) return false;
  const attach = JSON.parse(journal.records.get("command:1") ?? "null");
  if (attach?.type !== "run.attach" || attach.status !== "failed" || attach.commandId !== journal.workCommandIds[0] ||
      attach.result?.commandId !== attach.commandId || attach.result.commandType !== "run.attach" ||
      attach.result.status !== "failed" || attach.result.result?.code !== "command_execution_failed" ||
      attach.result.result.message !== STARTUP_UNADMITTED) return false;
  for (const [part, value] of journal.records) {
    if (part.startsWith("command:") && part !== "command:1" && !["runner.drain", "runner.suspend"].includes(JSON.parse(value).type)) return false;
    if (part.startsWith("event:") && !String(JSON.parse(value).eventType).startsWith("runner.")) return false;
  }
  return true;
}

async function noWork(db: Pick<Db, "select">, companyId: string, ids: string[]) {
  const [work] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, ids),
    sql`(${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb or ${heartbeatRuns.sessionIdAfter} is not null
      or ${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,activeTurnId}' is not null
      or exists (select 1 from ${heartbeatRunEvents} where company_id = ${companyId} and run_id = ${heartbeatRuns.id}
        and ${inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES)})
      or exists (select 1 from ${nativeRunResults} where company_id = ${companyId} and run_id = ${heartbeatRuns.id})
      or exists (select 1 from ${toolInvocations} where company_id = ${companyId} and run_id = ${heartbeatRuns.id}))`)).limit(1);
  return !work;
}

// The retry must be the scheduler's delivery of the same request. A copied
// context (or a second allocation that got as far as a lease) isn't enough.
// Check every hop again at dispatch, including the renewed message receipt.
// Newest first: this run, then the empty attempts back to the first delivery. That one's own authority is read separately.
// `withdrawn`: the same for a retry that a comment withdrew before it started.
export async function allocationRetryChain(db: Db, binding: Binding, withdrawn = false): Promise<string[] | null> {
  const { companyId, issueId, agentId } = binding;
  const r = heartbeatRuns, prior = alias(heartbeatRuns, "allocation"), w = agentWakeupRequests;
  const ctx = r.contextSnapshot, before = prior.contextSnapshot;
  const auth = sql`${issueRecoveryActions.evidence}->'explicitUserContinuation'`;
  const chain = [binding.runId];
  // The existing transient lane has two attempts. Never search past its root.
  for (let hop = 0; hop < 2; hop++) {
    const [parent] = await db.select({ id: prior.id, attempt: prior.scheduledRetryAttempt,
      status: prior.status, resultJson: prior.resultJson }).from(r)
      .innerJoin(w, and(eq(w.companyId, companyId), eq(w.agentId, agentId), eq(w.runId, r.id), eq(w.id, r.wakeupRequestId),
        // Only this run's wake is still open. An empty attempt's ended with it; a withdrawn one authorizes nothing.
        inArray(w.status, hop ? ["failed"] : withdrawn ? ["cancelled"] : ["queued", "claimed"]),
        eq(w.source, "automation"), eq(w.requestedByActorType, "system"), isNull(w.requestedByActorId),
        sql`${w.payload}->>'issueId' = ${issueId} and ${w.payload}->>'retryOfRunId' = ${r.retryOfRunId}::text
          and ${w.payload}->>'retryReason' = ${r.scheduledRetryReason} and ${w.payload}->>'scheduledRetryAttempt' = ${r.scheduledRetryAttempt}::text`))
      .innerJoin(prior, and(eq(prior.id, r.retryOfRunId), eq(prior.companyId, companyId), eq(prior.agentId, agentId),
        eq(prior.issueId, issueId), eq(prior.responsibleUserId, r.responsibleUserId),
        eq(prior.status, "failed"), eq(prior.runtimeMode, "legacy"), eq(prior.errorCode, "environment_provider_unavailable"),
        isNull(prior.nativeSessionId), isNull(prior.runnerInstanceId), isNull(prior.nativeIssueId),
        // A run that replaced a withdrawn retry takes over its spent attempts.
        sql`${prior.finishedAt} <= ${r.createdAt} and (${prior.scheduledRetryAttempt} + 1 = ${r.scheduledRetryAttempt}
            or ${prior.scheduledRetryAttempt} = 0 and exists (select 1 from heartbeat_runs replaced where replaced.company_id = ${companyId}
              and replaced.id = ${prior.retryOfRunId} and replaced.status = 'cancelled' and replaced.error_code = 'scheduled_retry_superseded'
              and replaced.scheduled_retry_attempt + 1 = ${r.scheduledRetryAttempt}))
          and ${prior.resultJson} @> '{"executionRecovery":{"kind":"bootstrap","providerWorkStarted":false},"providerFailure":{"phase":"startup","retryability":"transient"}}'::jsonb
          and not (${prior.resultJson} ?| array['personStop','personStopHeld','pauseTurnStop','treeHoldTurnStop','startupCancellation','cancellation'])
          and not exists (select 1 from ${environmentLeases} where ${environmentLeases.companyId} = ${companyId}
            and ${environmentLeases.heartbeatRunId} = ${prior.id})
          and not exists (select 1 from ${nativeRunFinalizations} where ${nativeRunFinalizations.companyId} = ${companyId}
            and ${nativeRunFinalizations.runId} = ${prior.id})`))
      .where(and(eq(r.companyId, companyId), eq(r.issueId, issueId), eq(r.agentId, agentId), eq(r.id, chain[hop]!),
        eq(r.scheduledRetryReason, "transient_failure"), inArray(r.scheduledRetryAttempt, [1, 2]),
        sql`${ctx}->>'issueId' = ${issueId} and ${before}->>'issueId' = ${issueId}
          and ${ctx}->'requireSameSession' = 'true'::jsonb and ${before}->'requireSameSession' = 'true'::jsonb
          and ${ctx}->'forceFreshSession' is distinct from 'true'::jsonb and ${before}->'forceFreshSession' is distinct from 'true'::jsonb
          and ${ctx}->>'retryOfRunId' = ${prior.id}::text
          and not exists (select 1 from heartbeat_runs other where other.company_id = ${companyId}
            and (other.issue_id = ${issueId} or other.native_issue_id = ${issueId} or other.context_snapshot->>'issueId' = ${issueId})
            and other.id not in (${prior.id}, ${r.id}) and other.created_at between ${prior.createdAt} and ${r.createdAt})`,
        sql`case when ${before}->'explicitUserContinuation' is null then
          ${ctx}->'explicitUserContinuation' is null and ${ctx}->'recoveryActionId' is not distinct from ${before}->'recoveryActionId'
          and ${ctx}->'crashStatusVersion' is not distinct from ${before}->'crashStatusVersion'
          and ${ctx}->'crashStatusDecisionId' is not distinct from ${before}->'crashStatusDecisionId'
        else exists (select 1 from ${issueRecoveryActions} where ${issueRecoveryActions.companyId} = ${companyId}
          and ${issueRecoveryActions.sourceIssueId} = ${issueId} and ${issueRecoveryActions.status} = 'resolved'
          and ${issueRecoveryActions.cause} = 'explicit_user_continuation_retry' and ${issueRecoveryActions.outcome} = 'retry_authorized'
          and ${auth}->>'runId' = ${r.id}::text and ${auth}->>'actorId' = ${r.responsibleUserId}
          and ${auth}->>'previousRunId' = ${prior.id}::text and ${ctx}#>>'{explicitUserContinuation,previousRunId}' = ${prior.id}::text
          and ${auth}->>'commentId' = ${ctx}#>>'{explicitUserContinuation,commentId}'
          and ${auth}->>'commentId' = ${before}#>>'{explicitUserContinuation,commentId}'
          and ${auth}#>>'{automaticRetry,sourceRunId}' = ${prior.id}::text
          and exists (select 1 from issue_recovery_actions original where original.company_id = ${companyId}
            and original.source_issue_id = ${issueId} and original.id::text = ${auth}#>>'{automaticRetry,sourceAuthorizationId}'
            and original.evidence#>>'{explicitUserContinuation,runId}' = ${prior.id}::text))
        end`));
    if (!parent || agentRunWritesRevoked(parent) || nativeRunHasStopRequest(parent.resultJson) ||
        !await noWork(db, companyId, [parent.id]) ||
        !await (await import("./native-session-resume.js")).nativeRunHasNoProviderWork(db, binding, parent.id)) return null;
    chain.push(parent.id);
    if (parent.attempt) continue;
    const [asked] = await db.select({ id: w.id }).from(w).innerJoin(r, and(eq(r.companyId, companyId), eq(r.id, parent.id), eq(r.wakeupRequestId, w.id)))
      .where(and(eq(w.companyId, companyId), eq(w.agentId, agentId), eq(w.status, "failed")));
    return asked ? chain : null;
  }
  return null;
}

/** Nothing but these starts since the refused opening, all for its person. A run that worked need not move the saved
 * pointer, and can come after the retry was made: look again up to the first turn. One that never started did nothing. */
export async function onlyStartsSince(db: Pick<Db, "select">, binding: Binding, refusedId: string, starts: string[]) {
  const { companyId, issueId, agentId } = binding, refused = alias(heartbeatRuns, "refused"), run = alias(heartbeatRuns, "later");
  const [source] = await db.select({ person: refused.responsibleUserId }).from(refused)
    .where(and(eq(refused.companyId, companyId), eq(refused.agentId, agentId), eq(refused.id, refusedId)));
  if (!source?.person) return false;
  const own = await db.select({ person: run.responsibleUserId }).from(run).where(and(eq(run.companyId, companyId), inArray(run.id, starts)));
  if (own.length !== starts.length || own.some(start => start.person !== source.person)) return false;
  const [other] = await db.select({ id: run.id }).from(run).innerJoin(refused, and(eq(refused.companyId, companyId), eq(refused.id, refusedId)))
    .where(and(eq(run.companyId, companyId), notInArray(run.id, [refusedId, ...starts]),
      sql`(${run.issueId} = ${issueId} or ${run.nativeIssueId} = ${issueId} or ${run.contextSnapshot}->>'issueId' = ${issueId})`,
      sql`greatest(${run.createdAt}, ${run.startedAt}) >= ${refused.createdAt}`,
      sql`not (${run.startedAt} is null and ${run.status} in ('queued', 'scheduled_retry', 'cancelled'))`)).limit(1);
  return !other;
}

/** The scheduled retry this run replaced because a comment withdrew it: never started, for the same person, and bound to the
 * saved conversation. The server's own follow-up links to it. A comment's run doesn't, as when the task has a check saved: then
 * it's the last run on the task before this one. Read from the runs themselves, so a deferred, merged or repeated wake can't
 * lose it. Without `wake` it says what the run owes, not that it may go on. */
export async function withdrawnRetry(db: Pick<Db, "select">, binding: Binding, wake?: string[]): Promise<string | null> {
  const { companyId, issueId, agentId } = binding, r = heartbeatRuns, retry = alias(heartbeatRuns, "withdrawn"), w = agentWakeupRequests;
  const between = alias(heartbeatRuns, "between");
  const [found] = await db.select({ id: retry.id }).from(r).innerJoin(retry, and(eq(retry.companyId, companyId),
    eq(retry.agentId, agentId), eq(retry.issueId, issueId), eq(retry.status, "cancelled"), eq(retry.errorCode, "scheduled_retry_superseded"),
    isNull(retry.startedAt), eq(retry.scheduledRetryReason, "transient_failure"), eq(retry.responsibleUserId, r.responsibleUserId),
    sql`${retry.contextSnapshot}->'requireSameSession' = 'true'::jsonb and ${retry.createdAt} <= ${r.createdAt}`,
    or(eq(retry.id, r.retryOfRunId), and(isNull(r.retryOfRunId), notExists(db.select({ id: between.id }).from(between).where(and(
      eq(between.companyId, companyId), ne(between.id, r.id), ne(between.id, retry.id),
      sql`(${between.issueId} = ${issueId} or ${between.nativeIssueId} = ${issueId} or ${between.contextSnapshot}->>'issueId' = ${issueId})`,
      sql`${between.createdAt} between ${retry.createdAt} and ${r.createdAt}`,
      sql`not (${between.startedAt} is null and ${between.status} in ('queued', 'cancelled'))`)))))))
    .where(and(eq(r.companyId, companyId), eq(r.agentId, agentId), eq(r.issueId, issueId), eq(r.id, binding.runId), isNull(r.scheduledRetryReason),
      sql`${r.contextSnapshot}->'forceFreshSession' is distinct from 'true'::jsonb`,
      wake && and(sql`${r.contextSnapshot}->'requireSameSession' = 'true'::jsonb`, exists(db.select({ id: w.id }).from(w).where(and(
        eq(w.companyId, companyId), eq(w.agentId, agentId), eq(w.id, r.wakeupRequestId), inArray(w.status, wake)))))))
    .orderBy(desc(retry.createdAt), desc(retry.id)).limit(1);
  return found?.id ?? null;
}

/** That run goes on in the retry's conversation or not at all: a lost proof must not turn into a blank one. Asked when the run
 * starts. A reset, another person's words, a Retry and any other wake keep their own way. */
export async function replacesExactRetry(db: Db, binding: Binding) {
  if (!await withdrawnRetry(db, binding)) return false;
  const [saved] = await db.select({ runId: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, binding.companyId), eq(agentTaskSessions.agentId, binding.agentId),
    eq(agentTaskSessions.taskKey, binding.issueId), eq(agentTaskSessions.adapterType, "paperclip_runner"))).limit(1);
  return !!saved?.runId && await messageOpeningPolicy(db, { ...binding, runId: saved.runId }) === "exact" && await actsForSamePerson(db, binding, saved.runId);
}

/** A saved turn, a timeout opening it, then this refused attach. Never search past an intervening turn.
 * The rotation proved the fallen Runner's receipts and exit; only its provider may be left behind. */
export async function unadmittedOpening(db: Db, binding: Binding, opening: FallenOpening, providerLeaseId: string) {
  const { companyId, issueId, agentId, runId } = binding, { writer, fallen } = opening;
  const kept = await readKeptPiCrash(db, binding) ?? await personsPiCrash(db, binding, fallen.runId);
  if (!kept || kept.sourceRunId !== fallen.runId || kept.nativeSessionId !== writer.normalizedSessionId ||
      !await refusedAttach(db, binding, opening)) return null;
  const [current, previous, saved] = await db.select({ id: heartbeatRuns.id, agent: heartbeatRuns.agentId,
    person: heartbeatRuns.responsibleUserId, session: heartbeatRuns.nativeSessionId, status: heartbeatRuns.status,
    phase: nativeRunFinalizations.phase, detail: nativeRunFinalizations.failureDetail,
    thread: sql<string>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,sessionId}'`,
    provider: sql<string>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}'`,
  }).from(heartbeatRuns).leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId),
    eq(nativeRunFinalizations.issueId, issueId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(3);
  const crash = previous?.detail?.providerCrash as Record<string, unknown> | undefined;
  if (current?.id !== runId || current.status !== "running" || previous?.id !== fallen.runId || previous.status !== "failed" ||
      saved?.id !== writer.runId || saved.status !== "succeeded" || saved.phase !== "committed" || !saved.person ||
      [current, previous, saved].some(r => r.agent !== agentId || r.person !== saved.person || r.session !== kept.nativeSessionId ||
        r.thread !== kept.sessionId || r.provider !== kept.providerSessionId) ||
      crash?.kind !== "timeout" || crash.providerLeaseId !== providerLeaseId || crash.sandboxStop !== "stop_and_retain" ||
      !await noWork(db, companyId, [runId, fallen.runId])) return null;
  const [lease, extra] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    eq(environmentLeases.issueId, issueId), eq(environmentLeases.heartbeatRunId, runId), eq(environmentLeases.status, "active"))).limit(2);
  // Boat keeps a stopped disk for free under its ordinary expiry policy (https://docs.boat.dev/snapshots/stop).
  // Never buy a snapshot or assume another provider has the same storage terms.
  if (extra || lease?.provider !== "boat" || lease.providerLeaseId !== providerLeaseId || lease.leasePolicy !== "reuse_by_environment") return null;
  const history = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    eq(environmentLeases.providerLeaseId, providerLeaseId)));
  const chain = retiredReusableLeasePredecessors(lease, history.filter(row => row.id !== lease.id));
  if (chain?.[0]?.heartbeatRunId !== fallen.runId || chain[1]?.heartbeatRunId !== writer.runId) return null;
  const stamp = openingWriterStamp(providerLeaseId, chain[1].metadata?.nativeHarnessBackup,
    chain[0].metadata?.nativeHarnessBackup, lease.metadata?.nativeHarnessBackup);
  if (!stamp || stamp.normalizedSessionId !== kept.nativeSessionId || stamp.runnerInstanceId !== writer.runnerInstanceId) return null;
  const [backup] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(
    eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.runId, writer.runId),
    eq(nativeHarnessBackups.status, "current"), eq(nativeHarnessBackups.scopeDigest, stamp.sessionScopeSha256),
    eq(nativeHarnessBackups.manifestSha256, stamp.manifestSha256)));
  const storage = durableNativeHarnessStorage();
  if (!storage || !backup || !await verifyDurableNativeHarnessBackup({ db, storage, companyId, backupId: backup.id,
    scopeDigest: stamp.sessionScopeSha256, manifestSha256: stamp.manifestSha256, downloadIdleTimeoutMs: NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS })) return null;
  return new UnadmittedOpening({ writerId: saved.id, fallenId: previous.id, leaseId: lease.id, providerLeaseId,
    backupId: backup.id, manifestSha256: stamp.manifestSha256 }, { nativeSessionId: kept.nativeSessionId,
    sessionId: kept.sessionId, providerSessionId: kept.providerSessionId });
}

// Recheck the physical stop, publication and both empty starts, not a request's claim to the conversation.
export async function stoppedOpening(db: Pick<Db, "select">, binding: Binding, value: unknown) {
  const { companyId, issueId, agentId, runId } = binding;
  if (!value || typeof value !== "object") return false;
  const pin = value as Pin;
  if (![pin.leaseId, pin.fallenId, pin.writerId, pin.backupId].every(isUuidLike) ||
      typeof pin.providerLeaseId !== "string" || !pin.providerLeaseId || typeof pin.manifestSha256 !== "string") return false;
  const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    eq(environmentLeases.issueId, issueId), eq(environmentLeases.heartbeatRunId, runId), eq(environmentLeases.id, pin.leaseId),
    eq(environmentLeases.provider, "boat"), eq(environmentLeases.providerLeaseId, pin.providerLeaseId),
    eq(environmentLeases.leasePolicy, "retain_on_failure"),
    eq(environmentLeases.status, "released")));
  if (!lease || !hasConfirmedSandboxStopAndRetain(lease) || lease.metadata?.reusableLeaseSuccessor) return false;
  const [backup] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.id, pin.writerId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "succeeded")))
    .where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId),
      eq(nativeHarnessBackups.id, pin.backupId), eq(nativeHarnessBackups.status, "current"),
      eq(nativeHarnessBackups.runId, pin.writerId), eq(nativeHarnessBackups.manifestSha256, pin.manifestSha256)));
  const failures = [runId, pin.fallenId];
  const ended = await db.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId), inArray(nativeRunFinalizations.runId, failures),
    eq(nativeRunFinalizations.phase, "terminal_failure"), eq(nativeRunFinalizations.failureCode, "native_provider_process_crashed"),
    isNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.leaseOwner),
    sql`${nativeRunFinalizations.failureDetail}->'providerEventsExist' = 'false'::jsonb`));
  // The refusal proved one person for the save and both starts. That has to hold still.
  const people = await db.select({ person: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, [pin.writerId, ...failures])));
  return !!backup && ended.length === 2 && people.length === 3 && !!people[0]!.person && people.every(run => run.person === people[0]!.person)
    && await noWork(db, companyId, failures);
}
