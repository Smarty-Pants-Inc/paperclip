import { and, desc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { agentTaskSessions, agentWakeupRequests, environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations,
  nativeRunResults, toolInvocations, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { inspectDurablePrpCheckpointHeader, NativeProviderProcessCrashedError, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { agentRunWritesRevoked } from "../../agent-run-cancellation.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";
import { retiredReusableLeasePredecessors } from "../environment-lease-handoff.js";
import { hasConfirmedSandboxStopAndRetain } from "../sandbox-stop-and-retain.js";
import { openingWriterStamp } from "./native-harness-backup-stamp.js";
import { durableNativeHarnessStorage, NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS, verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "./native-checkpoint-resume-stop.js";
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

const savedOpening = async (db: Db, binding: Binding) => {
  const [saved] = await db.select({ runId: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, binding.companyId), eq(agentTaskSessions.agentId, binding.agentId),
    eq(agentTaskSessions.taskKey, binding.issueId), eq(agentTaskSessions.adapterType, "paperclip_runner"))).limit(1);
  return saved?.runId && await messageOpeningPolicy(db, { ...binding, runId: saved.runId }) === "exact" ? saved.runId : null;
};

const since = (binding: Binding, refusedId: string) => {
  const { companyId, issueId } = binding, refused = alias(heartbeatRuns, "refused"), run = alias(heartbeatRuns, "later");
  return { refused, run, joined: and(eq(refused.companyId, companyId), eq(refused.id, refusedId)), where: and(eq(run.companyId, companyId), ne(run.id, refusedId),
    sql`(${run.issueId} = ${issueId} or ${run.nativeIssueId} = ${issueId} or ${run.contextSnapshot}->>'issueId' = ${issueId})`,
    sql`greatest(${run.createdAt}, ${run.startedAt}) >= ${refused.createdAt}`) };
};

/** While a stopped opening is the task's saved one, every run for its person goes on there or leaves the task with the board,
 * whatever woke it and whichever retry came before: a lost proof must not turn into a blank conversation. Asked when a run starts.
 * It ends with a decision of a person's: the board was told, or they stopped or interrupted a start. */
export async function owesStoppedOpening(db: Db, binding: Binding) {
  const opening = await savedOpening(db, binding);
  if (!opening || !await actsForSamePerson(db, binding, opening)) return false;
  const { refused, run, joined, where } = since(binding, opening);
  const [decided] = await db.select({ id: run.id }).from(run).innerJoin(refused, joined).where(and(where, ne(run.id, binding.runId),
    sql`(${run.errorCode} = ${NATIVE_CHECKPOINT_RESUME_REFUSED} or ${run.status} = 'cancelled' and (${run.errorCode} in ('cancelled', 'operator_interrupted')
      or coalesce(${run.resultJson} ?| array['personStop','personStopHeld','pauseTurnStop','treeHoldTurnStop','cancelledByUserId'], false)))`)).limit(1);
  return !decided;
}

/** The proofs for such a run, read again at selection, launch and first dispatch. Everything that started since the refusal
 * must be this agent's, for this person, and have ended without a sandbox or any work. */
export async function stoppedOpeningFor(db: Db, binding: Binding) {
  const opening = await savedOpening(db, binding), kept = opening && await personsPiCrash(db, binding, opening);
  const [own] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(agentWakeupRequests, and(
    eq(agentWakeupRequests.companyId, binding.companyId), eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId), inArray(agentWakeupRequests.status, ["queued", "claimed"])))
    .where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, binding.runId),
      sql`${heartbeatRuns.contextSnapshot}->'requireSameSession' = 'true'::jsonb and ${heartbeatRuns.contextSnapshot}->>'issueId' = ${binding.issueId}`));
  return kept && own && await onlyEmptyStartsSince(db, binding, opening) ? { ...kept, stoppedOpening: true as const } : null;
}

export async function onlyEmptyStartsSince(db: Db, binding: Binding, refusedId: string) {
  const { companyId, agentId } = binding, { refused, run, joined, where } = since(binding, refusedId), w = agentWakeupRequests;
  // One that never started did nothing. A withdrawn wake authorizes nothing: an empty start's ended with it.
  const others = await db.select({ id: run.id, status: run.status, resultJson: run.resultJson, empty: sql<boolean>`coalesce(${and(
    eq(run.agentId, agentId), eq(run.responsibleUserId, refused.responsibleUserId), eq(run.status, "failed"), eq(run.runtimeMode, "legacy"),
    isNull(run.nativeSessionId), isNull(run.runnerInstanceId), isNull(run.nativeIssueId),
    sql`${run.resultJson} @> '{"executionRecovery":{"kind":"bootstrap","providerWorkStarted":false}}'::jsonb
      and not (${run.resultJson} ?| array['personStop','personStopHeld','pauseTurnStop','treeHoldTurnStop','startupCancellation','cancellation'])
      and exists (select 1 from ${w} where ${w.companyId} = ${companyId} and ${w.id} = ${run.wakeupRequestId} and ${w.status} = 'failed')
      and not exists (select 1 from ${environmentLeases} where ${environmentLeases.companyId} = ${companyId} and ${environmentLeases.heartbeatRunId} = ${run.id})
      and not exists (select 1 from ${nativeRunFinalizations} where ${nativeRunFinalizations.companyId} = ${companyId} and ${nativeRunFinalizations.runId} = ${run.id})`)}, false)` })
    .from(run).innerJoin(refused, joined).where(and(where, ne(run.id, binding.runId),
      sql`not (${run.startedAt} is null and ${run.status} in ('queued', 'scheduled_retry', 'cancelled'))`));
  if (others.some(other => !other.empty || agentRunWritesRevoked(other) || nativeRunHasStopRequest(other.resultJson))) return false;
  const { nativeRunHasNoProviderWork } = await import("./native-session-resume.js");
  for (const { id } of others) if (!await nativeRunHasNoProviderWork(db, binding, id)) return false;
  return !others.length || await noWork(db, companyId, others.map(other => other.id));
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
