import { sandboxRestartKey } from "../sandbox-snapshot-restore.js";
import { and, eq } from "drizzle-orm";
import { agents, companies, environmentLeases, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { parseNativeExecutionInput, type NativeExecutionInput, type PersistedNativeSession, type DurableRecoveryIdentity } from "../../vendor/paperclip-runner/index.js";
import { currentNativeControllerIdentity, evaluateNativeControllerTakeover, recordLegacyHostFallbackProof } from "./native-restart-recovery.js";
import { NativeControllerRecoveryWaitingError, readNativeControllerRecovery } from "./native-controller-recovery.js";
import { NativePredecessorRetirementUnprovenError } from "./predecessor-retirement.js";
import { readyPortableTaskSource } from "../plugin-task-ownership.js";
import { PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS } from "@paperclipai/adapter-utils";
import { currentControllerBootId } from "../controller-process-identity.js";
import { currentProcessProbe, proveOwnerGone } from "../owner-proof.js";
import { findNativeSessionResumeRun, hasNativeAcceptedSessionProgress } from "./native-session-resume.js";
import { canonicalNativeJson } from "./canonical.js";

export const WARM_OWNER_RECHECK_MS = 5_000;
const WARM_OWNER_CLOSE_MARGIN_MS = 2 * 60_000;

export async function liveWarmSessionOwnerRetryAt(input: {
  owner: Pick<typeof nativeRunFinalizations.$inferSelect, "controllerBootId" | "controllerPid" | "controllerHostHash"
    | "controllerProcessStartedAt" | "updatedAt">;
  finishedAt: Date | null;
  idleTimeoutMs: number | null;
  now?: Date;
}): Promise<Date | null> {
  const { owner } = input;
  const now = input.now ?? new Date();
  if (!owner.controllerBootId || owner.controllerBootId === currentControllerBootId()) return null;
  const releasedAt = (input.finishedAt ?? owner.updatedAt).getTime();
  const closesBy = releasedAt + (input.idleTimeoutMs ?? PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS) + WARM_OWNER_CLOSE_MARGIN_MS;
  if (closesBy <= now.getTime()) return null;
  const proof = await proveOwnerGone({
    kind: "local", scope: "native_warm_session", generation: null, host: null,
    processSpace: owner.controllerHostHash, processSpaceUnrecorded: owner.controllerHostHash == null,
    bootId: owner.controllerBootId, pid: owner.controllerPid,
    processStartedAt: owner.controllerProcessStartedAt?.toISOString() ?? null,
    touchedAt: owner.updatedAt.toISOString(),
  }, { ...currentProcessProbe(), readOnly: true });
  if (proof.verdict !== "alive") return null;
  return new Date(Math.min(now.getTime() + WARM_OWNER_RECHECK_MS, closesBy));
}

export async function waitForLiveWarmSessionOwner(input: {
  db: Db;
  execution: NativeExecutionInput;
  priorRunId: string;
  checkpointedAt: () => Promise<Date | null>;
}): Promise<void> {
  const { binding } = input.execution;
  const [owner] = await input.db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.runId, input.priorRunId), eq(nativeRunFinalizations.companyId, binding.companyId))).limit(1);
  if (!owner) return;
  const [prior] = await input.db.select({ finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, input.priorRunId), eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.agentId, binding.agentId))).limit(1);
  const finishedAt = prior?.finishedAt ?? null;
  const retryAt = await liveWarmSessionOwnerRetryAt({ owner, finishedAt,
    idleTimeoutMs: input.execution.session.lifecyclePolicy.idleTimeoutMs ?? null });
  if (!retryAt || !owner.controllerBootId) return;
  const checkpointedAt = await input.checkpointedAt();
  if (checkpointedAt && finishedAt && checkpointedAt >= finishedAt) return;
  throw new NativeControllerRecoveryWaitingError(retryAt, { runId: input.priorRunId, controllerBootId: owner.controllerBootId });
}

export type RemoteWarmSessionRecovery = {
  identity: Record<string, string>;
  checkpoint: PersistedNativeSession;
  previousExecution: NativeExecutionInput;
  reuseProcess: boolean;
  releasedSource?: DurableRecoveryIdentity;
  releasedSourceRunner?: { version: string; digest: string };
  portableSourceTaskId?: string;
  remote: { providerLeaseId: string; remoteCwd: string };
  revalidate: (leaseOwner: string, expectedAttempt?: number) => Promise<void>;
};

/** Protocol events that mean work started and may still be live or waiting. */
const POST_TERMINAL_LIVE_WORK = new Set(["turn.started", "turn.accepted", "run.attached", "tool.execution.started",
  "semantic_tool.input", "runtime_request.created"]);

const record = (value: unknown): Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

function postTerminalEvents(control: Record<string, unknown>): unknown[] {
  const events = Array.isArray(control.committedEvents) ? control.committedEvents : [];
  const terminalIndex = events.findLastIndex(event => record(event).eventType === "run.terminal");
  return terminalIndex < 0 ? [] : events.slice(terminalIndex + 1);
}

/** A session is settled when its commands finished and nothing is live or waiting.
 * Events after the terminal describe the past, so refusing cannot undo them: they
 * are reported instead. Every event must still authenticate as this session's. */
const RUNNER_LIFECYCLE_COMMAND_TYPES = new Set(["runner.suspend", "runner.drain", "runner.shutdown"]);

function outcomeUnknown(command: Record<string, unknown>): boolean {
  return command.status === "indeterminate" ||
    (command.status === "failed" && (record(command.result).code === "execution_indeterminate" ||
      record(record(command.result).result).code === "execution_indeterminate"));
}

export function unsettledControllerCommands(commands: readonly Record<string, unknown>[]): Record<string, unknown>[] {
  const lastCompletedTurnStart = Math.max(-1, ...commands
    .filter(command => command.type === "turn.start" && command.status === "completed")
    .map(command => Number(command.controllerSeq)));
  return commands.filter(command => {
    if (command.status === "completed") return false;
    if (outcomeUnknown(command)) {
      return !(command.type === "turn.start" && Number(command.controllerSeq) < lastCompletedTurnStart);
    }
    return !((command.status === "failed" || command.status === "rejected") &&
      !RUNNER_LIFECYCLE_COMMAND_TYPES.has(String(command.type)));
  });
}

export function isSettledRemoteWarmControlState(control: Record<string, unknown>, identity: Record<string, unknown>,
  allowCompletedPiConversation = false): boolean {
  const commands = control.commands;
  const events = control.committedEvents;
  if (!Array.isArray(commands) || unsettledControllerCommands(commands.map(record)).length > 0 ||
      !Array.isArray(events) || Object.entries(identity).some(([key, value]) => record(control.identity)[key] !== value)) return false;
  let terminalIndex = events.findLastIndex(event => record(event).eventType === "run.terminal");
  if (allowCompletedPiConversation) {
    terminalIndex = Math.max(terminalIndex, events.findLastIndex(event => record(event).eventType === "turn.completed"));
  }
  if (terminalIndex < 0) return false;
  const matchesSession = (event: unknown) => {
    const envelope = record(record(event).envelope);
    return envelope.runId === identity.runId && envelope.normalizedSessionId === identity.normalizedSessionId;
  };
  if (!matchesSession(events[terminalIndex])) return false;
  return events.slice(terminalIndex + (record(events[terminalIndex]).eventType === "turn.completed" ? 0 : 1)).every(event => {
    const envelope = record(record(event).envelope);
    const notification = record(envelope.payload);
    const payload = record(notification.payload);
    const eventType = record(event).eventType;
    // An active goal keeps a run going, and its next turn can start at any moment.
    const live = (typeof eventType === "string" && POST_TERMINAL_LIVE_WORK.has(eventType)) ||
      ((eventType === "session.goal.snapshot" || eventType === "session.goal.updated") &&
        (payload.workingNow !== false || record(payload.goal).status === "active"));
    return !live && matchesSession(event) &&
      Object.entries(identity).every(([key, value]) => envelope[key] === value) &&
      (notification.schema === "paperclip.prp.event.v1" || notification.schema === "paperclip.prp.event.v2") &&
      notification.eventType === eventType &&
      notification.sourceInstanceId === identity.runnerInstanceId && notification.sourceKind === "runner" &&
      notification.runId === identity.runId && notification.normalizedSessionId === identity.normalizedSessionId;
  });
}

/** Event types recorded after the prior run's terminal, for the next run's log. */
export function summarizePostTerminalEvents(control: Record<string, unknown>): string | null {
  const counts = new Map<string, number>();
  for (const event of postTerminalEvents(control)) {
    const type = String(record(event).eventType);
    counts.set(type, (counts.get(type) ?? 0) + 1);
  }
  return counts.size === 0 ? null : [...counts].map(([type, count]) => `${type} x${count}`).join(", ");
}

/** A failed attachment suspends the Runner under the attaching run while the journal
 * still names its predecessor. A same-run retry cannot prove either owner, so report
 * the failure that caused this state rather than the resulting identity mismatch. */
export function describeOwnFailedAttachment(recoveryHistory: unknown): string {
  const history = Array.isArray(recoveryHistory) ? recoveryHistory : [];
  const cause = record(history.at(-1)).stderrTail;
  return `runner_state_identity_mismatch: prior_attach_failed: ${typeof cause === "string" && cause ? cause : "unknown"}`;
}

/** Explains a failed attachment to whoever diagnoses it. The stored failure is
 * already redacted and bounded; other failures produce no explanation. */
export function describeFailedAttachment(failureMessage: unknown): string | null {
  if (typeof failureMessage !== "string" || !/\brun\.attach (failed|requires)\b/.test(failureMessage)) return null;
  const encoded = /"message":("(?:[^"\\]|\\.)*")/.exec(failureMessage)?.[1];
  let cause = failureMessage;
  try { if (encoded) cause = JSON.parse(encoded) as string; } catch { /* Keep the whole failure. */ }
  return `This run could not attach to its provider session: ${cause}. A later run may start a new provider thread.`;
}

/** A prior finalized result is not authority to ignore a later held answer in that SAME run.
 * Until its newest published turn also has this finalized-result binding, the own-disk road stays ineligible.
 * Only metadata is inspected; neither response text nor comment bodies are returned/logged. */
function heldReplyFrontierMatches(resultJson: unknown, acceptedTurnId: string): boolean {
  const replies = record(resultJson).continuousReplies;
  if (replies == null) return true;
  if (typeof replies !== "object" || Array.isArray(replies)) return false;
  const entries = Object.values(replies).map(record);
  if (!entries.length) return true;
  if (entries.some(entry => typeof entry.turnId !== "string" || !entry.turnId
    || !Number.isSafeInteger(entry.cursor) || Number(entry.cursor) <= 0)) return false;
  let newest = 0;
  for (const entry of entries) newest = Math.max(newest, Number(entry.cursor));
  return entries.filter(entry => entry.cursor === newest).every(entry => entry.turnId === acceptedTurnId);
}

type WarmRecoveryRefusal = "identity_incomplete" | "target_not_resumed_sandbox" | "owner_unsettled" | "execution_mismatch"
  | "checkpoint_unsettled" | "journal_unsettled" | "controller_not_stopped" | "prior_lease_mismatch"
  | "current_run_not_admitted" | "current_owner_changed" | "owner_changed" | "current_lease_changed"
  | "own_disk_not_pi" | "accepted_result_unsettled" | "accepted_frontier_unproven";

/** Authority only, not process-death or file-integrity permission. The own-disk coordinator
 * must add those independent proofs before any of the three relaunch gates admits this cut. */
export type RemoteSettledOwnDiskAuthority = Omit<RemoteWarmSessionRecovery,
  "reuseProcess" | "releasedSource" | "releasedSourceRunner" | "portableSourceTaskId"> & {
  kind: "settled_own_disk";
  acceptedResultId: string;
  acceptedTurnId: string;
};

type RemoteRecoveryInspectionInput = {
  db: Db;
  execution: NativeExecutionInput;
  target: Extract<AdapterExecutionTarget, { kind: "remote" }>;
  identity: Record<string, unknown>;
  readControlState: () => Record<string, unknown>;
  matchesExecution: (previous: NativeExecutionInput) => boolean;
  loadCheckpoint: (previous: NativeExecutionInput) => PersistedNativeSession | null;
  canReuseProcess: (previous: NativeExecutionInput) => boolean;
  portableSourceTaskId?: string;
};

export async function inspectRemoteWarmSessionRecovery(input: RemoteRecoveryInspectionInput): Promise<RemoteWarmSessionRecovery | null> {
  return inspectRemoteSettledSessionAuthority(input, "warm");
}

export async function inspectRemoteSettledOwnDiskAuthority(input: Omit<RemoteRecoveryInspectionInput,
  "canReuseProcess" | "portableSourceTaskId">): Promise<RemoteSettledOwnDiskAuthority> {
  const result = await inspectRemoteSettledSessionAuthority({ ...input, portableSourceTaskId: undefined,
    canReuseProcess: () => false }, "settled_own_disk");
  if (!result?.acceptedTurnId || !result.acceptedResultId) throw new Error("native_own_disk_authority_unavailable");
  return { kind: "settled_own_disk", identity: result.identity, checkpoint: result.checkpoint,
    previousExecution: result.previousExecution, remote: result.remote, revalidate: result.revalidate,
    acceptedResultId: result.acceptedResultId, acceptedTurnId: result.acceptedTurnId };
}

async function inspectRemoteSettledSessionAuthority(input: RemoteRecoveryInspectionInput, road: "warm" | "settled_own_disk"):
Promise<(RemoteWarmSessionRecovery & { acceptedResultId?: string; acceptedTurnId?: string }) | null> {
  const { binding } = input.execution;
  const refusalCode = road === "warm" ? "warm_recovery_refused" : "own_disk_recovery_refused";
  const { target } = input;
  let settledPredecessor: { runId: string; providerLeaseId: string } | null = null;
  const deny = (reason: WarmRecoveryRefusal): never => {
    const refusal = new Error(`runner_state_identity_mismatch: prior_owner_terminal_state_indeterminate; ${refusalCode}=${reason}`);
    if (settledPredecessor) {
      throw new NativePredecessorRetirementUnprovenError(settledPredecessor.runId, settledPredecessor.providerLeaseId, refusal);
    }
    throw refusal;
  };
  const refuseCurrentRun = (reason: WarmRecoveryRefusal): never => {
    throw new Error(`runner_state_identity_mismatch: prior_owner_terminal_state_indeterminate; ${refusalCode}=${reason}`);
  };
  const identity: Record<string, string> = {};
  for (const key of ["runId", "normalizedSessionId", "runnerInstanceId", "environmentLeaseId", "turnId", "itemId"]) {
    const value = input.identity[key];
    if (typeof value !== "string" || !value) return deny("identity_incomplete");
    identity[key] = value;
  }
  // A Runner lives in the sandbox it started in. A created or replacement
  // sandbox (for example after a restart or deploy replaced the controller)
  // holds no Runner to adopt, so live adoption steps aside. Ordinary admission
  // then retires the finished owner or keeps it held with a named reason.
  if (road === "warm" && !input.portableSourceTaskId && target.transport === "sandbox" && (
    ["created", "replacement"].includes(target.sandboxLeaseAcquisition?.outcome ?? "")
    || sandboxRestartKey(target.sandboxLeaseAcquisition)
  )) {
    return null;
  }
  if (target.transport !== "sandbox" || !target.leaseId || !target.environmentId ||
      !target.providerKey || !target.sandboxLeaseAcquisition ||
      (!input.portableSourceTaskId && target.sandboxLeaseAcquisition.outcome !== "resumed") ||
      identity.runId === binding.runId) return deny("target_not_resumed_sandbox");
  const providerLeaseId = target.sandboxLeaseAcquisition.providerLeaseId;
  const sourceProviderLeaseId = input.portableSourceTaskId ?? providerLeaseId;
  const [prior] = await input.db.select({ run: heartbeatRuns, owner: nativeRunFinalizations })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .where(and(eq(heartbeatRuns.id, identity.runId), eq(heartbeatRuns.companyId, binding.companyId),
      eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, binding.issueId)));
  if (!prior || prior.run.status !== "succeeded" || !prior.owner.resultId || !prior.owner.controllerPid ||
      !prior.owner.controllerProcessStartedAt || !prior.owner.controllerBootId) return deny("owner_unsettled");
  const previous = parseNativeExecutionInput(prior.run.runnerProfileJson?.nativeExecutionInput);
  if (previous.binding.runId !== identity.runId || !input.matchesExecution(previous)) return deny("execution_mismatch");
  if (prior.owner.leaseOwner && prior.owner.leaseExpiresAt && prior.owner.leaseExpiresAt > new Date()) {
    throw new NativeControllerRecoveryWaitingError(prior.owner.leaseExpiresAt);
  }
  if (prior.owner.phase !== "committed" || prior.owner.leaseOwner) return deny("owner_unsettled");
  let accepted: typeof nativeRunResults.$inferSelect | undefined;
  const acceptedResult = async () => input.db.select().from(nativeRunResults).where(and(
    eq(nativeRunResults.id, prior.owner.resultId!), eq(nativeRunResults.runId, identity.runId),
    eq(nativeRunResults.companyId, binding.companyId), eq(nativeRunResults.issueId, binding.issueId),
  )).limit(1).then(rows => rows[0]);
  if (road === "settled_own_disk") {
    if (previous.provider.kind !== "pi_rpc" || previous.provider.conversationMode !== true ||
        input.execution.provider.kind !== "pi_rpc" || input.execution.provider.conversationMode !== true ||
        previous.session.lifecyclePolicy.mode !== "warm" || input.execution.session.lifecyclePolicy.mode !== "warm") return deny("own_disk_not_pi");
    accepted = await acceptedResult();
    if (!accepted || accepted.schemaStatus !== "accepted" || accepted.rejectionCode !== null ||
        typeof accepted.turnId !== "string" || !accepted.turnId) return deny("accepted_result_unsettled");
  }
  const assertAcceptedFrontier = async (checkpoint: PersistedNativeSession) => {
    if (!accepted) return;
    if (await hasNativeAcceptedSessionProgress(input.db, { companyId: binding.companyId, agentId: binding.agentId,
      issueId: binding.issueId, normalizedSessionId: identity.normalizedSessionId!, runId: binding.runId }) !== false) return deny("accepted_frontier_unproven");
    // Reuse the session's progress-barrier selector; a named old predecessor is not necessarily its newest progress.
    // Include accepted/held progress even when checkpoint enrichment failed. Never skip it for an older usable save.
    const latest = await findNativeSessionResumeRun(input.db, { companyId: binding.companyId, agentId: binding.agentId,
      issueId: binding.issueId, normalizedSessionId: identity.normalizedSessionId!, currentRunId: binding.runId,
      beforeCreatedAt: new Date(), includeProgressBarrier: true, includeAcceptedProgress: true });
    if (!latest || latest.id !== identity.runId || latest.status !== "succeeded") return deny("accepted_frontier_unproven");
    const [source] = await input.db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, identity.runId!), eq(heartbeatRuns.companyId, binding.companyId),
      eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
      eq(heartbeatRuns.nativeSessionId, identity.normalizedSessionId!),
    )).limit(1);
    if (!source || !heldReplyFrontierMatches(source.resultJson, accepted.turnId!)) return deny("accepted_frontier_unproven");
    let frozen: NativeExecutionInput;
    try { frozen = parseNativeExecutionInput(latest.runnerProfileJson.nativeExecutionInput); }
    catch { return deny("accepted_frontier_unproven"); }
    const saved = record(latest.runnerProfileJson.sessionCheckpoint);
    if (canonicalNativeJson(frozen) !== canonicalNativeJson(previous)
      || saved.providerSessionId !== checkpoint.providerSessionId || saved.driverKind !== checkpoint.driverKind
      || saved.activeTurnId !== null || !Array.isArray(saved.pendingRuntimeRequests) || saved.pendingRuntimeRequests.length
      || canonicalNativeJson(saved.identity) !== canonicalNativeJson(checkpoint.identity)) return deny("accepted_frontier_unproven");
  };
  const liveOwnerRetryAt = await liveWarmSessionOwnerRetryAt({ owner: prior.owner, finishedAt: prior.run.finishedAt,
    idleTimeoutMs: previous.session?.lifecyclePolicy?.idleTimeoutMs ?? null });
  if (liveOwnerRetryAt) {
    throw new NativeControllerRecoveryWaitingError(liveOwnerRetryAt, { runId: identity.runId, controllerBootId: prior.owner.controllerBootId });
  }
  if (sourceProviderLeaseId === providerLeaseId) settledPredecessor = { runId: identity.runId, providerLeaseId };
  const checkpoint = input.loadCheckpoint(previous);
  if (!checkpoint || checkpoint.identity.runId !== identity.runId ||
      checkpoint.identity.companyId !== binding.companyId || checkpoint.identity.issueId !== binding.issueId ||
      checkpoint.identity.agentId !== binding.agentId || checkpoint.identity.sessionId !== identity.normalizedSessionId ||
      checkpoint.driverKind !== previous.session.driverKind || !checkpoint.providerSessionId ||
      checkpoint.activeTurnId !== null || checkpoint.pendingRuntimeRequests?.length !== 0) return deny("checkpoint_unsettled");
  if (accepted) await assertAcceptedFrontier(checkpoint);
  const control = input.readControlState();
  // A finalized Pi conversation has a server terminal but may lack a Runner terminal.
  const completedPiConversation = previous.provider.kind === "pi_rpc" && previous.provider.conversationMode === true;
  if (!isSettledRemoteWarmControlState(control, identity, completedPiConversation)) return deny("journal_unsettled");
  const assertPriorStopped = async () => {
    const persistedRecovery = readNativeControllerRecovery(prior.run.runnerProfileJson?.nativeControllerRecovery,
      prior.run.runnerProfileJson?.sessionCheckpoint);
    // A PID in another webserver container cannot prove life or death. New
    // durable controllers are fenced by the database lease and current turn.
    const stopped = await evaluateNativeControllerTakeover({ owner: prior.owner, now: new Date(), requireStoppedController: true,
      remoteLeaseFenced: persistedRecovery !== null });
    if (!stopped.allowed) return deny("controller_not_stopped");
    await recordLegacyHostFallbackProof(input.db, prior.run, stopped, "remote_warm_session_recovery");
  };
  await assertPriorStopped();
  const priorLeases = await input.db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, binding.companyId), eq(environmentLeases.heartbeatRunId, identity.runId),
    eq(environmentLeases.issueId, binding.issueId), eq(environmentLeases.environmentId, target.environmentId),
    eq(environmentLeases.provider, target.providerKey), eq(environmentLeases.providerLeaseId, sourceProviderLeaseId),
  ));
  if (priorLeases.length !== 1 || priorLeases[0].metadata?.remoteCwd !== target.remoteCwd ||
      !["released", "expired", "active", ...(input.portableSourceTaskId ? ["retained"] : [])].includes(priorLeases[0].status)) {
    return deny("prior_lease_mismatch");
  }
  let claimedEpoch: string | undefined;
  return {
    identity, checkpoint, previousExecution: previous, reuseProcess: road === "warm" && input.canReuseProcess(previous),
    ...(accepted ? { acceptedResultId: accepted.id, acceptedTurnId: accepted.turnId! } : {}),
    portableSourceTaskId: input.portableSourceTaskId,
    remote: { providerLeaseId, remoteCwd: target.remoteCwd },
    revalidate: async (leaseOwner, expectedAttempt) => {
      await assertPriorStopped();
      if (input.portableSourceTaskId &&
          (await readyPortableTaskSource(input.db, binding.companyId, target.leaseId!, identity))?.taskId !== input.portableSourceTaskId) {
        return deny("prior_lease_mismatch");
      }
      const controller = await currentNativeControllerIdentity();
      const [current] = await input.db.select({ run: heartbeatRuns, owner: nativeRunFinalizations, issue: issues, agent: agents, company: companies })
        .from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
        .innerJoin(issues, eq(issues.id, heartbeatRuns.nativeIssueId))
        .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
        .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
        .where(and(eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId),
          eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, binding.issueId)));
      const [lease] = await input.db.select().from(environmentLeases).where(and(
        eq(environmentLeases.id, target.leaseId!), eq(environmentLeases.companyId, binding.companyId),
        eq(environmentLeases.heartbeatRunId, binding.runId), eq(environmentLeases.issueId, binding.issueId),
      ));
      const [priorOwner] = await input.db.select().from(nativeRunFinalizations).where(and(
        eq(nativeRunFinalizations.runId, identity.runId), eq(nativeRunFinalizations.companyId, binding.companyId),
        eq(nativeRunFinalizations.issueId, binding.issueId),
      ));
      if (!current || current.run.status !== "running" || current.run.resultJson?.nativeCancellation ||
          current.company.status !== "active" || current.agent.lifecycleState !== "ready" ||
          ["paused", "terminated", "pending_approval"].includes(current.agent.status) ||
          current.issue.executionRunId !== binding.runId || current.issue.assigneeAgentId !== binding.agentId ||
          current.issue.status !== "in_progress") return refuseCurrentRun("current_run_not_admitted");
      if (current.owner.leaseOwner !== leaseOwner || !current.owner.leaseExpiresAt ||
          current.owner.leaseExpiresAt <= new Date() || current.owner.resultId ||
          current.owner.controllerBootId !== controller.bootId || current.owner.controllerPid !== controller.pid ||
          (expectedAttempt !== undefined && current.owner.attempt !== expectedAttempt)) {
        return refuseCurrentRun("current_owner_changed");
      }
      if (accepted || expectedAttempt !== undefined) {
        const epoch = canonicalNativeJson({ leaseOwner, attempt: current.owner.attempt, generation: current.owner.controllerGeneration,
          bootId: current.owner.controllerBootId, pid: current.owner.controllerPid, host: current.owner.controllerHostHash,
          startedAt: current.owner.controllerProcessStartedAt?.toISOString() ?? null });
        if (claimedEpoch !== undefined && epoch !== claimedEpoch) return refuseCurrentRun("current_owner_changed");
        claimedEpoch = epoch;
      }
      if (!priorOwner || priorOwner.leaseOwner || priorOwner.phase !== "committed" ||
          priorOwner.resultId !== prior.owner.resultId || priorOwner.controllerBootId !== prior.owner.controllerBootId) {
        return deny("owner_changed");
      }
      if (expectedAttempt !== undefined) {
        const [priorRun] = await input.db.select().from(heartbeatRuns).where(and(
          eq(heartbeatRuns.id, identity.runId), eq(heartbeatRuns.companyId, binding.companyId),
          eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
        )).limit(1);
        if (!priorRun || priorRun.status !== "succeeded" || priorOwner.controllerPid !== prior.owner.controllerPid
          || priorOwner.controllerGeneration !== prior.owner.controllerGeneration || priorOwner.attempt !== prior.owner.attempt
          || priorOwner.controllerProcessStartedAt?.getTime() !== prior.owner.controllerProcessStartedAt?.getTime()
          || canonicalNativeJson(record(priorRun.runnerProfileJson).nativeExecutionInput) !== canonicalNativeJson(previous)) return deny("owner_changed");
        if (!isSettledRemoteWarmControlState(input.readControlState(), identity, completedPiConversation)
          || canonicalNativeJson(input.loadCheckpoint(previous)) !== canonicalNativeJson(checkpoint)) return deny("checkpoint_unsettled");
      }
      if (accepted) {
        await assertAcceptedFrontier(checkpoint);
        let frozenCurrent: NativeExecutionInput;
        try { frozenCurrent = parseNativeExecutionInput(current.run.runnerProfileJson?.nativeExecutionInput); }
        catch { return refuseCurrentRun("current_run_not_admitted"); }
        if (current.run.nativeSessionId !== identity.normalizedSessionId
          || canonicalNativeJson(frozenCurrent) !== canonicalNativeJson(input.execution)) return refuseCurrentRun("current_run_not_admitted");
        const latest = await acceptedResult();
        if (!latest || latest.schemaStatus !== "accepted" || latest.rejectionCode !== null ||
            latest.turnId !== accepted.turnId || latest.canonicalSha256 !== accepted.canonicalSha256 ||
            priorOwner.controllerPid !== prior.owner.controllerPid || priorOwner.controllerGeneration !== prior.owner.controllerGeneration
            || priorOwner.attempt !== prior.owner.attempt ||
            priorOwner.controllerProcessStartedAt?.getTime() !== prior.owner.controllerProcessStartedAt?.getTime()) return deny("owner_changed");
      }
      if (!lease || lease.status !== "active" ||
          lease.environmentId !== target.environmentId || lease.provider !== target.providerKey ||
          lease.providerLeaseId !== providerLeaseId || lease.metadata?.remoteCwd !== target.remoteCwd) return deny("current_lease_changed");
    },
  };
}
