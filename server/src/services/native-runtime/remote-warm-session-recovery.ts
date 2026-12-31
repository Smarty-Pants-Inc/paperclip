import { and, eq } from "drizzle-orm";
import { agents, companies, environmentLeases, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { parseNativeExecutionInput, type NativeExecutionInput, type PersistedNativeSession, type DurableRecoveryIdentity } from "../../vendor/paperclip-runner/index.js";
import {
  currentNativeControllerIdentity,
  evaluateNativeControllerTakeover,
  liveWarmSessionOwnerRetryAt,
  liveWarmConversationOwner,
  predecessorWarmOwner,
  persistedWarmLifecyclePolicy,
  recordLegacyHostFallbackProof,
  WARM_OWNER_RECHECK_MS,
} from "./native-restart-recovery.js";
import { NativeControllerRecoveryWaitingError, readNativeControllerRecovery } from "./native-controller-recovery.js";
import { currentSameRunResumeClaim } from "./same-run-resume-disposition.js";
import { nativeSessionProviderEvidence } from "./native-session-resume.js";
import { isCurrentWarmTurnBackup } from "./native-harness-backup-storage.js";
import { logger } from "../../middleware/logger.js";
import { NativePredecessorRetirementUnprovenError } from "./predecessor-retirement.js";
import { readyPortableTaskSource } from "../plugin-task-ownership.js";

export { liveWarmSessionOwnerRetryAt, WARM_OWNER_RECHECK_MS };

export async function waitForLiveWarmSessionOwner(input: {
  db: Db;
  execution: NativeExecutionInput;
  priorRunId: string;
  /** Verify against the execution that made the copy, not the next start's workspace and settings. */
  checkpointedAt: (previous: unknown) => Promise<Date | { completedAt: Date; scopeDigest: string; manifestSha256: string; runnerInstanceId: string } | null>;
  now?: Date;
}): Promise<void> {
  const { binding } = input.execution;
  const [owner] = await input.db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.runId, input.priorRunId), eq(nativeRunFinalizations.companyId, binding.companyId))).limit(1);
  if (!owner) return;
  const [prior] = await input.db.select({
    finishedAt: heartbeatRuns.finishedAt,
    runnerProfileJson: heartbeatRuns.runnerProfileJson,
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, input.priorRunId), eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.agentId, binding.agentId))).limit(1);
  // Share the exact same persisted warm lifecycle and idle-timeout bound as claimNativeRestartRecoveries:
  // a released per_turn predecessor has no warm owner, and a warm predecessor is bounded by A's own idleTimeoutMs.
  const priorWarm = persistedWarmLifecyclePolicy(prior?.runnerProfileJson);
  if (!priorWarm) return;
  const finishedAt = prior?.finishedAt ?? null;
  const live = await liveWarmConversationOwner(input.db, { owner, finishedAt,
    idleTimeoutMs: priorWarm.idleTimeoutMs, waitingRunId: binding.runId, now: input.now,
    hasSavedSuspension: async () => {
      if (!finishedAt || !owner.controllerBootId || owner.leaseOwner) return false;
      // A projection can change while it is read. Missing proof leaves the live owner in charge.
      const saved = await input.checkpointedAt(prior?.runnerProfileJson?.nativeExecutionInput).catch(() => null);
      const normalizedSessionId = input.execution.session.normalizedSessionId;
      // A date alone can be the time of a live Runner's idle copy.
      if (!saved || saved instanceof Date || !normalizedSessionId) return false;
      return isCurrentWarmTurnBackup(input.db, { ...saved, companyId: binding.companyId, issueId: binding.issueId,
        agentId: binding.agentId, normalizedSessionId, runId: input.priorRunId, controllerBootId: owner.controllerBootId,
        controllerGeneration: owner.controllerGeneration }).catch(() => false);
    } });
  if (!live?.controllerBootId) return;
  throw new NativeControllerRecoveryWaitingError(live.retryAt, { runId: live.runId, controllerBootId: live.controllerBootId });
}

/**
 * A same-run retry of a warm bootstrap that carries its predecessor's session (a checkpoint with the provider's
 * session, no provider session of its own yet) waits, as every run of that session does, while the predecessor's
 * controller still holds the session warm. So does a retry that already waited on that owner. The wait then follows
 * the retained-owner path: the owner is asked to hand the session over, and the wait ends at its bound with the
 * session kept. Restart recovery has its own owner checks, so its attempts are left alone.
 */
export async function waitForWarmPredecessorOfSameRunRetry(input: {
  db: Db; execution: NativeExecutionInput; leaseOwner?: string; restartRecovery?: unknown; now?: Date;
}): Promise<void> {
  if (!input.leaseOwner || input.restartRecovery) return;
  const { binding } = input.execution;
  let owner: Awaited<ReturnType<typeof predecessorWarmOwner>> = null;
  try {
    const [coordinator] = await input.db.select({ recoveryHistory: nativeRunFinalizations.recoveryHistory,
      controllerBootId: nativeRunFinalizations.controllerBootId, controllerGeneration: nativeRunFinalizations.controllerGeneration,
      leaseOwner: nativeRunFinalizations.leaseOwner, attempt: nativeRunFinalizations.attempt })
      .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.runId, binding.runId),
        eq(nativeRunFinalizations.companyId, binding.companyId))).limit(1);
    // Only this attempt's own claim counts, read past any later entry of another writer, and only for a retry the
    // owner wait admits: an unstarted one, or one past its first provider attempt with no provider evidence and no
    // checkpoint authority of its own (it carries its predecessor's session untouched).
    const claim = coordinator?.leaseOwner === input.leaseOwner ? currentSameRunResumeClaim(coordinator) : null;
    if (claim && coordinator!.attempt !== 0) {
      const [authority] = await input.db.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints)
        .where(and(eq(nativeRunnerCheckpoints.companyId, binding.companyId), eq(nativeRunnerCheckpoints.runId, binding.runId))).limit(1);
      if (authority || (await nativeSessionProviderEvidence(input.db, [binding.runId])).has(binding.runId)) return;
    }
    const evidence = claim?.evidence !== null && typeof claim?.evidence === "object" ? claim.evidence as Record<string, unknown> : {};
    if (!claim) return;
    // A retry that waited on an owner, or that has no provider session of its own yet (a bootstrap retry, or a
    // resume deferred before provider work), meets the predecessor's owner like every run of the session.
    if (!evidence.waitingForOwner && evidence.providerSessionEstablished !== false) return;
    const [run] = await input.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, binding.runId),
      eq(heartbeatRuns.companyId, binding.companyId))).limit(1);
    if (!run) return;
    const checkpoint = run.runnerProfileJson?.sessionCheckpoint as Record<string, unknown> | undefined;
    owner = await predecessorWarmOwner(input.db, run, checkpoint?.providerSessionId, input.now ?? new Date());
  } catch (error) {
    // A failed read decides nothing: the attempt goes on to the session's own owner checks, which wait on a live
    // owner as well, instead of stranding the run on its claim.
    logger.warn({ err: error, runId: binding.runId }, "could not read a same-run retry's warm predecessor; continuing to the session's owner checks");
    return;
  }
  if (!owner?.controllerBootId) return;
  throw new NativeControllerRecoveryWaitingError(owner.retryAt, { runId: owner.runId, controllerBootId: owner.controllerBootId });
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
  revalidate: (leaseOwner: string) => Promise<void>;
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

export function isIndeterminateControllerCommand(command: Record<string, unknown>): boolean {
  return command.status === "indeterminate" ||
    (command.status === "failed" && (record(command.result).code === "execution_indeterminate" ||
      record(record(command.result).result).code === "execution_indeterminate"));
}

/** True for an unexecuted recovery barrier (`command_resume_probe_*` `runner.drain` with empty payload). */
export function isUnsettledRecoveryProbeDrainCommand(command: Record<string, unknown>): boolean {
  return (
    command.type === "runner.drain" &&
    command.status === "pending" &&
    command.result == null &&
    typeof command.commandId === "string" &&
    command.commandId.startsWith("command_resume_probe_") &&
    Object.keys(record(command.payload)).length === 0
  );
}

/** True when `commands[index]` and every subsequent command are unexecuted recovery-probe drains. */
export function isTrailingRecoveryProbeDrainCommand(
  commands: readonly Record<string, unknown>[],
  index: number,
): boolean {
  const command = commands[index];
  if (!command || !isUnsettledRecoveryProbeDrainCommand(command)) return false;
  if (!commands.slice(index + 1).every(isUnsettledRecoveryProbeDrainCommand)) return false;
  if (!Number.isSafeInteger(command.controllerSeq)) return true;
  const seq = Number(command.controllerSeq);
  return commands.every(
    (other) =>
      !Number.isSafeInteger(other.controllerSeq) ||
      Number(other.controllerSeq) <= seq ||
      isUnsettledRecoveryProbeDrainCommand(other),
  );
}

export function unsettledControllerCommands(commands: readonly Record<string, unknown>[]): Record<string, unknown>[] {
  const lastCompletedTurnStart = Math.max(-1, ...commands
    .filter(command => command.type === "turn.start" && command.status === "completed")
    .map(command => Number(command.controllerSeq)));
  return commands.filter(command => {
    if (command.status === "completed") return false;
    if (isIndeterminateControllerCommand(command)) {
      return !(command.type === "turn.start" && Number(command.controllerSeq) < lastCompletedTurnStart);
    }
    return !((command.status === "failed" || command.status === "rejected") &&
      !RUNNER_LIFECYCLE_COMMAND_TYPES.has(String(command.type)));
  });
}

/** The journal without a close that no Runner has answered yet: a trailing runner.drain and/or
 * runner.suspend, each pending with no result, queued in order after the session's other commands.
 * The controller queues them when it closes a warm session whose sandbox stopped under it, and that
 * Runner cannot receive them until the sandbox runs again. Only that Runner can act on them, and only
 * under proof: adoption proves the process alive and of the same generation, then withdraws the
 * undelivered suspend before reattaching (withdrawUndeliveredTerminalCommands); a gone Runner is
 * relaunched only after the exited-idle proof, then suspended and saved. That relaunch, and one that
 * was cut off before it, each queue a barrier of their own behind what is owed: a runner.drain named
 * command_resume_probe_. It only reopens the conversation and begins no turn, so it is not a second close.
 * Anything else in the journal, or any other shape of these commands, is returned unchanged. */
export function withoutOwedRunnerClose(control: Record<string, unknown>): Record<string, unknown> {
  if (!Array.isArray(control.commands)) return control;
  const commands = control.commands.map(record);
  let start = commands.length;
  while (start > 0) {
    const command = commands[start - 1]!;
    if (command.status !== "pending" || command.result != null
      || (command.type !== "runner.drain" && command.type !== "runner.suspend")) break;
    start -= 1;
  }
  const owed = commands.slice(start);
  if (owed.length === 0 || start === 0) return control;
  if (owed.filter(command => command.type === "runner.drain" && !String(command.commandId).startsWith("command_resume_probe_")).length > 1
    || owed.filter(command => command.type === "runner.suspend").length > 1) return control;
  const before = Number(commands[start - 1]!.controllerSeq);
  const lastCompletedTurnStart = Math.max(-1, ...commands
    .filter(command => command.type === "turn.start" && command.status === "completed")
    .map(command => Number(command.controllerSeq)));
  if (!Number.isSafeInteger(before) || lastCompletedTurnStart < 0
    || owed.some((command, index) => Number(command.controllerSeq) !== before + index + 1
      || Number(command.controllerSeq) <= lastCompletedTurnStart)) return control;
  return { ...control, commands: commands.slice(0, start) };
}

export function isSettledRemoteWarmControlState(control: Record<string, unknown>, identity: Record<string, unknown>,
  allowCompletedPiConversation = false): boolean {
  const commands = control.commands;
  const events = control.committedEvents;
  if (!Array.isArray(commands) || !Array.isArray(events)
    || Object.entries(identity).some(([key, value]) => record(control.identity)[key] !== value)) return false;
  const commandRecords = commands.map(record);
  const trailingProbeSet = new Set(
    commandRecords.filter((_, index) => isTrailingRecoveryProbeDrainCommand(commandRecords, index)),
  );
  const remainingUnsettled = unsettledControllerCommands(commandRecords).filter(
    (command) => !trailingProbeSet.has(command),
  );
  if (remainingUnsettled.length > 0) return false;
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

type WarmRecoveryRefusal = "identity_incomplete" | "target_not_resumed_sandbox" | "owner_unsettled" | "execution_mismatch"
  | "checkpoint_unsettled" | "journal_unsettled" | "controller_not_stopped" | "prior_lease_mismatch"
  | "current_run_not_admitted" | "current_owner_changed" | "owner_changed" | "current_lease_changed";

export async function inspectRemoteWarmSessionRecovery(input: {
  db: Db;
  execution: NativeExecutionInput;
  target: Extract<AdapterExecutionTarget, { kind: "remote" }>;
  identity: Record<string, unknown>;
  readControlState: () => Record<string, unknown>;
  matchesExecution: (previous: NativeExecutionInput, previousProfile?: Record<string, unknown>) => boolean;
  loadCheckpoint: (previous: NativeExecutionInput, previousProfile?: Record<string, unknown>) => PersistedNativeSession | null;
  canReuseProcess: (previous: NativeExecutionInput, previousProfile?: Record<string, unknown>) => boolean;
  portableSourceTaskId?: string;
}): Promise<RemoteWarmSessionRecovery | null> {
  const { binding } = input.execution;
  const { target } = input;
  let settledPredecessor: { runId: string; providerLeaseId: string } | null = null;
  const deny = (reason: WarmRecoveryRefusal): never => {
    const refusal = new Error(`runner_state_identity_mismatch: prior_owner_terminal_state_indeterminate; warm_recovery_refused=${reason}`);
    if (settledPredecessor) {
      throw new NativePredecessorRetirementUnprovenError(settledPredecessor.runId, settledPredecessor.providerLeaseId, refusal);
    }
    throw refusal;
  };
  const refuseCurrentRun = (reason: WarmRecoveryRefusal): never => {
    throw new Error(`runner_state_identity_mismatch: prior_owner_terminal_state_indeterminate; warm_recovery_refused=${reason}`);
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
  if (!input.portableSourceTaskId && target.transport === "sandbox" && ["created", "replacement"].includes(target.sandboxLeaseAcquisition?.outcome ?? "")) {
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
  const previousProfile = prior.run.runnerProfileJson ?? undefined;
  const previous = parseNativeExecutionInput(previousProfile?.nativeExecutionInput);
  if (previous.binding.runId !== identity.runId || !input.matchesExecution(previous, previousProfile)) return deny("execution_mismatch");
  if (prior.owner.leaseOwner && prior.owner.leaseExpiresAt && prior.owner.leaseExpiresAt > new Date()) {
    throw new NativeControllerRecoveryWaitingError(prior.owner.leaseExpiresAt);
  }
  if (prior.owner.phase !== "committed" || prior.owner.leaseOwner) return deny("owner_unsettled");
  const liveOwner = previous.session?.lifecyclePolicy?.mode === "warm"
    ? await liveWarmConversationOwner(input.db, { owner: prior.owner, finishedAt: prior.run.finishedAt,
        idleTimeoutMs: previous.session.lifecyclePolicy.idleTimeoutMs ?? null, waitingRunId: binding.runId })
    : null;
  if (liveOwner) {
    throw new NativeControllerRecoveryWaitingError(liveOwner.retryAt, { runId: liveOwner.runId, controllerBootId: liveOwner.controllerBootId! });
  }
  if (sourceProviderLeaseId === providerLeaseId) settledPredecessor = { runId: identity.runId, providerLeaseId };
  const checkpoint = input.loadCheckpoint(previous, previousProfile);
  if (!checkpoint || checkpoint.identity.runId !== identity.runId ||
      checkpoint.identity.companyId !== binding.companyId || checkpoint.identity.issueId !== binding.issueId ||
      checkpoint.identity.agentId !== binding.agentId || checkpoint.identity.sessionId !== identity.normalizedSessionId ||
      checkpoint.driverKind !== previous.session.driverKind || !checkpoint.providerSessionId ||
      checkpoint.activeTurnId !== null || checkpoint.pendingRuntimeRequests?.length !== 0) return deny("checkpoint_unsettled");
  const control = input.readControlState();
  // A finalized Pi conversation has a server terminal but may lack a Runner terminal.
  const completedPiConversation = previous.provider?.kind === "pi_rpc" && previous.provider.conversationMode === true;
  // A close the stopped sandbox never received is owed by the Runner, not unsettled work: the adoption
  // or exited-idle proof below decides who completes it.
  const settledControl = withoutOwedRunnerClose(control);
  if (!isSettledRemoteWarmControlState(settledControl, identity, completedPiConversation)) {
    return deny("journal_unsettled");
  }
  // The owed close is completed before any turn: the Runner is suspended and saved, then resumed.
  const owedClose = settledControl !== control;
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
  return {
    identity, checkpoint, previousExecution: previous, reuseProcess: !owedClose && input.canReuseProcess(previous, previousProfile),
    portableSourceTaskId: input.portableSourceTaskId,
    remote: { providerLeaseId, remoteCwd: target.remoteCwd },
    revalidate: async leaseOwner => {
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
          current.issue.executionRunId !== binding.runId || current.issue.assigneeAgentId !== binding.agentId) return refuseCurrentRun("current_run_not_admitted");
      if (current.owner.leaseOwner !== leaseOwner || !current.owner.leaseExpiresAt ||
          current.owner.leaseExpiresAt <= new Date() || current.owner.resultId ||
          current.owner.controllerBootId !== controller.bootId || current.owner.controllerPid !== controller.pid) {
        return refuseCurrentRun("current_owner_changed");
      }
      if (!priorOwner || priorOwner.leaseOwner || priorOwner.phase !== "committed" ||
          priorOwner.resultId !== prior.owner.resultId || priorOwner.controllerBootId !== prior.owner.controllerBootId) {
        return deny("owner_changed");
      }
      if (!lease || lease.status !== "active" ||
          lease.environmentId !== target.environmentId || lease.provider !== target.providerKey ||
          lease.providerLeaseId !== providerLeaseId || lease.metadata?.remoteCwd !== target.remoteCwd) return deny("current_lease_changed");
    },
  };
}
