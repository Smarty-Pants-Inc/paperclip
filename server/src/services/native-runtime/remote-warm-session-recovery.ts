import { and, eq } from "drizzle-orm";
import { agents, companies, environmentLeases, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { parseNativeExecutionInput, type NativeExecutionInput, type PersistedNativeSession, type DurableRecoveryIdentity } from "../../vendor/paperclip-runner/index.js";
import {
  currentNativeControllerIdentity,
  evaluateNativeControllerTakeover,
  liveWarmSessionOwnerRetryAt,
  persistedWarmLifecyclePolicy,
  recordLegacyHostFallbackProof,
  WARM_OWNER_RECHECK_MS,
} from "./native-restart-recovery.js";
import { NativeControllerRecoveryWaitingError, readNativeControllerRecovery } from "./native-controller-recovery.js";
import { NativePredecessorRetirementUnprovenError } from "./predecessor-retirement.js";
import { readyPortableTaskSource } from "../plugin-task-ownership.js";
import { lostBoxOwnerAdmitted } from "./lost-box-owner.js";

export { liveWarmSessionOwnerRetryAt, WARM_OWNER_RECHECK_MS };

export async function waitForLiveWarmSessionOwner(input: {
  db: Db;
  execution: NativeExecutionInput;
  priorRunId: string;
  checkpointedAt: () => Promise<Date | null>;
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
  const retryAt = await liveWarmSessionOwnerRetryAt({ owner, finishedAt,
    idleTimeoutMs: priorWarm.idleTimeoutMs, now: input.now });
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
  /** The owner is a result-less run whose box the product stopped (lost_box_stopped): its recovery is the suspend-only relaunch of that owner, never a live adoption. */
  lostBoxOwner?: boolean;
  /** The ids of the trailing pending maintenance commands of the cut owner's journal (see lostBoxTrailingMaintenance): the executor proves the box never received them. */
  lostBoxTrailingCommandIds?: string[];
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

/** The journal without a close that no Runner has answered yet: a trailing runner.drain and/or
 * runner.suspend, each pending with no result, queued in order after the session's other commands.
 * The controller queues them when it closes a warm session whose sandbox stopped under it, and that
 * Runner cannot receive them until the sandbox runs again. Only that Runner can act on them, and only
 * under proof: adoption proves the process alive and of the same generation, then withdraws the
 * undelivered suspend before reattaching (withdrawUndeliveredTerminalCommands); a gone Runner is
 * relaunched only after the exited-idle proof, then suspended and saved. Anything else in the
 * journal, or any other shape of these commands, is returned unchanged. */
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
  if (owed.filter(command => command.type === "runner.drain").length > 1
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

/**
 * The controller journal of a run cut mid-turn by the loss of its box: its own identity, every command completed, the last one the turn's start, and NO terminal and no close
 * after it (a lost box never gets one). Every committed event belongs to that identity. The journal is evidence of a cut, not of a settled turn.
 */
/** What the cut run's own controller queued after its completed turn start and never got to deliver (its transport was already dead): a trailing run of PENDING turn.stop and
 * runner.suspend commands, each with an id. Nothing else is admitted as a trailing command (runner.drain, a snapshot, any business command refuse the journal). The settle
 * withdraws them, and the executor proves from the box's own processed commands that none of them was delivered. */
export function lostBoxTrailingMaintenance(commands: readonly unknown[]): { kept: unknown[]; trailing: Record<string, unknown>[] } {
  let end = commands.length;
  const trailing: Record<string, unknown>[] = [];
  while (end > 0) {
    const command = record(commands[end - 1]);
    if (!["turn.stop", "runner.suspend"].includes(String(command.type)) || command.status !== "pending" || typeof command.commandId !== "string" || !command.commandId) break;
    trailing.unshift(command);
    end -= 1;
  }
  return trailing.length > 4 ? { kept: [...commands], trailing: [] } : { kept: commands.slice(0, end), trailing };
}

export function isCutRemoteWarmControlState(control: Record<string, unknown>, identity: Record<string, unknown>): boolean {
  const events = control.committedEvents;
  if (!Array.isArray(control.commands)) return false;
  const commands = lostBoxTrailingMaintenance(control.commands).kept;
  if (commands.length === 0 || unsettledControllerCommands(commands.map(record)).length > 0 ||
      !Array.isArray(events) || Object.entries(identity).some(([key, value]) => record(control.identity)[key] !== value)) return false;
  const last = record(commands[commands.length - 1]);
  if (last.type !== "turn.start" || last.status !== "completed") return false;
  // A tool call the model made and the controller has not answered is work the cut turn left unsettled: more semantic inputs than completed results refuses (counted, so it fails closed).
  const semanticInputs = events.filter(event => ["semantic_tool.input", "mcp_app.tool_input"].includes(String(record(event).eventType))).length;
  const semanticResults = commands.filter(command => record(command).type === "semantic_tool.result" && record(command).status === "completed").length;
  if (semanticInputs > semanticResults) return false;
  return events.every(event => {
    const envelope = record(record(event).envelope);
    return record(event).eventType !== "run.terminal" && envelope.runId === identity.runId && envelope.normalizedSessionId === identity.normalizedSessionId;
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

type WarmRecoveryRefusal = "identity_incomplete" | "target_not_resumed_sandbox" | "owner_unsettled" | "execution_mismatch"
  | "checkpoint_unsettled" | "journal_unsettled" | "controller_not_stopped" | "prior_lease_mismatch"
  | "current_run_not_admitted" | "current_owner_changed" | "owner_changed" | "current_lease_changed";

export async function inspectRemoteWarmSessionRecovery(input: {
  db: Db;
  execution: NativeExecutionInput;
  target: Extract<AdapterExecutionTarget, { kind: "remote" }>;
  identity: Record<string, unknown>;
  readControlState: () => Record<string, unknown>;
  matchesExecution: (previous: NativeExecutionInput) => boolean;
  loadCheckpoint: (previous: NativeExecutionInput) => PersistedNativeSession | null;
  canReuseProcess: (previous: NativeExecutionInput) => boolean;
  portableSourceTaskId?: string;
  /** The run asking to resume the owner's session. Given only for the continuation the restore admitted onto a lost-box owner (lost-box-owner.ts decides). */
  lostBoxKeptRunId?: string;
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
  // A result-less owner whose box the product stopped is judged by its own sealed evidence (the one predicate every demand for a committed result asks), for its one stamped
  // continuation; everything below that this owner cannot satisfy (a result, a committed phase, an idle checkpoint and journal, a stopped controller process) is replaced by
  // the matching lost-box evidence, and every other check stays.
  const lostBox = input.lostBoxKeptRunId !== undefined && await lostBoxOwnerAdmitted(input.db, { companyId: binding.companyId, issueId: binding.issueId,
    priorRunId: identity.runId, keptRunId: input.lostBoxKeptRunId });
  if (input.lostBoxKeptRunId !== undefined && !lostBox) return deny("owner_unsettled");
  if (!prior || (lostBox ? prior.run.status !== "failed" || prior.owner.resultId !== null
    : prior.run.status !== "succeeded" || !prior.owner.resultId) ||
    // Every owner, this one included, names the controller that held it: a row that names none is not an owner this recovery can reason about.
    !prior.owner.controllerPid || !prior.owner.controllerProcessStartedAt || !prior.owner.controllerBootId) return deny("owner_unsettled");
  const previous = parseNativeExecutionInput(prior.run.runnerProfileJson?.nativeExecutionInput);
  if (previous.binding.runId !== identity.runId || !input.matchesExecution(previous)) return deny("execution_mismatch");
  if (prior.owner.leaseOwner && prior.owner.leaseExpiresAt && prior.owner.leaseExpiresAt > new Date()) {
    throw new NativeControllerRecoveryWaitingError(prior.owner.leaseExpiresAt);
  }
  if (prior.owner.phase !== (lostBox ? "terminal_failure" : "committed") || prior.owner.leaseOwner) return deny("owner_unsettled");
  // A stopped box has no live warm session to wait for (its stop receipt is part of the evidence).
  const liveOwnerRetryAt = !lostBox && previous.session?.lifecyclePolicy?.mode === "warm"
    ? await liveWarmSessionOwnerRetryAt({ owner: prior.owner, finishedAt: prior.run.finishedAt,
        idleTimeoutMs: previous.session.lifecyclePolicy.idleTimeoutMs ?? null })
    : null;
  if (liveOwnerRetryAt) {
    throw new NativeControllerRecoveryWaitingError(liveOwnerRetryAt, { runId: identity.runId, controllerBootId: prior.owner.controllerBootId ?? "" });
  }
  if (sourceProviderLeaseId === providerLeaseId) settledPredecessor = { runId: identity.runId, providerLeaseId };
  const checkpoint = input.loadCheckpoint(previous);
  if (!checkpoint || checkpoint.identity.runId !== identity.runId ||
      checkpoint.identity.companyId !== binding.companyId || checkpoint.identity.issueId !== binding.issueId ||
      checkpoint.identity.agentId !== binding.agentId || checkpoint.identity.sessionId !== identity.normalizedSessionId ||
      checkpoint.driverKind !== previous.session.driverKind || !checkpoint.providerSessionId ||
      // The cut turn is open in the owner's checkpoint, and that is the shape; nothing else the checkpoint owes (a runtime request) may be pending.
      (!lostBox && checkpoint.activeTurnId !== null) || checkpoint.pendingRuntimeRequests?.length !== 0) return deny("checkpoint_unsettled");
  const control = input.readControlState();
  // A finalized Pi conversation has a server terminal but may lack a Runner terminal.
  const completedPiConversation = previous.provider?.kind === "pi_rpc" && previous.provider.conversationMode === true;
  // A close the stopped sandbox never received is owed by the Runner, not unsettled work: the adoption
  // or exited-idle proof below decides who completes it.
  const settledControl = lostBox ? control : withoutOwedRunnerClose(control);
  if (lostBox ? !isCutRemoteWarmControlState(control, identity) : !isSettledRemoteWarmControlState(settledControl, identity, completedPiConversation)) {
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
  // The owner's finalization is complete and no controller holds it: its stop is proven by the lease's confirmed stop receipt (the lost-box predicate), not by a controller takeover.
  if (!lostBox) await assertPriorStopped();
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
    identity, checkpoint, previousExecution: previous, reuseProcess: !lostBox && !owedClose && input.canReuseProcess(previous),
    ...(lostBox ? { lostBoxOwner: true, lostBoxTrailingCommandIds: lostBoxTrailingMaintenance(Array.isArray(control.commands) ? control.commands : []).trailing.map(command => String(command.commandId)) } : {}),
    portableSourceTaskId: input.portableSourceTaskId,
    remote: { providerLeaseId, remoteCwd: target.remoteCwd },
    revalidate: async leaseOwner => {
      if (lostBox) {
        if (!await lostBoxOwnerAdmitted(input.db, { companyId: binding.companyId, issueId: binding.issueId, priorRunId: identity.runId, keptRunId: input.lostBoxKeptRunId! })) return deny("owner_changed");
      } else await assertPriorStopped();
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
      if (!priorOwner || priorOwner.leaseOwner || (lostBox
        ? priorOwner.phase !== "terminal_failure" || priorOwner.resultId !== null || priorOwner.failureCode !== prior.owner.failureCode
          || priorOwner.controllerBootId !== prior.owner.controllerBootId
        : priorOwner.phase !== "committed" || priorOwner.resultId !== prior.owner.resultId || priorOwner.controllerBootId !== prior.owner.controllerBootId)) {
        return deny("owner_changed");
      }
      if (!lease || lease.status !== "active" ||
          lease.environmentId !== target.environmentId || lease.provider !== target.providerKey ||
          lease.providerLeaseId !== providerLeaseId || lease.metadata?.remoteCwd !== target.remoteCwd) return deny("current_lease_changed");
    },
  };
}
