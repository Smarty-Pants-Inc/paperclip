import type { NativeRunRuntimeGrant } from "./runtime-context.js";
import type { ProviderFailure } from "./provider-failure.generated.js";
import type { DurableRecoveryIdentity } from "./durable-recovery.js";
import type {
  PrpEvent,
  PrpStructuredRunResult,
} from "../protocol/replay-contract.js";
import type { NativeSessionCapabilities, NativeTurnControlCapabilities, NativeUserMessage } from "./types.js";
import {
  PAPERCLIP_RUNTIME_REQUEST_SCHEMA_V2,
  parsePaperclipQuestionResponse,
  type PaperclipQuestionResponse,
  type PaperclipQuestionSet,
  type PaperclipRuntimeRequestOrigin,
} from "./question-set.js";

export * from "./question-set.js";

export const HARNESS_DRIVER_CONTRACT_VERSION = 1 as const;

export interface HarnessDriverConfigIssue {
  path: string;
  code: string;
  message: string;
}

export type HarnessDriverConfigValidation =
  | { ok: true; config: Record<string, unknown>; issues: [] }
  | { ok: false; config: null; issues: HarnessDriverConfigIssue[] };

export interface HarnessTranscriptSnapshot {
  schema: "paperclip-runner/harness-transcript/v1";
  complete: boolean;
  eventCount: number;
  events: PrpEvent[];
  omissionReason: string | null;
}

export interface HarnessDriverDescriptor {
  kind: string;
  displayName: string;
  version: string;
  protocolVersion?: string;
  capabilities: NativeSessionCapabilities;
  runtimeContextCapabilities?: NativeRuntimeContextCapabilities;
}

export interface NativeRuntimeContextCapabilities {
  instructions: "native" | "unsupported";
  skills: "native" | "unsupported";
  mcp: "native" | "unsupported";
}

export interface OpenHarnessSessionInput {
  runId: string;
  normalizedSessionId: string;
  workingDirectory: string;
  /** Abort provider bootstrap and release any not-yet-returned provider state. */
  signal?: AbortSignal;
}

export interface RunnerAttachmentDownloadGrant {
  url: string;
  token: string;
  byteSize: number;
  sha256: string;
  contentType: string;
}

export type DownloadRunnerAttachment = (grant: (turnId: string) => RunnerAttachmentDownloadGrant) => Promise<string | null>;

export interface HarnessSessionRecoveryOptions {
  normalizeReplayPayload?(payload: PrpEvent["payload"]): PrpEvent["payload"];
  /** Abort provider recovery and release any not-yet-returned provider state. */
  signal: AbortSignal;
}

export class HarnessCapabilityUnavailableError extends Error {
  readonly operation: string;

  constructor(operation: string, detail: string) {
    super(`${operation} is unavailable: ${detail}`);
    this.name = "HarnessCapabilityUnavailableError";
    this.operation = operation;
  }
}

export class HarnessReconciliationError extends Error {
  readonly recoverable = true;

  constructor(message: string) {
    super(message);
    this.name = "HarnessReconciliationError";
  }
}

export class HarnessOperationAlreadyTerminalError extends Error {
  readonly code = "already_terminal" as const;

  constructor(operation: string) {
    super(`${operation} lost a race with the committed turn terminal`);
    this.name = "HarnessOperationAlreadyTerminalError";
  }
}

export class HarnessStaleTurnError extends Error {
  readonly code = "stale_turn" as const;

  constructor(turnId: string) {
    super(`turn ${turnId} is not the active turn`);
    this.name = "HarnessStaleTurnError";
  }
}

export type HarnessRuntimeRequestKind =
  | "command_approval"
  | "file_approval"
  | "permission_approval"
  | "user_input"
  | "elicitation";

export interface HarnessRuntimeRequest {
  requestId: string;
  requestKind: HarnessRuntimeRequestKind;
  method: string;
  turnId: string;
  itemId: string;
  status: "pending";
  prompt: string;
  details: Record<string, unknown>;
  /** Provider-neutral presentation model for structured input requests. */
  input?: PaperclipQuestionSet;
  /** Diagnostic origin only; provider response shapes never enter PRP. */
  origin?: PaperclipRuntimeRequestOrigin;
}

export type HarnessRuntimeRequestResolution =
  | { action: "accept" | "accept_for_session" | "decline" | "cancel" }
  | {
      action: "submit";
      answers: Record<string, { answers: string[] }>;
    }
  | {
      action: "submit";
      content: Record<string, unknown>;
    }
  | {
      action: "submit";
      response: PaperclipQuestionResponse;
    };

export type HarnessRuntimeRequestAction =
  HarnessRuntimeRequestResolution["action"];

export type HarnessRuntimeRequestHandoffResult =
  "handed_off" | "already_settled";

/**
 * A runtime-input handoff commits its durable state transition before the
 * method returns. Provider interruption is cleanup only: it remains observed,
 * but cannot acquire mutation authority or reverse an already committed turn.
 */
export interface HarnessRuntimeRequestHandoff {
  result: HarnessRuntimeRequestHandoffResult;
  cleanup: Promise<void>;
}

const RUNTIME_REQUEST_ACTIONS: readonly HarnessRuntimeRequestAction[] = [
  "accept",
  "accept_for_session",
  "decline",
  "cancel",
  "submit",
];

export class HarnessRuntimeRequestResolutionError extends Error {
  readonly code = "invalid_resolution" as const;
  readonly requestKind: HarnessRuntimeRequestKind;

  constructor(requestKind: HarnessRuntimeRequestKind, detail: string) {
    super(`${requestKind} rejected its resolution: ${detail}`);
    this.name = "HarnessRuntimeRequestResolutionError";
    this.requestKind = requestKind;
  }
}

function plainRecord(value: unknown): Record<string, unknown> | null {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function parseAnswers(
  value: unknown,
): Record<string, { answers: string[] }> | null {
  const fields = plainRecord(value);
  if (fields === null || Object.keys(fields).length === 0) return null;
  const parsed: Record<string, { answers: string[] }> = {};
  for (const [field, entry] of Object.entries(fields)) {
    const answer = plainRecord(entry);
    if (answer === null || !Array.isArray(answer.answers)) return null;
    if (answer.answers.some((value) => typeof value !== "string")) return null;
    parsed[field] = { answers: [...(answer.answers as string[])] };
  }
  return parsed;
}

/**
 * Validates a resolution against the kind of request it answers, so a
 * mismatched submit fails closed instead of degrading into an accepted empty
 * response. Every driver runs this before it touches its provider, and the
 * browser transport runs it again at its own untrusted edge.
 */
export function parseHarnessRuntimeRequestResolution(
  requestKind: HarnessRuntimeRequestKind,
  value: unknown,
  questionSet?: PaperclipQuestionSet,
): HarnessRuntimeRequestResolution {
  const candidate = plainRecord(value) ?? {};
  const rawAction = candidate.action;
  if (
    typeof rawAction !== "string" ||
    !RUNTIME_REQUEST_ACTIONS.includes(rawAction as HarnessRuntimeRequestAction)
  ) {
    throw new HarnessRuntimeRequestResolutionError(
      requestKind,
      `unsupported action ${JSON.stringify(rawAction) ?? "undefined"}`,
    );
  }
  const action = rawAction as HarnessRuntimeRequestAction;
  if (
    action !== "submit" &&
    ("answers" in candidate ||
      "content" in candidate ||
      "response" in candidate)
  ) {
    throw new HarnessRuntimeRequestResolutionError(
      requestKind,
      `${action} does not carry submitted form data`,
    );
  }

  if (action === "submit" && "response" in candidate) {
    if (requestKind !== "user_input" && requestKind !== "elicitation") {
      throw new HarnessRuntimeRequestResolutionError(
        requestKind,
        "approval requests do not accept submitted question responses",
      );
    }
    if ("answers" in candidate || "content" in candidate) {
      throw new HarnessRuntimeRequestResolutionError(
        requestKind,
        "canonical submissions cannot also carry provider-specific answers or content",
      );
    }
    if (questionSet === undefined) {
      throw new HarnessRuntimeRequestResolutionError(
        requestKind,
        "canonical submission requires the persisted question set",
      );
    }
    try {
      return {
        action,
        response: parsePaperclipQuestionResponse(
          questionSet,
          candidate.response,
        ),
      };
    } catch (error) {
      throw new HarnessRuntimeRequestResolutionError(
        requestKind,
        error instanceof Error ? error.message : "invalid question response",
      );
    }
  }

  if (requestKind === "user_input") {
    if (action === "accept" || action === "accept_for_session") {
      throw new HarnessRuntimeRequestResolutionError(
        requestKind,
        "user input requires submit, decline, or cancel",
      );
    }
    if (action !== "submit") return { action };
    if ("content" in candidate) {
      throw new HarnessRuntimeRequestResolutionError(
        requestKind,
        "user input submissions carry answers, not content",
      );
    }
    const answers = parseAnswers(candidate.answers);
    if (answers === null) {
      throw new HarnessRuntimeRequestResolutionError(
        requestKind,
        "submit requires answers shaped as { field: { answers: [string] } }",
      );
    }
    return { action, answers };
  }

  if (requestKind === "elicitation") {
    if (action === "accept_for_session") {
      throw new HarnessRuntimeRequestResolutionError(
        requestKind,
        "elicitation does not support session acceptance",
      );
    }
    if (action !== "submit") return { action };
    if ("answers" in candidate) {
      throw new HarnessRuntimeRequestResolutionError(
        requestKind,
        "elicitation submissions carry content, not answers",
      );
    }
    const content = plainRecord(candidate.content);
    if (content === null || Object.keys(content).length === 0) {
      throw new HarnessRuntimeRequestResolutionError(
        requestKind,
        "submit requires a non-empty content object",
      );
    }
    return { action, content: structuredClone(content) };
  }

  if (action === "submit") {
    throw new HarnessRuntimeRequestResolutionError(
      requestKind,
      "approval requests do not accept submitted form data",
    );
  }
  return { action };
}

/**
 * The single payload shape every driver emits for a terminal
 * `runtime_request.*` fact. Request identity travels in the payload as well as
 * the event binding, so a consumer that only reads payloads still settles the
 * request it belongs to.
 */
export type HarnessRuntimeRequestOutcome = {
  requestId: string;
  requestKind: HarnessRuntimeRequestKind;
  turnId: string;
  itemId: string;
  action?: HarnessRuntimeRequestAction;
  reason?: string;
  /** Enables content-free lifecycle counters partitioned by adapter. */
  adapter?: string;
  requestType?: "input" | "permission";
  /** Canonical submitted answers retained for durable replay and audit UI. */
  response?: PaperclipQuestionResponse;
};

export function harnessRuntimeRequestOutcome(
  request: Pick<
    HarnessRuntimeRequest,
    "requestId" | "requestKind" | "turnId" | "itemId" | "origin" | "input"
  >,
  outcome: {
    action?: HarnessRuntimeRequestAction | null;
    reason?: string | null;
    response?: PaperclipQuestionResponse | null;
  } = {},
): HarnessRuntimeRequestOutcome {
  return {
    requestId: request.requestId,
    requestKind: request.requestKind,
    turnId: request.turnId,
    itemId: request.itemId,
    ...(outcome.action ? { action: outcome.action } : {}),
    ...(outcome.reason ? { reason: outcome.reason } : {}),
    ...(outcome.response
      ? { response: structuredClone(outcome.response) }
      : {}),
    ...(request.input
      ? {
          ...(request.origin?.adapter
            ? { adapter: request.origin.adapter }
            : {}),
          requestType: "input" as const,
        }
      : {}),
  };
}

/** Canonical non-replayable expiration used when a live input moves to a durable wait. */
export function harnessRuntimeInputExpiredOutcome(
  request: HarnessRuntimeRequest,
  reason: "durable_handoff" | "provider_process_lost",
): Omit<HarnessRuntimeRequestOutcome, "requestKind"> & {
  requestKind: "runtime";
  replayAllowed: false;
  request: Record<string, unknown>;
} {
  return {
    ...harnessRuntimeRequestOutcome(request, { reason }),
    requestKind: "runtime",
    replayAllowed: false,
    request: {
      schema: PAPERCLIP_RUNTIME_REQUEST_SCHEMA_V2,
      requestKind: "runtime",
      requestId: request.requestId,
      type: "input",
      status: request.status,
      prompt: request.prompt,
      input: structuredClone(request.input),
      origin: structuredClone(request.origin),
      turnId: request.turnId,
      itemId: request.itemId,
    },
  };
}

export interface HarnessThreadGoal {
  threadId: string;
  objective: string;
  status: "active" | "paused" | "blocked" | "limited" | "usageLimited" | "budgetLimited" | "complete";
  tokenBudget: number | null;
  tokensUsed: number;
  timeUsedSeconds: number;
  createdAt: number;
  updatedAt: number;
}

export type HarnessGoalOperation =
  | { action: "get"; requestId?: string }
  | {
      action: "set";
      objective: string;
      tokenBudget?: number | null;
      status?: HarnessThreadGoal["status"];
      requestId?: string;
    }
  | { action: "pause" | "resume" | "clear"; requestId?: string };

export interface HarnessThreadLineageEntry {
  threadId: string;
  providerSessionId: string | null;
  parentThreadId: string | null;
  depth: number;
  nickname: string | null;
  role: string | null;
  status: string;
}

export interface PersistedHarnessSemanticResult {
  result: PrpStructuredRunResult;
  fingerprint: string;
  callId?: string | null;
  turnId: string;
  /** Source sequence of the proposal event this driver emitted for it, if it emitted one. */
  sourceSeq?: number;
}

export interface PersistedHarnessTurnTerminal {
  turnId: string;
  fingerprint: string;
  /** Source sequence of the terminal event this driver emitted for it, if it emitted one. */
  sourceSeq?: number;
}

export interface AcpxSessionIdentity {
  kind: "acpx";
  normalizedSessionId: string;
  acpxRecordId: string;
  backendSessionId: string;
  agentSessionId: string;
  profileDigest: string;
  workspaceDigest: string;
  requestedModel: string;
  effectiveModel: string;
  /** Missing on legacy snapshots; those used the historical approve-reads behavior. */
  permissionMode?: "approve-all" | "approve-paperclip" | "approve-reads" | "deny-all";
  /** Effective provider mode identifier, bound to the session identity. */
  mode?: string;
  piThinkingLevel?: "off" | "low" | "high" | "max";
  claudeEffort?: "low" | "medium" | "high" | "xhigh" | "max";
  grokEffort?: "minimal" | "low" | "medium" | "high" | "xhigh";
  grokDisableWebSearch?: boolean;
  providerLifetimeFenceCandidates: readonly [number, number, number];
}

export type PersistedHarnessProviderIdentity = AcpxSessionIdentity;

/** Process identities observed for a native provider lifetime and retained
 * in its durable checkpoint so recovery can prove whether the provider still
 * runs after its Runner is gone. */
export interface PersistedHarnessProcessIdentity {
  runnerPid: number;
  runnerProcessGroupId: number | null;
  providerPid: number;
  providerProcessStartedAt: string | null;
}

export interface PersistedHarnessSession {
  driverKind: string;
  /** Execution-host startup root, revalidated before a cold provider launch. */
  workingDirectory?: string;
  driverSessionId: string;
  providerSessionId?: string | null;
  runId?: string;
  normalizedSessionId?: string;
  activeTurnId?: string | null;
  semanticResult?: PersistedHarnessSemanticResult | null;
  terminalTurns?: PersistedHarnessTurnTerminal[];
  codexUsageBaseline?: { baseline: Record<string, number>; latest: Record<string, number>; accounted?: Record<string, number> };
  /** A result-less terminal task may spend this fail-closed one-shot recovery allowance. */
  dispositionOnlyRecoveryConsumed?: boolean;
  /** Exact accepted provider turn that spent the disposition-only allowance. */
  dispositionOnlyRecoveryTurnId?: string | null;
  pendingRuntimeRequests?: HarnessRuntimeRequest[];
  goal?: HarnessThreadGoal | null;
  lineage?: HarnessThreadLineageEntry[];
  /** Owning root turn id per known descendant thread, preserved across recovery. */
  descendantOwnerTurns?: Record<string, string>;
  lastSourceSequence?: number;
  /**
   * Set by recovery, never saved by a driver: the transcript's highest source
   * sequence for this driver, when lastSourceSequence is above it. A driver
   * whose transport delivers the acknowledged Runner events again restores
   * itself to that point.
   */
  transcriptSourceSequence?: number;
  /** Tagged provider identity used to reject cross-profile recovery. */
  providerIdentity?: PersistedHarnessProviderIdentity;
  /** Harness state directory the driver kept this session's durable state in;
   * absent when it kept that state in its runtime directory. */
  harnessStateDirectory?: string;
  /** Narrow escape hatch for a durable response-wake when a provider cannot reload its prior native session. */
  providerRecoveryPolicy?:
    | "same_session_only"
    | "allow_replacement_after_governed_wait"
    | "allow_replacement_after_resume_failure";
  /** Provider and Runner process identities observed for this session lifetime. */
  process?: PersistedHarnessProcessIdentity;
  awaitingProviderTurn?: boolean;
}

/** Runner proof that saved provider state cannot be restored by this runner
 * build, or in the workspace assigned to this run (for example, a remote
 * workspace root that moved after its epoch was abandoned). Restoring the same
 * state again fails the same way. */
export const PROVIDER_STATE_INCOMPATIBLE = "provider_state_incompatible";
/** Runner refused to attach a new run to the saved session (for example, a
 * protected launch argument or the durable provider profile would change).
 * The refusal leaves the saved state unchanged and repeats on every retry. */
export const PROVIDER_ATTACH_REFUSED = "provider_attach_refused";
/** The saved session still owns a side-effecting call without a recorded
 * result. Replacing the session could repeat or lose that external action. */
export const PROVIDER_SIDE_EFFECT_PENDING = "provider_side_effect_pending";

/** The provider process was killed by a signal (SIGSEGV, SIGBUS, SIGILL,
 * SIGABRT...) while it started on the saved session: a crash of the provider,
 * not a refusal of the request and not proof that the saved session is bad.
 * Read only from the typed failure's providerCode (process_signal:<SIG>),
 * never from text. The cause shown on 12-05 is a faulty sandbox machine (plain
 * node and python loops crashed the same way on it), so the saved session is
 * kept and the host stops the run's sandbox, keeping its data: the provider
 * may restore it on another machine. The host allows replacement only for
 * repeats on the same sandbox. */
export const PROVIDER_PROCESS_CRASHED = "provider_process_crashed";
const PROVIDER_PROCESS_SIGNAL_CODE = /^process_signal:(SIG[A-Z0-9]{2,12})$/;
/** The signal that killed the provider process at startup (SIGSEGV...), or null. */
export function providerStartupCrashSignal(failure: ProviderFailure | null | undefined): string | null {
  return failure?.phase === "startup" ? PROVIDER_PROCESS_SIGNAL_CODE.exec(failure.providerCode ?? "")?.[1] ?? null : null;
}

/** How the provider failed to start on the saved session. Every kind is handled
 * as PROVIDER_PROCESS_CRASHED: the saved session is kept, the run's sandbox is
 * stopped, and the host counts it toward its limit before replacement.
 * - signal: the provider process was killed by a signal.
 * - timeout: the provider gave no answer inside the Runner's startup bound, or
 *   its own driver's startup deadline passed. hq run 3cb129fc (12-05): Pi's
 *   `thread/resume` got no answer in the Runner's 25 s on a healthy box, the
 *   conversation was replaced at once, and the same resume answered in 0.5 s
 *   on the next try.
 * - exit: the provider process ended before it answered.
 * A typed refusal (authentication, model, quota...) is none of these and keeps
 * its own road. */
export type ProviderStartFailureKind = "signal" | "timeout" | "exit";
export interface ProviderStartFailure {
  kind: ProviderStartFailureKind;
  /** The signal that killed the process, for kind signal; else null. */
  signal: string | null;
  failedStage: "initialize" | "thread_open" | null;
}
const PROVIDER_PROCESS_EXIT_CODE = /^process_exit(?::-?\d{1,3})?$/;
/** The Runner's own fixed phrases for a Pi process that did not answer its
 * startup request (codex_provider.rs request_classified_until, wrapped by
 * provider_backend.rs start_observed_provider). Anchored at the start of the
 * Runner's authenticated command result: the provider's text only follows.
 * The Runner's two callers of that start put their own fixed phrase first:
 * ensure_provider "failed to start Codex provider: " (provider_backend.rs,
 * what run.attach returned for the frozen Pi of gate75 run 08fdf4bd, 12-05,
 * which this pattern then missed) and restore "failed to resume Pi provider: ". */
const RUNNER_PI_START_NO_ANSWER = /^(?:failed to start Codex provider: |failed to resume Pi provider: )?failed to start pi_rpc provider: (?:Codex (initialize|thread\/start|thread\/resume) (response timed out|process exited before responding \(exitCode=(?:None|Some\(-?\d{1,3}\)), signal=(?:None|Some\((\d{1,3})\))\))|Provider (initialize|thread\/start|thread\/resume) exceeded its bounded response deadline)/;
// Fork: the final read is part of opening a saved Pi thread only on an attachment or recovery probe.
const RUNNER_PI_REOPEN_READ_TIMEOUT = /^(?:failed to start Codex provider: |failed to resume Pi provider: )?failed to start pi_rpc provider: (?:Codex thread\/read response timed out(?= stderrTail=|$)|Provider thread\/read exceeded its bounded response deadline$)/;
const LINUX_CRASH_SIGNALS: Readonly<Record<string, string>> = { 4: "SIGILL", 5: "SIGTRAP", 6: "SIGABRT", 7: "SIGBUS", 8: "SIGFPE", 9: "SIGKILL", 11: "SIGSEGV", 15: "SIGTERM" };

/** Reads how the provider failed to start, or null when it did not fail that
 * way. Typed evidence first: the provider failure's providerCode
 * (process_signal:<SIG>, process_exit[:<code>]) or, for Pi, its startup
 * category timeout. Else the Runner's own fixed phrase in its authenticated
 * command result. Never the provider's text. */
export function providerStartFailure(failure: ProviderFailure | null | undefined, error?: unknown): ProviderStartFailure | null {
  const signal = providerStartupCrashSignal(failure);
  if (signal) return { kind: "signal", signal, failedStage: null };
  if (failure?.phase === "startup" && failure.provider === "pi_rpc") {
    if (PROVIDER_PROCESS_EXIT_CODE.test(failure.providerCode ?? "")) return { kind: "exit", signal: null, failedStage: null };
    if (failure.category === "timeout") return { kind: "timeout", signal: null, failedStage: null };
  }
  return failure ? null : runnerProviderStartFailure(error);
}
function runnerProviderStartFailure(error: unknown, depth = 0): ProviderStartFailure | null {
  if (!error || typeof error !== "object" || depth > 5) return null;
  const value = error as Record<string, unknown>;
  const command = value.runnerCommandResult as Record<string, unknown> | undefined;
  const detail = command?.result as Record<string, unknown> | undefined;
  const match = detail?.code === "command_execution_failed" && typeof detail.message === "string"
    ? RUNNER_PI_START_NO_ANSWER.exec(detail.message) : null;
  if (match) {
    const failedStage = (match[1] ?? match[4]) === "initialize" ? "initialize" as const : "thread_open" as const;
    if (match[3]) return { kind: "signal", signal: LINUX_CRASH_SIGNALS[match[3]] ?? `SIG${match[3]}`, failedStage };
    return { kind: match[2]?.startsWith("process exited") ? "exit" : "timeout", signal: null, failedStage };
  }
  if (command?.status === "failed" && (command.commandType === "run.attach" || (command.commandType === "runner.drain"
      && typeof command.commandId === "string" && command.commandId.startsWith("command_resume_probe_")))
    && detail?.code === "command_execution_failed" && detail.providerFailure === undefined
    && (detail.classification === undefined || detail.classification === "provider_start_no_answer")
    && typeof detail.message === "string" && RUNNER_PI_REOPEN_READ_TIMEOUT.test(detail.message)) {
    return { kind: "timeout", signal: null, failedStage: "thread_open" };
  }
  return runnerProviderStartFailure(value.cause, depth + 1);
}

/** Fork: a saved Pi conversation got no answer while it was reopened, where providerStartFailure says nothing: the
 * Runner's own class for a start that outlasted the controller's wait, and its fixed phrase for a silent read of the
 * reopened thread. Read from the Runner's authenticated result of run.attach, never from other text. */
const RUNNER_REOPEN_NO_ANSWER = /^(?:failed to start Codex provider: |failed to resume Pi provider: )?failed to start pi_rpc provider: (?:Codex (initialize|thread\/resume|thread\/read) response timed out(?= stderrTail=|$)|Provider (initialize|thread\/resume|thread\/read) exceeded its bounded response deadline$)/;
export function savedSessionReopenNoAnswer(error: unknown, depth = 0): ProviderStartFailure | null {
  if (!error || typeof error !== "object" || depth > 5) return null;
  const value = error as Record<string, unknown>;
  const command = value.runnerCommandResult as Record<string, unknown> | undefined;
  const detail = command?.result as Record<string, unknown> | undefined;
  if (command?.commandType === "run.attach" && command.status === "failed" && detail) {
    if (detail.code !== "command_execution_failed" || detail.providerFailure !== undefined || typeof detail.message !== "string"
      || (detail.classification !== undefined && detail.classification !== "provider_start_no_answer")) return null;
    const match = RUNNER_REOPEN_NO_ANSWER.exec(detail.message);
    return match && { kind: "timeout", signal: null, failedStage: (match[1] ?? match[2]) === "initialize" ? "initialize" : "thread_open" };
  }
  return savedSessionReopenNoAnswer(value.cause, depth + 1);
}

export type RunnerRecoveryFailureClass =
  | typeof PROVIDER_STATE_INCOMPATIBLE
  | typeof PROVIDER_ATTACH_REFUSED
  | typeof PROVIDER_SIDE_EFFECT_PENDING
  | typeof PROVIDER_PROCESS_CRASHED;

const RUNNER_RECOVERY_FAILURE_CLASSES: ReadonlySet<string> = new Set([
  PROVIDER_STATE_INCOMPATIBLE,
  PROVIDER_ATTACH_REFUSED,
  PROVIDER_SIDE_EFFECT_PENDING,
]);

/** No attachment has started: the cached controller's process is already gone.
 * The host may evict only this owner and retry once from its saved checkpoint. */
export class NativeRunnerClosedBeforeAttachmentError extends Error {
  readonly code = "native_runner_closed_before_attachment";
  constructor() {
    super("native_runner_closed_before_attachment");
    this.name = "NativeRunnerClosedBeforeAttachmentError";
  }
}

export function runAttachRecoveryClass(detail: Record<string, unknown>): RunnerRecoveryFailureClass | undefined {
  if (detail.code !== "command_execution_failed" && detail.code !== "invalid_request") return undefined;
  if (typeof detail.message === "string" &&
      /could not settle tool calls left by a closed turn|requires an idle session with no pending work|requires a settled Codex provider session/.test(detail.message)) {
    return PROVIDER_SIDE_EFFECT_PENDING;
  }
  if (detail.classification !== undefined) {
    return typeof detail.classification === "string" && RUNNER_RECOVERY_FAILURE_CLASSES.has(detail.classification)
      ? detail.classification as RunnerRecoveryFailureClass : undefined;
  }
  const sidecar = detail.sidecarRejection as Record<string, unknown> | undefined;
  if (sidecar?.command === "session.open" && (sidecar.code === "ACPX_PERSISTED_SESSION_IDENTITY_MISMATCH" ||
      (sidecar.code === "ACPX_ADMISSION_IDENTITY" &&
       sidecar.message === "ACPX recovery identity does not match the persisted runtime record"))) {
    return PROVIDER_STATE_INCOMPATIBLE;
  }
  return undefined;
}

/** A predecessor's semantic tool call or bridged runtime input has no settled
 * result, so the source runner cannot hand its session to a new run. */
export class NativeRunnerSourceReconciliationRequiredError extends Error {
  readonly code: `native_runner_source_${"semantic" | "runtime"}_reconciliation_required`;
  constructor(readonly pending: "semantic" | "runtime") {
    super(`native_runner_source_${pending}_reconciliation_required`);
    this.name = "NativeRunnerSourceReconciliationRequiredError";
    this.code = `native_runner_source_${pending}_reconciliation_required`;
  }
}

/** The Runner keeps no control-plane state for the saved session: none is
 * live and no archived authority epoch matches it. A new sandbox whose
 * harness backup was never saved has nothing to resume, and recovering again
 * reads the same empty state. The driver classifies it only for a session
 * with no turn or runtime request in flight. */
export class NativeRunnerResumeStateUnavailableError extends Error {
  readonly code = "native_runner_resume_state_unavailable";
  constructor() {
    super("PRP provider resume state is unavailable");
    this.name = "NativeRunnerResumeStateUnavailableError";
  }
}

export function isRunnerResumeStateUnavailable(error: unknown, depth = 0): boolean {
  if (!error || typeof error !== "object" || depth > 5) return false;
  if (error instanceof NativeRunnerResumeStateUnavailableError) return true;
  return isRunnerResumeStateUnavailable((error as { cause?: unknown }).cause, depth + 1);
}

export interface HarnessSessionRecoveryResult {
  recovered: boolean;
  session?: HarnessSession;
  reason?: string;
  cause?: unknown;
  /** Closed runner class of a deterministic recovery failure. */
  failureClass?: RunnerRecoveryFailureClass;
  /** Set only with PROVIDER_STATE_INCOMPATIBLE: the Runner proved it holds no
   * saved state for this session (NativeRunnerResumeStateUnavailableError) and
   * the checkpoint had no turn or runtime request in flight. */
  resumeStateUnavailable?: true;
  runnerExitConfirmed?: true;
  /** Evidence only, never the recovery decision: the provider's typed refusal
   * behind a failed recovery (already masked by its driver) and the startup
   * stage that failed. The reason text hides both ("Provider request failed"). */
  providerFailure?: ProviderFailure;
  providerFailedStage?: "initialize" | "thread_open";
  /** Set only with PROVIDER_PROCESS_CRASHED: how the provider failed to start,
   * and the signal when the Runner (not the typed failure) named it. */
  providerStartFailureKind?: ProviderStartFailureKind;
  providerStartFailureSignal?: string;
  /** Set only by the host, with PROVIDER_PROCESS_CRASHED: the runs before this
   * one on this same saved session ended with the same crash in this same
   * sandbox often enough (the host's count), so replacement is allowed. */
  repeatedProviderCrash?: true;
}

export function withRecoveryCause<T extends { recovered: boolean }>(
  result: T,
  cause: unknown,
): T {
  if (cause !== undefined) {
    Object.defineProperty(result, "cause", {
      value: cause,
      enumerable: false,
      configurable: true,
    });
  }
  return result;
}

function ownDescriptorValue(value: unknown, key: string): unknown {
  if (!value || typeof value !== "object") return undefined;
  try {
    return Object.getOwnPropertyDescriptor(value, key)?.value;
  } catch {
    return undefined;
  }
}

export function causeChainMatches(
  error: unknown,
  predicate: (entry: unknown) => boolean,
): boolean {
  for (
    let current = error, depth = 0;
    current && depth < 5;
    current = ownDescriptorValue(current, "cause"), depth += 1
  ) {
    if (predicate(current)) {
      return true;
    }
  }
  return false;
}

export function isEnvironmentTaskRunnerRevisionMismatch(error: unknown): boolean {
  return causeChainMatches(error, (current) => {
    const data = ownDescriptorValue(current, "data");
    return (
      ownDescriptorValue(data, "schema") === "paperclip/environment-task-error-code/v1" &&
      ownDescriptorValue(data, "errorCode") === "runner_revision_mismatch"
    );
  });
}

/** Reads the closed class of an authenticated runner command failure, or of a
 * typed source-reconciliation refusal. Attach failures may use Runner diagnostics. */
export function runnerRecoveryFailureClass(
  error: unknown,
  depth = 0,
): RunnerRecoveryFailureClass | undefined {
  if (!error || typeof error !== "object" || depth > 5) return undefined;
  if (error instanceof NativeRunnerSourceReconciliationRequiredError) return PROVIDER_SIDE_EFFECT_PENDING;
  const value = error as Record<string, unknown>;
  const result = value.runnerCommandResult as Record<string, unknown> | undefined;
  const detail = result?.result as Record<string, unknown> | undefined;
  if (result?.commandType === "run.attach" && result.status === "failed" && detail) {
    return runAttachRecoveryClass(detail);
  }
  if (typeof detail?.classification === "string" && RUNNER_RECOVERY_FAILURE_CLASSES.has(detail.classification)) {
    return detail.classification as RunnerRecoveryFailureClass;
  }
  return runnerRecoveryFailureClass(value.cause, depth + 1);
}

export interface CancelledTurnSettlement {
  runId: string;
  normalizedSessionId: string;
  turnId: string;
}

export interface HarnessSession {
  /** Consult the current controller before projecting a content-free command output notice into the run log. */
  setCommandOutputPolicy?(record: (turnId: string) => Promise<boolean>): void;
  supportsTurnReasoning?(): boolean;
  downloadAttachment?: DownloadRunnerAttachment;
  turnControlCapabilities?(): NativeTurnControlCapabilities | null;
  ids(): {
    driverSessionId: string;
    providerSessionId?: string | null;
    displayId?: string | null;
  };
  events(): AsyncIterable<PrpEvent>;
  beginRunAttachment?(input: { runId: string }): boolean;
  attachRun?(input: { runId: string; dynamicTools?: readonly Readonly<Record<string, unknown>>[]; currentRunGrant?: NativeRunRuntimeGrant; completionContract?: { revision: string; criterionIds: readonly string[] } }): Promise<void> | void;
  startTurn(input: {
    message: NativeUserMessage;
    /** Set by orchestration only after successful provider-session recovery. */
    continuation?: true;
    requestedCollaborationMode?: "default" | "plan";
    /** OpenCode/OpenRouter only. Applies to this turn, never subsequent turns. */
    reasoningMode?: "default" | "disabled";
    /**
     * Run the provider's own context compaction as this turn instead of
     * submitting `message`. Only for a resumed session with prior context.
     */
    compact?: true;
    /** Last context occupancy Paperclip recorded before a compaction turn. */
    contextTokensBefore?: number;
  }): Promise<{
    turnId: string;
    effectiveCollaborationMode?: "default" | "plan";
    /**
     * This restart continuation borrowed the driver's one-shot disposition
     * marker. If it completes without a result the driver returns the marker,
     * and orchestration may send one disposition request in the same attempt.
     */
    borrowedDispositionMarker?: true;
  }>;
  steer?(input: {
    /** Queued follow-ups remain distinct from active-turn steering. */
    mode?: "steer" | "follow_up";
    turnId: string;
    message: NativeUserMessage;
    correlationId?: string;
  }): Promise<void>;
  interrupt?(input: {
    turnId?: string;
    reason?: string;
    signal?: AbortSignal;
  }): Promise<void>;
  settleCancelledTurn?(input: { turnId: string; reason: string }): Promise<CancelledTurnSettlement | null>;
  pendingRuntimeRequests?(): HarnessRuntimeRequest[];
  resolveRuntimeRequest?(input: {
    /** Durable controller command identity, distinct from the native request identity. */
    commandId?: string;
    requestId: string;
    turnId: string;
    resolution: HarnessRuntimeRequestResolution;
  }): Promise<void>;
  handoffRuntimeRequest?(input: {
    requestId: string;
    turnId: string;
    reason: "durable_handoff";
    /** Do not synchronously commit if runtime ownership is already revoked. */
    signal: AbortSignal;
  }): HarnessRuntimeRequestHandoff;
  goal?(input: HarnessGoalOperation): Promise<HarnessThreadGoal | null>;
  lineage?(): HarnessThreadLineageEntry[];
  read?(): Promise<Record<string, unknown>>;
  reconcile?(): Promise<Record<string, unknown>>;
  /** Provider-owned conversation entries, not controller command receipts. */
  readUserMessages?(): Promise<string[] | null>;
  /** Correlation IDs on provider-retained user entries; old packs may omit it. */
  readUserInputIds?(): Promise<string[] | null>;
  usage?(): Promise<Record<string, unknown> | null>;
  transcript?(): Promise<HarnessTranscriptSnapshot>;
  snapshot(): Promise<PersistedHarnessSession>;
  boundarySnapshot?(sourceSeq: number): PersistedHarnessSession | null;
  /** Return the confirmed released source, or false when active use was not released. */
  release?(): Promise<DurableRecoveryIdentity | false>;
  retireReleasedController?(): Promise<{ source: DurableRecoveryIdentity; runner: { version: string; digest: string } } | null>;
  /** Relinquish controller authority without semantically closing the session. */
  detachControllerForRestart?(): Promise<void>;
  close(input: { reason: string; force?: boolean; retainUnsettledRemoteRunner?: boolean }): Promise<void>;
}

/** A local harness implementation hidden behind the runner daemon boundary. */
export interface HarnessDriver {
  descriptor(): Promise<HarnessDriverDescriptor>;
  validateConfig?(config: unknown): Promise<HarnessDriverConfigValidation>;
  openSession(input: OpenHarnessSessionInput): Promise<HarnessSession>;
  recoverSession?(
    snapshot: PersistedHarnessSession,
    options: HarnessSessionRecoveryOptions,
  ): Promise<HarnessSessionRecoveryResult>;
}
