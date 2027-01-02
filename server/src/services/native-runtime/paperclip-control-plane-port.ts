import { notifyNativeResultCommit } from "../native-result-commit-notifications.js";
import { checkpointProfileForRun } from "../tool-access/connections/content-cleaning.js";
import { RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";
import { settleProviderReturnedStopInput } from "../person-stop-before-turn.js";
import { applyNativeAcceptedOutcome, deriveNativeAcceptedOutcome, NATIVE_ACCEPTED_OUTCOME_KEY } from "./native-accepted-outcome.js";
import { readPersistedNativeFailureEvidence } from "./native-provider-failure-evidence.js";
import { notifyNativeWorkspaceFinalization } from "../native-workspace-finalization-notifications.js";
import { createAgentIdentityRedactor, protectedCheckpointExemptions, protectedEventExemptions, protectedResultExemptions } from "../agent-identity-redaction.js";
import { attachRunOutputRedactor } from "../run-protected-text.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { HELD_OUTPUT_KEY, SOURCE_DIGEST_KEY, withoutHeldOutput } from "../../redaction.js";
import { createHmac } from "node:crypto";
import { deriveLocalEncryptedInstanceSecret } from "../../secrets/local-encrypted-provider.js";
import { logger } from "../../middleware/logger.js";
import type { StoredSecretVersionMaterial } from "../../secrets/types.js";
import { and, asc, desc, eq, gt, inArray, lt, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { createKeyedTrailingThrottle, isToolCompletedEvent } from "./steering-retry-trigger.js";
import {
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  nativeRunnerCheckpoints,
  toolInvocations,
} from "@paperclipai/db";
import type {
  CompleteControlPlaneRunInput,
  ControlPlanePort,
  NativeRunEvent,
  NativeRunResult,
  OpenControlPlaneRunInput,
  PersistedNativeSession,
  PrpEvent,
  PrpTerminalState,
  ReplayControlPlaneEventsInput,
} from "../../vendor/paperclip-runner/index.js";
import {
  nativeRunnerCheckpointError,
  normalizePrpResultSignals,
  validatePrpEvent,
  validatePrpStructuredRunResult,
} from "../../vendor/paperclip-runner/index.js";
import { appendHeartbeatRunEvent, appendHeartbeatRunEventBatch, type AppendHeartbeatRunEventInput,
  type AppendHeartbeatRunEventResult, RunEventOwnerLostError } from "../heartbeat-run-events.js";
import { publishLiveEvent } from "../live-events.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { REASONING_EFFORT_LABELS } from "../heartbeat/run-model.js";
import { createFreshSessionStartNotice } from "./fresh-session-start.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import { persistActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { nativeSha256 } from "./canonical.js";
import { redactRunnerApiEvent, redactRunnerApiPayloads } from "./runner-api-log-redaction.js";
import { assertNoRetiredCaseHandoffResult } from "./native-session-resume.js";
import { createNativeControllerRecovery, NATIVE_CONTROLLER_RECOVERY_MAX_BYTES, type NativeControllerCompatibility } from "./native-controller-recovery.js";
import { eligibleNativeTaskSessionPublication, publishNativeTaskSessionInTransaction, NATIVE_TASK_SESSION_PUBLICATION_KEY,
  type NativeTaskSessionPublicationContext, type NativeTaskSessionPublicationIssue } from "./native-task-session-publication.js";
import { trackRunIntake } from "../run-intake-stall-watch.js";
import { lockNativeRunnerCheckpointOwner, nativeRunnerCheckpointOwnerLock, validateNativeRunnerCheckpointOwner, inspectNativeRunnerUpgradeHeader, type NativeRunnerCheckpointOwner } from "./native-runner-checkpoint.js";
import { NATIVE_SESSION_EXECUTION_LEASE_TTL_MS, nativeExecutionLeaseHeldCondition } from "./native-execution-lease.js";
import { holdControllerInstanceForLeaseWrite } from "../controller-instance-lease.js";
import { crashPoint } from "@paperclipai/shared/crash-points";
import { NATIVE_PROVIDER_DURABLE_EVENT_TYPES } from "./native-retired-backup-source.js";
import { recordRunEventCommitted } from "../server-metrics.js";
import {
  extractRunPlatformDiagnosticsFromEvent,
  recordRunPlatformDiagnostics,
} from "../run-platform-diagnostics.js";
import { nativeFreshSessionMarker } from "./continued-session.js";
import { issueCommentMetadataSchema, type IssueCommentMetadata } from "@paperclipai/shared";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { stalledRunRefusesResult } from "../stalled-turn.fork.js";

export interface PaperclipControlPlaneBinding {
  companyId: string;
  issueId: string;
  runId: string;
  agentId: string;
  sessionId: string;
  completionContractId: string;
  completionContractSha256: string;
  sourceInstanceId: string;
  controlPlaneSourceInstanceId: string;
}

const IDENTITY_DELTA_RETRY_WINDOW = 1_024;
const IDENTITY_DELTA_RETRY_BYTES = 4 * 1024 * 1024;
/** Text deltas that follow the first one after another event wait at most this long for their batch. */
export const STREAMING_EVENT_BATCH_MS = 250;
/** A batch that reaches this many deltas commits at once. */
export const STREAMING_EVENT_BATCH_MAX = 100;

type AppendReceipt = { cursor: number; highestContiguousSourceSeq: number; disposition: "committed" | "duplicate" };
type PendingStreamingEvent = {
  event: PrpEvent;
  input: AppendHeartbeatRunEventInput;
  options?: { signal: AbortSignal };
  startedAtMs: number;
  startedClock: number;
  resolve: (receipt: AppendReceipt) => void;
  reject: (error: unknown) => void;
};

function isPrpEvent(value: NativeRunEvent | PrpEvent): value is PrpEvent {
  return "schema" in value && [
    "paperclip.prp.event.v1",
    "paperclip.prp.event.v2",
    "paperclip.prp.event.v3",
  ].includes(value.schema);
}

function isCompleteInput(value: NativeRunResult | CompleteControlPlaneRunInput): value is CompleteControlPlaneRunInput {
  return "result" in value && "terminal" in value;
}

function record(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
}

/**
 * A model-made question id is model output, not protocol vocabulary. Its `id` key would otherwise be left
 * as a typed protocol field by the output redactor, so mask the registered secret values inside it at the
 * checkpoint copy only; the live request and provider session keep the provider-restored id.
 */
function maskQuestionIds(container: unknown, mask: (value: string) => string): unknown {
  if (!container || typeof container !== "object" || Array.isArray(container)) return container;
  const questions = (container as Record<string, unknown>).questions;
  if (!Array.isArray(questions)) return container;
  let changed = false;
  const masked = questions.map((question) => {
    if (!question || typeof question !== "object" || Array.isArray(question)) return question;
    const entry = question as Record<string, unknown>;
    if (typeof entry.id !== "string") return question;
    const id = mask(entry.id);
    if (id === entry.id) return question;
    changed = true;
    return { ...entry, id };
  });
  return changed ? { ...(container as Record<string, unknown>), questions: masked } : container;
}

function maskCheckpointQuestionIds(snapshot: PersistedNativeSession, mask: (value: string) => string): PersistedNativeSession {
  const pending = snapshot.pendingRuntimeRequests;
  if (!Array.isArray(pending) || pending.length === 0) return snapshot;
  let changed = false;
  const maskedPending = pending.map((request) => {
    if (!request || typeof request !== "object" || Array.isArray(request)) return request;
    const entry = request as unknown as Record<string, unknown>;
    const input = maskQuestionIds(entry.input, mask);
    const details = maskQuestionIds(entry.details, mask);
    if (input === entry.input && details === entry.details) return request;
    changed = true;
    return { ...entry, input, details } as unknown as typeof request;
  });
  return changed ? { ...snapshot, pendingRuntimeRequests: maskedPending } : snapshot;
}

const reasoningEffortLabels: ReadonlySet<unknown> = new Set(REASONING_EFFORT_LABELS);

/**
 * The runner's served-effort measurement on a usage report (`usage.reported`
 * payload.reasoningEffort, or an `item.completed` usage item's
 * payload.usage.reasoningEffort). `served` is an effort label or a positive
 * thinking-token budget, kept as the number; `configured` is a label and only
 * present on a difference. Anything else is not a measurement, so the run keeps
 * whatever it had, and a run that never measured reads unknown.
 */
export function providerReasoningEffortReport(event: Pick<PrpEvent, "eventType" | "payload">):
  { served: string | number; configured?: string } | null {
  const payload = record(event.payload);
  const raw = event.eventType === "usage.reported" ? payload.reasoningEffort
    : event.eventType === "item.completed" && payload.kind === "usage" ? record(payload.usage).reasoningEffort : undefined;
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) return null;
  const { served, configured } = raw as Record<string, unknown>;
  const label = typeof served === "string" && reasoningEffortLabels.has(served);
  const budget = typeof served === "number" && Number.isSafeInteger(served) && served > 0;
  if (!label && !budget) return null;
  if (configured !== undefined && !(typeof configured === "string" && reasoningEffortLabels.has(configured))) return null;
  return { served: served as string | number, ...(configured === undefined ? {} : { configured: configured as string }) };
}

function assertTerminal(value: unknown): asserts value is PrpTerminalState {
  const terminal = value as Partial<PrpTerminalState> | null;
  if (
    terminal?.schema !== "paperclip.prp.terminal.v1"
    || !["completed", "failed", "interrupted", "cancelled"].includes(String(terminal.turnTerminalState))
    || !["succeeded", "failed", "cancelled"].includes(String(terminal.runTerminalState))
    || !["done", "blocked", "needs_review", "yielded"].includes(String(terminal.reportedWorkDisposition))
  ) {
    throw new Error("native_terminal_schema_invalid");
  }
}

const STEERING_RETRY_WINDOW_MS = 2_000;
const steeringRetries = new WeakMap<Db, ReturnType<typeof createKeyedTrailingThrottle>>();
/** One throttled retry per issue (at most one per STEERING_RETRY_WINDOW_MS, the last call always runs). */
export function retryQueuedSteeringAtToolBoundary(db: Db, binding: { companyId: string; issueId: string; agentId: string }) {
  let retry = steeringRetries.get(db);
  if (!retry) {
    retry = createKeyedTrailingThrottle(STEERING_RETRY_WINDOW_MS, key => {
      const [companyId, issueId, agentId] = key.split("|") as [string, string, string];
      void import("../../modules/wake-queue/index.js").then(({ reconsiderQueuedCommentSteering }) =>
        reconsiderQueuedCommentSteering(db, { companyId, issueId, agentId })).catch(() => {});
    });
    steeringRetries.set(db, retry);
  }
  retry(`${binding.companyId}|${binding.issueId}|${binding.agentId}`);
}

/** The coordinator no longer names this checkpoint owner's boot and generation. */
class CheckpointOwnerTakenError extends Error {
  // The same code as upstream's nativeRunnerCheckpointError, so its ownership-loss checks read it.
  readonly code = "native_runner_checkpoint_owner_lost" as const;
  constructor() { super("native_runner_checkpoint_owner_lost"); }
}

/** Production implementation of the runner package's deliberately narrow persistence port. */
export class PaperclipControlPlanePort implements ControlPlanePort {
  readonly #db: Db;
  readonly #identityRedactor: ReturnType<typeof createAgentIdentityRedactor>;
  readonly #redactedDeltas = new Map<string, { event: PrpEvent; held: StoredSecretVersionMaterial | null; originalSha: string;
    bytes: number }>();
  /** The held output restored from the run's last stored event, once, before this port redacts its first event. */
  #heldRestore: Promise<void> | null = null;
  #heldRestored = false;
  #digestKey: string | undefined;
  /** Per source instance, the last source event stored before this port: a re-delivered one keeps its stored row. */
  readonly #restoredThrough = new Map<string, number>();
  #redactedDeltaBytes = 0;
  readonly #binding: PaperclipControlPlaneBinding;
  #sessionId: string | null = null;
  readonly #assertControllerActive?: () => void;
  readonly #assertRunAdmissionActive?: () => void;
  readonly #onResultCommitted?: () => Promise<void>;
  readonly #onEventPersistence?: (event: PrpEvent, startedAtMs: number, endedAtMs: number) => Promise<void>;
  readonly #onCommittedEvent?: (event: PrpEvent, cursor: number) => Promise<void>;
  readonly #onDuplicateEvent?: (event: PrpEvent, cursor: number) => Promise<void>;
  readonly #nativeRecovery?: { compatibility: NativeControllerCompatibility; owner: NativeRunnerCheckpointOwner };
  readonly #taskSessionPublication?: NativeTaskSessionPublicationContext;
  readonly #taskSessionPublicationOwner?: NativeRunnerCheckpointOwner;
  readonly #resultOwner?: NativeRunnerCheckpointOwner;
  readonly #onOwnerLost?: () => void;
  readonly #deferredEventObservers = new Map<string, Promise<void>>();
  #deferredObserverFailure: { error: unknown } | null = null;
  #eventPersistenceTail: Promise<void> = Promise.resolve();
  #pendingEventPersistenceCount = 0;
  /**
   * Text deltas commit in batches. A caller may start the next append before
   * a delta's receipt settles; the receipt settles after its batch commits.
   */
  readonly pipelinesStreamingEvents = true;
  readonly pipelinedEventTypes: ReadonlySet<PrpEvent["eventType"]> = new Set(["item.delta", "tool.execution.progressed"]);
  readonly #streamingBatchMs: number;
  #streamingBatch: PendingStreamingEvent[] = [];
  #streamingTimer: ReturnType<typeof setTimeout> | null = null;
  #streamingTail: Promise<void> = Promise.resolve();
  #streamingFlushQueued = false;
  /** Deltas queued or committing. Other operations wait only when some are; otherwise they start at once. */
  #streamingEventsPending = 0;
  /**
   * False until a delta with text is appended after the latest other event. Until
   * then each delta commits at once, so the first text of an item, and the
   * time to first token, never wait for the batch timer.
   */
  #streamedSinceBoundary = false;

  constructor(
    db: Db,
    binding: PaperclipControlPlaneBinding,
    options: {
      /** Runtime-only secret; never part of the persisted binding. */
      privateKeyPem?: string;
      secrets?: readonly string[];
      /** Synchronous revocation fence for a controller handing off on restart. */
      assertControllerActive?: () => void;
      /** Read-only admission may finish an existing startup solely for restart detachment. */
      assertRunAdmissionActive?: () => void;
      onResultCommitted?: () => Promise<void>;
      onEventPersistence?: (event: PrpEvent, startedAtMs: number, endedAtMs: number) => Promise<void>;
      onCommittedEvent?: (event: PrpEvent, cursor: number) => Promise<void>;
      onDuplicateEvent?: (event: PrpEvent, cursor: number) => Promise<void>;
      nativeRecovery?: { compatibility: NativeControllerCompatibility; owner: NativeRunnerCheckpointOwner };
      taskSessionPublication?: NativeTaskSessionPublicationContext;
      taskSessionPublicationOwner?: NativeRunnerCheckpointOwner;
      /** With cross-process work, the local claim whose lease a result must still hold. */
      resultOwner?: NativeRunnerCheckpointOwner;
      /**
       * Called, before the write fails, when the run's coordinator refuses this owner: an owned event
       * append, or with cross-process work a remote checkpoint. Another controller holds the run.
       */
      onOwnerLost?: () => void;
      /** How long a text delta that is not the first after another event may wait for its batch. */
      streamingBatchMs?: number;
    } = {},
  ) {
    this.#streamingBatchMs = options.streamingBatchMs ?? STREAMING_EVENT_BATCH_MS;
    this.#db = db;
    this.#assertControllerActive = options.assertControllerActive;
    this.#assertRunAdmissionActive = options.assertRunAdmissionActive ?? options.assertControllerActive;
    this.#identityRedactor = attachRunOutputRedactor(binding.runId,
      createAgentIdentityRedactor(options.privateKeyPem, options.secrets, { maskResumedSuffixes: true }));
    this.#binding = structuredClone(binding);
    this.#onCommittedEvent = options.onCommittedEvent;
    this.#onEventPersistence = options.onEventPersistence;
    this.#onResultCommitted = options.onResultCommitted;
    this.#onDuplicateEvent = options.onDuplicateEvent;
    this.#nativeRecovery = options.nativeRecovery;
    this.#taskSessionPublication = options.taskSessionPublication ? structuredClone(options.taskSessionPublication) : undefined;
    this.#taskSessionPublicationOwner = options.taskSessionPublicationOwner;
    this.#resultOwner = options.resultOwner;
    this.#onOwnerLost = options.onOwnerLost;
  }

  #noticeOwnerLost(error: unknown): void {
    if (error instanceof RunEventOwnerLostError
      || (error instanceof CheckpointOwnerTakenError && this.#nativeRecovery && crossProcessWorkEnabled())) this.#onOwnerLost?.();
  }

  #assertActive(options?: { signal: AbortSignal }): void {
    this.#assertControllerActive?.();
    options?.signal.throwIfAborted();
  }

  async #waitWhilePending(
    hasPending: () => boolean,
    nextBatch: () => Promise<unknown>,
    abortMessage: string,
    options?: { signal?: AbortSignal; onStep?: () => void },
  ): Promise<void> {
    options?.onStep?.();
    if (!hasPending()) return;
    const signal = options?.signal;
    signal?.throwIfAborted();
    let removeAbort = () => {};
    const aborted = new Promise<never>((_resolve, reject) => {
      if (!signal) return;
      const abort = () => reject(signal.reason ?? new Error(abortMessage));
      signal.addEventListener("abort", abort, { once: true });
      removeAbort = () => signal.removeEventListener("abort", abort);
      if (signal.aborted) abort();
    });
    void aborted.catch(() => {});
    try {
      while (hasPending()) {
        await Promise.race([nextBatch(), aborted]);
        options?.onStep?.();
      }
    } finally {
      removeAbort();
    }
    options?.onStep?.();
  }

  async #settleDeferredObservers(options?: { signal: AbortSignal }): Promise<void> {
    const assertActive = () => {
      this.#assertActive(options);
      if (this.#deferredObserverFailure) throw this.#deferredObserverFailure.error;
    };
    // Aborting a checkpoint revokes its writes, not already-owned accounting
    // or output observation. Each retained promise remains observed below.
    await this.#waitWhilePending(
      () => this.#deferredEventObservers.size > 0,
      () => Promise.all([...this.#deferredEventObservers.values()]),
      "native event observation aborted",
      { signal: options?.signal, onStep: assertActive },
    );
  }

  #matchesPersistedBinding(run: Pick<typeof heartbeatRuns.$inferSelect,
    "companyId" | "agentId" | "runtimeMode" | "nativeIssueId" | "nativeSessionId" |
    "runnerInstanceId" | "completionContractId" | "completionContractSha256">): boolean {
    return run.companyId === this.#binding.companyId
      && run.agentId === this.#binding.agentId
      && run.runtimeMode === "native"
      && run.nativeIssueId === this.#binding.issueId
      && run.nativeSessionId === this.#binding.sessionId
      && run.runnerInstanceId === this.#binding.sourceInstanceId
      && run.completionContractId === this.#binding.completionContractId
      && run.completionContractSha256 === this.#binding.completionContractSha256;
  }

  async openRun(input: OpenControlPlaneRunInput): Promise<void> {
    this.#assertRunAdmissionActive?.();
    const identity = input.identity;
    if (
      identity.companyId !== this.#binding.companyId
      || identity.issueId !== this.#binding.issueId
      || identity.runId !== this.#binding.runId
      || identity.agentId !== this.#binding.agentId
      || identity.sessionId !== this.#binding.sessionId
      || input.sourceInstanceId !== this.#binding.sourceInstanceId
    ) {
      throw new Error("native_open_run_binding_mismatch");
    }
    const run = await this.#db.select().from(heartbeatRuns)
      .where(and(
        eq(heartbeatRuns.id, this.#binding.runId),
        eq(heartbeatRuns.companyId, this.#binding.companyId),
        eq(heartbeatRuns.agentId, this.#binding.agentId),
      ))
      .limit(1)
      .then((rows) => rows[0] ?? null);
    if (!run || !this.#matchesPersistedBinding(run)) {
      throw new Error("native_open_run_not_authorized");
    }
    this.#assertRunAdmissionActive?.();
    this.#sessionId = identity.sessionId;
    // A port that takes over a run (a controller restart) first restores the output its predecessor held back.
    await this.#restoreHeldOutput();
  }

  async loadSessionCheckpoint(): Promise<PersistedNativeSession | null> {
    const run = await this.#db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, this.#binding.runId))
      .limit(1).then((rows) => rows[0] ?? null);
    if (
      !run
      || !this.#matchesPersistedBinding(run)
    ) throw new Error("native_session_checkpoint_binding_mismatch");
    const candidate = record(run.runnerProfileJson).sessionCheckpoint;
    if (candidate === undefined || candidate === null) return null;
    const snapshot = record(candidate) as Partial<PersistedNativeSession>;
    const identity = record(snapshot.identity);
    if (
      typeof snapshot.sessionId !== "string"
      || identity.companyId !== this.#binding.companyId
      || identity.issueId !== this.#binding.issueId
      || identity.runId !== this.#binding.runId
      || identity.agentId !== this.#binding.agentId
      || identity.sessionId !== run.nativeSessionId
    ) throw new Error("native_session_checkpoint_invalid");
    // A live driver snapshot need not repeat the controller's recovery policy.
    // Reapply the restriction only to this receiver, including a checkpoint
    // written before restart. The executor still checks the writer and thread.
    const pin = record(run.contextSnapshot?.preTurnRetrySession);
    if (pin.receivingRunId === run.id && pin.sessionId === identity.sessionId && snapshot.providerRecoveryPolicy == null) {
      snapshot.providerRecoveryPolicy = "same_session_only";
    }
    return structuredClone(snapshot as PersistedNativeSession);
  }

  normalizeReplayPayload(payload: PrpEvent["payload"]): PrpEvent["payload"] {
    return redactRunnerApiPayloads(this.#identityRedactor.redact(payload));
  }

  async checkpointSession(snapshot: PersistedNativeSession, options?: { signal: AbortSignal }): Promise<void> {
    this.#assertActive(options);
    if (this.#streamingEventsPending > 0) await this.#flushStreamingEvents();
    if (this.#deferredEventObservers.size > 0 || this.#deferredObserverFailure) await this.#settleDeferredObservers(options);
    snapshot = this.#identityRedactor.redact(snapshot, undefined, protectedCheckpointExemptions(snapshot));
    snapshot = maskCheckpointQuestionIds(snapshot, (value) => this.#identityRedactor.redact(value));
    snapshot = redactRunnerApiPayloads(snapshot);
    const identity = snapshot.identity;
    if (
      identity.companyId !== this.#binding.companyId
      || identity.issueId !== this.#binding.issueId
      || identity.runId !== this.#binding.runId
      || identity.agentId !== this.#binding.agentId
      || this.#sessionId !== identity.sessionId
    ) throw new Error("native_session_checkpoint_binding_mismatch");
    const publication = this.#taskSessionPublication && eligibleNativeTaskSessionPublication(snapshot)
      ? this.#taskSessionPublication : null;
    if (publication && !this.#taskSessionPublicationOwner) throw new Error("native_task_session_publication_owner_required");
    await this.#db.transaction(async (tx) => {
      const recovery = this.#nativeRecovery;
      const owner = recovery?.owner ?? (publication ? this.#taskSessionPublicationOwner : undefined);
      if (publication && recovery && nativeSha256(recovery.owner) !== nativeSha256(this.#taskSessionPublicationOwner)) {
        throw new Error("native_task_session_publication_owner_mismatch");
      }
      const ownerLock = owner ? nativeRunnerCheckpointOwnerLock(tx, owner) : null;
      // NO KEY UPDATE serializes reset/admission fields while remaining compatible
      // with completeRun's parent KEY SHARE. Keep coordinator → issue → run order.
      const publicationIssue = publication ? tx.$with("publication_issue").as(tx.select({
        id: issues.id, companyId: issues.companyId, executionRunId: issues.executionRunId,
        conversationAgentId: issues.conversationAgentId, conversationSessionGeneration: issues.conversationSessionGeneration,
      }).from(issues).where(and(eq(issues.id, this.#binding.issueId), eq(issues.companyId, this.#binding.companyId),
        ownerLock ? sql`exists (select 1 from ${ownerLock})` : undefined)).for("no key update")) : null;
      const lockedRun = tx.$with("snapshot_run").as(tx.select({
        id: heartbeatRuns.id, status: heartbeatRuns.status,
        contextSnapshot: (publication ? sql<Record<string, unknown>>`jsonb_build_object('conversationSessionGeneration', ${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration')` : sql<null>`null`).as("publication_context"),
        resultJson: (publication ? sql<Record<string, unknown>>`jsonb_build_object('nativeCancellation', ${heartbeatRuns.resultJson}->'nativeCancellation',
          'cancellation', ${heartbeatRuns.resultJson}->'cancellation', 'startupCancellation', ${heartbeatRuns.resultJson}->'startupCancellation')` : sql<null>`null`).as("publication_cancellation"),
        contentDeletedAt: sql<string | null>`${heartbeatRuns.resultJson}->>${RUN_CONTENT_DELETED_MARKER}`.as("content_deleted_at"),
        startedAt: heartbeatRuns.startedAt, createdAt: heartbeatRuns.createdAt,
        companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
        runtimeMode: heartbeatRuns.runtimeMode, nativeIssueId: heartbeatRuns.nativeIssueId,
        nativeSessionId: heartbeatRuns.nativeSessionId, runnerInstanceId: heartbeatRuns.runnerInstanceId,
        completionContractId: heartbeatRuns.completionContractId,
        completionContractSha256: heartbeatRuns.completionContractSha256,
        runnerProfileJson: heartbeatRuns.runnerProfileJson,
      }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.id, this.#binding.runId), ownerLock
          ? sql`exists (select 1 from ${ownerLock})` : undefined,
          publicationIssue ? sql`exists (select 1 from ${publicationIssue})` : undefined)).for("update"));
      // Project the locking CTE's tuples, including any update committed while
      // the lock waited. A second scan of heartbeat_runs could see an old MVCC tuple.
      // The run CTE depends on the coordinator CTE: both locks precede the
      // outer clock sample, including when either lock waits.
      const selected = await tx.with(...(ownerLock ? [ownerLock] : []), ...(publicationIssue ? [publicationIssue] : []), lockedRun).select({ run: {
        id: lockedRun.id, status: lockedRun.status, contextSnapshot: lockedRun.contextSnapshot, resultJson: lockedRun.resultJson,
        contentDeletedAt: lockedRun.contentDeletedAt,
        startedAt: lockedRun.startedAt, createdAt: lockedRun.createdAt,
        companyId: lockedRun.companyId, agentId: lockedRun.agentId,
        runtimeMode: lockedRun.runtimeMode, nativeIssueId: lockedRun.nativeIssueId,
        nativeSessionId: lockedRun.nativeSessionId, runnerInstanceId: lockedRun.runnerInstanceId,
        completionContractId: lockedRun.completionContractId,
        completionContractSha256: lockedRun.completionContractSha256,
        runnerProfileJson: lockedRun.runnerProfileJson,
      }, now: sql<Date>`clock_timestamp()`, ...(ownerLock ? {
        leaseOwner: sql<string | null>`(select ${ownerLock.leaseOwner} from ${ownerLock})`,
        leaseExpiresAt: sql<Date | null>`(select ${ownerLock.leaseExpiresAt} from ${ownerLock})`.mapWith(nativeRunFinalizations.leaseExpiresAt),
        resultId: sql<string | null>`(select ${ownerLock.resultId} from ${ownerLock})`,
      } : {}), ...(recovery ? {
        checkpointHeader: sql<Record<string, unknown> | null>`(select material from ${nativeRunnerCheckpoints}
          where ${nativeRunnerCheckpoints.runId} = ${this.#binding.runId}
            and ${nativeRunnerCheckpoints.companyId} = ${this.#binding.companyId}
            and ${nativeRunnerCheckpoints.issueId} = ${this.#binding.issueId}
            and ${nativeRunnerCheckpoints.part} = 'header')`,
        } : {}), ...(publicationIssue ? { publicationIssue: sql<NativeTaskSessionPublicationIssue>`(select jsonb_build_object(
          'id', ${publicationIssue.id}, 'companyId', ${publicationIssue.companyId}, 'executionRunId', ${publicationIssue.executionRunId},
          'conversationAgentId', ${publicationIssue.conversationAgentId}, 'conversationSessionGeneration', ${publicationIssue.conversationSessionGeneration}) from ${publicationIssue})` } : {}),
      }).from(lockedRun).limit(1)
        .then((rows) => rows[0] ?? null);
      const run = selected?.run;
      this.#assertActive(options);
      if (owner && !selected) throw new CheckpointOwnerTakenError();
      if (!run || !this.#matchesPersistedBinding(run)) {
        throw new Error("native_session_checkpoint_binding_mismatch");
      }
      // The run row lock may have waited beyond our lease. Generation cannot
      // change while we hold the coordinator, but wall-clock expiry still can.
      if (owner && selected) await validateNativeRunnerCheckpointOwner(tx, owner,
        { leaseOwner: selected.leaseOwner ?? null, leaseExpiresAt: selected.leaseExpiresAt ?? null,
          resultId: selected.resultId ?? null, now: selected.now }, !snapshot.semanticResult);
      const header = recovery && selected?.checkpointHeader
        ? inspectNativeRunnerUpgradeHeader(this.#binding, selected.checkpointHeader) : null;
      if (header && (header.normalizedSessionId !== identity.sessionId || header.runnerInstanceId !== this.#binding.sourceInstanceId)) {
        throw new Error("native_session_checkpoint_prp_binding_mismatch");
      }
      const profile: Record<string, unknown> = {
          ...record(run.runnerProfileJson),
          sessionCheckpoint: structuredClone(snapshot) as unknown as Record<string, unknown>,
          // The ACP driver publishes its identity only after verifying the session's
          // effective model. This is a selection, not a response-origin Pi report.
          ...(run.runnerProfileJson?.quotaAttribution && snapshot.providerIdentity?.kind === "acpx"
            && snapshot.providerIdentity.effectiveModel ? { quotaAttribution: {
              ...record(run.runnerProfileJson.quotaAttribution),
              model: { name: snapshot.providerIdentity.effectiveModel, source: "selected (ACP, verified)" },
            } } : {}),
          ...(recovery ? { nativeControllerRecovery: createNativeControllerRecovery(snapshot, recovery.compatibility,
            header ? { runId: this.#binding.runId, runnerInstanceId: header.runnerInstanceId,
              normalizedSessionId: header.normalizedSessionId } : null) } : {}),
        };
      // Driver/live snapshots may already describe a terminal result before
      // completeRun accepts it. Persist that observation without a handled
      // receipt; the existing post-acceptance checkpoint publishes the pointer.
      if (publication && selected?.resultId) {
        const receipt = await publishNativeTaskSessionInTransaction(tx, { binding: this.#binding, context: publication,
          snapshot, run, issue: selected.publicationIssue ?? null, resultId: selected.resultId ?? null,
          recoveryReady: !recovery || header !== null });
        profile[NATIVE_TASK_SESSION_PUBLICATION_KEY] = receipt;
        if (Buffer.byteLength(JSON.stringify({ nativeControllerRecovery: profile.nativeControllerRecovery,
          [NATIVE_TASK_SESSION_PUBLICATION_KEY]: receipt })) > NATIVE_CONTROLLER_RECOVERY_MAX_BYTES) {
          throw new Error("native_task_session_publication_metadata_too_large");
        }
      }
      await tx.update(heartbeatRuns).set({
        runnerProfileJson: checkpointProfileForRun(run.contentDeletedAt, profile),
        sessionIdAfter: snapshot.providerSessionId ?? snapshot.sessionId,
        nativePhase: snapshot.semanticResult ? "workspace_finalizing" : "observed",
        nativePhaseUpdatedAt: new Date(),
        updatedAt: new Date(),
      }).where(eq(heartbeatRuns.id, this.#binding.runId));
      this.#assertActive(options);
    }).catch((error: unknown) => { this.#noticeOwnerLost(error); throw error; });
  }

  async appendEvent(value: NativeRunEvent | PrpEvent, options?: { signal: AbortSignal; deferPostCommitObservers?: true; streaming?: true }) {
    const eventType = (value as { eventType?: unknown }).eventType;
    return trackRunIntake(this.#binding.runId, "received", typeof eventType === "string" ? eventType : "unknown",
      () => this.#appendEvent(value, options));
  }

  async #appendEvent(value: NativeRunEvent | PrpEvent, options?: { signal: AbortSignal; deferPostCommitObservers?: true; streaming?: true }) {
    const persistenceStartedAt = Date.now(), persistenceClock = performance.now();
    this.#assertActive(options);
    if (!isPrpEvent(value)) throw new Error("native_legacy_event_not_supported");
    const validated = validatePrpEvent(value);
    if (!validated.ok) throw new Error(`native_event_schema_invalid:${validated.issues[0]?.path ?? "/"} ${validated.issues[0]?.message ?? "unknown"} (${String((value as { eventType?: unknown }).eventType ?? "unknown")})`);
    let event = this.#identityRedactor.redact(validated.event, undefined, protectedEventExemptions(validated.event.eventType, ["payload"], validated.event.payload));
    if (event.runId !== this.#binding.runId || (this.#sessionId && event.normalizedSessionId !== this.#sessionId)) {
      throw new Error("native_event_binding_mismatch");
    }
    const expectedSourceInstanceId = event.sourceKind === "control_plane"
      ? this.#binding.controlPlaneSourceInstanceId
      : this.#binding.sourceInstanceId;
    if (event.sourceInstanceId !== expectedSourceInstanceId) {
      throw new Error("native_event_source_binding_mismatch");
    }
    if (options?.deferPostCommitObservers && (
      !["turn.completed", "turn.interrupted", "turn.cancelled"].includes(event.eventType)
      || !event.turnId || event.payload.providerTerminalObserved === false
    )) throw new Error("native_deferred_observer_terminal_required");
    const terminalItem = /^item\.(completed|failed|cancelled)$/.test(event.eventType);
    const terminalTurn = /^(turn|session)\.(completed|failed|cancelled|interrupted|closed)$/.test(event.eventType);
    // Streamed output is always held per stream: known values and pattern-masked text (a name=value assignment, a token)
    // can be split across deltas, and only the joined text shows them.
    // The text a stream holds back is stored with each event, encrypted, so a port that replaces this one (a controller
    // restart) restores it and settles it once.
    let held: StoredSecretVersionMaterial | null = null;
    let sourceDigest: string | null = null;
    if (event.eventType === "item.delta" || terminalItem || terminalTurn) {
      const key = `${event.sourceInstanceId}:${event.sourceEventId}`;
      // Awaited only until restored and only for a re-delivery, so a stream's deltas queue in order with no wait.
      if (!this.#heldRestored) await this.#restoreHeldOutput();
      const cached = this.#redactedDeltas.get(key);
      const originalSha = nativeSha256(validated.event);
      sourceDigest = this.#sourceDigest(originalSha);
      const through = this.#restoredThrough.get(event.sourceInstanceId);
      const stored = cached || through === undefined || event.sourceSeq > through ? null : await this.#storedBeforeRestore(event);
      if (cached) {
        if (cached.originalSha !== originalSha) throw new Error("native_event_source_payload_conflict");
        event = cached.event;
        held = cached.held;
      } else if (stored) {
        // A re-delivery of an event stored before this port: its text was redacted then, and the held output restored
        // here already counts it. It keeps its stored row, once it is shown to be the same event: the same source
        // sequence, and the same digest of the event as sent (a row without a digest predates it).
        // The stored event itself, delivered again (a recovery re-appends what `replayEvents` returned, with the tails
        // the server added), is that event too. A row without a digest (stored before digests, or with no key) is
        // compared as before them: the delivery, masked on its own, against the stored row, by the store's canonical
        // hash, so a changed one is a conflict, never a duplicate. Held output is not consumed for it.
        const storedReplay = originalSha === nativeSha256(stored.event);
        if (!storedReplay && stored.digest === null) {
          // `event` is the delivery masked on its own (above): the store compares it with the row.
        } else if (!storedReplay && (stored.event.sourceSeq !== event.sourceSeq || stored.digest !== sourceDigest)) {
          throw new Error("native_event_source_payload_conflict");
        } else {
          event = stored.event;
        }
      } else {
        const stream = `${event.sourceInstanceId}:${event.turnId}:${event.itemId}`;
        event = { ...event, payload: event.eventType === "item.delta"
          ? this.#identityRedactor.delta(stream, validated.event.payload, event.itemId)
          : this.#identityRedactor.settleDeltas(
            terminalTurn ? (event.eventType.startsWith("session.") ? `${event.sourceInstanceId}:` : `${event.sourceInstanceId}:${event.turnId}:`) : stream,
            event.payload, terminalTurn,
          ),
        };
        held = this.#encryptHeldOutput();
        // Retries must use the same redacted payload without consuming a delta twice.
        const bytes = Buffer.byteLength(JSON.stringify(event)) + (held ? Buffer.byteLength(JSON.stringify(held)) : 0);
        this.#redactedDeltas.set(key, { event, held, originalSha, bytes });
        this.#redactedDeltaBytes += bytes;
        // Match the bounded runner transcript retry window; large tool output
        // also has a byte cap so long runs cannot retain another full transcript.
        while (this.#redactedDeltas.size > IDENTITY_DELTA_RETRY_WINDOW || this.#redactedDeltaBytes > IDENTITY_DELTA_RETRY_BYTES) {
          const oldest = this.#redactedDeltas.keys().next().value!;
          this.#redactedDeltaBytes -= this.#redactedDeltas.get(oldest)!.bytes;
          this.#redactedDeltas.delete(oldest);
        }
      }
    }
    // Every event the run stores carries the streams' held output as it stands after it (none: nothing is held), so a
    // new port restores exactly the state of the last stored event, a tool call or a status event included.
    if (!(event.eventType === "item.delta" || terminalItem || terminalTurn)) held = this.#encryptHeldOutput();
    event = redactRunnerApiEvent(event);
    const logged = event;
    const observerKey = JSON.stringify([event.sourceInstanceId, event.sourceEventId]);
    const input: AppendHeartbeatRunEventInput = {
      companyId: this.#binding.companyId,
      runId: this.#binding.runId,
      agentId: this.#binding.agentId,
      eventType: event.eventType,
      stream: "system",
      level: event.eventType.includes("failed") ? "error" : "info",
      payload: { prpEvent: event as unknown as Record<string, unknown>, ...(held ? { [HELD_OUTPUT_KEY]: held } : {}),
        ...(sourceDigest ? { [SOURCE_DIGEST_KEY]: sourceDigest } : {}) },
      nativeSource: {
        sourceInstanceId: event.sourceInstanceId,
        sourceEventId: event.sourceEventId,
        sourceSeq: event.sourceSeq,
        protocolSchemaVersion: event.schemaVersion,
        canonicalPayload: event as unknown as Record<string, unknown>,
        earlierPayload: () => redactRunnerApiEvent(logged, false) as unknown as Record<string, unknown>,
      },
      assertWritable: () => this.#assertActive(options),
      // Across processes a remote run's events commit only while its coordinator still names this owner.
      ...(this.#nativeRecovery && crossProcessWorkEnabled() ? { owner: this.#nativeRecovery.owner } : {}),
    };
    if (this.pipelinedEventTypes.has(event.eventType) && !options?.deferPostCommitObservers) {
      return this.#appendStreamingEvent({ event, input, options, startedAtMs: persistenceStartedAt, startedClock: persistenceClock },
        options?.streaming === true);
    }
    // Every other event commits after each delta appended before it.
    if (this.#streamingEventsPending > 0) await this.#flushStreamingEvents();
    this.#streamedSinceBoundary = false;
    this.#assertActive(options);
    const pendingObservation = this.#deferredEventObservers.get(observerKey);
    const persisted = await appendHeartbeatRunEvent(this.#db, input)
      .catch((error: unknown) => { this.#noticeOwnerLost(error); throw error; });
    if (event.sourceKind === "runner"
      && (event.eventType === "usage.reported" || (event.eventType === "item.completed" && event.payload.kind === "usage"))
      && event.payload.provider === "pi_rpc" && typeof event.payload.model === "string" && event.payload.model.trim()) {
      // Pi's upgraded proxy puts only message_end.responseModel in params.model.
      // Other providers can synthesize a usage model from launch config (Codex
      // reconciliation does); never treat those or a session descriptor as proof.
      // The receipt is durable first. Repair even a duplicate before acknowledging
      // it: a crash/failure between these writes must be recoverable on replay.
      // Source order wins within a source, even if receipt/projection order
      // differs. Across sources use receipt order. Absence never clears a report.
      const report = { name: event.payload.model, sourceInstanceId: event.sourceInstanceId,
        sourceSeq: event.sourceSeq, eventSeq: persisted.row.seq };
      this.#assertActive(options);
      await this.#db.update(heartbeatRuns).set({
        runnerProfileJson: sql`jsonb_set(coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb),
          '{providerResponseModel}', ${JSON.stringify(report)}::jsonb)`,
      }).where(and(
        eq(heartbeatRuns.id, this.#binding.runId),
        eq(heartbeatRuns.companyId, this.#binding.companyId),
        eq(heartbeatRuns.agentId, this.#binding.agentId),
        sql`case when ${heartbeatRuns.runnerProfileJson} #>> '{providerResponseModel,sourceInstanceId}' = ${event.sourceInstanceId}
          then coalesce((${heartbeatRuns.runnerProfileJson} #>> '{providerResponseModel,sourceSeq}')::bigint, -1) < ${event.sourceSeq}::bigint
          else coalesce((${heartbeatRuns.runnerProfileJson} #>> '{providerResponseModel,eventSeq}')::bigint, -1) < ${persisted.row.seq}::bigint end`,
      ));
    }
    const effort = event.sourceKind === "runner" ? providerReasoningEffortReport(event) : null;
    if (effort) {
      // Served effort is the runner's own measurement, never launch configuration.
      // A report without one leaves the run's value as it was, so a run that
      // never measured reads unknown. Same order and replay repair as the model.
      const report = { ...effort, sourceInstanceId: event.sourceInstanceId, sourceSeq: event.sourceSeq, eventSeq: persisted.row.seq };
      this.#assertActive(options);
      await this.#db.update(heartbeatRuns).set({
        runnerProfileJson: sql`jsonb_set(coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb),
          '{providerReasoningEffort}', ${JSON.stringify(report)}::jsonb)`,
      }).where(and(
        eq(heartbeatRuns.id, this.#binding.runId),
        eq(heartbeatRuns.companyId, this.#binding.companyId),
        eq(heartbeatRuns.agentId, this.#binding.agentId),
        sql`case when ${heartbeatRuns.runnerProfileJson} #>> '{providerReasoningEffort,sourceInstanceId}' = ${event.sourceInstanceId}
          then coalesce((${heartbeatRuns.runnerProfileJson} #>> '{providerReasoningEffort,sourceSeq}')::bigint, -1) < ${event.sourceSeq}::bigint
          else coalesce((${heartbeatRuns.runnerProfileJson} #>> '{providerReasoningEffort,eventSeq}')::bigint, -1) < ${persisted.row.seq}::bigint end`,
      ));
    }
    if (event.eventType === "session.started") {
      const freshStart = createFreshSessionStartNotice(this.#db, this.#binding);
      try {
        let publication: ActivityPublication | null = null;
        // The receipt has committed. Marker failure must never roll it back or fail the run.
        await this.#db.transaction(async (tx) => {
        const [issue] = await tx.select().from(issues).where(and(eq(issues.id, this.#binding.issueId),
          eq(issues.companyId, this.#binding.companyId))).for("no key update");
        const [run] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, this.#binding.runId));
        freshStart.observe(run);
        if (freshStart.mayWrite(persisted) && issue && run && this.#matchesPersistedBinding(run)
          && issue.assigneeAgentId === this.#binding.agentId
          && (!issue.conversationAgentId || (issue.conversationAgentId === this.#binding.agentId
            && record(run.contextSnapshot).conversationSessionGeneration === issue.conversationSessionGeneration))) {
          // A queued/failed run or a deleted task-session pointer proves nothing.
          // Only another run's durable provider receipt in this generation counts.
          const [prior] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
            .innerJoin(heartbeatRunEvents, and(eq(heartbeatRunEvents.runId, heartbeatRuns.id),
              eq(heartbeatRunEvents.companyId, issue.companyId), eq(heartbeatRunEvents.agentId, run.agentId),
              sql`${heartbeatRunEvents.eventType} in ('session.started', 'session.resumed')`,
              sql`${heartbeatRunEvents.sourceEventId} is not null`))
            .where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.agentId, run.agentId),
              eq(heartbeatRuns.nativeIssueId, issue.id), eq(heartbeatRuns.runtimeMode, "native"),
              sql`${heartbeatRuns.id} <> ${run.id}`,
              issue.conversationAgentId ? sql`${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration' = ${String(issue.conversationSessionGeneration)}` : undefined)).limit(1);
          await freshStart.write(tx, issue, run, prior, async () => {
          // Keep soft-deleted markers in the dedupe set: deletion is not a retry.
          const [marker] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
            eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
            sql`${issueComments.conversationSessionGeneration} is not null`,
            sql`${issueComments.presentation}->>'kind' = 'system_notice'`,
            sql`${issueComments.metadata}->>'sourceRunId' = ${run.id}`)).limit(1);
          if (prior && !marker) {
            const context = record(run.contextSnapshot);
            const continuity = issueCommentMetadataSchema.shape.workspaceContinuity.safeParse(context.workspaceContinuity);
            const workspaceContinuity: NonNullable<IssueCommentMetadata["workspaceContinuity"]> =
              continuity.success && continuity.data ? continuity.data
                : { mode: "unknown", sourceRunId: null, contentOrigin: "unknown" };
            const wakeIds = [...new Set([...queuedCommentIdsFromRunContext(context),
              ...[context.wakeCommentId, context.commentId].filter((id): id is string => typeof id === "string" && id.length > 0)])];
            const [wake] = wakeIds.length ? await tx.select({ createdAt: issueComments.createdAt }).from(issueComments)
              .where(and(eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
                inArray(issueComments.id, wakeIds)))
              .orderBy(asc(issueComments.createdAt), asc(issueComments.id)).limit(1) : [];
            let markerAt = run.createdAt;
            if (wake) {
              const [previous] = await tx.select({ createdAt: issueComments.createdAt }).from(issueComments)
                .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, issueComments.createdByRunId))
                .where(and(eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
                  eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.agentId, run.agentId),
                  eq(heartbeatRuns.nativeIssueId, issue.id), eq(heartbeatRuns.runtimeMode, "native"),
                  lt(heartbeatRuns.createdAt, run.createdAt)))
                .orderBy(desc(issueComments.createdAt), desc(issueComments.id)).limit(1);
              // Strict millisecond gaps avoid depending on the thread's UUID tie-breaker.
              markerAt = new Date(Math.max(wake.createdAt.getTime() - 1,
                previous ? previous.createdAt.getTime() + 1 : -Infinity));
            }
            const [comment] = await insertIssueComment(tx, {
              companyId: issue.companyId, issueId: issue.id, authorType: "system",
              authorAgentId: null, authorUserId: null, createdByRunId: null,
              conversationSessionGeneration: issue.conversationSessionGeneration,
              body: nativeFreshSessionMarker(run.id, context),
              presentation: { kind: "system_notice", tone: "neutral", detailsDefaultOpen: false },
              metadata: { version: 1, sourceRunId: run.id, workspaceContinuity, sections: [] }, createdAt: markerAt,
            });
            publication = (await persistActivity(tx as unknown as Db, {
              companyId: issue.companyId, actorType: "system", actorId: "conversation",
              action: "issue.conversation_session_started", entityType: "issue", entityId: issue.id, runId: run.id,
              details: { automatic: true, source: "session.started", generation: issue.conversationSessionGeneration,
                commentId: comment!.id, sourceRunId: run.id, workspaceContinuity },
            })).publication;
          }
          }, (value) => { publication = value; });
        }
        this.#assertActive(options);
        });
        if (publication) publishActivity(publication);
      } catch (err) {
        await freshStart.warn(err);
      }
    }
    const committedAtMs = Date.now();
    this.#assertActive(options);
    const persistenceEndedAt = persistenceStartedAt + performance.now() - persistenceClock;
    let observation = pendingObservation ?? this.#deferredEventObservers.get(observerKey);
    if (!observation) observation = this.#observePersistedEvent(event, persisted, persistenceStartedAt, persistenceEndedAt, committedAtMs);
    if (options?.deferPostCommitObservers) {
      this.#deferredEventObservers.set(observerKey, observation);
      void observation.then(() => {
        if (this.#deferredEventObservers.get(observerKey) === observation) this.#deferredEventObservers.delete(observerKey);
      }, error => {
        this.#deferredObserverFailure ??= { error };
        if (this.#deferredEventObservers.get(observerKey) === observation) this.#deferredEventObservers.delete(observerKey);
      });
    } else {
      await observation;
    }
    return {
      cursor: persisted.row.seq,
      highestContiguousSourceSeq: persisted.highestContiguousSourceSeq,
      disposition: persisted.disposition,
    };
  }

  #enqueueEventPersistence(event: PrpEvent, startedAtMs: number, endedAtMs: number): void {
    const observer = this.#onEventPersistence;
    if (!observer) return;
    this.#pendingEventPersistenceCount += 1;
    const next = this.#eventPersistenceTail.then(async () => {
      try {
        await observer(event, startedAtMs, endedAtMs);
      } catch {
      } finally {
        this.#pendingEventPersistenceCount -= 1;
      }
    });
    this.#eventPersistenceTail = next;
    void next;
  }

  async flushEventPersistenceObservers(options?: { signal?: AbortSignal }): Promise<void> {
    await this.#waitWhilePending(
      () => this.#pendingEventPersistenceCount > 0,
      () => this.#eventPersistenceTail,
      "native event persistence observation aborted",
      { signal: options?.signal, onStep: () => options?.signal?.throwIfAborted() },
    );
  }

  async #observePersistedEvent(
    event: PrpEvent,
    persisted: AppendHeartbeatRunEventResult,
    persistenceStartedAt: number,
    persistenceEndedAt: number,
    committedAtMs: number,
  ): Promise<void> {
    this.#enqueueEventPersistence(event, persistenceStartedAt, persistenceEndedAt);
    // A reader can fetch the run or remove a restored comment as soon as we publish.
    // Commit the Stop handback first, outside the append's run-row lock. A replay or
    // late clear_queue still needs the same click-time check, even after finalization.
    if (event.eventType === "provider.notice.recorded" && event.payload.category === "pi_stop_returned_input") {
      const details = Array.isArray(event.payload.details) ? event.payload.details : [];
      const ids = details.filter(detail => record(detail).name === "returnedCommentIds")
        .flatMap(detail => String(record(detail).value ?? "").split(",")).map(id => id.trim());
      const [run] = await this.#db.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, this.#binding.companyId), eq(heartbeatRuns.id, this.#binding.runId)));
      if (run && ids.length) await settleProviderReturnedStopInput(this.#db, run, ids);
    }
    if (persisted.disposition === "committed") {
      recordRunEventCommitted(event.emittedAt, committedAtMs);
      try {
        publishLiveEvent({
          companyId: this.#binding.companyId,
          type: "heartbeat.run.event",
          payload: {
            runId: this.#binding.runId,
            agentId: this.#binding.agentId,
            issueId: this.#binding.issueId,
            seq: persisted.row.seq,
            eventType: persisted.row.eventType,
            stream: persisted.row.stream,
            level: persisted.row.level,
            // The held output is the control plane's own recovery state, never published.
            payload: withoutHeldOutput(persisted.row.payload),
          },
        }, crossProcessWorkEnabled() ? { runEventId: persisted.row.id } : undefined);
      } catch {
      }
      await this.#onCommittedEvent?.(event, persisted.row.seq);
      if (event.eventType === "turn.started" || event.eventType === "turn.accepted" || (event.eventType === "item.completed"
        && (event.payload as { kind?: unknown } | null)?.kind === "steering_acknowledgement")) {
        void import("../../modules/wake-queue/index.js").then(({ reconsiderQueuedCommentSteering }) =>
          reconsiderQueuedCommentSteering(this.#db, { companyId: this.#binding.companyId,
            issueId: this.#binding.issueId, agentId: this.#binding.agentId }),
        ).catch(() => {});
      } else if (isToolCompletedEvent(event)) {
        // A tool boundary of the live turn: retry a steer that had no active turn when its message was saved.
        retryQueuedSteeringAtToolBoundary(this.#db, this.#binding);
      }
      const diagnosticCodes = extractRunPlatformDiagnosticsFromEvent(
        persisted.row.eventType,
        persisted.row.message,
        persisted.row.payload as Record<string, unknown> | null,
      );
      if (diagnosticCodes.length > 0) {
        void recordRunPlatformDiagnostics(this.#db, {
          companyId: this.#binding.companyId,
          runId: this.#binding.runId,
          agentId: this.#binding.agentId,
          codes: diagnosticCodes,
          runtimeMode: "native",
          occurredAt: persisted.row.createdAt,
        });
      }
    } else {
      // A recovered runner may replay the event whose durable side effects
      // parked the prior attempt. Do not repeat those effects, but let the
      // embedding runtime refresh observational state before appendEvent
      // returns to its synchronous governed-wait boundary.
      await this.#onDuplicateEvent?.(event, persisted.row.seq);
    }
  }

  /**
   * Queues a text delta for the next batch. A caller that waits for each
   * receipt (no `streaming`) commits at once. Deltas up to the first one with
   * text after any other event also commit at once.
   * Later streaming deltas wait at most the batch time, or until the batch is full.
   */
  #appendStreamingEvent(pending: Omit<PendingStreamingEvent, "resolve" | "reject">, streaming: boolean): Promise<AppendReceipt> {
    return new Promise<AppendReceipt>((resolve, reject) => {
      this.#streamingBatch.push({ ...pending, resolve, reject });
      this.#streamingEventsPending += 1;
      if (pending.event.eventType !== "item.delta") this.#streamedSinceBoundary = false;
      const flushNow = !streaming || !this.#streamedSinceBoundary || this.#streamingBatch.length >= STREAMING_EVENT_BATCH_MAX;
      if (typeof pending.event.payload.text === "string" && pending.event.payload.text.length > 0) {
        this.#streamedSinceBoundary = true;
      }
      if (flushNow) {
        void this.#flushStreamingEvents();
      } else {
        this.#streamingTimer ??= setTimeout(() => { void this.#flushStreamingEvents(); }, this.#streamingBatchMs);
      }
    });
  }

  flushStreamingEvents(): void {
    void this.#flushStreamingEvents();
  }

  /** Commits the queued deltas. Resolves after every earlier batch has settled, and never rejects. */
  #flushStreamingEvents(): Promise<void> {
    if (this.#streamingTimer !== null) clearTimeout(this.#streamingTimer);
    this.#streamingTimer = null;
    if (this.#streamingBatch.length > 0 && !this.#streamingFlushQueued) {
      this.#streamingFlushQueued = true;
      this.#streamingTail = this.#streamingTail.then(async () => {
        this.#streamingFlushQueued = false;
        const batch = this.#streamingBatch;
        this.#streamingBatch = [];
        try { await this.#commitStreamingEvents(batch); }
        finally { this.#streamingEventsPending -= batch.length; }
      });
    }
    return this.#streamingTail;
  }

  /**
   * One transaction for the batch. Each committed row is then observed in
   * order; an observer failure rejects only that delta's receipt, and the
   * later rows are still observed.
   */
  async #commitStreamingEvents(batch: PendingStreamingEvent[]): Promise<void> {
    let receipts: AppendHeartbeatRunEventResult[];
    try {
      const assertWritable = () => { for (const pending of batch) this.#assertActive(pending.options); };
      receipts = await appendHeartbeatRunEventBatch(this.#db, batch.map(pending => pending.input), assertWritable);
      assertWritable();
    } catch (error) {
      this.#noticeOwnerLost(error);
      for (const pending of batch) pending.reject(error);
      return;
    }
    const committedAtMs = Date.now();
    for (const [index, pending] of batch.entries()) {
      const persisted = receipts[index]!;
      const endedAt = pending.startedAtMs + performance.now() - pending.startedClock;
      try {
        await this.#observePersistedEvent(pending.event, persisted, pending.startedAtMs, endedAt, committedAtMs);
      } catch (error) {
        pending.reject(error);
        continue;
      }
      pending.resolve({ cursor: persisted.row.seq, highestContiguousSourceSeq: persisted.highestContiguousSourceSeq,
        disposition: persisted.disposition });
    }
  }

  /** The streams' held output, encrypted; null when nothing is held. Unencryptable, it is kept in memory only. */
  #encryptHeldOutput(): StoredSecretVersionMaterial | null {
    const state = this.#identityRedactor.heldState();
    if (!state) return null;
    try {
      return createLocalEncryptedCipher("write").encrypt(state);
    } catch (error) {
      logger.warn({ runId: this.#binding.runId, err: error instanceof Error ? error.message : String(error) },
        "native held output could not be encrypted; it is kept in memory only and is lost on a restart");
      return null;
    }
  }

  /** Restores the held output of the run's last stored native event, once per port. */
  #restoreHeldOutput(): Promise<void> {
    this.#heldRestore ??= (async () => {
      // A read that fails is retried by the next event; held output that cannot be decrypted (another process's key) is
      // lost, not released.
      const sources = [this.#binding.sourceInstanceId, this.#binding.controlPlaneSourceInstanceId];
      for (const sourceInstanceId of sources) {
        const [last] = await this.#db.select({ sourceSeq: heartbeatRunEvents.sourceSeq }).from(heartbeatRunEvents)
          .where(and(eq(heartbeatRunEvents.runId, this.#binding.runId), eq(heartbeatRunEvents.sourceInstanceId, sourceInstanceId)))
          .orderBy(desc(heartbeatRunEvents.sourceSeq)).limit(1);
        if (last?.sourceSeq) this.#restoredThrough.set(sourceInstanceId, Number(last.sourceSeq));
      }
      const [row] = await this.#db.select({ held: sql<unknown>`${heartbeatRunEvents.payload} -> ${HELD_OUTPUT_KEY}` })
        .from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, this.#binding.runId), inArray(heartbeatRunEvents.sourceInstanceId, sources)))
        .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
      if (!row?.held || typeof row.held !== "object") return;
      let state: string;
      try {
        state = createLocalEncryptedCipher("read").decrypt(row.held as StoredSecretVersionMaterial);
      } catch (error) {
        logger.warn({ runId: this.#binding.runId, err: error instanceof Error ? error.message : String(error) },
          "native held output could not be decrypted (another secrets master key?); the held text is lost, not released");
        return;
      }
      this.#identityRedactor.restoreHeldState(state);
    })().then(() => { this.#heldRestored = true; }, (error: unknown) => { this.#heldRestore = null; throw error; });
    return this.#heldRestore;
  }

  /** The stored event of a source event that was stored before this port, if this is one, and its source digest. */
  async #storedBeforeRestore(event: PrpEvent): Promise<{ event: PrpEvent; digest: string | null } | null> {
    const through = this.#restoredThrough.get(event.sourceInstanceId);
    if (through === undefined || event.sourceSeq > through) return null;
    const [row] = await this.#db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, this.#binding.runId), eq(heartbeatRunEvents.sourceInstanceId, event.sourceInstanceId),
        eq(heartbeatRunEvents.sourceEventId, event.sourceEventId)))
      .limit(1);
    const payload = row?.payload as { prpEvent?: unknown; [SOURCE_DIGEST_KEY]?: unknown } | null;
    const parsed = payload?.prpEvent ? validatePrpEvent(payload.prpEvent) : null;
    if (!parsed?.ok) return null;
    return { event: parsed.event, digest: typeof payload?.[SOURCE_DIGEST_KEY] === "string" ? payload[SOURCE_DIGEST_KEY] : null };
  }

  /** A keyed hash of an event as the runner sent it (the instance's secret key), or null when no key can be read. */
  #sourceDigest(originalSha: string): string | null {
    try {
      this.#digestKey ??= deriveLocalEncryptedInstanceSecret("native-source-digest");
    } catch {
      return null;
    }
    return createHmac("sha256", this.#digestKey).update(originalSha).digest("hex");
  }

  async replayEvents(input: ReplayControlPlaneEventsInput) {
    if (
      input.runId !== this.#binding.runId
      || ![this.#binding.sourceInstanceId, this.#binding.controlPlaneSourceInstanceId].includes(input.sourceInstanceId)
    ) {
      throw new Error("native_replay_binding_mismatch");
    }
    if (this.#streamingEventsPending > 0) await this.#flushStreamingEvents();
    const rows = await this.#db
      .select({ payload: heartbeatRunEvents.payload, sourceSeq: heartbeatRunEvents.sourceSeq })
      .from(heartbeatRunEvents)
      .where(and(
        eq(heartbeatRunEvents.runId, this.#binding.runId),
        eq(heartbeatRunEvents.sourceInstanceId, input.sourceInstanceId),
        gt(heartbeatRunEvents.sourceSeq, input.afterSourceSeq),
      ))
      .orderBy(asc(heartbeatRunEvents.sourceSeq))
      .limit(Math.max(1, Math.min(input.limit, 1_000)));
    const events = rows.flatMap((row) => {
      const candidate = row.payload?.prpEvent;
      const parsed = validatePrpEvent(candidate);
      return parsed.ok ? [parsed.event] : [];
    });
    let cursor = input.afterSourceSeq;
    for (const event of events) {
      if (event.sourceSeq === cursor + 1) cursor += 1;
      else if (event.sourceSeq > cursor + 1) break;
    }
    return { events, highestContiguousSourceSeq: cursor };
  }

  /**
   * Proves from durable rows, across every runner instance, that this run has
   * no provider event, source-sequenced runner event, tool invocation, or
   * accepted result. Any such row, or a read failure, denies the proof.
   */
  async provesNoRunProviderWork(options: { signal: AbortSignal }): Promise<boolean> {
    options.signal.throwIfAborted();
    if (this.#streamingEventsPending > 0) await this.#flushStreamingEvents();
    const { companyId, runId } = this.#binding;
    const providerEvents = sql.join([...NATIVE_PROVIDER_DURABLE_EVENT_TYPES].map(value => sql`${value}`), sql`, `);
    const result = await this.#db.execute(sql`select
      exists (select 1 from ${heartbeatRunEvents} event where event.company_id = ${companyId} and event.run_id = ${runId}
        and (event.source_event_id is not null or event.source_instance_id is not null
          or event.event_type in (${providerEvents})
          or event.event_type ~ '^(turn|item|tool|semantic_tool|run[.]result)[.]')) as "providerEvent",
      exists (select 1 from ${toolInvocations} invocation where invocation.company_id = ${companyId}
        and invocation.run_id = ${runId}) as "toolInvocation",
      exists (select 1 from ${nativeRunResults} result where result.company_id = ${companyId}
        and result.run_id = ${runId}) as "acceptedResult",
      exists (select 1 from ${nativeRunFinalizations} coordinator where coordinator.run_id = ${runId}
        and coordinator.result_id is not null) as "finalizedResult"`);
    options.signal.throwIfAborted();
    const rows = (Array.isArray(result) ? result : (result as { rows?: unknown[] }).rows ?? []) as Array<Record<string, unknown>>;
    const row = rows[0];
    if (!row) return false;
    return row.providerEvent === false && row.toolInvocation === false
      && row.acceptedResult === false && row.finalizedResult === false;
  }

  async completeRun(value: NativeRunResult | CompleteControlPlaneRunInput, options?: { signal: AbortSignal }): Promise<void> {
    this.#assertActive(options);
    if (this.#streamingEventsPending > 0) await this.#flushStreamingEvents();
    if (this.#deferredEventObservers.size > 0 || this.#deferredObserverFailure) await this.#settleDeferredObservers(options);
    if (this.#pendingEventPersistenceCount > 0) await this.flushEventPersistenceObservers(options);
    value = redactRunnerApiPayloads(this.#identityRedactor.redact(value, undefined, protectedResultExemptions(["result"], (value as { result?: unknown }).result)));
    if (!isCompleteInput(value)) throw new Error("native_structured_result_required");
    // Capture compatibility diagnostics before canonical validation removes
    // legacy/non-actionable attention payloads. They are operator evidence,
    // not part of the authoritative semantic result.
    assertNoRetiredCaseHandoffResult(value.result);
    const normalizationDiagnostics = normalizePrpResultSignals(value.result);
    const validated = validatePrpStructuredRunResult(value.result);
    if (!validated.ok) throw new Error(`native_result_schema_invalid:${validated.issues[0]?.message ?? "unknown"}`);
    assertTerminal(value.terminal);
    if (validated.result.reportedWorkDisposition !== value.terminal.reportedWorkDisposition) {
      throw new Error("native_result_terminal_disposition_mismatch");
    }
    const canonical = {
      binding: this.#binding,
      result: validated.result,
      terminal: value.terminal,
      turnId: value.turnId ?? null,
    };
    const canonicalSha256 = nativeSha256(canonical);
    const serverFingerprint = nativeSha256({
      runId: this.#binding.runId,
      completionContractSha256: this.#binding.completionContractSha256,
      canonicalSha256,
    });

    const insertedResult = await this.#db.transaction(async (tx) => {
      // Status commit and snapshot publication lock coordinator → issue → run.
      // A replay must follow that order too: holding the issue while waiting
      // for the coordinator deadlocks a status commit's issue UPDATE lock.
      const recovery = this.#nativeRecovery;
      // Across processes a local owner's result is fenced as a remote one's is.
      const localOwner = !recovery && crossProcessWorkEnabled() ? this.#resultOwner : undefined;
      const fenceOwner = recovery?.owner ?? localOwner;
      const owner = fenceOwner ? await lockNativeRunnerCheckpointOwner(tx, fenceOwner) : null;
      // Result insertion checks the task FK. Keep its parent lock before run.
      await tx.select({ id: issues.id }).from(issues)
        .where(and(eq(issues.id, this.#binding.issueId), eq(issues.companyId, this.#binding.companyId)))
        .for("key share");
      const run = await tx.select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, this.#binding.runId)).for("update").limit(1)
        .then((rows) => rows[0] ?? null);
      this.#assertActive(options);
      if (!run || !this.#matchesPersistedBinding(run)) {
        throw new Error("native_result_binding_mismatch");
      }
      // Across processes another server can cancel the run while this owner is
      // suspended. Under the run lock, a cancelled run accepts no late result.
      if (crossProcessWorkEnabled() && run.status === "cancelled") throw new Error("native_result_run_cancelled");
      // Fork: nor does a run that the watchdog stops as stalled, in any mode: its executor can still have a result under way.
      const stalled = stalledRunRefusesResult(run);
      if (stalled) throw new Error(`native_result_${stalled === "cancelled" ? "run_cancelled" : "stop_pending"}`);
      if (recovery && owner) {
        const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
        await validateNativeRunnerCheckpointOwner(tx, recovery.owner, { ...owner, now: clock.now }, false);
      }
      if (localOwner) {
        // Every lock is held: the database clock decides the lease here. A lapsed
        // lease nobody touched is taken back, as the owner's renewal would.
        if (!await holdControllerInstanceForLeaseWrite(tx, localOwner.bootId)) throw new Error("native_session_lease_lost");
        const [held] = await tx.update(nativeRunFinalizations).set({ leaseExpiresAt: sql`case when ${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp()
            then ${nativeRunFinalizations.leaseExpiresAt}
            else clock_timestamp() + (${NATIVE_SESSION_EXECUTION_LEASE_TTL_MS} * interval '1 millisecond') end` })
          .where(and(eq(nativeRunFinalizations.runId, localOwner.authorityRunId), eq(nativeRunFinalizations.companyId, localOwner.companyId),
            eq(nativeRunFinalizations.controllerBootId, localOwner.bootId), eq(nativeRunFinalizations.controllerGeneration, localOwner.generation),
            eq(nativeRunFinalizations.leaseOwner, localOwner.leaseOwner),
            nativeExecutionLeaseHeldCondition({ remote: false, controllerGeneration: localOwner.generation })))
          .returning({ runId: nativeRunFinalizations.runId });
        if (!held) throw new Error("native_session_lease_lost");
      }

      const callerConditions = [eq(nativeRunResults.serverFingerprint, serverFingerprint)];
      if (value.callerResultId) callerConditions.push(eq(nativeRunResults.callerResultId, value.callerResultId));
      if (value.callerDedupeKey) callerConditions.push(eq(nativeRunResults.callerDedupeKey, value.callerDedupeKey));
      const existing = await tx.select().from(nativeRunResults)
        .where(and(eq(nativeRunResults.runId, this.#binding.runId), or(...callerConditions)))
        .limit(1).then((rows) => rows[0] ?? null);
      if (existing) {
        this.#assertActive(options);
        if (existing.canonicalSha256 !== canonicalSha256) throw new Error("structured_result_replay_conflict");
        return false;
      }
      if (owner?.resultId) throw new Error("structured_result_replay_conflict");
      // A Stop recorded for the run wins over a result that has not committed yet.
      const stop = record(record(run.resultJson).nativeCancellation);
      if (crossProcessWorkEnabled() && stop.scope === "run" && stop.dispatchState === "pending") {
        throw new Error("native_result_stop_pending");
      }
      const acceptedOutcome = value.terminal.runTerminalState === "failed" && value.terminal.reportedWorkDisposition === "done"
        ? deriveNativeAcceptedOutcome({ terminal: value.terminal,
          ...await readPersistedNativeFailureEvidence(tx as unknown as Db, run, value.turnId ?? null, value.terminal) })
        : null;
      const effectiveTerminal = applyNativeAcceptedOutcome(acceptedOutcome, value.terminal);
      const resultJson = {
        result: validated.result,
        terminal: value.terminal,
        ...(acceptedOutcome ? { [NATIVE_ACCEPTED_OUTCOME_KEY]: acceptedOutcome } : {}),
        normalizationDiagnostics: {
          ignoredAttentionRequests: normalizationDiagnostics.ignoredAttentionRequests,
        },
      } as unknown as Record<string, unknown>;
      await notifyNativeResultCommit(tx, this.#binding);
      await notifyNativeWorkspaceFinalization(tx, this.#binding);
      const inserted = await tx.insert(nativeRunResults).values({
        companyId: this.#binding.companyId,
        issueId: this.#binding.issueId,
        runId: this.#binding.runId,
        turnId: value.turnId ?? null,
        completionContractId: this.#binding.completionContractId,
        callerResultId: value.callerResultId ?? null,
        callerDedupeKey: value.callerDedupeKey ?? null,
        serverFingerprint,
        schemaStatus: "accepted",
        resultJson,
        canonicalSha256,
      }).returning().then((rows) => rows[0]);
      if (!inserted) throw new Error("native_result_not_persisted");
      await tx.insert(nativeRunFinalizations).values({
        runId: this.#binding.runId,
        companyId: this.#binding.companyId,
        issueId: this.#binding.issueId,
        phase: "workspace_finalizing",
        resultId: inserted.id,
      }).onConflictDoUpdate({
        target: nativeRunFinalizations.runId,
        set: {
          phase: "workspace_finalizing",
          resultId: inserted.id,
          recoveryState: null,
          recoveryRequestId: null,
          failureCode: null,
          failureDetail: null,
          nextAttemptAt: null,
          updatedAt: new Date(),
        },
      });
      await tx.update(heartbeatRuns).set({
        nativePhase: "workspace_finalizing",
        nativePhaseUpdatedAt: new Date(),
        resultJson: {
          ...record(run.resultJson),
          // Publish the accepted contract with its durable receipt. Recovery
          // may settle this run without the original adapter ever returning.
          nativeTerminal: value.terminal,
          prpTurnTerminalState: effectiveTerminal.turnTerminalState,
          prpRunTerminalState: effectiveTerminal.runTerminalState,
          prpReportedWorkDisposition: value.terminal.reportedWorkDisposition,
        },
        updatedAt: new Date(),
      }).where(eq(heartbeatRuns.id, this.#binding.runId));
      this.#assertActive(options);
      return true;
    });
    if (insertedResult) crashPoint("native.result.after_accept_before_finalize");
    if (insertedResult) { try { await this.#onResultCommitted?.(); } catch {} }
  }
}
