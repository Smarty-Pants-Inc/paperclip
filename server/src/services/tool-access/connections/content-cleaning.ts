import { createHash } from "node:crypto";
import { canonicalNativeJson, nativeSha256 } from "../../native-runtime/canonical.js";

export const RESULT_TEXT_KEYS = ["summary", "result", "message", "text", "output", "content", "body"];

export function withoutActionResults(value: unknown, actionRequestIds: ReadonlySet<string>): { value: unknown; changed: boolean } {
  let changed = false;
  const walk = (node: unknown): unknown => {
    if (Array.isArray(node)) return node.map(walk);
    if (!node || typeof node !== "object") return node;
    const record = node as Record<string, unknown>;
    const next: Record<string, unknown> = {};
    for (const [key, entry] of Object.entries(record)) next[key] = walk(entry);
    if (typeof record.actionRequestId === "string" && actionRequestIds.has(record.actionRequestId)
      && typeof record.resultSummary === "string" && record.resultSummary !== "") {
      next.resultSummary = "";
      changed = true;
    }
    return next;
  };
  const result = walk(value);
  return { value: changed ? result : value, changed };
}

export function withoutResultText(value: Record<string, unknown> | null): { value: Record<string, unknown> | null; changed: boolean } {
  if (!value || typeof value !== "object") return { value, changed: false };
  let changed = false;
  const walk = (node: unknown, topLevel: boolean): unknown => {
    if (Array.isArray(node)) return node.map((entry) => walk(entry, false));
    if (!node || typeof node !== "object") return node;
    if ((node as Record<string, unknown>).schema === "paperclip.run_result.v1") return node;
    const next: Record<string, unknown> = {};
    for (const [key, entry] of Object.entries(node as Record<string, unknown>)) {
      if (RESULT_TEXT_KEYS.includes(key) && typeof entry === "string") {
        if (entry !== "") changed = true;
        if (!topLevel) next[key] = "";
        else if (entry === "") next[key] = entry;
        continue;
      }
      next[key] = walk(entry, false);
    }
    return next;
  };
  const next = walk(value, true) as Record<string, unknown>;
  return { value: changed ? next : value, changed };
}

/**
 * Top-level `heartbeat_runs.result_json` keys that a connection-data deletion keeps on a settled run.
 * Every other key is removed, so an answer key (finalResponse and nextAction today, and any key added later) goes
 * without a change here. Kept values have already had their text cleared by withoutResultText and withoutRunAnswers.
 * Each key holds a status, a code, an id, accounting, a time, or control state that later work reads.
 */
export const RUN_RESULT_KEPT_KEYS: ReadonlySet<string> = new Set([
  // The answer envelope with its text replaced, and terminal state: continuation and status reads need the shape.
  "nativeResult", "acceptedResult", "semanticResult", "nativeTerminal", "terminal", "acceptedOutcome",
  "prpRunTerminalState", "prpTurnTerminalState", "prpReportedWorkDisposition", "finalResponseRecorded", "finalResponseDisposition",
  "finalizationPhase", "finalizationReasonCode", "finalizationFailureCount",
  // Publication receipts (ids, hashes, state): without them the reply would be published again.
  "presentationDecision", "responsePublication", "nativeCommittedChatResponse",
  // Failure codes and code-only failure records; free failure text is removed, as the error column is.
  "failureCode", "originalFailureCode", "errorFamily", "failureCause", "stopReason", "admissionBlockReason", "recoveryClassification",
  "nativeTurnPromptRefusalCause", "providerFailure", "providerFailureAfterAcceptedResult", "recoveredExecutionFailure", "nativePreDispatchFailure",
  "connectionFailure", "repoUrl", "projectAccessDenied", "configurationIncomplete", "modelSelection", "interactionDeliveryDenied",
  "processLossDiagnostic", "unmanagedBackgroundTask", "workspaceValidation", "workspaceRestoreFailure", "workspaceRestoreDiagnostic",
  // Usage and accounting.
  "usage", "modelUsage", "costUsd", "cost_usd", "total_cost_usd", "billingType", "billing_type", "apiResponseCaptureBytes", "imageToolReceipts",
  // Timeouts and retry times.
  "effectiveTimeoutMs", "effectiveTimeoutSec", "timeoutConfigured", "timeoutFired", "timeoutSource", "adapterExecutionTimeout",
  "retryNotBefore", "transientRetryNotBefore", "providerQuotaRetryNotBefore", "providerLimitWait", "nextAttemptAt", "retryAt",
  "startupPreparationSettledAt", "preDispatchCancellationSettledAt", "freshContinuationSupersededAt",
  // Stops, holds and cancellations, with actor and record ids: they keep a person's stop from being undone.
  "cancellation", "startupCancellation", "nativeCancellation", "executionCancellation", "personStop", "personStopHeld", "personStopReadmitted",
  "pauseStop", "pauseTurnStop", "operatorInterrupted", "interruptionSource", "interruptedByActorType", "interruptedByActorId", "interruptedIssueId",
  "cancelledByActorType", "cancelledByActorId", "cancelledByUserId", "cancelledByIssueStatus", "cancelledIssueId", "cancelledInteractionId",
  "cancelledInteractionIds", "cancelledWakeRequestIds", "withdrawnByActorType", "withdrawnByActorId", "withdrawnInteractionId",
  "reassignmentStopRequested", "reassignmentStopConfirmed", "terminalizationStopConfirmed", "caseHandoffId", "caseHandoffYieldStop",
  "caseHandoffExecutionReleased", "budgetAdmissionStop", "issueMutationStopId", "treeHoldSuppression", "treeHoldResume", "heldNativeConfigurationEnd",
  "goalRolloverRequired", "conversationReset", "firstTurnDispatchCommitted", "externalChatContinuation",
  // Recovery and continuation state.
  "executionRecovery", "automaticRecovery", "executionWait", "preDispatchResponseWait", "workspaceRestoreRecovery", "workspaceExportRetry",
  "sourceResolvedWatchdogFold", "systemRecoveryAdoption", "configurationSupersession", "conversationContinuation", "continuationScheduling",
  "queuedCommentInterruptQueueId", "queuedSteeringAcknowledgements", "continuousReplies", "replacedProviderLeaseIds", "nativeStartupCleanup",
  "executionBeforeRestore", "remoteWorkspaceRestore", "workspaceRestorePath", "externalWorkspaceInspection", "environmentProvider",
  "claudeCodeEngine", "savedPlanRevisionId", "instructionSave",
  // Committed tool receipts, reduced to RECEIPT_KEPT_FIELDS: owed-question, publication-proof and monitor reads need them.
  "semanticToolReceipts",
]);

/**
 * Fields of a semantic tool receipt (at any depth) that a deletion keeps: the operation, its disposition, ids, sizes and
 * hashes. Settled-run reads use exactly these: a progress post's commentId (an owed question stays owed), a document's
 * id and revision and a file's attachment, size and hash (publication proof), and a monitor's task, status and time.
 * The tool's arguments and results otherwise go. A filename is the attachment's own name, which the deletion keeps.
 */
export const RECEIPT_KEPT_FIELDS: ReadonlySet<string> = new Set([
  "operationId", "input", "result", "disposition", "status", "commandId", "source", "entityRefs", "id",
  "commentId", "sourceCommentId", "document", "latestRevisionId", "attachmentId", "prepared", "filename", "byteSize", "sha256",
  "uploadId", "workSessionId", "taskId", "monitor", "nextCheckAt", "interaction", "sourceRunId",
]);

function receiptMetadata(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(receiptMetadata);
  if (!isRecord(value)) return value;
  return Object.fromEntries(Object.entries(value).filter(([key]) => RECEIPT_KEPT_FIELDS.has(key))
    .map(([key, entry]) => [key, receiptMetadata(entry)]));
}

/** Kept keys whose value still holds text: each is reduced to its non-text fields. */
const KEPT_KEY_CLEANERS: Readonly<Record<string, (value: unknown) => unknown>> = {
  semanticToolReceipts: (receipts) => isRecord(receipts)
    ? Object.fromEntries(Object.entries(receipts).map(([key, receipt]) => [key, receiptMetadata(receipt)]))
    : receipts,
  // The repaired run's former error column: keep its schema, code and time, not its text.
  recoveredExecutionFailure: (failure) => isRecord(failure)
    ? Object.fromEntries(Object.entries(failure).filter(([key]) => key !== "error"))
    : failure,
};

/** Keeps only RUN_RESULT_KEPT_KEYS at the top level of a run's result_json, with KEPT_KEY_CLEANERS applied. */
export function withOnlyKeptRunKeys(value: Record<string, unknown> | null): { value: Record<string, unknown> | null; changed: boolean } {
  if (!isRecord(value)) return { value, changed: false };
  const kept = Object.fromEntries(Object.entries(value).filter(([key]) => RUN_RESULT_KEPT_KEYS.has(key))
    .map(([key, entry]) => [key, KEPT_KEY_CLEANERS[key]?.(entry) ?? entry]));
  const changed = canonicalNativeJson(kept) !== canonicalNativeJson(value);
  return { value: changed ? kept : value, changed };
}

const STRUCTURAL_KEYS = new Set(["schema", "kind", "status", "type", "outcome", "state", "version", "code", "id", "reportedWorkDisposition"]);
const TERMINAL_SCHEMA = "paperclip.prp.terminal.v1";
export const DELETED_TEXT = "Removed because the connection data was deleted.";
export const CHECKPOINT_CONTENT_DELETED_MARKER = "contentDeletedAt";
const RUN_RESULT_SCHEMA = "paperclip.run_result.v1";
const HASHED_FINGERPRINT = /^sha256:[a-f0-9]{64}$/;
const RUN_RESULT_KEPT_PATHS = new Set([
  "schema",
  "reportedWorkDisposition",
  "completionClaim.contractRevision",
  "completionClaim.criteria.status",
  "verification.status",
  "verification.reasonCode",
  "blocker.owner.kind",
  "blocker.scope",
  "attentionRequests.ownerClass",
  "continuation.kind",
]);
const RUN_RESULT_HASHED_PATHS = new Set([
  "completionClaim.criteria.criterionId",
  "attentionRequests.targetAgentId",
  "continuation.idempotencyKey",
  "continuation.handoffId",
]);

function isRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function hashedText(value: string): string {
  return HASHED_FINGERPRINT.test(value) ? value : `sha256:${createHash("sha256").update(value, "utf8").digest("hex")}`;
}

function deletedText(value: string): string {
  return value === "" ? value : DELETED_TEXT;
}

function withoutRunResultText(value: unknown, path = ""): unknown {
  if (typeof value === "string") {
    if (RUN_RESULT_KEPT_PATHS.has(path)) return value;
    if (RUN_RESULT_HASHED_PATHS.has(path)) return hashedText(value);
    return deletedText(value);
  }
  if (Array.isArray(value)) return value.map((entry) => withoutRunResultText(entry, path));
  if (isRecord(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, withoutRunResultText(entry, path ? `${path}.${key}` : key)]));
  }
  return value;
}

export function withoutAllText(value: unknown, key = ""): unknown {
  if (typeof value === "string") return /At$/.test(key) ? value : deletedText(value);
  if (Array.isArray(value)) return value.map((entry) => withoutAllText(entry, key));
  if (isRecord(value)) return Object.fromEntries(Object.entries(value).map(([entryKey, entry]) => [entryKey, withoutAllText(entry, entryKey)]));
  return value;
}

export function withoutFreeText(value: unknown, key = ""): unknown {
  if (typeof value === "string") return STRUCTURAL_KEYS.has(key) || /(Id|At)$/.test(key) ? value : deletedText(value);
  if (Array.isArray(value)) return value.map((entry) => withoutFreeText(entry, key));
  if (isRecord(value)) {
    if (value.schema === RUN_RESULT_SCHEMA) return withoutRunResultText(value);
    if (value.schema === TERMINAL_SCHEMA) return value;
    return Object.fromEntries(Object.entries(value).map(([entryKey, entry]) => [entryKey, withoutFreeText(entry, entryKey)]));
  }
  return value;
}

function hashedFingerprint(value: unknown): unknown {
  return typeof value === "string" ? hashedText(value) : value;
}

export function withoutRunAnswers(value: Record<string, unknown> | null): { value: Record<string, unknown> | null; changed: boolean } {
  if (!isRecord(value)) return { value, changed: false };
  const walk = (node: unknown): unknown => {
    if (Array.isArray(node)) return node.map(walk);
    if (!isRecord(node)) return node;
    if (node.schema === RUN_RESULT_SCHEMA) return withoutRunResultText(node);
    return Object.fromEntries(Object.entries(node).map(([key, entry]) => [key, walk(entry)]));
  };
  const next = walk(value) as Record<string, unknown>;
  const changed = canonicalNativeJson(next) !== canonicalNativeJson(value);
  return { value: changed ? next : value, changed };
}

export function withoutCheckpointAnswers(profile: Record<string, unknown> | null): { value: Record<string, unknown> | null; changed: boolean } {
  if (!isRecord(profile) || !isRecord(profile.sessionCheckpoint)) return { value: profile, changed: false };
  const checkpoint = profile.sessionCheckpoint;
  const nextCheckpoint = { ...(withoutRunAnswers(checkpoint).value as Record<string, unknown>) };
  if (isRecord(nextCheckpoint.semanticResult) && "fingerprint" in nextCheckpoint.semanticResult) {
    nextCheckpoint.semanticResult = { ...nextCheckpoint.semanticResult, fingerprint: hashedFingerprint(nextCheckpoint.semanticResult.fingerprint) };
  }
  if (Array.isArray(nextCheckpoint.terminalTurns)) {
    nextCheckpoint.terminalTurns = nextCheckpoint.terminalTurns.map((turn) => isRecord(turn) ? { ...turn, fingerprint: hashedFingerprint(turn.fingerprint) } : turn);
  }
  if (isRecord(nextCheckpoint.governedWait) && isRecord(nextCheckpoint.governedWait.sourceEvent)) {
    const sourceEvent = nextCheckpoint.governedWait.sourceEvent;
    nextCheckpoint.governedWait = { ...nextCheckpoint.governedWait, sourceEvent: { ...sourceEvent, payload: withoutAllText(sourceEvent.payload) } };
  }
  if (typeof nextCheckpoint[CHECKPOINT_CONTENT_DELETED_MARKER] !== "string") nextCheckpoint[CHECKPOINT_CONTENT_DELETED_MARKER] = new Date().toISOString();
  if (canonicalNativeJson(nextCheckpoint) === canonicalNativeJson(checkpoint)) return { value: profile, changed: false };
  const next: Record<string, unknown> = { ...profile, sessionCheckpoint: nextCheckpoint };
  const recovery = profile.nativeControllerRecovery;
  if (isRecord(recovery) && recovery.snapshotSha256 === nativeSha256(checkpoint)) {
    next.nativeControllerRecovery = { ...recovery, snapshotSha256: nativeSha256(nextCheckpoint) };
  }
  return { value: next, changed: true };
}

export function checkpointProfileForRun(contentDeletedAt: string | null | undefined, profile: Record<string, unknown>): Record<string, unknown> {
  if (!contentDeletedAt) return profile;
  return withoutCheckpointAnswers(profile).value ?? profile;
}
