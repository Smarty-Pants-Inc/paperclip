import { createHash } from "node:crypto";
import { canonicalNativeJson, nativeSha256 } from "../../native-runtime/canonical.js";
import runResultKeptKeys from "./run-result-kept-keys.json" with { type: "json" };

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
 * The names are in run-result-kept-keys.json, by group:
 * - answerEnvelopeAndTerminalState: The answer envelope with its text replaced, and terminal state: continuation and status reads need the shape.
 * - publicationReceipts: Publication receipts (ids, hashes, state): without them the reply would be published again.
 * - failureCodes: Failure codes and code-only failure records; free failure text is removed, as the error column is.
 * - usageAndAccounting: Usage and accounting.
 * - timeoutsAndRetryTimes: Timeouts and retry times.
 * - stopsHoldsAndCancellations: Stops, holds and cancellations, with actor and record ids: they keep a person's stop from being undone.
 * - recoveryAndContinuation: Recovery and continuation state.
 * - committedToolReceipts: Committed tool receipts, reduced to RECEIPT_PROJECTIONS, and their projection marker.
 */
export const RUN_RESULT_KEPT_KEYS: ReadonlySet<string> = new Set(Object.values(runResultKeptKeys).flat());

/** Marks a run whose semanticToolReceipts hold only the typed projection below; the stored-content count flags any other. */
export const RECEIPT_PROJECTION_KEY = "semanticToolReceiptsProjection";
export const RECEIPT_PROJECTION_VERSION = "v1";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const CODE = /^[a-z][a-z0-9_]{0,63}$/;
const SHA256_HEX = /^\s*[0-9a-f]{64}\s*$/i;
const ISO_TIME = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)$/;
const COMMAND_ID = /^[a-z][a-z-]{0,40}:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const ofPattern = (pattern: RegExp) => (value: unknown) => typeof value === "string" && pattern.test(value) ? value : undefined;
const uuid = ofPattern(UUID), code = ofPattern(CODE), sha256 = ofPattern(SHA256_HEX), isoTime = ofPattern(ISO_TIME), commandId = ofPattern(COMMAND_ID);
const byteSize = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
const uuids = (value: unknown) => Array.isArray(value) && value.every((entry) => uuid(entry) !== undefined) ? value : undefined;
// A deliverable's filename is the name of the attachment it proves, which the deletion keeps.
const filename = (value: unknown) => typeof value === "string" && value.length <= 255 && !/[\u0000-\u001f\u007f]/.test(value) ? value : undefined;

/** The fields that are present and pass their type check; undefined when none do. */
function typed(fields: Record<string, unknown>): Record<string, unknown> | undefined {
  const kept = Object.fromEntries(Object.entries(fields).filter(([, value]) => value !== undefined));
  return Object.keys(kept).length ? kept : undefined;
}

/**
 * Per operation, the receipt fields a settled run's readers use, each type-checked (ids, hashes, sizes, codes, times):
 * report_progress keeps its commentId (the question it answered stays owed), write_document its document id and
 * revision, the deliverable operations the publication proof hasCurrentPublicationReceipt checks, and set_task_monitor
 * its task, monitor status and time. Every other field, and every other operation's receipt, goes.
 */
const RECEIPT_PROJECTIONS: Readonly<Record<string, (input: Record<string, unknown>, result: Record<string, unknown>) => Record<string, unknown>>> = {
  report_progress: (_input, result) => ({ result: typed({ disposition: code(result.disposition), commentId: uuid(result.commentId) }) }),
  write_document: (_input, result) => ({ result: typed({ disposition: code(result.disposition),
    document: typed({ id: uuid(record(result.document).id), latestRevisionId: uuid(record(result.document).latestRevisionId) }) }) }),
  register_deliverable: (input, result) => ({
    input: typed({ filename: filename(input.filename), byteSize: byteSize(input.byteSize), sha256: sha256(input.sha256) }),
    result: typed({ disposition: code(result.disposition), commandId: commandId(result.commandId), attachmentId: uuid(result.attachmentId), entityRefs: uuids(result.entityRefs) }) }),
  publish_external_deliverable: (input, result) => ({
    input: typed({ uploadId: uuid(input.uploadId), workSessionId: uuid(input.workSessionId), filename: filename(input.filename),
      byteSize: byteSize(input.byteSize), sha256: sha256(input.sha256) }),
    result: typed({ disposition: code(result.disposition), commandId: commandId(result.commandId), source: code(result.source),
      attachmentId: uuid(result.attachmentId), entityRefs: uuids(result.entityRefs) }) }),
  reuse_chat_attachment: (input, result) => ({
    input: typed({ attachmentId: uuid(input.attachmentId), sourceCommentId: uuid(input.sourceCommentId) }),
    result: typed({ disposition: code(result.disposition), commandId: commandId(result.commandId), entityRefs: uuids(result.entityRefs),
      prepared: typed({ attachmentId: uuid(record(result.prepared).attachmentId), sha256: sha256(record(result.prepared).sha256),
        filename: filename(record(result.prepared).filename), byteSize: byteSize(record(result.prepared).byteSize) }),
      source: typed({ attachmentId: uuid(record(result.source).attachmentId), commentId: uuid(record(result.source).commentId),
        sha256: sha256(record(result.source).sha256) }) }) }),
  set_task_monitor: (_input, result) => ({ result: typed({ disposition: code(result.disposition), taskId: uuid(result.taskId),
    monitor: typed({ status: code(record(result.monitor).status), nextCheckAt: isoTime(record(result.monitor).nextCheckAt) }) }) }),
};

function record(value: unknown): Record<string, unknown> {
  return isRecord(value) ? value : {};
}

/** The key a projected receipt is stored under: the sha256 of its caller-chosen replay key. */
export function projectedReceiptKey(key: string): string {
  return hashedText(key);
}

/** Each receipt reduced to its operation's projection, under projectedReceiptKey (keys are caller-chosen replay keys). */
export function projectedReceipts(receipts: unknown): Record<string, unknown> {
  const projected: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(record(receipts))) {
    const receipt = record(value), project = typeof receipt.operationId === "string" ? RECEIPT_PROJECTIONS[receipt.operationId] : undefined;
    if (!project) continue;
    const fields = project(record(receipt.input), record(receipt.result));
    projected[projectedReceiptKey(key)] = { operationId: receipt.operationId, ...typed(fields) };
  }
  return projected;
}

/**
 * Keeps only RUN_RESULT_KEPT_KEYS at the top level of a run's result_json. semanticToolReceipts is replaced by its
 * projection and marked with RECEIPT_PROJECTION_KEY; recoveredExecutionFailure (the repaired run's former error column)
 * keeps its schema, code and time, not its text.
 */
export function withOnlyKeptRunKeys(value: Record<string, unknown> | null): { value: Record<string, unknown> | null; changed: boolean } {
  if (!isRecord(value)) return { value, changed: false };
  const kept: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(value)) {
    if (!RUN_RESULT_KEPT_KEYS.has(key) || key === RECEIPT_PROJECTION_KEY) continue;
    if (key === "semanticToolReceipts") {
      const receipts = projectedReceipts(entry);
      if (Object.keys(receipts).length) Object.assign(kept, { semanticToolReceipts: receipts, [RECEIPT_PROJECTION_KEY]: RECEIPT_PROJECTION_VERSION });
      continue;
    }
    kept[key] = key === "recoveredExecutionFailure" && isRecord(entry)
      ? Object.fromEntries(Object.entries(entry).filter(([field]) => field !== "error")) : entry;
  }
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

function deletedText(value: string, replacement = DELETED_TEXT): string {
  return value === "" ? value : replacement;
}

function withoutRunResultText(value: unknown, path = "", replacement = DELETED_TEXT): unknown {
  if (typeof value === "string") {
    if (RUN_RESULT_KEPT_PATHS.has(path)) return value;
    if (RUN_RESULT_HASHED_PATHS.has(path)) return hashedText(value);
    return deletedText(value, replacement);
  }
  if (Array.isArray(value)) return value.map((entry) => withoutRunResultText(entry, path, replacement));
  if (isRecord(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, withoutRunResultText(entry, path ? `${path}.${key}` : key, replacement)]));
  }
  return value;
}

export function withoutAllText(value: unknown, key = ""): unknown {
  if (typeof value === "string") return /At$/.test(key) ? value : deletedText(value);
  if (Array.isArray(value)) return value.map((entry) => withoutAllText(entry, key));
  if (isRecord(value)) return Object.fromEntries(Object.entries(value).map(([entryKey, entry]) => [entryKey, withoutAllText(entry, entryKey)]));
  return value;
}

/** The text replaces every free-text string; it names why (the default is a connection's deleted data). */
export function withoutFreeText(value: unknown, key = "", replacement = DELETED_TEXT): unknown {
  if (typeof value === "string") return STRUCTURAL_KEYS.has(key) || /(Id|At)$/.test(key) ? value : deletedText(value, replacement);
  if (Array.isArray(value)) return value.map((entry) => withoutFreeText(entry, key, replacement));
  if (isRecord(value)) {
    if (value.schema === RUN_RESULT_SCHEMA) return withoutRunResultText(value, "", replacement);
    if (value.schema === TERMINAL_SCHEMA) return value;
    return Object.fromEntries(Object.entries(value).map(([entryKey, entry]) => [entryKey, withoutFreeText(entry, entryKey, replacement)]));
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
