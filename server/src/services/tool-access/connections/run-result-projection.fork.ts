import { canonicalNativeJson } from "../../native-runtime/canonical.js";
import runResultKeptKeys from "./run-result-kept-keys.json" with { type: "json" };
import { hashedText, isRecord, record } from "./content-cleaning.js";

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
