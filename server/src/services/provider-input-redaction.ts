import { and, eq, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { isSecretProviderClientError } from "../secrets/types.js";
import { logActivity, type ActivityPublication } from "./activity-log.js";
import { redactionForms, redactRegisteredSecretValues, registeredSecretEdges, registeredSecretValuesForRuns } from "./run-secret-redaction.js";

/**
 * Ours: the masker for a person's input on its way to a provider: a wake's own comments, the messages a run's first turn
 * takes, a goal-comment steer and a question's answers. It masks, as one set and longest first, every value registered for the issue's runs and for the
 * live run, in BOTH registries (paperclipSecretRedactions, and paperclipOutputSecretRedactions: a run's resolved
 * environment secrets). It throws when that cannot be done: no run and no issue, a malformed registry (read strictly, never
 * as empty) or a failed decryption. Callers then send nothing and keep the input on its normal queued path, or fail the
 * preparation of a wake rather than send an unmasked copy.
 */
export async function providerInputRedactor(db: Db, input: {
  companyId: string;
  /** The live run the text goes to, when known. */
  runId?: string | null;
  /** The run's issue, when known; otherwise read from the run. */
  issueId?: string | null;
  /** Values a caller already read for the same scope (the task context's issue prefetch): masked in the same one pass. */
  extraValues?: readonly string[];
  providerExcerpts?: ProviderExcerpts;
}): Promise<(<T>(value: T) => T) & { values: string[]; at(root: string): <T>(value: T) => T }> {
  // Every read uses this one connection: a caller inside a transaction passes it, so no second pool connection waits
  // on the locks it holds.
  const executor = db;
  let issueId = input.issueId ?? null;
  // A bound task reader already knows the issue. Do not fetch its full launch snapshot on each page.
  if (input.runId && !issueId) {
    const [run] = await executor.select({ contextSnapshot: heartbeatRuns.contextSnapshot, nativeIssueId: heartbeatRuns.nativeIssueId,
      issueId: heartbeatRuns.issueId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
    // A run that is not (or no longer) there leaves the issue's runs; with no issue either, nothing can be masked.
    if (!run && !issueId) throw new Error("provider_input_run_unavailable");
    const context = (run?.contextSnapshot ?? {}) as Record<string, unknown>;
    issueId ??= typeof context.issueId === "string" ? context.issueId
      : typeof context.taskId === "string" ? context.taskId : run?.nativeIssueId ?? run?.issueId ?? null;
  }
  if (!input.runId && !issueId) throw new Error("provider_input_scope_unavailable");
  // The issue's runs (as the issue redaction reads them, run-secret-redaction.ts valuesForIssue, plus runs that name the
  // issue only as their native issue or task), and the live run.
  const issueRuns = issueId ? await executor.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId),
    or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId),
      sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`, sql`${heartbeatRuns.contextSnapshot} ->> 'taskId' = ${issueId}`,
      sql`${heartbeatRuns.contextSnapshot} -> 'paperclipIssue' ->> 'id' = ${issueId}`),
  )) : [];
  const byRun = await registeredSecretValuesForRuns(db, input.companyId,
    [...(input.runId ? [input.runId] : []), ...issueRuns.map(row => row.id)]).catch((error: unknown) => {
      // Setup records the thrown message and stack. Never carry the local key diagnostic or its cause there.
      if (isSecretProviderClientError(error)) throw new Error(PROVIDER_INPUT_UNMASKABLE);
      throw error;
    });
  const values = [...new Set([...[...byRun.values()].flat(), ...(input.extraValues ?? []).filter(value => typeof value === "string" && value)])]
    .sort((left, right) => right.length - left.length);
  // Nothing registered: nothing to mask (the text is returned as it is).
  if (values.length === 0) {
    return Object.assign(<T>(value: T): T => value, { values,
      at: (_root: string) => <T>(value: T): T => value });
  }
  const makeMask = (root?: string) => Object.assign(
    <T>(value: T): T => maskProviderText(value, values, input.providerExcerpts, undefined, false,
      root === undefined ? undefined : safePathSegment(root, values)),
    { values },
  );
  // `.at(root)` labels the refused field path with the context key the caller is masking.
  return Object.assign(makeMask(), { at: (root: string) => makeMask(root) });
}

type SourceRange = { start: number; end: number };

function renderMaskedRanges(source: string, ranges: SourceRange[]) {
  if (!ranges.length) return source;
  let result = "", cursor = 0;
  for (const { start, end } of ranges.sort((a, b) => a.start - b.start)) {
    if (start >= cursor) result += source.slice(cursor, start) + REDACTED_EVENT_VALUE;
    cursor = Math.max(cursor, end);
  }
  return result + source.slice(cursor);
}

// A partial match at an edge must not remove the end of a complete credential before it can
// be recognized. Find both on the unchanged text, including overlaps between complete forms.
function maskRegisteredProviderText(source: string, values: string[]) {
  if (!source) return source;
  const forms = redactionForms(values);
  const { head, tail } = registeredSecretEdges(source, forms);
  if (head >= tail) return REDACTED_EVENT_VALUE;
  const ranges: SourceRange[] = [];
  if (head) ranges.push({ start: 0, end: head });
  if (tail < source.length) ranges.push({ start: tail, end: source.length });
  for (const form of forms) {
    if (!form) continue;
    for (let start = source.indexOf(form); start >= 0; start = source.indexOf(form, start + 1)) {
      ranges.push({ start, end: start + form.length });
    }
  }
  return renderMaskedRanges(source, ranges);
}

// Each detector substitutes a marker for a source range. Keep an intervening literal only if it
// has the same position scanning from both ends. An ambiguous match (including a literal marker
// in the input) cannot prove a gap is safe, but does not erase other, independently located gaps.
function maskedSourceRanges(source: string, output: string) {
  const parts = output.split(REDACTED_EVENT_VALUE);
  const prefix = parts[0]!, suffix = parts.at(-1)!;
  const all = [{ start: 0, end: source.length }];
  if (parts.length < 2 || !source.startsWith(prefix) || !source.endsWith(suffix)) return all;
  const end = source.length - suffix.length;
  const latest: number[] = [];
  let right = end;
  for (let i = parts.length - 2; i > 0; i--) {
    const gap = parts[i]!;
    right = source.lastIndexOf(gap, right - gap.length);
    if (right < prefix.length) return all;
    latest[i] = right;
  }
  const ranges: typeof all = [];
  let start = prefix.length, left = start;
  for (let i = 1; i < parts.length - 1; i++) {
    const gap = parts[i]!;
    const at = source.indexOf(gap, left);
    if (at < 0 || at > latest[i]!) return all;
    left = at + gap.length;
    if (at !== latest[i] || !gap) continue;
    ranges.push({ start, end: at });
    start = left;
  }
  if (left > end) return all;
  ranges.push({ start, end });
  return ranges;
}

/** Both detectors must see the original. A marker inside a URL password can otherwise hide its remaining bytes
 * from the shape detector; masking the password first can likewise break a longer registered match. */
export function maskProviderCredentials(source: string, mask: (text: string) => string, redact: (text: string) => string) {
  const registered = mask(source);
  const shaped = redact(source);
  if (registered === source) return shaped;
  if (shaped === source || registered === shaped) return registered;
  const combined = mask(shaped);
  if (combined === redact(registered)) return combined;

  return renderMaskedRanges(source, [...maskedSourceRanges(source, registered), ...maskedSourceRanges(source, shaped)]);
}

/** The budget is in UTF-16 units. Never send half a character to the JSONB writer. */
export function providerTextPrefix(text: string, limit: number) {
  if (text.length <= limit) return text;
  return text.slice(0, /[\uD800-\uDBFF]/.test(text.charAt(limit - 1)) ? limit - 1 : limit);
}

type ProviderMask = <T>(value: T) => T;
type FieldProjection = (mask: ProviderMask) => string | null | boolean;
// Scoped to one preparation. Sources live only in this side table, never on a wake, context or record.
export type ProviderExcerpts = WeakMap<object, Map<string, FieldProjection>>;
export type ProviderExcerptInput = {
  maskForProvider?: (text: string) => string;
  providerExcerpts?: ProviderExcerpts;
};

export function bindProviderField(sources: ProviderExcerpts | undefined, target: object, key: string, project: FieldProjection) {
  if (!sources) return;
  let fields = sources.get(target);
  if (!fields) sources.set(target, fields = new Map());
  fields.set(key, project);
}

/** A shorter first mask can fit even when the original did not. Always keep the source for the next projection. */
export function providerExcerpt(input: ProviderExcerptInput, source: string, limit: number) {
  const full = input.maskForProvider?.(source) ?? source;
  const truncated = full.length > limit;
  return {
    text: providerTextPrefix(full, limit), truncated,
    bind<T extends object>(target: T, key: keyof T & string) {
      bindProviderField(input.providerExcerpts, target, key, mask => providerTextPrefix(mask(source), limit));
      const flag = `${key}Truncated`;
      if (Object.hasOwn(target, flag)) bindProviderField(input.providerExcerpts, target, flag, mask => mask(source).length > limit);
    },
  };
}

/** Thrown when an identifier, which is never rewritten, holds a registered value: the input is not sent. */
export const PROVIDER_INPUT_ID_HOLDS_VALUE = "provider_input_id_holds_registered_value";

/** The refusal carries only the safe field path, never the registered value or input text. The message stays the
 * stable code so existing callers and persisted delivery codes keep matching; `fieldPath` is the new detail.
 * `commentId` names only the author's offending comment (never a server-generated id field). */
export class ProviderInputRefusalError extends Error {
  readonly code = PROVIDER_INPUT_ID_HOLDS_VALUE;
  readonly fieldPath: string;
  commentId?: string;
  constructor(fieldPath: string, commentId?: string) {
    super(PROVIDER_INPUT_ID_HOLDS_VALUE);
    this.name = "ProviderInputRefusalError";
    this.fieldPath = fieldPath;
    this.commentId = commentId;
  }
}

/** Whether an error is the masker's refusal for an id or key that holds a registered value. */
export function isProviderInputIdHoldsValueError(error: unknown): boolean {
  return error instanceof ProviderInputRefusalError
    || (error instanceof Error && error.message === PROVIDER_INPUT_ID_HOLDS_VALUE)
    || (typeof error === "object" && error !== null
      && (error as { code?: unknown }).code === PROVIDER_INPUT_ID_HOLDS_VALUE);
}

/** The safe field path carried by a genuine refusal, including through a wrapper's cause chain. */
export function providerInputRefusalFieldPath(error: unknown): string | null {
  let current: unknown = error;
  for (let depth = 0; depth < 5 && current && typeof current === "object"; depth++) {
    if (isProviderInputIdHoldsValueError(current)) {
      const candidate = current as { fieldPath?: unknown; cause?: unknown };
      if (typeof candidate.fieldPath === "string" && candidate.fieldPath.length > 0) return candidate.fieldPath;
    }
    current = (current as { cause?: unknown }).cause;
  }
  return null;
}

/** The offending comment bound to a genuine refusal, when its own content caused it. */
export function providerInputRefusalCommentId(error: unknown): string | null {
  let current: unknown = error;
  for (let depth = 0; depth < 5 && current && typeof current === "object"; depth++) {
    if (isProviderInputIdHoldsValueError(current)) {
      const candidate = current as { commentId?: unknown; cause?: unknown };
      if (typeof candidate.commentId === "string" && candidate.commentId.length > 0) return candidate.commentId;
    }
    current = (current as { cause?: unknown }).cause;
  }
  return null;
}

export type ProviderInputRefusalSource = "comment" | "server_generated" | "input";

/** Which source a refused field belongs to. A comment's own content can be edited by its author; a server-generated id
 * or receipt cannot. */
export function providerInputRefusalSource(fieldPath: string): ProviderInputRefusalSource {
  const path = fieldPath.trim();
  if (/(?:^|\.)comments\[\d+\]\.(?:metadata|presentation|sourceTrust|body|attachments|author)(?:[.\[]|$)/.test(path))
    return "comment";
  if (/(?:^|\.)(?:id|ids|identifier|.*Id|.*Ids)(?:\[\d+\])?$/.test(path)
      || /(?:^|\.)(?:kind|type|schema|status|mode|role|source|origin|priority|version|revision|sha256|digest|.*(?:Kind|Type|Status|Mode|Schema|Revision|Version|Sha256|Digest|At))(?:\[\d+\])?$/.test(path))
    return "server_generated";
  return "input";
}

/** Guidance a person can act on, by source. Never asks for Retry and never quotes a registered value. */
export function providerInputRefusalGuidance(fieldPath: string, source?: string | null) {
  const path = fieldPath.trim();
  const kind: ProviderInputRefusalSource = source === "comment" || source === "server_generated" || source === "input"
    ? source : providerInputRefusalSource(path);
  if (kind === "server_generated") {
    return {
      source: kind,
      short: `The field ${path} is a server-generated task value, so it cannot be edited in a message. A task admin must rotate or remove the registered secret value that matches it, then send the message again.`,
      body: `Your message was not sent to the agent: the field ${path} is a server-generated task value that cannot be edited in a message. A task admin must rotate or remove the registered secret value that matches it, then send the message again.`,
    };
  }
  if (kind === "comment") {
    return {
      source: kind,
      short: `The message includes the field ${path}, which holds one of this task's secret values, so nothing was sent. Change that field in the comment (edit or delete the comment) so it no longer holds the secret, then send the message again. If this task has parked input that keeps the comment, delete the comment (a task admin can clear the parked input) so the parked input cannot send it again.`,
      body: `Your message was not sent to the agent: the field ${path} holds one of this task's secret values, which would reach the agent with it. Change that field in the comment (edit or delete the comment) so it no longer holds the secret, then send the message again. If this task has parked input that keeps the comment, delete the comment (a task admin can clear the parked input) so the parked input cannot send it again.`,
    };
  }
  return {
    source: kind,
    short: `The message includes the field ${path}, which holds one of this task's secret values, so nothing was sent. Change that field so it no longer holds the secret, then send the message again.`,
    body: `Your message was not sent to the agent: the field ${path} holds one of this task's secret values, which would reach the agent with it. Change that field so it no longer holds the secret, then send the message again.`,
  };
}

/** Whether a protocol value or receipt that is never rewritten (a kind, a status, a revision) holds a registered value of
 * eight or more characters. A shorter value is not looked for here: a receipt (a digest) can hold one by chance. */
function holdsRegisteredValue(text: string, values: string[]) {
  return text.length >= 8 && redactionForms(values).some(form => form.length >= 8 && text.includes(form));
}

/** Keys whose string values are ids. An id can carry data (a question or option id is free text), so it is checked for
 * every registered value, whatever its length. */
const ID_KEY = /^(?:id|ids|identifier|.*(?:Id|Ids))$/;
/** A server-minted id: never derived from input, so only an eight-character value is looked for in it, as in a receipt. */
const MINTED_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
/** A fixed protocol field name (a schema key, a wake key): written by the code, never data, so never checked. An agent that
 * registers a value equal to one cannot block input. */
const FIELD_NAME = /^[A-Za-z_$][A-Za-z0-9_$]*$/;
/** Data maps use IDs or caller names as keys, even when those names look like schema fields. Stored metadata
 * may include nested provider-specific maps. An array of option records, by contrast, has fixed record fields. */
const DATA_KEYED = new Set(["answers", "options", "optionsById", "optionMap", "kvLabels", "previousGenerations"]);

/** Whether an id or a data key that is never rewritten holds a registered value the ordinary masker would mask in text,
 * whatever its length. */
function dataHoldsRegisteredValue(text: string, values: string[]) {
  if (MINTED_ID.test(text)) return holdsRegisteredValue(text, values);
  return redactRegisteredSecretValues(text, values) !== text;
}

/**
 * Keys whose string values are identifiers, protocol values or receipts, never a person's text: an id, a kind, a status,
 * a mode, a schema, a revision or digest, a time. They stay as they are even when a registered value contains one (the
 * redaction masks a whole string that lies inside a longer value).
 */
const PROTOCOL_KEY = /^(?:id|ids|identifier|kind|type|schema|status|mode|role|source|origin|priority|version|revision|sha256|digest|.*(?:Id|Ids|Kind|Type|Status|Mode|Schema|Revision|Version|Sha256|Digest|At))$/;

/**
 * Mask only text: every string except those at protocol keys (PROTOCOL_KEY), in place in a copy whose object keys and
 * shape are kept exactly (an answer keyed by its question's id keeps that key and its answer). The registry redaction's
 * own object handling (dropped registry keys, a reset credentialAccess) is for stored run data, not for provider input.
 */
/** Fixed schema field names safe to publish in a refusal path. Any other object key becomes "[key]", and a fixed
 * name that itself holds a registered value is hidden too. */
const SAFE_PATH_FIELDS = new Set([
  "paperclipWake", "paperclipWakeComment", "paperclipIssue", "paperclipCase", "paperclipTaskCommunicationGuidance",
  "paperclipTaskMarkdown", "paperclipTaskMarkdownCompact", "paperclipTaskMarkdownAssignment", "paperclipTaskMarkdownAssignmentCompact",
  "reason", "addressedInteraction", "nativeStatusRetry", "executionContinuation", "chatCompletionUpdates", "attachmentOmissions",
  "externalChatProvider", "githubReviewConfigurations", "recovery", "issue", "identifier", "title", "description",
  "descriptionTruncated", "status", "priority", "workMode", "agentMessage", "text", "source", "pluginKey", "sessionId",
  "untrustedToolResults", "actionRequestId", "toolName", "resultSummary", "error", "declineReason", "childIssueSummaries",
  "childIssueSummaryTruncated", "blockerStall", "dispositionRepair", "livenessContinuation", "attempt", "maxAttempts",
  "state", "instruction", "interactionKind", "interactionStatus", "interactionId", "sourceRunId", "externalChatQuestionResponse",
  "externalInteractionContinuation", "checkboxSelection", "checkedOutByHarness", "externalChatExecutionBound",
  "simplifiedEnglishInteractions", "dependencyBlockedInteraction", "treeHoldInteraction", "activeTreeHold",
  "unresolvedBlockerIssueIds", "unresolvedBlockerSummaries", "executionStage", "taskWatchdog", "skillTest",
  "continuationSummary", "key", "body", "bodyTruncated", "sourceTrust", "updatedAt", "commentIds", "latestCommentId",
  "carriedCommentIds", "comments", "annotationDeltas", "planReviewContext", "documentReviewContext", "commentWindow",
  "requestedCount", "includedCount", "missingCount", "cutCount", "cutCommentIds", "cutAttachmentCount", "truncated",
  "fallbackFetchNeeded", "id", "ids", "kind", "type", "schema", "mode", "role", "origin", "version", "revision", "sha256",
  "digest", "createdAt", "authorType", "authorAgentId", "authorUserId", "author", "deletedAt", "deletedByType",
  "deletedByAgentId", "deletedByUserId", "deletedByRunId", "readByEarlierTurn", "attachments", "filename", "contentType",
  "byteSize", "contentPath", "metadata", "sections", "rows", "label", "value", "code", "language", "issueId", "name",
  "runId", "prompt", "readPath", "answerPaths", "questions", "options", "optionIds", "questionId", "answers", "kvLabels",
  "optionsById", "optionMap", "previousGenerations", "payload", "result", "receipt", "data", "fields", "items", "records",
  "values", "selection", "message", "comment", "commentId", "parentId", "childIssueId", "agentId", "userId", "toolUseId",
  "callId", "operationId", "turnId", "itemId", "sequence", "seq", "index", "count", "total", "statusCode", "url", "link",
  "path", "sha", "hash", "errorCode", "errorMessage", "nextAction", "failureSummary", "originalAssignee", "routingFallbackReason",
]);

function safePathSegment(segment: string, values: string[]) {
  if (!SAFE_PATH_FIELDS.has(segment)) return "[key]";
  if (segment !== "[key]" && dataHoldsRegisteredValue(segment, values)) return "[key]";
  return segment;
}

function maskProviderText<T>(value: T, values: string[], sources?: ProviderExcerpts, key?: string, inMetadata = false, path = ""): T {
  if (typeof value === "string") {
    if (key === undefined || !PROTOCOL_KEY.test(key)) return maskRegisteredProviderText(value, values) as T;
    // An id is kept as it is, so one that holds a registered value (a free-text question id, say) is refused instead.
    if (ID_KEY.test(key) ? dataHoldsRegisteredValue(value, values) : holdsRegisteredValue(value, values))
      throw new ProviderInputRefusalError(path || key);
    return value;
  }
  // Only schema fields can open a data map. Its keys (including a question named "metadata"
  // or "answers") are data, not field names. An array at the same path contains records.
  const dataMap = DATA_KEYED.has(key ?? "");
  if (Array.isArray(value)) return value.map((item, index) => maskProviderText(item, values, sources,
    dataMap ? undefined : key, inMetadata, `${path}[${index}]`)) as T;
  if (value === null || typeof value !== "object" || value instanceof Date) return value;
  const fields = sources?.get(value);
  const copy = Object.fromEntries(Object.entries(value).map(([entryKey, entry]) => {
    const childPath = path ? `${path}.${safePathSegment(entryKey, values)}` : safePathSegment(entryKey, values);
    if ((inMetadata || dataMap || !FIELD_NAME.test(entryKey)) && dataHoldsRegisteredValue(entryKey, values)) {
      // A data key can itself be the value, so the path names only its parent field, never the key.
      const parentPath = path ? `${path}.[key]` : "[key]";
      throw new ProviderInputRefusalError(parentPath);
    }
    // Never treat a cut edge as the end of the source. Refresh even when this object is already a projection.
    const project = fields?.get(entryKey);
    const field = dataMap ? undefined : entryKey;
    return [entryKey, project ? project(raw => maskProviderText(raw, values))
      : maskProviderText(entry, values, sources, field, inMetadata || field === "metadata", childPath)];
  }));
  if (fields) sources!.set(copy, fields);
  return copy as T;
}

/**
 * The fields of a heartbeat context that reach the provider as a person's or the task's text: the wake (its comment
 * previews), the full wake comment (sent whole to a Pi chat when its preview was clipped), the issue, the case, and the
 * task markdown. Masked with providerInputRedactor in place; a field that is absent stays absent.
 */
export const PROVIDER_CONTEXT_TEXT_KEYS = [
  "paperclipWake", "paperclipWakeComment", "paperclipIssue", "paperclipCase", "paperclipTaskCommunicationGuidance",
  "paperclipTaskMarkdown", "paperclipTaskMarkdownCompact", "paperclipTaskMarkdownAssignment", "paperclipTaskMarkdownAssignmentCompact",
] as const;

export async function maskProviderContext(db: Db,
  scope: { companyId: string; runId?: string | null; issueId?: string | null; extraValues?: readonly string[]; providerExcerpts?: ProviderExcerpts },
  context: Record<string, unknown>, mask?: <T>(value: T) => T) {
  const fields = Object.fromEntries(PROVIDER_CONTEXT_TEXT_KEYS.filter(key => context[key] !== undefined && context[key] !== null)
    .map(key => [key, context[key]]));
  if (Object.keys(fields).length === 0) return;
  const masked = (mask ?? await providerInputRedactor(db, scope))(fields);
  for (const [key, value] of Object.entries(masked)) context[key] = value;
}

/**
 * After the run's environment resolved and its values were registered: mask the provider-bound context again, and the
 * wake copies the task context returned before that (the completion contract's requirements are built from them,
 * runtime-selection.ts). Returns the masked copies.
 */
export async function maskProviderInputAfterEnvironment<Locals extends Record<string, unknown>>(db: Db,
  scope: { companyId: string; runId?: string | null; issueId?: string | null }, context: Record<string, unknown>, locals: Locals,
  refreshProviderExcerpts: { sources: ProviderExcerpts; refreshMarkdown: (mask: ProviderMask) => void; refreshCompleteness: (wake: unknown) => void }) {
  const mask = await providerInputRedactor(db, { ...scope, providerExcerpts: refreshProviderExcerpts.sources });
  refreshProviderExcerpts.refreshMarkdown(mask);
  await maskProviderContext(db, scope, context, mask);
  const projected = mask(locals);
  refreshProviderExcerpts.refreshCompleteness(context.paperclipWake);
  refreshProviderExcerpts.refreshCompleteness(projected.paperclipWakePayload);
  return projected;
}

/** The input could not be safely masked, including an unreadable registry or an unsafe identifier. */
export const PROVIDER_INPUT_UNMASKABLE = "provider_input_unmaskable";
/** The error a delivery records when an answer, once masked, is longer than the provider takes: it is not sent. */
export const PROVIDER_INPUT_MASKED_TOO_LONG = "provider_input_masked_too_long";
/** The error a delivery records when a question's combined answers exceed one runner command: nothing is sent. */
export const PROVIDER_INPUT_ANSWER_TOO_LARGE = "provider_input_answer_too_large";
/** The delivery errors after which the person is told, once, that the answer was not sent. */
export const PROVIDER_INPUT_NOT_SENT_CODES: readonly string[] = [PROVIDER_INPUT_UNMASKABLE, PROVIDER_INPUT_MASKED_TOO_LONG, PROVIDER_INPUT_ANSWER_TOO_LARGE];

/** A log reason for a failed masking: one of this module's own codes, never an error's message text (it can quote input). */
export function providerInputFailureCode(error: unknown) {
  if (isProviderInputIdHoldsValueError(error)) return PROVIDER_INPUT_ID_HOLDS_VALUE;
  const message = error instanceof Error ? error.message : "";
  return [PROVIDER_INPUT_ID_HOLDS_VALUE, "provider_input_run_unavailable", "provider_input_scope_unavailable"].includes(message)
    ? message : "provider_input_mask_failed";
}

/**
 * Tell the person, once per question, that their answer was saved but not sent: it could not be checked for the task's
 * secret values. Fixed text, written by code; it quotes nothing of the answer. Written in the caller's transaction (the
 * one that records the delivery's terminal failure), so the failure and the notice commit together; the caller publishes
 * the returned activity after its commit.
 */
/** The reason of a notice about an answer a later run leaves out (withheld-answers.ts): it may have been sent before. */
export const PROVIDER_INPUT_ANSWER_WITHHELD = "provider_input_answer_withheld";

export async function writeUnmaskableAnswerNotice(tx: Db, input: {
  companyId: string; issueId: string; reason?: string; fieldPath?: string; source?: string;
  interactionId?: string; commentId?: string;
}, publications: ActivityPublication[]) {
  const isCommentWake = typeof input.commentId === "string" && input.commentId.length > 0;
  const targetId = isCommentWake ? input.commentId! : input.interactionId;
  if (!targetId) throw new Error("unmaskable_notice_target_missing");
  const key = isCommentWake ? `unmaskable-comment:${targetId}` : `unmaskable-answer:${targetId}`;
  const [existing] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), eq(issueComments.clientRequestId, key),
  )).limit(1);
  if (existing) return;
  const { issueService } = await import("./issues.js");
  const fieldPath = input.fieldPath?.trim();
  const commentBody = fieldPath
    ? providerInputRefusalGuidance(fieldPath, input.source).body
    : "Your message was not sent to the agent because it could not be sent safely. Change the message so it does not " +
      "hold a secret value, then send it again.";
  const body = isCommentWake ? commentBody : input.reason === PROVIDER_INPUT_MASKED_TOO_LONG
    ? "Your answer was not sent to the agent: it is too long for the agent to take, once this task's secret values are " +
      "hidden. It stays on its card. Send a shorter answer as a message."
    : input.reason === PROVIDER_INPUT_ANSWER_TOO_LARGE
    ? "Your answer was not sent to the agent: the combined answers are too long for the runner to carry in one command. " +
      "It stays on its card. Send a shorter answer as a message."
    : input.reason === PROVIDER_INPUT_ANSWER_WITHHELD
    ? "This answer isn't passed to the agent any more: one of its question or choice ids holds one of this task's secret " +
      "values. If the agent still needs it, send it as a plain message."
    : input.reason === PROVIDER_INPUT_ID_HOLDS_VALUE
    ? "Your answer was not sent to the agent: its question or one of its choices is named with one of this task's secret " +
      "values, which would reach the agent with it. It stays on its card. Send your answer as a plain message."
    : "Your answer was not sent to the agent because it could not be sent safely. It stays on its card. " +
      "Send your answer again as a message without secret values. If it still cannot be sent, contact an admin.";
  const notice = await issueService(tx).addComment(input.issueId, body, {}, {
    authorType: "system", clientRequestId: key,
    presentation: { kind: "system_notice", tone: "warning", detailsDefaultOpen: true, density: "compact",
      title: isCommentWake ? "Message not sent"
        : input.reason === PROVIDER_INPUT_ANSWER_WITHHELD ? "Answer not passed to the agent" : "Answer not sent" },
  }, tx);
  await logActivity(tx, {
    companyId: input.companyId, actorType: "system", actorId: isCommentWake ? "heartbeat" : "question-response-delivery",
    action: "issue.comment_added", entityType: "issue", entityId: input.issueId,
    details: { commentId: notice.id, source: input.reason ?? PROVIDER_INPUT_UNMASKABLE,
      ...(isCommentWake ? { wakeCommentId: targetId, ...(fieldPath ? { fieldPath } : {}) } : { interactionId: targetId }) },
  }, publications);
}

/** A short, bounded reason for a log line: an error's own message (a code here), never its cause or parameters. */
export function boundedErrorReason(error: unknown) {
  return error instanceof Error ? error.message.replace(/\s+/g, " ").slice(0, 160) : "unknown";
}
