import { and, eq, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { isSecretProviderClientError } from "../secrets/types.js";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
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
}): Promise<(<T>(value: T) => T) & { values: string[] }> {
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
  if (values.length === 0) return Object.assign(<T>(value: T): T => value, { values });
  return Object.assign(<T>(value: T): T => maskProviderText(value, values, input.providerExcerpts), { values });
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

// Only publish schema names and array positions. A stored metadata map can
// use arbitrary data (including a registered value) as a key at any depth.
const COMMENT_FIELD = /^paperclipWake\.comments\[\d{1,5}\](?:\.(?:id|issueId|author\.id|authorType|metadata(?:\.sections\[\d{1,3}\]\.rows\[\d{1,3}\]\.(?:type|agentId|runId|issueId|identifier))?))?$/;

const TASK_FIELD = /^paperclipWake\.(?:executionContinuation\.(?:issueId|companyId)|issue\.(?:id|identifier))$/;

export class RefusedWakeInput extends Error {
  constructor(readonly commentId: string | null, readonly fieldPath: string) {
    super(PROVIDER_INPUT_ID_HOLDS_VALUE);
  }
}

export function refusedWakeField(run: { errorCode?: string | null; resultJson?: unknown } | null | undefined): string | null {
  if (run?.errorCode !== "setup_failed") return null;
  const refusal = (run.resultJson as { providerInputRefusal?: { code?: unknown; fieldPath?: unknown } } | null)?.providerInputRefusal;
  if (refusal?.code !== PROVIDER_INPUT_ID_HOLDS_VALUE || typeof refusal.fieldPath !== "string") return null;
  return COMMENT_FIELD.test(refusal.fieldPath) || TASK_FIELD.test(refusal.fieldPath) ? refusal.fieldPath : null;
}

export function refusedWakeCommentId(run: Parameters<typeof refusedWakeField>[0]): string | null {
  if (!refusedWakeField(run)?.startsWith("paperclipWake.comments[")) return null;
  const id = (run?.resultJson as { providerInputRefusal?: { commentId?: unknown } })?.providerInputRefusal?.commentId;
  return typeof id === "string" && MINTED_ID.test(id) ? id : null;
}

export const refusedCommentKey = (commentId: string) => `unmaskable-comment:${commentId}`;
export const refusedTaskFieldKey = (runId: string) => `unmaskable-task-field:${runId}`;
export const REFUSED_COMMENT_ACTION = "If the message is queued, discard it first. Change the reference before sending a replacement.";

/** The stable receipt for one failed run's refusal: its comment when the refused field is a message, else its run id. */
export function refusedWakeReceiptKey(
  run: (Parameters<typeof refusedWakeField>[0] & { id?: string | null }) | null | undefined,
): string | null {
  const commentId = refusedWakeCommentId(run);
  if (commentId) return refusedCommentKey(commentId);
  return refusedWakeField(run) && typeof run?.id === "string" && MINTED_ID.test(run.id) ? refusedTaskFieldKey(run.id) : null;
}

function refusedField(values: string[], path: string | null, commentId?: string) {
  if (path && TASK_FIELD.test(path) && !dataHoldsRegisteredValue(path, values)) return new RefusedWakeInput(null, path);
  if (path && commentId && MINTED_ID.test(commentId) && !holdsRegisteredValue(commentId, values)) {
    const field = COMMENT_FIELD.test(path) ? path : path.match(/^paperclipWake\.comments\[\d{1,5}\](?:\.metadata\b)?/)?.[0];
    if (field && !dataHoldsRegisteredValue(field, values)) return new RefusedWakeInput(commentId, field);
  }
  return new Error(PROVIDER_INPUT_ID_HOLDS_VALUE);
}

// Track only fixed task fields and the wake's comments. Never construct a path from a data key.
const COMMENT_KEYS = new Set(["id", "issueId", "author", "authorType", "metadata", "sections", "rows", "type", "agentId", "runId", "identifier"]);
function wakeFieldPath(path: string | null, key: string): string | null {
  if (path === null) return null;
  if (path === "") return key === "paperclipWake" ? key : null;
  if (path === "paperclipWake") return ["comments", "issue", "executionContinuation"].includes(key) ? `${path}.${key}` : null;
  if (path === "paperclipWake.issue" || path === "paperclipWake.executionContinuation") {
    return TASK_FIELD.test(`${path}.${key}`) ? `${path}.${key}` : null;
  }
  return `${path}.${COMMENT_KEYS.has(key) ? key : "?"}`;
}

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
function maskProviderText<T>(value: T, values: string[], sources?: ProviderExcerpts, key?: string, inMetadata = false,
  path: string | null = "", commentId?: string): T {
  if (typeof value === "string") {
    if (key === undefined || !PROTOCOL_KEY.test(key)) return maskRegisteredProviderText(value, values) as T;
    // An id is kept as it is, so one that holds a registered value (a free-text question id, say) is refused instead.
    if (ID_KEY.test(key) ? dataHoldsRegisteredValue(value, values) : holdsRegisteredValue(value, values)) throw refusedField(values, path, commentId);
    return value;
  }
  // Only schema fields can open a data map. Its keys (including a question named "metadata"
  // or "answers") are data, not field names. An array at the same path contains records.
  const dataMap = DATA_KEYED.has(key ?? "");
  if (Array.isArray(value)) return value.map((item, index) => {
    // Use the actual projected comment, not the triggering ID: a wake may
    // combine several authors' messages and omit some from its preview.
    const id = path === "paperclipWake.comments" && item?.authorType === "user" && typeof item.id === "string"
      ? item.id : commentId;
    return maskProviderText(item, values, sources, dataMap ? undefined : key, inMetadata, path ? `${path}[${index}]` : null, id);
  }) as T;
  if (value === null || typeof value !== "object" || value instanceof Date) return value;
  const fields = sources?.get(value);
  const copy = Object.fromEntries(Object.entries(value).map(([entryKey, entry]) => {
    if ((inMetadata || dataMap || !FIELD_NAME.test(entryKey)) && dataHoldsRegisteredValue(entryKey, values))
      throw refusedField(values, path, commentId);
    // Never treat a cut edge as the end of the source. Refresh even when this object is already a projection.
    const project = fields?.get(entryKey);
    const field = dataMap ? undefined : entryKey;
    return [entryKey, project ? project(raw => maskProviderText(raw, values))
      : maskProviderText(entry, values, sources, field, inMetadata || field === "metadata", wakeFieldPath(path, entryKey), commentId)];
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

export async function writeRefusedCommentNotice(db: Db, companyId: string, issueId: string, refusal: RefusedWakeInput) {
  const { commentId, fieldPath } = refusal;
  if (!commentId) return; // A task field has no offending author. Its hold explains the action.
  const publications: ActivityPublication[] = [];
  await db.transaction(async tx => {
    // Recovery uses the same issue lock and receipt key if it gets here first.
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
    const [comment] = await tx.select({ userId: issueComments.authorUserId }).from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.id, commentId),
      eq(issueComments.authorType, "user"), sql`${issueComments.deletedAt} is null`,
    ));
    if (comment?.userId) await writeUnmaskableNotice(tx as unknown as Db, {
      companyId, issueId, commentId, fieldPath, reason: PROVIDER_INPUT_ID_HOLDS_VALUE,
    }, publications);
  });
  publications.forEach(publishActivity);
}

type UnmaskableAnswer = { companyId: string; issueId: string; interactionId: string; reason?: string };
export function writeUnmaskableAnswerNotice(tx: Db, input: UnmaskableAnswer, publications: ActivityPublication[]) {
  return writeUnmaskableNotice(tx, input, publications);
}

async function writeUnmaskableNotice(tx: Db, input: UnmaskableAnswer | {
  companyId: string; issueId: string; reason: string; commentId: string; fieldPath: string;
}, publications: ActivityPublication[]) {
  const comment = "commentId" in input;
  const key = comment ? refusedCommentKey(input.commentId) : `unmaskable-answer:${input.interactionId}`;
  const [existing] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), eq(issueComments.clientRequestId, key),
    comment ? eq(issueComments.authorType, "system") : undefined,
  )).limit(1);
  if (existing) return;
  const { issueService } = await import("./issues.js");
  const body = comment
    ? `Your message was not sent to the agent. The field ${input.fieldPath} contains a secret value that Paperclip cannot hide. ${REFUSED_COMMENT_ACTION}`
    : input.reason === PROVIDER_INPUT_MASKED_TOO_LONG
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
      title: comment ? "Message not sent" : input.reason === PROVIDER_INPUT_ANSWER_WITHHELD ? "Answer not passed to the agent" : "Answer not sent" },
  }, tx);
  await logActivity(tx, {
    companyId: input.companyId, actorType: "system", actorId: comment ? "heartbeat" : "question-response-delivery", action: "issue.comment_added",
    entityType: "issue", entityId: input.issueId,
    details: { commentId: notice.id, source: input.reason ?? PROVIDER_INPUT_UNMASKABLE,
      ...(comment ? { wakeCommentId: input.commentId } : { interactionId: input.interactionId }) },
  }, publications);
}

/** A short, bounded reason for a log line: an error's own message (a code here), never its cause or parameters. */
export function boundedErrorReason(error: unknown) {
  return error instanceof Error ? error.message.replace(/\s+/g, " ").slice(0, 160) : "unknown";
}
