import type {
  RunPresentationDecision,
  RunPresentationSource,
} from "@paperclipai/shared";
import { redactNativeReplyText } from "../redaction.js";
import { mayContainInventedHostLink, relativizeInventedHostLinks } from "./agent-invented-host-links.js";
// Fork: the run's heard steering slots; a reused reply holds an inferred final only in the comment's own heard steering slot (split reply).
import { steeringSlotForCommentTime, steeringSlotForRunEvent, type RunSteeringSlot } from "./heartbeat-run-steering.js";

export const HEARTBEAT_RUN_RESULT_SUMMARY_MAX_CHARS = 500;
export const HEARTBEAT_RUN_RESULT_OUTPUT_MAX_CHARS = 4_096;
export const HEARTBEAT_RUN_SAFE_RESULT_JSON_MAX_BYTES = 64 * 1024;

/** Operator diagnostics are untrusted provider data, not model handoff prose. */
export function summarizeRunErrorForModel(error: string | null, terminalFailureCategory?: unknown): string | null {
  if (terminalFailureCategory == null) return error;
  const category = typeof terminalFailureCategory === "string"
    && ["connection", "access", "limit", "service", "request", "unknown"].includes(terminalFailureCategory)
    ? terminalFailureCategory
    : "unknown";
  return `ACP agent reported a terminal ${category} failure. Provider diagnostics are available in the run record.`;
}

function truncateSummaryText(
  value: unknown,
  maxLength = HEARTBEAT_RUN_RESULT_SUMMARY_MAX_CHARS,
) {
  if (typeof value !== "string") return null;
  return value.length > maxLength ? value.slice(0, maxLength) : value;
}

function readNumericField(record: Record<string, unknown>, key: string) {
  return key in record ? (record[key] ?? null) : undefined;
}

/**
 * Splits a message around one `<proposed_plan>` block. The tags must sit on
 * their own lines outside fenced code, so quoting or documenting the tag never
 * creates a proposal.
 */
function splitProposedPlanBlock(value: string): { plan: string | null; rest: string; unclosedStart: number | null } {
  const lines = value.split("\n");
  let fence: string | null = null;
  let start = -1;
  for (let index = 0; index < lines.length; index += 1) {
    const trimmed = lines[index]!.trim();
    // Fences are tracked inside the block too, so a fenced example tag in
    // the plan never opens or closes it.
    const marker = /^(`{3,}|~{3,})/.exec(trimmed)?.[1];
    if (marker) {
      fence = fence === null ? marker[0]! : (trimmed.startsWith(fence) ? null : fence);
      continue;
    }
    if (fence !== null) continue;
    if (start < 0 && /^<proposed_plan>$/i.test(trimmed)) start = index;
    else if (start >= 0 && /^<\/proposed_plan>$/i.test(trimmed)) {
      return {
        plan: lines.slice(start + 1, index).join("\n").trim(),
        rest: [...lines.slice(0, start), ...lines.slice(index + 1)].join("\n").trim(),
        unclosedStart: null,
      };
    }
  }
  // An opening tag outside fences that never closes: a cut-off preview.
  return {
    plan: null,
    rest: value,
    unclosedStart: start < 0 ? null : lines.slice(0, start).join("\n").length,
  };
}

/**
 * Marker the runner appends when it cuts provider text to a run-log display
 * preview. Text ending with it is an incomplete copy, never a final reply.
 */
export const RUN_EVENT_TEXT_BOUND_MARKER = "…[truncated]";

export function isBoundedRunEventText(value: unknown): boolean {
  return typeof value === "string" && value.endsWith(RUN_EVENT_TEXT_BOUND_MARKER);
}

/**
 * The posted reply leaves a proposal to its Plan document. A stored message
 * preview can be cut inside the block; its cut-off remainder is hidden too.
 */
function withoutProposedPlanBlock(value: string): string {
  const { plan, rest, unclosedStart } = splitProposedPlanBlock(value);
  if (plan !== null) return rest;
  if (!isBoundedRunEventText(value) || unclosedStart === null) return value;
  return value.slice(0, unclosedStart).trim();
}

function readCommentText(value: unknown) {
  if (typeof value !== "string") return null;
  return value.trim().length > 0 ? value : null;
}

export function mergeHeartbeatRunResultJson(
  resultJson: Record<string, unknown> | null | undefined,
  summary: string | null | undefined,
): Record<string, unknown> | null {
  const normalizedSummary = readCommentText(summary);
  const baseResult =
    resultJson && typeof resultJson === "object" && !Array.isArray(resultJson)
      ? resultJson
      : null;

  if (!baseResult) {
    return normalizedSummary ? { summary: normalizedSummary } : null;
  }

  if (!normalizedSummary) {
    return baseResult;
  }

  if (readCommentText(baseResult.summary)) {
    return baseResult;
  }

  return {
    ...baseResult,
    summary: normalizedSummary,
  };
}

export function summarizeHeartbeatRunResultJson(
  resultJson: Record<string, unknown> | null | undefined,
): Record<string, unknown> | null {
  if (
    !resultJson ||
    typeof resultJson !== "object" ||
    Array.isArray(resultJson)
  ) {
    return null;
  }

  const summary: Record<string, unknown> = {};
  const textFields = ["summary", "result", "message", "error"] as const;
  for (const key of textFields) {
    const value = truncateSummaryText(resultJson[key]);
    if (value !== null) {
      summary[key] = value;
    }
  }

  const numericFieldAliases = [
    "total_cost_usd",
    "cost_usd",
    "costUsd",
  ] as const;
  for (const key of numericFieldAliases) {
    const value = readNumericField(resultJson, key);
    if (value !== undefined && value !== null) {
      summary[key] = value;
    }
  }

  for (const key of ["stopReason", "timeoutSource"] as const) {
    const value = readCommentText(resultJson[key]);
    if (value !== null) {
      summary[key] = value;
    }
  }

  for (const key of ["effectiveTimeoutSec", "effectiveTimeoutMs"] as const) {
    const value = readNumericField(resultJson, key);
    if (value !== undefined && value !== null) {
      summary[key] = value;
    }
  }

  for (const key of ["timeoutConfigured", "timeoutFired"] as const) {
    if (typeof resultJson[key] === "boolean") {
      summary[key] = resultJson[key];
    }
  }

  return Object.keys(summary).length > 0 ? summary : null;
}

// An untyped adapter summary can be raw inter-tool narration (assistantTexts
// concatenated by the adapter), which must never be published verbatim to the
// board — see BRO-1507 / BRO-1516. Typed final messages and accepted PRP results
// are semantic output, so they intentionally bypass this legacy safety check.
// Apostrophes are matched as a character class so both the straight (') and
// curly (’) forms count — agents emit either. Openers are narration phrases a
// declarative status summary would not begin with ("Fixed X", "13/13 pass").
const NARRATION_OPENERS =
  /^(let me\b|i['’]ll\b|i['’]m going\b|i need to\b|i can see\b|now i['’]ll\b|next,? i['’]ll\b|looking at\b|fetching\b|checking\b|first,)/i;

export const LEGACY_WITHHELD_RUN_COMMENT =
  "Run completed. Agent did not post a summary comment this run (transcript withheld — see run log).";

export const RUN_PRESENTATION_RESOLVER_VERSION = "2";
export const CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON =
  "allow_chat_run_presentation";

export type RunPresentationCommentAction = "reuse" | "create" | "none";
export type { RunPresentationDecision } from "@paperclipai/shared";

export interface ResolvedHeartbeatRunResponse {
  /** The text to post. A new comment's text is masked as the run's events are; a reused comment's is as stored. */
  text: string | null;
  /** The text as chosen, before masking: compare it, never the masked text, with comments already posted. */
  sourceText?: string | null;
  decision: RunPresentationDecision;
  /**
   * A reused comment that holds the run's final answer as whole lines, and every final's source event it holds
   * (ids only). The resolver proves the pair; a reader matches the saved reply to its finals by them, not by text.
   */
  heldFinal?: { commentId: string; sourceEventId: string; sourceEventIds?: string[] };
}

export interface CompletedFinalAgentMessageCandidate {
  seq: number;
  text: string;
  sourceEventId: string | null;
  channel: "final" | "unknown";
  replyKey?: string;
  /** In-memory proof from the persisted native event, not inferred from prose. */
  stopMarker?: { turnId: string; sourceEventId: string; replyKey: string };
  /** The run log kept only a display preview of this message. */
  bounded?: boolean;
  // Fork: the final's wall time places it in a steering slot (split reply).
  /** The event's wall time (from its envelope), for steering-slot comparison. */
  atMs?: number;
}

/**
 * A bounded native retry can exist solely because a completed provider turn
 * omitted its semantic result. In that case the retry is a disposition-only
 * recovery turn: prose it emits must not displace the real final response
 * already produced by the completed work turn. The boundary is protocol
 * state, not a length heuristic or narration regex.
 */
export function selectHeartbeatRunFinalAgentMessage(input: {
  candidates: CompletedFinalAgentMessageCandidate[];
  semanticResultRecoveryAfterSeq?: number | null;
}): (CompletedFinalAgentMessageCandidate & { reasonCode: string }) | null {
  const candidates = [...input.candidates].sort((a, b) => b.seq - a.seq);
  if (candidates.length === 0) return null;
  const boundary = input.semanticResultRecoveryAfterSeq;
  const preRecovery =
    typeof boundary === "number"
      ? candidates.filter((candidate) => candidate.seq < boundary)
      : [];
  const eligible = preRecovery.length > 0 ? preRecovery : candidates;
  const selected =
    eligible.find((candidate) => candidate.channel === "final") ??
    eligible.find((candidate) => candidate.channel === "unknown");
  if (!selected) return null;
  const beforeRecovery = preRecovery.includes(selected);
  return {
    ...selected,
    reasonCode:
      selected.channel === "final"
        ? beforeRecovery
          ? "pre_semantic_result_recovery_final_agent_message"
          : "latest_non_empty_completed_final_agent_message"
        : beforeRecovery
          ? "pre_semantic_result_recovery_terminal_assistant_message"
          : "latest_non_empty_completed_terminal_assistant_message",
  };
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function requiresChatOriginProof(source: string): boolean {
  return source === "tool_action_review" || source === "issue.monitor" || source === "native_status_decision" ||
    source.startsWith("issue.comment") || source.startsWith("issue.interaction.") ||
    source === "external_chat.interaction.resolve" || source === "connection_intent.resolved" || source === "issue.update";
}

export function isExternalChatPresentationContext(
  contextSnapshot: unknown,
  verifiedToolReviewChatOrigin = false,
): boolean {
  const context = record(contextSnapshot);
  const wake = record(context.paperclipWake);
  const source =
    typeof context.source === "string" ? context.source.trim() : "";
  // Approvals and Board comments also resume ordinary internal tasks. Only
  // durable source-run or mirrored-comment proof authorizes an external reply.
  if (requiresChatOriginProof(source))
    return verifiedToolReviewChatOrigin;
  return (
    source.startsWith("chat:") ||
    context.externalChatContinuation === true ||
    wake.externalInteractionContinuation === true
  );
}

export function isChatOriginPublicationCandidate(contextSnapshot: unknown): boolean {
  const context = record(contextSnapshot);
  const source = typeof context.source === "string" ? context.source.trim() : "";
  return requiresChatOriginProof(source) || isExternalChatPresentationContext(contextSnapshot);
}

/**
 * Read only completed assistant prose that can participate in final-response
 * presentation. A canonical `final` is authoritative; `unknown` is retained
 * solely for the compatibility fallback selected by the resolver. Other
 * channels and item kinds remain activity, never durable reply candidates.
 */
/**
 * Item ids whose `<proposed_plan>` block became a completed `plan.proposed`
 * event. Only those replies leave the plan to its Plan document.
 */
export function completedPlanProposalIds(rows: readonly { payload: unknown }[]): Set<string> {
  const ids = new Set<string>();
  for (const row of rows) {
    const payload = record(record(record(row.payload).prpEvent).payload);
    if (payload.status === "completed" && typeof payload.proposalId === "string") {
      ids.add(payload.proposalId);
    }
  }
  return ids;
}

export function nativeFinalReplyKey(runId: string, itemId: string) {
  return `native-final:${runId}:${itemId}`;
}

export function readCompletedAssistantMessageCandidate(input: {
  seq: number;
  prpEvent: unknown;
  /** Identity on the stored native event row, independent of its payload. */
  nativeSource?: { runId: string; sourceEventId: string | null; protocolSchemaVersion: number | null };
  /** Item ids with a recorded proposal; other replies keep their plan text. */
  proposedItemIds?: ReadonlySet<string>;
}): CompletedFinalAgentMessageCandidate | null {
  const prpEvent = record(input.prpEvent);
  const payload = record(prpEvent.payload);
  // `assistant_message` is the shipped PRP v1 spelling used by older replay
  // fixtures and persisted native runs. New providers emit `agentMessage`,
  // but both represent the same canonical assistant item at this boundary.
  if (payload.kind !== "agentMessage" && payload.kind !== "assistant_message") {
    return null;
  }
  if (payload.channel !== "final" && payload.channel !== "unknown") {
    return null;
  }
  // A harness's `<proposed_plan>` block that became a recorded proposal is the
  // task's Plan document and approval card; that reply keeps only the
  // surrounding prose. Without a recorded proposal the reply keeps the plan.
  const itemId = typeof prpEvent.itemId === "string" ? prpEvent.itemId
    : typeof payload.itemId === "string" ? payload.itemId : null;
  const proposed = itemId !== null && input.proposedItemIds?.has(itemId) === true;
  const text = readCommentText(
    typeof payload.text === "string" && proposed ? withoutProposedPlanBlock(payload.text) : payload.text,
  );
  if (!text) return null;
  const sourceEventId = readCommentText(prpEvent.sourceEventId);
  const turnId = readCommentText(prpEvent.turnId);
  const replyKey = itemId && typeof prpEvent.runId === "string" ? nativeFinalReplyKey(prpEvent.runId, itemId) : undefined;
  // Pi gives its standalone Stop item its own exact id. A partial reply plus
  // the same suffix still belongs to the original assistant item.
  const nativeSource = input.nativeSource;
  const version = nativeSource?.protocolSchemaVersion;
  const stopMarker = sourceEventId && replyKey && turnId && nativeSource &&
    nativeSource.sourceEventId === sourceEventId && prpEvent.sourceEventId === sourceEventId &&
    nativeSource.runId === prpEvent.runId &&
    (version === 1 || version === 2 || version === 3) && prpEvent.schemaVersion === version &&
    prpEvent.schema === `paperclip.prp.event.v${version}` &&
    prpEvent.sourceKind === "runner" && prpEvent.eventType === "item.completed" &&
    prpEvent.itemId === `${turnId}:stopped` && payload.kind === "agentMessage" &&
    payload.channel === "final" && !proposed && payload.text === "Stopped."
      ? { turnId, sourceEventId, replyKey } : undefined;
  // Fork: the final's wall time places it in a steering slot (split reply).
  const emittedAt = typeof prpEvent.emittedAt === "string" ? Date.parse(prpEvent.emittedAt) : Number.NaN;
  return {
    seq: input.seq,
    text,
    sourceEventId,
    channel: payload.channel,
    ...(replyKey ? { replyKey } : {}),
    ...(stopMarker ? { stopMarker } : {}),
    ...(isBoundedRunEventText(payload.text) ? { bounded: true } : {}),
    // Fork: carry the final's wall time (split reply).
    ...(Number.isFinite(emittedAt) ? { atMs: emittedAt } : {}),
  };
}

function readAcceptedSemanticSummary(
  resultJson: Record<string, unknown>,
  allowYielded = false,
) {
  const candidates = semanticResultCandidates(resultJson);
  for (const candidate of candidates) {
    if (candidate.schema !== "paperclip.run_result.v1") continue;
    // A yielded result is a control-plane liveness fact, not a final assistant
    // response. Its summary belongs in diagnostics/system state while the
    // durable interaction card remains the user-facing surface.
    if (candidate.reportedWorkDisposition === "yielded" && !allowYielded) continue;
    const summary = readCommentText(candidate.summary);
    if (summary) return summary;
  }
  return null;
}

export function isCommittedToolReceiptResult(result: unknown): boolean {
  const disposition = record(result).disposition;
  return disposition === "applied" || disposition === "duplicate";
}

export function semanticResultCandidates(resultJson: Record<string, unknown>) {
  return [
    record(resultJson.nativeResult),
    record(resultJson.acceptedResult),
    record(record(resultJson.semanticResult).result),
  ];
}

export function hasAcceptedSemanticResult(
  resultJson: Record<string, unknown> | null | undefined,
) {
  return semanticResultCandidates(record(resultJson)).some(
    (candidate) => candidate.schema === "paperclip.run_result.v1",
  );
}

function hasYieldedSemanticResult(resultJson: Record<string, unknown>) {
  return semanticResultCandidates(resultJson).some(
    (candidate) =>
      candidate.schema === "paperclip.run_result.v1" &&
      candidate.reportedWorkDisposition === "yielded",
  );
}

export function readAcceptedTaskContinuationSummary(
  resultJson: Record<string, unknown> | null | undefined,
): string | null {
  const result = record(resultJson);
  if (result.finalizationPhase !== "committed") return null;
  const kind = result.finalizationReasonCode === "live_continuation_registered" ? "same_agent"
    : ["scheduled_monitor_waiting", "scheduled_monitor_dispatched", "scheduled_monitor_preserved", "scheduled_monitor_cleared"].includes(String(result.finalizationReasonCode)) ? "monitor" : null;
  if (!kind) return null;
  for (const candidate of semanticResultCandidates(result)) {
    const continuation = record(candidate.continuation);
    if (candidate.schema === "paperclip.run_result.v1" && candidate.reportedWorkDisposition === "yielded" &&
        continuation.kind === kind && readCommentText(continuation.idempotencyKey)) {
      return readCommentText(candidate.summary);
    }
  }
  return null;
}

function readAcceptedExternalChatResponseWakeSummary(
  resultJson: Record<string, unknown>,
  reviewPresentationAuthorized = false,
  committedResponseAuthorized = false,
) {
  const nativeResult = record(resultJson.nativeResult);
  const continuation = record(nativeResult.continuation);
  if (
    resultJson.finalizationPhase !== "committed" ||
    (!committedResponseAuthorized &&
      resultJson.finalizationReasonCode !== "external_chat_response_waiting" &&
      !(
        reviewPresentationAuthorized &&
        resultJson.finalizationReasonCode === "governed_response_waiting"
      )) ||
    nativeResult.schema !== "paperclip.run_result.v1" ||
    nativeResult.reportedWorkDisposition !== "yielded" ||
    continuation.kind !== "response_wake" ||
    !readCommentText(continuation.summary) ||
    !readCommentText(continuation.idempotencyKey)
  ) {
    return null;
  }
  return readCommentText(nativeResult.summary);
}

export function projectHistoricalHeartbeatRunComment(
  body: string,
  resultJson: Record<string, unknown> | null | undefined,
) {
  if (body !== LEGACY_WITHHELD_RUN_COMMENT) return body;
  return readAcceptedSemanticSummary(record(resultJson)) ?? body;
}

function readMarkedAdapterFinalResponse(resultJson: Record<string, unknown>) {
  const structured = record(resultJson.finalResponse);
  if (structured.disposition === "final" || structured.final === true) {
    return (
      readCommentText(structured.text) ?? readCommentText(structured.message)
    );
  }
  if (resultJson.finalResponseDisposition === "final") {
    return (
      readCommentText(resultJson.finalResponseText) ??
      readCommentText(resultJson.finalResponse)
    );
  }
  return null;
}

function isStructuredSemanticResultText(value: string) {
  try {
    const parsed = JSON.parse(value) as unknown;
    return Boolean(
      parsed &&
      typeof parsed === "object" &&
      !Array.isArray(parsed) &&
      (parsed as Record<string, unknown>).schema === "paperclip.run_result.v1",
    );
  } catch {
    return false;
  }
}

function decision(
  chosenSource: RunPresentationSource,
  input: {
    sourceEventId?: string | null;
    commentAction: RunPresentationCommentAction;
    commentId?: string | null;
    reasonCodes: string[];
  },
): RunPresentationDecision {
  return {
    schema: "paperclip.run_presentation_decision.v1",
    resolverVersion: RUN_PRESENTATION_RESOLVER_VERSION,
    chosenSource,
    sourceEventId: input.sourceEventId ?? null,
    commentAction: input.commentAction,
    commentId: input.commentId ?? null,
    activityDisposition: "collapse",
    reasonCodes: input.reasonCodes,
  };
}

/** The text holds every line of `part`, as whole lines in order (spacing ignored). A short answer such as
 * "42" is not held by "Checking ticket 142": a part inside another word or line does not count. */
/** The saved form of a comment body: made-up-host links rewritten by the same shared rule issues.ts uses. */
function savedCommentText(text: string, input?: Pick<HeartbeatRunResponseInput, "inventedHostLinkContext">): string {
  if (!mayContainInventedHostLink(text)) return text;
  return relativizeInventedHostLinks(text, {
    companyPrefix: input?.inventedHostLinkContext?.companyPrefix ?? null,
    ownOrigin: input?.inventedHostLinkContext?.ownOrigin ?? null,
  });
}

function holdsWholeLines(text: string, part: string): boolean {
  const lines = (value: string) => value.split(/\r?\n/).map(line => line.trim().replace(/\s+/g, " ")).filter(Boolean).join("\n");
  const whole = lines(part);
  return whole.length > 0 && `\n${lines(text)}\n`.includes(`\n${whole}\n`);
}

// Fork: one distinct whole-line span per held final, so an earlier answer that only repeats a line inside a later one is not held (split reply).
type WholeLineSpan = { start: number; end: number };

function wholeLineSpans(text: string, part: string): WholeLineSpan[] {
  const normalizeLine = (line: string) => line.trim().replace(/\s+/g, " ");
  const partLines = part.split(/\r?\n/).map(normalizeLine).filter(Boolean);
  if (partLines.length === 0) return [];
  const textLines = text.split(/\r?\n/).filter(line => line.trim());
  const spans: WholeLineSpan[] = [];
  for (let start = 0; start + partLines.length <= textLines.length; start += 1) {
    if (partLines.every((line, index) => normalizeLine(textLines[start + index]!) === line))
      spans.push({ start, end: start + partLines.length });
  }
  return spans;
}

function spansOverlap(a: WholeLineSpan, b: WholeLineSpan): boolean {
  return a.start < b.end && b.start < a.end;
}

/** One whole-line span per final; the required final always gets one when it fits. */
function allocateWholeLineSpans(
  candidates: readonly { key: string; required: boolean; spans: readonly WholeLineSpan[] }[],
): Map<string, WholeLineSpan> {
  const ordered = [...candidates].sort((a, b) =>
    a.spans.length - b.spans.length || Number(b.required) - Number(a.required));
  const requiredWeight = ordered.length + 1;
  let best = new Map<string, WholeLineSpan>();
  let bestScore = -1;
  let visited = 0;
  const visit = (index: number, taken: WholeLineSpan[], assigned: Map<string, WholeLineSpan>) => {
    if (visited++ > 10_000) return;
    if (index === ordered.length) {
      let required = 0;
      let open = 0;
      for (const [key] of assigned) {
        if (ordered.find(candidate => candidate.key === key)?.required) required += 1;
        else open += 1;
      }
      const score = required * requiredWeight + open;
      if (score > bestScore) { bestScore = score; best = new Map(assigned); }
      return;
    }
    const candidate = ordered[index]!;
    for (const span of candidate.spans) {
      if (taken.some(other => spansOverlap(span, other))) continue;
      assigned.set(candidate.key, span);
      visit(index + 1, [...taken, span], assigned);
      assigned.delete(candidate.key);
    }
    visit(index + 1, taken, assigned);
  };
  visit(0, [], new Map());
  return best;
}

/**
 * Resolve durable user-facing prose independently from the semantic run status.
 * The returned text is never truncated. Callers may persist only the bounded
 * decision record and materialize the exact text as an issue comment.
 */
type HeartbeatRunResponseInput = Parameters<typeof chooseHeartbeatRunResponse>[0];

/**
 * The run's response, chosen from its original text: every comparison with comments already posted is over the text
 * as written, never over masked text (two secrets mask alike). The server posts a new comment from it, so that text
 * is masked as the run's events are; a reused comment's text is returned as stored.
 */
export function resolveHeartbeatRunResponse(input: HeartbeatRunResponseInput): ResolvedHeartbeatRunResponse {
  const resolved = chooseHeartbeatRunResponse(input);
  return {
    ...resolved,
    sourceText: resolved.text,
    text: resolved.text !== null && resolved.decision.commentAction !== "reuse"
      ? redactNativeReplyText(resolved.text) : resolved.text,
  };
}

function chooseHeartbeatRunResponse(input: {
  resultJson: Record<string, unknown> | null | undefined;
  /** Server-owned conversation finalization, after normal governance checks. */
  conversationTurnFinished?: boolean;
  /** Server-owned Board comment response wait on an ordinary task, after confirming this run did not create a pending interaction card. */
  boardResponseTurnFinished?: boolean;
  // Fork: the comment's time gives its steering slot (split reply).
  existingComment?: { id: string; body?: string | null; createdAt?: string | Date | null } | null;
  interactionOwnsResponse?: boolean;
  preferFinalResponseOverExistingComment?: boolean;
  nativeConversationFinalResponse?: boolean;
  /** A person's chat reads the model's final prose as the reply even when the run owns a pending card or ends yielded with its turn unfinished (the card stays the action). */
  chatProseBesideCard?: boolean;
  /** A native run: its completed final answer is saved even after an earlier, different explicit comment. */
  nativeFinalAnswer?: boolean;
  /** The company prefix and origin issues.ts uses when it stores an agent's comment links. */
  inventedHostLinkContext?: { companyPrefix: string | null; ownOrigin?: string | null } | null;
  // Fork: the comment's time gives its steering slot (split reply).
  /** The run's own comments, latest first. With `nativeFinalAnswer`, any of them that already holds the final
   * answer stands for it, not only `existingComment`. */
  runComments?: ReadonlyArray<{ id: string; body?: string | null; presentation?: unknown; clientRequestId?: string | null; createdAt?: string | Date | null }> | null;
  // Fork: a reused reply holds an inferred final only in the comment's own heard steering slot (split reply).
  /** The run's heard steering slots, in read order (see readRunSteeringSlots). */
  steeringSlots?: readonly RunSteeringSlot[] | null;
  externalChatResponseWakeSummaryAuthorized?: boolean;
  /** Server-only proof of the exact accepted response after durable status
   * finalization. Never read this capability from provider/context JSON. */
  externalChatCommittedResponseWakeSummaryAuthorized?: boolean;
  externalChatReviewResponseSummaryAuthorized?: boolean;
  finalAgentMessage?: {
    text: string;
    sourceEventId: string | null;
    channel: "final" | "unknown";
    reasonCode?: string;
    bounded?: boolean;
    // Fork: a final's order and wall time place it in a steering slot (split reply).
    seq?: number;
    atMs?: number;
  } | null;
  /** All completed final messages of the run, transcript order or reverse; held reuse records each one the comment holds. */
  runFinalMessages?: ReadonlyArray<{
    text: string;
    sourceEventId?: string | null;
    channel?: "final" | "unknown";
    bounded?: boolean;
    // Fork: a final's order and wall time place it in a steering slot (split reply).
    seq?: number;
    atMs?: number;
  }> | null;
}): ResolvedHeartbeatRunResponse {
  const resultJson = record(input.resultJson);
  const continuationSummary = readAcceptedTaskContinuationSummary(resultJson);
  if (continuationSummary) {
    if (input.interactionOwnsResponse) return {
      text: null,
      decision: decision("none", { commentAction: "none", reasonCodes: ["interaction_owns_response"] }),
    };
    const existing = input.existingComment;
    const reuse = existing?.body === continuationSummary;
    return {
      text: continuationSummary,
      decision: decision("semantic_result_summary", {
        commentAction: reuse ? "reuse" : "create",
        ...(reuse ? { commentId: existing.id } : {}),
        reasonCodes: [resultJson.finalizationReasonCode === "live_continuation_registered"
          ? "accepted_task_continuation_summary" : "accepted_scheduled_monitor_summary"],
      }),
    };
  }
  const rawFinalAgentText = readCommentText(input.finalAgentMessage?.text);
  // A run-log preview is an incomplete copy of the agent's message. It never
  // outranks a complete source; it is posted only when no complete text exists.
  const boundedFinalAgentText =
    rawFinalAgentText &&
    (input.finalAgentMessage?.bounded === true || isBoundedRunEventText(rawFinalAgentText))
      ? rawFinalAgentText
      : null;
  const finalAgentText = boundedFinalAgentText ? null : rawFinalAgentText;
  const explicitProviderFinal = input.finalAgentMessage?.channel === "final";
  const compatibleTerminalAssistant =
    input.finalAgentMessage?.channel === "unknown";
  // Fork: a reused reply stands for the chosen final only in its own heard steering slot (split reply).
  const chosenFinalSlot = input.finalAgentMessage && input.steeringSlots?.length
    ? steeringSlotForRunEvent(input.finalAgentMessage, input.steeringSlots)
    : undefined;
  // Fork: check the chosen final's slot before assigning it to an existing comment (split reply).
  const commentCanHoldChosenFinal = (createdAt?: string | Date | null) =>
    !input.steeringSlots?.length ||
    (input.finalAgentMessage !== undefined &&
      steeringSlotForCommentTime(createdAt, input.steeringSlots) === chosenFinalSlot);
  const resolveCompletedUpstreamResponse = (
    allowCompatibility = true,
    allowYieldedSemanticSummary = false,
  ) => {
    if (
      explicitProviderFinal &&
      finalAgentText &&
      !isStructuredSemanticResultText(finalAgentText)
    ) {
      return {
        text: finalAgentText,
        decision: decision("final_agent_message", {
          sourceEventId: input.finalAgentMessage?.sourceEventId,
          commentAction: "create",
          reasonCodes: [
            input.finalAgentMessage?.reasonCode ??
              "latest_non_empty_completed_final_agent_message",
          ],
        }),
      } satisfies ResolvedHeartbeatRunResponse;
    }

    const adapterFinal = readMarkedAdapterFinalResponse(resultJson);
    if (allowCompatibility && adapterFinal) {
      return {
        text: adapterFinal,
        decision: decision("adapter_final_response", {
          commentAction: "create",
          reasonCodes: ["adapter_output_marked_final"],
        }),
      } satisfies ResolvedHeartbeatRunResponse;
    }

    if (
      allowCompatibility && compatibleTerminalAssistant &&
      finalAgentText &&
      !isStructuredSemanticResultText(finalAgentText)
    ) {
      return {
        text: finalAgentText,
        decision: decision("final_agent_message", {
          sourceEventId: input.finalAgentMessage?.sourceEventId,
          commentAction: "create",
          reasonCodes: [
            input.finalAgentMessage?.reasonCode ??
              "latest_non_empty_completed_terminal_assistant_message",
          ],
        }),
      } satisfies ResolvedHeartbeatRunResponse;
    }

    const semanticSummary = readAcceptedSemanticSummary(
      resultJson,
      allowYieldedSemanticSummary,
    );
    if (semanticSummary) {
      return {
        text: semanticSummary,
        decision: decision("semantic_result_summary", {
          commentAction: "create",
          reasonCodes: boundedFinalAgentText
            ? ["bounded_final_agent_message_replaced_by_semantic_summary"]
            : ["accepted_semantic_result_summary"],
        }),
      } satisfies ResolvedHeartbeatRunResponse;
    }

    if (boundedFinalAgentText && !isStructuredSemanticResultText(boundedFinalAgentText)) {
      // No complete source exists. The visible marker says the text was cut.
      return {
        text: boundedFinalAgentText,
        decision: decision("final_agent_message", {
          sourceEventId: input.finalAgentMessage?.sourceEventId,
          commentAction: "create",
          reasonCodes: ["bounded_final_agent_message_without_complete_source"],
        }),
      } satisfies ResolvedHeartbeatRunResponse;
    }

    const legacyText =
      readCommentText(resultJson.summary) ??
      readCommentText(resultJson.result) ??
      readCommentText(resultJson.message);
    if (allowCompatibility && legacyText && !NARRATION_OPENERS.test(legacyText.trimStart())) {
      return {
        text: legacyText,
        decision: decision("adapter_final_response", {
          commentAction: "create",
          reasonCodes: ["legacy_adapter_summary_compatibility"],
        }),
      } satisfies ResolvedHeartbeatRunResponse;
    }
    return null;
  };

  if (input.preferFinalResponseOverExistingComment === true) {
    if (hasYieldedSemanticResult(resultJson)) {
      const responseWakeSummary =
        input.externalChatResponseWakeSummaryAuthorized === true
          ? readAcceptedExternalChatResponseWakeSummary(
              resultJson,
              input.externalChatReviewResponseSummaryAuthorized === true,
              input.externalChatCommittedResponseWakeSummaryAuthorized === true,
            )
          : null;
      if (responseWakeSummary) {
        return {
          text: responseWakeSummary,
          decision: decision("semantic_result_summary", {
            commentAction: "create",
            reasonCodes: [
              "accepted_external_chat_response_wake_summary",
              "external_chat_final_precedence",
            ],
          }),
        };
      }
      return {
        text: null,
        decision: decision("none", {
          commentAction: "none",
          reasonCodes: ["yielded_control_plane_wait"],
        }),
      };
    }
    const upstream = resolveCompletedUpstreamResponse(
    true,
    input.boardResponseTurnFinished === true,
  );
    if (upstream) {
      return {
        ...upstream,
        decision: {
          ...upstream.decision,
          reasonCodes: [
            ...upstream.decision.reasonCodes,
            "external_chat_final_precedence",
          ],
        },
      };
    }
    return {
      text: null,
      decision: decision("none", {
        commentAction: "none",
        reasonCodes: ["external_chat_final_response_unavailable"],
      }),
    };
  }

  const existingText = readCommentText(input.existingComment?.body);
  if (input.nativeConversationFinalResponse) {
    // With chatProseBesideCard the model's final prose is the reply, even beside a pending card or a yielded unfinished turn; a run with no such prose (a card-only answer) leaves the
    // card to present it. Without the flag, and for a task, the upstream rule holds.
    const finalProse = input.chatProseBesideCard === true && explicitProviderFinal && !!finalAgentText && !isStructuredSemanticResultText(finalAgentText);
    if (!finalProse && (input.interactionOwnsResponse || (hasYieldedSemanticResult(resultJson) && !input.conversationTurnFinished))) return {
      text: null,
      decision: decision("none", { commentAction: "none", reasonCodes: ["interaction_owns_conversation_response"] }),
    };
    const final = resolveCompletedUpstreamResponse(false)
      ?? (input.conversationTurnFinished && compatibleTerminalAssistant && finalAgentText
        && !isStructuredSemanticResultText(finalAgentText) ? {
          text: finalAgentText,
          decision: decision("final_agent_message", { sourceEventId: input.finalAgentMessage?.sourceEventId,
            commentAction: "create", reasonCodes: ["server_finished_conversation_terminal_message"] }),
        } : null);
    if (final) {
      // Fork: reuse an existing comment only when it shares the chosen final's slot (split reply).
      const reuse = !!input.existingComment && commentCanHoldChosenFinal(input.existingComment.createdAt) && (final.text === existingText ||
        savedCommentText(final.text ?? "", input) === savedCommentText(existingText ?? "", input));
      return { ...final, decision: { ...final.decision,
        commentAction: reuse ? "reuse" : "create",
        commentId: reuse ? input.existingComment!.id : null,
        reasonCodes: [...final.decision.reasonCodes, "native_conversation_final_precedence"],
      } };
    }
    if (!existingText) return {
      text: null,
      decision: decision("none", { commentAction: "none", reasonCodes: ["native_conversation_final_response_unavailable"] }),
    };
  }
  // A native run's completed final answer is never lost. Its earlier explicit comment stands for the answer
  // only when that comment already holds the final text; otherwise the final answer is saved as its own reply.
  // (Upstream lets any earlier explicit comment win, which drops a later, different final answer.)
  const savedFinalText = finalAgentText ? savedCommentText(finalAgentText, input) : null;
  const comparableFinal = input.nativeFinalAnswer === true && !!existingText && explicitProviderFinal && !!savedFinalText &&
    !isStructuredSemanticResultText(finalAgentText!);
  // Only this resolver proves that a saved comment holds the final. Keep the exact event
  // on reuse so a later input handback need not repeat that comparison on stored text.
  // The comparison uses the saved form of the final (links rewritten as storage rewrites them).
  // Fork: an existing comment holds the final only when it shares the chosen final's slot (split reply).
  const existingHoldsFinal = comparableFinal && commentCanHoldChosenFinal(input.existingComment?.createdAt) &&
    holdsWholeLines(existingText, savedFinalText!);
  const finalOutsideExisting = comparableFinal && !existingHoldsFinal &&
    !(hasYieldedSemanticResult(resultJson) && !input.conversationTurnFinished);
  // An earlier comment of the same run may already hold the final answer, with a later note after it.
  // Fork: a comment in another heard steering slot cannot hold this chosen final (split reply).
  const answerComment = finalOutsideExisting ? findHeartbeatRunCompletionComment((input.runComments ?? [])
    .filter(comment => commentCanHoldChosenFinal(comment.createdAt) &&
      holdsWholeLines(readCommentText(comment.body) ?? "", savedFinalText!)), input.resultJson) : null;
  const answerText = readCommentText(answerComment?.body);
  // Every final this reused comment holds, as whole lines (the rule above): readers pair the comment
  // to each of them by these source events, not by text (which deletion removes).
  const finalSourceEventId = readCommentText(input.finalAgentMessage?.sourceEventId);
  // Fork: a reused reply holds an inferred final only in the comment's own heard steering slot (split reply). Held ids come from distinct whole-line spans.
  const heldFinal = (commentId: string, text: string, createdAt?: string | Date | null) => {
    if (!explicitProviderFinal || !finalAgentText || !finalSourceEventId || !savedFinalText ||
      !holdsWholeLines(text, savedFinalText)) return {};
    const commentSlot = steeringSlotForCommentTime(createdAt, input.steeringSlots);
    // Fork: never record the chosen final on a comment in another heard steering slot (split reply).
    if (input.steeringSlots?.length && (commentSlot === undefined || commentSlot !== chosenFinalSlot)) return {};
    const chosenSpans = wholeLineSpans(text, savedFinalText);
    if (chosenSpans.length === 0) return {};
    type HeldCandidate = { key: string; required: boolean; spans: readonly WholeLineSpan[] };
    const bySourceEventId = new Map<string, HeldCandidate>();
    bySourceEventId.set(finalSourceEventId, { key: finalSourceEventId, required: true, spans: chosenSpans });
    for (const candidate of input.runFinalMessages ?? [input.finalAgentMessage]) {
      if (!candidate || candidate.channel !== "final" || candidate.bounded) continue;
      const candidateText = readCommentText(candidate.text);
      const savedCandidateText = candidateText ? savedCommentText(candidateText, input) : null;
      const sourceEventId = readCommentText(candidate.sourceEventId);
      // Fork: a reused reply holds an inferred final only in the comment's own heard steering slot (split reply).
      if (!savedCandidateText || !sourceEventId || bySourceEventId.has(sourceEventId)) continue;
      // An inferred held final belongs to this reused reply only in the
      // comment's heard steering slot, where the thread will draw it.
      if (input.steeringSlots?.length && (commentSlot === undefined ||
          steeringSlotForRunEvent(candidate, input.steeringSlots) !== commentSlot)) continue;
      if (!holdsWholeLines(text, savedCandidateText)) continue;
      const spans = wholeLineSpans(text, savedCandidateText);
      if (spans.length === 0) continue;
      bySourceEventId.set(sourceEventId, { key: sourceEventId, required: false, spans });
    }
    // Fork: allocate distinct spans before recording held ids (split reply).
    // Reserve one whole-line span per final, starting with the chosen final, so
    // an earlier answer that only repeats a line inside a later one is not held.
    const assigned = allocateWholeLineSpans([...bySourceEventId.values()]);
    if (!assigned.has(finalSourceEventId)) return {};
    // Fork: a final that is the comment's whole body is held too, even where the chosen final's line
    // sits inside it, so a reader draws the saved body once and a deletion closes both (split reply).
    const bodyLineCount = text.split(/\r?\n/).filter(line => line.trim()).length;
    const holdsWholeBody = (sourceEventId: string) => Boolean(bySourceEventId.get(sourceEventId)?.spans
      .some(span => span.start === 0 && span.end === bodyLineCount));
    const sourceEventIds: string[] = [];
    for (const candidate of input.runFinalMessages ?? [input.finalAgentMessage]) {
      const sourceEventId = readCommentText(candidate?.sourceEventId);
      if (sourceEventId && (assigned.has(sourceEventId) || holdsWholeBody(sourceEventId)) && !sourceEventIds.includes(sourceEventId))
        sourceEventIds.push(sourceEventId);
    }
    if (!sourceEventIds.includes(finalSourceEventId)) sourceEventIds.push(finalSourceEventId);
    return { heldFinal: { commentId, sourceEventId: finalSourceEventId,
      ...(sourceEventIds.length > 1 ? { sourceEventIds } : {}) } };
  };
  if (answerComment && answerText) {
    return {
      text: answerText,
      decision: decision("existing_issue_comment", {
        commentAction: "reuse",
        commentId: answerComment.id,
        sourceEventId: input.finalAgentMessage?.sourceEventId,
        reasonCodes: ["explicit_non_progress_comment_precedence", "run_comment_holds_final_answer"],
      }),
      // Fork: pass the comment's time for its steering slot (split reply).
      ...heldFinal(answerComment.id, answerText, answerComment.createdAt),
    };
  }
  if (input.existingComment && existingText && !finalOutsideExisting) {
    return {
      text: existingText,
      decision: decision("existing_issue_comment", {
        commentAction: "reuse",
        commentId: input.existingComment.id,
        sourceEventId: existingHoldsFinal ? input.finalAgentMessage?.sourceEventId : null,
        reasonCodes: ["explicit_non_progress_comment_precedence"],
      }),
      // Fork: pass the comment's time for its steering slot (split reply).
      ...heldFinal(input.existingComment.id, existingText, input.existingComment.createdAt),
    };
  }

  // A governed wait is not a completed assistant turn. Provider adapters may
  // still emit terminal-looking prose while the control plane is yielding for
  // an interaction; keep that prose in activity and let the durable
  // interaction own the visible waiting state.
  if (
    hasYieldedSemanticResult(resultJson) &&
    !input.conversationTurnFinished &&
    !input.boardResponseTurnFinished
  ) {
    return {
      text: null,
      decision: decision("none", {
        commentAction: "none",
        reasonCodes: ["yielded_control_plane_wait"],
      }),
    };
  }

  const upstream = resolveCompletedUpstreamResponse(
    true,
    input.boardResponseTurnFinished === true,
  );
  if (upstream) return upstream;

  const legacyText =
    readCommentText(resultJson.summary) ??
    readCommentText(resultJson.result) ??
    readCommentText(resultJson.message);

  return {
    text: null,
    decision: decision("none", {
      commentAction: "none",
      reasonCodes: legacyText
        ? ["legacy_adapter_summary_ambiguous"]
        : ["no_user_facing_response"],
    }),
  };
}

export function buildHeartbeatRunIssueComment(
  resultJson: Record<string, unknown> | null | undefined,
): string | null {
  return resolveHeartbeatRunResponse({ resultJson }).text;
}

export function findHeartbeatRunCompletionComment<T extends { id: string; presentation?: unknown; clientRequestId?: string | null }>(
  comments: T[],
  resultJson: Record<string, unknown> | null | undefined,
  replyKey?: string,
): T | null {
  if (replyKey) {
    const exact = comments.find(comment => comment.clientRequestId === replyKey || comment.clientRequestId?.startsWith(`${replyKey}:`));
    if (exact) return exact;
  }
  const completionComments = comments.filter(comment => record(comment.presentation).kind !== "system_notice");
  const receipts = resultJson?.semanticToolReceipts;
  if (!receipts || typeof receipts !== "object" || Array.isArray(receipts)) {
    return completionComments[0] ?? null;
  }

  const generatedCommentIds = new Set<string>();
  for (const receipt of Object.values(receipts)) {
    if (!receipt || typeof receipt !== "object" || Array.isArray(receipt))
      continue;
    const receiptRecord = receipt as Record<string, unknown>;
    const result = receiptRecord.result;
    if (!result || typeof result !== "object" || Array.isArray(result))
      continue;
    const receiptResult = result as Record<string, unknown>;
    if (receiptRecord.operationId === "report_progress") {
      const commentId = receiptResult.commentId;
      if (typeof commentId === "string" && commentId.length > 0) {
        generatedCommentIds.add(commentId);
      }
    } else if (
      receiptRecord.operationId === "register_deliverable" &&
      typeof receiptResult.attachmentId === "string" &&
      receiptResult.commandId === `deliverable-prepared:${receiptResult.attachmentId}` &&
      isCommittedToolReceiptResult(receiptResult) &&
      Array.isArray(receiptResult.entityRefs)
    ) {
      // File preparation binds an attachment to a generated comment. That
      // receipt is not the agent's final answer. Use the server-issued entity
      // references, never the comment's wording, to exclude its comment from
      // final-response deduplication. The attachment and binding stay intact.
      for (const ref of receiptResult.entityRefs) {
        if (typeof ref === "string") generatedCommentIds.add(ref);
      }
    }
  }

  return (
    completionComments.find((comment) => !generatedCommentIds.has(comment.id)) ?? null
  );
}
