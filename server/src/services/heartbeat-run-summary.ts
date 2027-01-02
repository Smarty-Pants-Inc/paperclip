import type {
  RunPresentationDecision,
  RunPresentationSource,
} from "@paperclipai/shared";
import { parseMarkdown, toPlainText, type Content } from "chat";
import { redactNativeReplyText } from "../redaction.js";
import { instancePublicOrigin, mayContainInventedHostLink, relativizeInventedHostLinks } from "./agent-invented-host-links.js";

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
  /** The same words previously answered a different question in this run. */
  distinctAnswer?: boolean;
  decision: RunPresentationDecision;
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

// A closing answer is a normal comment, not a transcript item. The
// native-final namespace would anchor it back at the opening request.
export function nativeClosingReplyKey(runId: string) {
  return `native-closing:${runId}`;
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
  return {
    seq: input.seq,
    text,
    sourceEventId,
    channel: payload.channel,
    ...(replyKey ? { replyKey } : {}),
    ...(stopMarker ? { stopMarker } : {}),
    ...(isBoundedRunEventText(payload.text) ? { bounded: true } : {}),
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

export function hasYieldedSemanticResult(resultJson: Record<string, unknown>) {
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
function holdsWholeLines(text: string, part: string): boolean {
  const lines = (value: string) => value.split(/\r?\n/).map(line => line.trim().replace(/\s+/g, " ")).filter(Boolean).join("\n");
  const whole = lines(part);
  return whole.length > 0 && `\n${lines(text)}\n`.includes(`\n${whole}\n`);
}

const structuredReply = /^(?:[ \t]*(?:\d+[.)]\s|[-+*]\s|>|#{1,6}\s|\x60{3}|~{3}|(?:-{3,}|\*{3,}|_{3,})[ \t]*$)| {4}|\t)/m;

type ReplyPart = {
  raw: string; prose: string | null; comparison?: string; continuesList?: boolean; divider?: boolean; quote?: boolean;
  /** Inline markup open at the start of this slice, if we omit its neighbour. */
  emphasis?: string;
};

/** Compare inline Markdown the same way in posts, finals and recaps.
 * Keep the original syntax for any text that still has to be written. */
function replyStatements(text: string): ReplyPart[] {
  const prose = (value: string) => proseStatements(value).map(raw => ({ raw, prose: raw }));
  const literal = [{ raw: text, prose: null }];
  if (text.length > 16_000) return structuredReply.test(text) ? literal : prose(text);
  const blocks: ReplyPart[] = [];
  let start = 0;
  for (const node of parseMarkdown(text).children) {
    const units = node.type === "list" ? node.children : [node];
    for (const [index, unit] of units.entries()) {
      const end = unit.position?.end.offset;
      if (end == null || end <= start) return literal;
      const raw = text.slice(start, end);
      const exchange = markdownStatements(text, unit, start, end);
      if (exchange) {
        if (unit.type === "listItem" && exchange[0]) exchange[0].continuesList = index > 0;
        blocks.push(...exchange);
      } else if (unit.type === "paragraph") {
        blocks.push(...prose(raw));
      } else {
        let last: Content | undefined = unit;
        while (last?.type === "blockquote" || last?.type === "list" || last?.type === "listItem") {
          last = last.children.at(-1);
        }
        const visible = last?.type === "paragraph" || last?.type === "heading"
          ? toPlainText({ type: "root", children: [last] }) : "";
        blocks.push({ raw, prose: proseStatements(visible).at(-1) ?? null, continuesList: index > 0,
          divider: unit.type === "thematicBreak", quote: unit.type === "blockquote" });
      }
      start = end;
    }
  }
  return blocks.length && !text.slice(start).trim() ? blocks : literal;
}

function proseStatements(text: string) {
  const statements: string[] = [];
  let start = 0;
  for (const match of text.matchAll(/[.!?。！？]["'”’»)\]*_\x60]*(?:[ \t]+\([^()\r\n]*\))?(?=\s|$)|\r?\n(?:[ \t]*\r?\n)+/gu)) {
    const end = match.index + match[0].length;
    const statement = text.slice(start, end);
    if (!statement.trim() || /\b(?:[A-Za-z]|Dr|Mr|Mrs|Ms|Prof|Sr|Jr|St|vs|etc)\.$/i.test(statement)) continue;
    // A label before a question belongs to its subject, not the prompt
    // itself. Keep the separator with the label for exact rendering.
    const label = /[?？]/u.test(match[0])
      ? /^[^\n]+?(?:[:：]|[ \t][-–—])[*_~\x60]*(?=\s+\S)/u.exec(statement.trimStart())
      : null;
    if (label) {
      const split = statement.indexOf(label[0]) + label[0].length;
      statements.push(statement.slice(0, split), statement.slice(split));
    } else {
      statements.push(statement);
    }
    start = end;
  }
  if (text.slice(start).trim()) statements.push(text.slice(start));
  return statements;
}

// Analyse a paragraph or item independently. The same statement may be
// posted in a list and then repeated as plain prose in the closing field.
function markdownStatements(text: string, unit: Content, start: number, end: number): ReplyPart[] | null {
  // Scan and compare in lockstep. Markup can occupy a different amount
  // of space in the source, so retain each span's start in both strings.
  let scan = "", comparison = "";
  const spans: { at: number; from: number; emphasis: string }[] = [];
  const push = (from: number, emphasis: string, value: string, syntax = value) => {
    spans.push({ at: scan.length, from, emphasis });
    scan += syntax;
    comparison += value;
  };
  const append = (node: Content, emphasis: string): boolean => {
    const from = node.position?.start.offset, to = node.position?.end.offset;
    if (from == null || to == null || from < start || to > end) return false;
    if (node.type === "blockquote" || node.type === "list" || node.type === "listItem") {
      // A label and its question may occupy separate paragraphs of one item.
      let boundary = from;
      for (const [i, child] of node.children.entries()) {
        if (i) push(boundary, "", /[:：–—-]$/u.test(scan) ? " " : "\n\n");
        const childEnd = child.position?.end.offset;
        if (childEnd == null || !append(child, emphasis)) return false;
        boundary = childEnd;
      }
      return true;
    }
    if (node.type === "paragraph" || node.type === "heading") {
      return node.children.every(child => append(child, emphasis));
    }
    if (node.type === "strong" || node.type === "emphasis") {
      const content = node.children[0]?.position?.start.offset;
      if (content == null) return false;
      const open = emphasis + text.slice(from, content);
      return node.children.every(child => append(child, open));
    }
    const literal = text.slice(from, to);
    if (node.type === "break") {
      // Both a backslash and two trailing spaces can introduce a break.
      push(from, emphasis, " ");
    } else if (node.type === "text") {
      // Quoted continuations include their prefixes in the source range.
      const raw = node.value === literal ? literal
        : literal.replace(/\n[ \t>]+/g, prefix => prefix.replaceAll(">", " "));
      push(from, emphasis, raw);
    } else if (node.type === "link" || node.type === "inlineCode" || node.type === "delete") {
      // Only the link's visible punctuation can end a statement, not
      // punctuation in its destination. Code and deletions stay literal
      // but can still supply a label ending in a colon or dash.
      const visible = toPlainText({ type: "root", children: [node] });
      const separator = visible.match(/(?:[:：]|[ \t][-–—])$/u)?.[0] ??
        (node.type === "link" ? visible.match(/[.!?。！？]$/u)?.[0] ?? "" : "");
      const label = visible.slice(0, visible.length - separator.length);
      const value = node.type === "link"
        ? JSON.stringify([label, node.url, node.title ?? null]) + separator : literal;
      push(from, emphasis, value, "\uFFFC".repeat(value.length - separator.length) + separator);
    } else return false;
    return true;
  };
  if (!append(unit, "")) return null;
  const pieces = proseStatements(scan);
  if (!pieces.length) return null;
  // A cut never bisects an opaque node. Inside a text span offsets are
  // one-to-one. At the end, keep all the original closing marks.
  let index = 0, at = 0, from = start;
  return pieces.map(piece => {
    const emphasis = at ? spans[index]?.emphasis : undefined;
    const next = at + piece.length;
    while (index + 1 < spans.length && next >= spans[index + 1]!.at) index++;
    const span = spans[index]!;
    const cut = next === scan.length ? end : span.from + (next - span.at);
    const part: ReplyPart = { raw: text.slice(from, cut), prose: piece, comparison: comparison.slice(at, next), emphasis,
      quote: unit.type === "blockquote" };
    from = cut;
    at = next;
    return part;
  });
}

/** Present only what is missing, with each short answer bound to its own question. */
function pendingReply(
  final: string | null,
  closing: string | null,
  posted: readonly { id: string; body?: string | null }[],
  companyPrefix: string | null,
  checkReplay = true,
): { text: string; commentId: string | null; distinctAnswer?: boolean } {
  const key = (text: string) => {
    const stored = mayContainInventedHostLink(text)
      ? relativizeInventedHostLinks(text, { companyPrefix, ownOrigin: instancePublicOrigin() }) : text;
    if (structuredReply.test(stored)) return stored.replace(/^(?:[ \t]*\r?\n)+/, "").trimEnd().replace(/\r\n/g, "\n");
    return stored.trim().replace(/\s+/g, " ").replace(/^(\*\*|__)(.+)\1$/, "$2");
  };
  type Saved = { id: string; body: string; order: number };
  type Piece = ReplyPart & {
    text: string; question: string | null; prompt: symbol | null; answerTo: Piece | null;
    lead: Piece | null; topic: string | null; introducesQuestion?: boolean;
  };
  type Occurrence = { row: Saved | null; piece: Piece; responseTo: Piece | null };
  const answers = new Map<symbol, string>();
  const occurrences = new Map<string, Occurrence[]>();

  const describe = (value: string): Piece[] => replyStatements(value).map(part => {
    const text = key(part.comparison ?? part.raw);
    const visible = part.prose === part.raw ? text : part.prose && key(part.prose);
    const question = visible && /[?？]["'”’»)\]*_\x60]*(?:\s+\([^()]*\))?$/.test(visible) ? visible : null;
    // Two different posts can end with the very same question. Only
    // reuse this identity when the question itself was matched below.
    return { ...part, text, question, prompt: question ? Symbol() : null, answerTo: null, lead: null, topic: question };
  });

  // Bind each answer before comparing messages. A new "No." after a
  // question never matches one written before the question was asked.
  const bareQuestion = (question: string) => question.replace(/\s+\([^()]*\)$/, "");
  // A subject can arrive as its own post or as the last part of the
  // final. Keep it across message boundaries, but not across an answer.
  let pendingLead: Piece | null = null;
  const markSubject = (lead: Piece | null, question: string) => {
    for (let detail = lead; detail; detail = detail.lead) detail.topic = question;
  };
  // An isolated value, even on its own line, can answer a new question.
  // Its appearance before that question is not evidence of a report recap.
  const reportDetail = (piece: Piece) => piece.continuesList !== undefined || /\S\s+\S/.test(piece.text);
  const isLabel = (piece: Piece) => /[:：–—-]$/u.test(piece.text);
  const startsBlock = (piece: Piece) => /^\s*\r?\n/.test(piece.raw) || piece.continuesList !== undefined;
  // Report headings introduce sections. For an ordinary question the
  // safe default is to retain its answer, even when it spans several words.
  const reportSection = (heading: Piece, detail: Piece) =>
    detail.continuesList !== undefined || /^#{1,6}\s|^(?:what|which|where|when|who|why|how)\b/i.test(heading.text);
  const bind = (pieces: Piece[], previous: Piece | null, closing?: Piece[], finalParts?: Piece[], following?: Piece) => {
    if (previous?.question && pieces[0]) {
      const prompt = previous, bare = bareQuestion(previous.question);
      // A quote at the end of the final does not turn a recap of its
      // earlier prose into an answer. A bare summary of a posted quote,
      // however, is not proof that its answer was already posted.
      const recap = finalParts?.some(part => !part.answerTo && !part.question && part.text === pieces[0]!.text);
      const echoes = (part: Piece) => part.question === prompt.question || part.question === bare;
      // A reply used for another prompt isn't an independent report,
      // regardless of how many words it contains.
      const independent = occurrences.get(pieces[0].text)?.some(saved => !saved.piece.answerTo);
      const repeatedPost = (prompt.lead?.text === pieces[0].text && /[:：–—-]$/u.test(pieces[0].text) && closing?.some(echoes)) ||
        (independent && reportDetail(pieces[0]) && (recap || (!prompt.quote && closing?.some(echoes))));
      // When this field introduces the same question again its opening
      // words supply the subject; they do not answer the prior question.
      const echo = pieces.findIndex(echoes);
      if (repeatedPost || (echo >= 0 && (echo <= 1 || independent))) previous = null;
    }
    // Introductions can span multiple posts and both fields. When the
    // next field starts with the tail of a report, align that overlap
    // instead of counting the repeated tail as a new subject.
    let lead: Piece | null = pendingLead;
    const first = pieces.find(part => !part.divider);
    if (first && !first.question) {
      for (let detail: Piece | null = lead; detail; detail = detail.lead) {
        if (detail.text === first.text) {
          lead = detail.lead;
          break;
        }
      }
    }
    let inAnswer = false;
    // Earlier parts in this same comment count just as earlier posts do.
    const seen = new Set<string>();
    for (const [i, piece] of pieces.entries()) {
      if (piece.divider) continue;
      // Only an independently repeated block is a report recap. A
      // sentence inside another paragraph can still answer the prompt.
      const reportBlock = i > 0 && previous && !previous.quote && closing && reportDetail(piece) &&
        reportSection(previous, piece) && startsBlock(piece) && occurrences.get(piece.text)?.some(saved => !saved.piece.answerTo) &&
        closing.some((detail, j) => detail.text === piece.text &&
          (j === 0 || startsBlock(detail)) && (!closing[j + 1] || startsBlock(closing[j + 1]!)));
      // Compare introductions only between matching questions. An
      // explanation or answer on its own must stay bound to its question.
      const next = pieces[i + 1] ?? closing?.[0] ?? following;
      // A closing field can restate the last question and answer. That
      // doesn't turn the answer at the end of a post into a heading.
      const echo = fields.some((field, index) => next === field[0] &&
        piece.text === (field[1] ?? fields[index + 1]?.[0])?.text);
      const newSubject = previous?.lead && !piece.question && next?.question === previous.question && !echo &&
        (reportDetail(piece) || !reportDetail(previous.lead)) && !occurrences.has(piece.text) && !seen.has(piece.text);
      seen.add(piece.text);
      piece.answerTo = piece.question || reportBlock || newSubject ? null : previous;
      if (inAnswer && (startsBlock(piece) || isLabel(piece))) {
        // Only the paragraph containing the answer belongs to it. A later
        // paragraph can introduce a different subject in this same field.
        lead = null;
        inAnswer = false;
      }
      piece.lead = lead;
      if (piece.question) {
        if (lead && lead === pieces[i - 1]) lead.introducesQuestion = true;
        markSubject(lead, piece.question);
        lead = null;
        inAnswer = false;
      } else if (piece.answerTo) {
        // Unless the closing question could start a new exchange, the
        // rest of a labelled answer's paragraph is still its explanation.
        const prompt = piece.answerTo;
        lead = null;
        inAnswer = !prompt.lead || (isLabel(prompt.lead) &&
          !fields[1]?.some(part => part.question === prompt.question));
      } else {
        lead = piece;
      }
      previous = piece.question ? piece : null;
    }
    pendingLead = inAnswer ? null : lead;
    const upcoming = closing?.find(part => part.question);
    if (pendingLead && upcoming?.question) markSubject(pendingLead, upcoming.question);
    return previous;
  };
  // Index complete statements, not words or character ranges. A saved
  // statement can occur at either edge or inside a later report. Keep the
  // adjacent answer too: "Ready? No." must not erase the prompt in "Ready? Yes."
  let recordedResponse: Piece | null = null;
  const remember = (pieces: Piece[], row: Saved | null) => {
    for (const piece of pieces) {
      if (piece.answerTo?.prompt) answers.set(piece.answerTo.prompt, piece.text);
      if (piece.question) recordedResponse = null;
      else if (piece.answerTo) recordedResponse = piece.answerTo;
      const entry = { row, piece, responseTo: recordedResponse };
      const index = (value: string) => {
        const list = occurrences.get(value) ?? [];
        list.push(entry);
        occurrences.set(value, list);
      };
      index(piece.text);
      // A question printed in a quote, list or with a qualifier
      // also covers a later plain question, never the reverse.
      if (piece.question) {
        const bare = bareQuestion(piece.question);
        if (bare !== piece.text) index(bare);
        if (piece.question !== bare && piece.question !== piece.text) index(piece.question);
      }
    }
  };

  // The query returns newest first. An answer may be a separate comment.
  let preceding: Piece | null = null;
  const history: { piece: Piece; row: Saved | null }[] = [];
  const fields = [final, closing].flatMap(value => value ? [describe(value)] : []);
  // Whole-message identity takes precedence over any inference from
  // fragments. Replaying the same field must not change its meaning.
  const identical = (a: Piece[], b: Piece[]) => a.length === b.length &&
    a.every((part, i) => part.text === b[i]!.text);
  if (fields.length === 2 && identical(fields[0]!, fields[1]!)) fields.pop();
  const rows = [...posted].reverse().flatMap(row => row.body?.trim()
    ? [{ id: row.id, body: row.body, parts: describe(row.body) }] : []);
  for (const [order, row] of rows.entries()) {
    const pieces = row.parts;
    let following = rows[order + 1]?.parts[0] ?? fields[0]?.[0];
    if (!rows[order + 1] && fields[0]?.length === 1 && following?.text === pieces.at(-1)?.text) following = fields[1]?.[0];
    preceding = bind(pieces, preceding, undefined, undefined, following);
    const saved = { id: row.id, body: row.body, order };
    for (const piece of pieces) history.push({ piece, row: saved });
    remember(pieces, saved);
  }

  // A summary can repeat just the last paragraph or question. If both
  // versions introduce the same question, compare their introductions
  // backwards to the shorter boundary. A new subject starts a new exchange.
  // A separate delivery notice or continuation of the last answer can
  // precede a recap. Never treat an explicit introduction in the same
  // field as such a notice.
  // A reference can follow the answer in its own post. An explicit
  // heading must still refer to this subject, not a different one.
  const referenceNote = (piece: Piece, label?: Piece | null) => {
    const note = /^(?:([^:?!\n]+):\s+)?(?:see|read|consult|refer to)\s+\[[^\]\n]+\]\([^\n]+\)[.!]?$/iu.exec(piece.raw.trim());
    if (!note) return false;
    if (!note[1]) return true;
    if (!label || !isLabel(label)) return false;
    const topic = label.text.slice(0, -1).trim();
    return note[1] === topic || note[1].startsWith(topic + " ");
  };
  const isAside = (piece: Piece, label?: Piece | null) => !piece.introducesQuestion && (
    /\b(?:attached|uploaded|posted|passed)\s*[.!]$/iu.test(piece.text) ||
    /^(?:(?:it|they)\s+(?:still|needs?|must|cannot)|(?:(?:this|that|it) is )?because|therefore)\s/i.test(piece.text) ||
    referenceNote(piece, label)
  );
  const subject = (piece: Piece | null) => {
    while (piece && isAside(piece)) piece = piece.lead;
    return piece;
  };
  const sameLead = (a: Piece | null, b: Piece | null) => {
    for (let left = subject(a), right = subject(b); left && right; left = subject(left.lead), right = subject(right.lead)) {
      if (left.text !== right.text) return false;
    }
    return true;
  };
  const sameSubject = (part: Piece, saved: Piece) => {
    if (!part.question && (!part.topic || part.topic !== saved.topic)) return true;
    // A new introduction must not inherit the answer to an earlier
    // standalone question, even if the latter was quoted.
    if (part.lead && !saved.lead && saved.prompt && answers.has(saved.prompt)) return false;
    return sameLead(part.lead, saved.lead);
  };

  // A committed copy can cover both fields with a shared sentence
  // at the join. Recognize it before interpreting a trailing paragraph
  // as the subject of another question.
  const latest = history.at(-1);
  const [opening, ending] = fields;
  if (latest?.row && opening && ending) {
    const join = history.length - ending.length;
    if (join >= 0 && ending.every((p, i) => p.text === history[join + i]!.piece.text)) {
      // The receipt may lag more than one write. Align the two fields
      // against the saved tail, allowing overlap but not a gap.
      const limit = Math.min(join, history.length - opening.length);
      for (let start = Math.max(0, join - opening.length); start <= limit; start++) {
        if (!opening.every((p, i) => p.text === history[start + i]!.piece.text)) continue;
        if ((opening.length > 1 && history[start]!.piece.answerTo) ||
            history.some(({ piece }, i) => i > start && piece.answerTo === history[i - 1]!.piece)) {
          return { text: latest.row.body, commentId: latest.row.id };
        }
      }
    }
  }

  // Wording can identify a correction even when the new destination
  // must be saved. Never use this weaker comparison for deduplication.
  const sameLinkWording = (a: Piece, b: Piece) => a.raw.includes("](") && b.raw.includes("](") &&
    key(toPlainText(parseMarkdown(a.raw.trim()))) === key(toPlainText(parseMarkdown(b.raw.trim())));
  const savedPrefix = (parts: Piece[], newText: boolean) => {
    // A bare question refers to its latest occurrence. An older, longer
    // answer is not a better match for a newer, partially written one.
    const head = parts[0];
    const current = head?.question && occurrences.get(head.text)?.at(-1)?.piece.prompt;
    for (let start = history.length - 1; start >= 0; start--) {
      const first = history[start]!.piece;
      if (first.text !== head?.text) continue;
      if (current && first.prompt !== current) return;
      let size = 0, answerEnd = 0;
      while (size < parts.length && start + size < history.length) {
        const { piece } = history[start + size]!;
        if (piece.text !== parts[size]!.text) break;
        if (!answerEnd && size && piece.answerTo?.prompt && piece.answerTo.prompt === history[start + size - 1]!.piece.prompt) {
          answerEnd = size + 1;
        }
        size++;
      }
      const wholeTail = !newText && size === parts.length && start + size === history.length;
      const barePrompt = parts.length === 1 && first.lead && first.prompt && answers.has(first.prompt);
      if (!wholeTail && ((!answerEnd && !barePrompt) || preceding)) continue;
      // Compare the whole introduction, not its shape. A separate
      // delivery update isn't a new subject. Look past it rather than
      // forgetting a new introduction immediately before it.
      let lead = pendingLead;
      const details = new Set(history.slice(start + answerEnd, start + size).map(({ piece }) => piece));
      // A corrected explanation still belongs to this exchange. Only
      // exact statements above are eligible to be omitted from the reply.
      if (lead && size && !newText && parts === ending) {
        for (let i = size; i < parts.length && start + i < history.length; i++) {
          const saved = history[start + i]!.piece, repeat = parts[i]!;
          if (saved.question || (saved.text !== repeat.text && !sameLinkWording(saved, repeat))) break;
          details.add(saved);
        }
      }
      while (lead && !details.has(lead) && isAside(lead, first.lead)) lead = lead.lead;
      const continuation = lead && details.has(lead);
      const changed = lead && first.topic && !continuation &&
        (first.lead ? !sameLead(lead, first.lead) : !!first.question);
      // A correction can retain later sentences from the same explanation.
      // Once the two versions diverge, those sentences belong with the edit.
      const replaced = history[start + size];
      const revisesDetail = answerEnd > 0 && replaced && parts[size] &&
        sameLinkWording(replaced.piece, parts[size]!);
      return { start, size, distinct: Boolean(!wholeTail && changed), revisesDetail };
    }
  };

  // Align both fields with one saved exchange. The closing recap can
  // start before the final (a label), inside it, or at its explanation.
  const matchRecap = (short: Piece[], recap: Piece[]): { correction?: Piece } | null => {
    const copy = savedPrefix(recap, false);
    const saved = copy && !copy.distinct ? copy.size : 0;
    const covered = recap.some((_, i) => {
      const labelled = !history.length && i > 0 && isLabel(recap[i - 1]!) && short[0]?.question;
      return (labelled || i + short.length <= saved) && short.every((part, j) => part.text === recap[i + j]?.text);
    });
    if (covered) return {};

    // A recap may omit the prompt or answer. Only bridge that gap with
    // the last answered question, and require the exact final there.
    const prompt = history.findLastIndex(({ piece }) => piece.question);
    if (prompt < 0 || history[prompt + 1]?.piece.answerTo !== history[prompt]!.piece) return null;
    const start = history.findLastIndex(({ piece }, i) => piece.text === short[0]?.text &&
      i + short.length > prompt && i + short.length <= history.length &&
      short.every((part, j) => part.text === history[i + j]!.piece.text));
    if (start < 0) return null;

    // Account for the remaining saved statements, except independent
    // notes. Only the exact final is omitted; a corrected link stays.
    let end = history.length;
    while (end > prompt + 2 && isAside(history[end - 1]!.piece)) end--;
    const through = Math.max(start + short.length, prompt + 2);
    for (let i = Math.max(0, end - recap.length); i < history.length && i <= through; i++) {
      let correction: Piece | undefined;
      let j = i;
      for (; j < history.length && j - i < recap.length; j++) {
        const prior = history[j]!.piece, part = recap[j - i]!;
        if (prior.text === part.text) continue;
        if (j <= prompt + 1 || !sameLinkWording(prior, part)) break;
        correction ??= part;
      }
      if (j > i && j >= end) return { correction };
    }
    return null;
  };
  const recap = opening && ending && matchRecap(opening, ending);
  if (recap) fields.shift();

  let reuse: Saved | null = null;
  let text = "", last: Piece | undefined;
  let responseTo: Piece | null = recordedResponse;
  for (const [field, pieces] of fields.entries()) {
    const match = savedPrefix(pieces, Boolean(text));
    if (match && !match.distinct) {
      const { start, size } = match;
      const { row } = history[start + size - 1]!;
      if (row && (!reuse || row.order > reuse.order)) reuse = row;
      if (size === pieces.length) {
        fields[field] = history.slice(start, start + size).map(entry => entry.piece);
        const tail = fields[field]!.at(-1);
        if (tail?.question) preceding = tail;
        // A repeated final may be the only link between its saved answer
        // and an explanation arriving in the closing field.
        for (const part of fields[field]!) {
          if (part.question) responseTo = null;
          else if (part.answerTo) responseTo = part.answerTo;
        }
        continue;
      }
      pendingLead = null;
    }
    const openPrompt = preceding;
    preceding = bind(pieces, preceding, fields[field + 1], fields[field - 1]);
    let firstNew = true;
    let correcting = false;
    for (const [i, part] of pieces.entries()) {
      if (part.question) responseTo = null;
      else if (part.answerTo) responseTo = part.answerTo;
      const inMatch = match && i < match.size;
      if (inMatch && !match.distinct) {
        part.prompt = history[match.start + i]!.piece.prompt;
        continue;
      }
      if (match && !match.distinct && i === match.size) correcting = Boolean(match.revisesDetail);
      if (part.question || startsBlock(part)) correcting = false;
      if (part === recap?.correction) correcting = true;
      const next = pieces[i + 1];
      // A closing question may already be a standalone post, including
      // when the final has since answered it. Do not reinterpret that
      // answer as a new introduction and ask the same question again.
      const coveredLead = firstNew && part.question && !next && !fields[field + 1];
      const before = i ? pieces[i - 1] : openPrompt;
      const afterQuestion = before?.question && (before.prompt === openPrompt?.prompt || before === last) ? before : null;
      const candidates = occurrences.get(part.text);
      const current = part.question && !part.lead && candidates?.at(-1)?.piece.prompt;
      const previous = !inMatch && !correcting && candidates?.findLast(({ piece, responseTo: prior }) => {
        if (current && current !== piece.prompt) return false;
        // A change of subject may itself be phrased as a question.
        if (part.question && afterQuestion && piece.prompt !== afterQuestion.prompt &&
            (next?.answerTo || (!next && fields[field + 1]?.length)) &&
            fields[field + 1]?.at(-1)?.question !== afterQuestion.question) return false;
        // A repeated answer can have more than one sentence. Don't strip
        // its explanation using the same words under a different subject.
        if (responseTo && prior && responseTo.prompt !== prior.prompt && !(part.topic && subject(responseTo.lead) === piece)) return false;
        const answer = piece.prompt && answers.get(piece.prompt);
        const alreadyCovered = coveredLead && ((!answer && (!piece.lead || !part.lead)) ||
          (!text && !piece.lead && !piece.quote));
        return (alreadyCovered || sameSubject(part, piece)) &&
          (!part.answerTo || piece.answerTo?.prompt === part.answerTo.prompt) &&
          (!answer || !next?.answerTo || answer === next.text);
      });
      if (previous) {
        if (part.emphasis && !firstNew && last === before) text += [...part.emphasis].reverse().join("");
        if (part.question) part.prompt = previous.piece.prompt;
        // Replaying a saved answer does not introduce a new subject
        // for the question repeated by the summary.
        if (pendingLead === part && previous.piece.answerTo) pendingLead = null;
        // A recap can point back at the question. When recovery finds
        // both rows, keep the receipt on the later answer.
        if (previous.row && (!reuse || previous.row.order > reuse.order)) reuse = previous.row;
        continue;
      }
      // Keep the original newline when the summary extends the final list.
      const continues = part.continuesList && i > 0 && pieces[i - 1]!.text === last?.text;
      if (firstNew && !continues) {
        if (text) text += "\n\n";
        const raw = i ? part.raw.replace(/^(?:[ \t]*\\?\r?\n)+/, "").replace(/^ {1,3}(?! )/, "") : part.raw;
        if (part.emphasis) text += part.emphasis + raw.trimStart();
        else text += part.quote && !raw.trimStart().startsWith(">") ? "> " + raw : raw;
      } else if (part.emphasis && last !== before) {
        text += part.raw.replace(/^(\s*)/, "$1" + part.emphasis);
      } else {
        text += part.raw;
      }
      // The closing field can repeat part of the final, across a
      // boundary between a saved row and text selected for delivery.
      if (fields[field + 1]) history.push({ piece: part, row: null });
      last = part;
      firstNew = false;
    }
    remember(pieces, null);
  }
  if (!text && reuse) return { text: reuse.body, commentId: reuse.id };
  text = text.trimEnd();
  // The lower-level same-run body check cannot tell two answers apart.
  // Use one stable completion key in both live presentation and recovery.
  const identity = key(text);
  // A crash can leave the final comment committed without its receipt.
  // Reconstruct the proposed write once without that last row. Only its
  // full body confirms delivery; a question alone cannot prove an answer.
  if (checkReplay && posted[0]?.body && text && (last?.question || rows.at(-1)?.parts.some(part =>
    part.text === last?.text || (last?.answerTo && part.lead?.text === last.text)))) {
    const prior = pendingReply(final, closing, posted.slice(1), companyPrefix, false);
    if (!prior.commentId && key(prior.text) === key(posted[0].body)) {
      return { text: posted[0].body, commentId: posted[0].id };
    }
  }
  const distinctAnswer = posted.some(row => row.body && key(row.body) === identity);
  return { text, commentId: null, distinctAnswer };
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
  /** Ordinary questions from earlier chat turns are not governance gates. */
  earlierChatQuestion?: boolean;
  /** Server-verified response to a direct Board comment, independent of who owns a pending card. */
  boardResponseTurnFinished?: boolean;
  companyPrefix?: string | null;
  /** Earlier finals in a steered turn have no closing summary of their own. */
  beforeClosingMessage?: boolean;
  existingComment?: { id: string; body?: string | null } | null;
  interactionOwnsResponse?: boolean;
  preferFinalResponseOverExistingComment?: boolean;
  nativeConversationFinalResponse?: boolean;
  /** A person's chat reads the model's final prose as the reply even when the run owns a pending card or ends yielded with its turn unfinished (the card stays the action). */
  chatProseBesideCard?: boolean;
  /** A native run: its completed final answer is saved even after an earlier, different explicit comment. */
  nativeFinalAnswer?: boolean;
  /** The run's own comments, latest first. With `nativeFinalAnswer`, any of them that already holds the final
   * answer stands for it, not only `existingComment`. */
  runComments?: ReadonlyArray<{ id: string; body?: string | null; presentation?: unknown; clientRequestId?: string | null;
    createdAt?: Date; authorAgentId?: string | null }> | null;
  /** A task's turn that itself ended waiting (`waitingTurnPresentsAnswer`), whose closing message is still its answer. */
  waitingTurnFinished?: boolean;
  /** The closing message as `addComment` saves it, if that differs: it shortens a link on a made-up Paperclip host. */
  finalTextAsSaved?: string | null;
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
  } | null;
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
  const explicitFinal = explicitProviderFinal && finalAgentText && !isStructuredSemanticResultText(finalAgentText);
  const native = record(resultJson.nativeResult);
  const wait = record(native.continuation);
  const responseWait = input.nativeFinalAnswer &&
    ((input.boardResponseTurnFinished && resultJson.finalizationReasonCode !== "board_response_waiting") ||
     (input.nativeConversationFinalResponse && input.conversationTurnFinished &&
      (resultJson.finalizationReasonCode === "governed_response_waiting" || input.earlierChatQuestion))) &&
    native.schema === "paperclip.run_result.v1" && native.reportedWorkDisposition === "yielded" &&
    wait.kind === "response_wake" && Array.isArray(native.attentionRequests) && native.attentionRequests.length === 0;
  if (responseWait) {
    const posted = replyComments(input.runComments ?? (input.existingComment ? [input.existingComment] : []),
      resultJson, { includeProgress: true });
    // A compatibility item is not an explicit final. When the agent already
    // posted its answer, keep the accepted closing text without promoting
    // unphased narration to a reply. Never post a generated parking notice.
    const closing = input.beforeClosingMessage || String(wait.idempotencyKey).startsWith("interaction-response:")
      ? null : readCommentText(native.summary)?.trim() || null;
    const final = explicitFinal ? finalAgentText : null;
    // An accepted summary may itself contain the unphased answer. Only
    // publish the summary in that case, never the unqualified event.
    const confirmed = compatibleTerminalAssistant && (posted.some(row => row.body?.trim()) ||
      (finalAgentText && closing && replyStatements(closing).some(part => part.raw.trim() === finalAgentText.trim())));
    if (final || (closing && (!input.finalAgentMessage || confirmed))) {
      const reply = pendingReply(final, closing, posted, input.companyPrefix ?? null);
      return {
        text: reply.text,
        ...(reply.distinctAnswer && { distinctAnswer: true }),
        decision: decision(final ? "final_agent_message" : "semantic_result_summary", {
          sourceEventId: final ? input.finalAgentMessage?.sourceEventId : null,
          commentAction: reply.commentId ? "reuse" : "create", commentId: reply.commentId,
          reasonCodes: [final ? "final_agent_message_with_closing_summary" : "accepted_semantic_result_summary"],
        }),
      };
    }
  }
  if (input.boardResponseTurnFinished && input.interactionOwnsResponse && !explicitFinal) {
    return { text: null, decision: decision("none", { commentAction: "none", reasonCodes: ["interaction_owns_response"] }) };
  }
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
      const reuse = !!input.existingComment && final.text === existingText;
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
  // Fork: a task's turn that ended waiting posts its agent's closing message, whole. Never the finish's summary, which can be the server's
  // own line. If a comment of this run already holds the message, a progress report too, all stays as without this rule.
  if (input.waitingTurnFinished && explicitProviderFinal && finalAgentText &&
    !isStructuredSemanticResultText(finalAgentText) &&
    !input.runComments?.some(comment => [finalAgentText, input.finalTextAsSaved ?? finalAgentText].some(text =>
      holdsWholeLines(readCommentText(comment.body) ?? "", text)))) {
    return resolveCompletedUpstreamResponse()!;
  }
  // A native run's completed final answer is never lost. Its earlier explicit comment stands for the answer
  // only when that comment already holds the final text; otherwise the final answer is saved as its own reply.
  // (Upstream lets any earlier explicit comment win, which drops a later, different final answer.)
  const comparableFinal = input.nativeFinalAnswer === true && !!existingText && explicitProviderFinal && !!finalAgentText &&
    !isStructuredSemanticResultText(finalAgentText);
  // Only this resolver proves that a saved comment holds the final. Keep the exact event
  // on reuse so a later input handback need not repeat that comparison on stored text.
  const existingHoldsFinal = comparableFinal && holdsWholeLines(existingText, finalAgentText);
  const finalOutsideExisting = comparableFinal && !existingHoldsFinal &&
    !(hasYieldedSemanticResult(resultJson) && !input.conversationTurnFinished);
  // An earlier comment of the same run may already hold the final answer, with a later note after it.
  const answerComment = finalOutsideExisting ? findHeartbeatRunCompletionComment((input.runComments ?? [])
    .filter(comment => holdsWholeLines(readCommentText(comment.body) ?? "", finalAgentText!)), input.resultJson) : null;
  const answerText = readCommentText(answerComment?.body);
  if (answerComment && answerText) {
    return {
      text: answerText,
      decision: decision("existing_issue_comment", {
        commentAction: "reuse",
        commentId: answerComment.id,
        sourceEventId: input.finalAgentMessage?.sourceEventId,
        reasonCodes: ["explicit_non_progress_comment_precedence", "run_comment_holds_final_answer"],
      }),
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
  return replyComments(comments, resultJson, { includeProgress: false })[0] ?? null;
}

function replyComments<T extends { id: string; presentation?: unknown }>(
  comments: readonly T[],
  resultJson: Record<string, unknown> | null | undefined,
  options: { includeProgress: boolean },
): T[] {
  const completionComments = comments.filter(comment => record(comment.presentation).kind !== "system_notice");
  const receipts = resultJson?.semanticToolReceipts;
  if (!receipts || typeof receipts !== "object" || Array.isArray(receipts)) return completionComments;

  const generatedCommentIds = new Set<string>();
  for (const receipt of Object.values(receipts)) {
    if (!receipt || typeof receipt !== "object" || Array.isArray(receipt))
      continue;
    const receiptRecord = receipt as Record<string, unknown>;
    const result = receiptRecord.result;
    if (!result || typeof result !== "object" || Array.isArray(result))
      continue;
    const receiptResult = result as Record<string, unknown>;
    if (!options.includeProgress && receiptRecord.operationId === "report_progress") {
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

  return completionComments.filter(comment => !generatedCommentIds.has(comment.id));
}
