import { PROVIDER_ACTIVITY_PRESENTATIONS, type ProviderActivityEventType } from "@paperclipai/shared/provider-activity-presentations";
import type { HeartbeatRunEvent } from "@paperclipai/shared";
import type { TranscriptEntry } from "@/adapters";

type TranscriptToolDetail = NonNullable<Extract<TranscriptEntry, { kind: "tool_call" }>["detail"]>;
import { isRunLogOnlyProviderEvent } from "./run-log-only-events";
import { createBridgeCallPairing } from "@paperclipai/shared/bridge-call-pairing";
import { canonicalRunnerItemId as normalizedItemId, canonicalRunnerToolResult, canonicalRunnerItemText, canonicalRunnerEventId, canonicalRunnerContentVersion, canonicalRunnerChannel, suppressStructuredFinalDelta, structuredResultSummary } from "@/adapters/paperclip-runner/canonical-runner-items";
import { workspaceChangeEntry } from "@/adapters/paperclip-runner/workspace-change-entry";
import { createUnifiedDiffClassifier } from "@/components/task-chat/diff-lines";

function record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}

function text(value: unknown): string | null {
  return typeof value === "string" && value.length > 0 ? value : null;
}

function finiteNumber(value: unknown): number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : 0;
}

function normalizedItem(payload: Record<string, unknown>): Record<string, unknown> {
  return record(payload.item) ?? payload;
}

function normalizedItemKind(payload: Record<string, unknown>): string {
  const item = normalizedItem(payload);
  return (text(payload.kind) ?? text(item.kind) ?? text(item.type) ?? "")
    .replaceAll("_", "")
    .toLowerCase();
}

function isAssistantItemKind(kind: string): boolean {
  return kind === "agentmessage" || kind === "assistantmessage";
}

function normalizedItemText(payload: Record<string, unknown>): string | null {
  return canonicalRunnerItemText(payload) || null;
}

function isTruncatedAssistantSnapshot(
  payload: Record<string, unknown>,
  completedText: string | null,
): boolean {
  return payload.truncated === true
    || (completedText !== null && completedText.endsWith("…[truncated]"));
}

function providerMessageId(payload: Record<string, unknown>): string | null {
  return text(payload.providerItemId) ?? text(record(payload.update)?.providerItemId);
}

function assistantChannel(
  payload: Record<string, unknown>,
  fallback: "progress" | "final" | "unknown" = "unknown",
): "progress" | "final" | "unknown" {
  const value = canonicalRunnerChannel(payload, fallback);
  return value === "progress" || value === "final" || value === "unknown" ? value : fallback;
}

function reasoningChannel(
  payload: Record<string, unknown>,
  fallback: "summary" | "detail" | "unknown" = "unknown",
): "summary" | "detail" | "unknown" {
  const value = canonicalRunnerChannel(payload, fallback);
  return value === "summary" || value === "detail" || value === "unknown" ? value : fallback;
}

interface ItemIdentity {
  kind: string;
  assistantChannel: "progress" | "final" | "unknown";
  reasoningChannel: "summary" | "detail" | "unknown";
}

function resolveItemIdentity(
  payload: Record<string, unknown>,
  previous?: ItemIdentity,
): ItemIdentity {
  return {
    kind: normalizedItemKind(payload) || previous?.kind || "",
    assistantChannel: assistantChannel(payload, previous?.assistantChannel),
    reasoningChannel: reasoningChannel(payload, previous?.reasoningChannel),
  };
}

function isItemIdentityEvent(eventType: string): boolean {
  return eventType === "item.started"
    || eventType === "item.delta"
    || eventType === "item.completed";
}

/**
 * Codex plan mode wraps a streaming plan item in `<proposed_plan>` tags. Only
 * that outer wrapper is removed; example tags inside the plan stay text.
 */
function proposedPlanMarkdown(value: string): string {
  const trimmed = value.trim();
  const open = /^<proposed_plan>[ \t]*(?:\n|$)/i.exec(trimmed);
  if (!open) return trimmed;
  return trimmed.slice(open[0].length).replace(/(?:^|\n)[ \t]*<\/proposed_plan>[ \t]*$/i, "").trim();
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

function withoutProposedPlanBlock(value: string): string {
  const { plan, rest, unclosedStart } = splitProposedPlanBlock(value);
  if (plan !== null) return rest;
  // A stored preview can end inside the block; hide its cut-off remainder.
  return unclosedStart === null ? value : value.slice(0, unclosedStart).trim();
}

function planProposalEntry(
  ts: string,
  eventType: string,
  proposalId: string,
  markdown: string,
  completed: boolean,
  payload: Record<string, unknown>,
): TranscriptEntry {
  return {
    kind: "provider_activity",
    ts,
    family: "plan_proposal",
    eventType,
    status: completed ? "completed" : "running",
    title: "Plan",
    summary: completed ? "Proposed a plan" : "Writing a plan",
    payload: { ...payload, proposalId, markdown, status: completed ? "completed" : "streaming" },
  };
}

const TOOL_EXECUTION_SCHEMA = "paperclip.tool.execution.v1";
const RUN_RESULT_SCHEMA = "paperclip.run_result.v1";
const RUN_TERMINAL_SCHEMA = "paperclip.prp.terminal.v1";

function canonicalQuestionSet(
  value: unknown,
): Extract<TranscriptEntry, { kind: "runtime_request" }>["questionSet"] {
  const candidate = record(value);
  if (
    !candidate
    || candidate.schema !== "paperclip.question_set.v1"
    || !Array.isArray(candidate.questions)
    || candidate.questions.length === 0
  ) return null;
  const valid = candidate.questions.every((rawQuestion) => {
    const question = record(rawQuestion);
    return Boolean(
      question
      && text(question.id)
      && text(question.prompt)
      && typeof question.required === "boolean"
      && (
        question.answerMode === "single_select"
        || question.answerMode === "multi_select"
        || question.answerMode === "text"
      ),
    );
  });
  return valid
    ? structuredClone(candidate) as unknown as NonNullable<
        Extract<TranscriptEntry, { kind: "runtime_request" }>["questionSet"]
      >
    : null;
}

function canonicalQuestionResponse(
  value: unknown,
): Extract<TranscriptEntry, { kind: "runtime_request" }>["response"] {
  const candidate = record(value);
  return candidate
    && candidate.schema === "paperclip.question_response.v1"
    && record(candidate.answers)
    ? structuredClone(candidate) as unknown as NonNullable<
        Extract<TranscriptEntry, { kind: "runtime_request" }>["response"]
      >
    : null;
}

function verificationStatus(value: unknown): "passed" | "failed" | "not_run" {
  return value === "passed" || value === "failed" ? value : "not_run";
}

function runtimeRequestEntry(input: {
  eventType: string;
  envelope: Record<string, unknown>;
  payload: Record<string, unknown>;
  ts: string;
  previous?: Extract<TranscriptEntry, { kind: "runtime_request" }>;
}): Extract<TranscriptEntry, { kind: "runtime_request" }> | null {
  const request = record(input.payload.request) ?? input.payload;
  const requestId = text(request.requestId) ?? text(input.payload.requestId);
  if (!requestId) return null;
  const suffix = input.eventType.split(".").at(-1);
  // The lifecycle event is authoritative. ACP delivery receipts carry
  // status:"delivered" in their payload, which must not reopen a resolved
  // request as pending just because it is not a UI lifecycle status.
  const rawStatus = suffix === "resolved" || suffix === "expired" || suffix === "cancelled"
    ? suffix
    : text(request.status) ?? suffix;
  const resolvedAction = text(request.action)
    ?? text(input.payload.action)
    ?? input.previous?.resolvedAction
    ?? null;
  const lifecycleStatus = rawStatus === "resolved"
    || rawStatus === "expired"
    || rawStatus === "cancelled"
    ? rawStatus
    : "pending";
  const status = lifecycleStatus === "resolved"
    && (resolvedAction === "cancel" || resolvedAction === "decline")
    ? "cancelled"
    : lifecycleStatus;
  const rawKind = text(request.requestKind) ?? input.previous?.requestKind ?? null;
  const requestKind = rawKind === "runtime"
    || rawKind === "command_approval"
    || rawKind === "file_approval"
    || rawKind === "permission_approval"
    || rawKind === "user_input"
    || rawKind === "elicitation"
    ? rawKind
    : null;
  const rawType = text(request.type) ?? input.previous?.requestType ?? "permission";
  const requestType = requestKind === "user_input"
    || requestKind === "elicitation"
    || rawType === "input"
    || rawType.includes("input")
    || rawType.includes("elicitation")
    ? "input"
    : "permission";
  const choices = (Array.isArray(request.choices) ? request.choices : [])
    .map(record)
    .flatMap((choice) => {
      const key = text(choice?.key);
      const label = text(choice?.label);
      return key && label ? [{ key, label }] : [];
    })
    .slice(0, 32);
  const details = record(request.details);
  const fields = (Array.isArray(details?.fields) ? details.fields : [])
    .map(record)
    .flatMap((field, index) => {
      const name = text(field?.name) ?? `answer_${index + 1}`;
      const label = text(field?.label) ?? text(field?.name) ?? `Answer ${index + 1}`;
      return name && label
        ? [{ name: name.slice(0, 160), label: label.slice(0, 240), placeholder: text(field?.placeholder)?.slice(0, 500) ?? null }]
        : [];
    })
    .slice(0, 16);
  return {
    kind: "runtime_request",
    ts: input.ts,
    requestId,
    requestKind,
    turnId: text(request.turnId)
      ?? text(input.payload.turnId)
      ?? text(input.envelope.turnId)
      ?? input.previous?.turnId
      ?? null,
    requestType,
    status,
    prompt: text(request.prompt)
      ?? input.previous?.prompt
      ?? "Runtime approval requested",
    choices: choices.length > 0 ? choices : input.previous?.choices ?? [],
    fields: fields.length > 0 ? fields : input.previous?.fields ?? [],
    questionSet: canonicalQuestionSet(request.input)
      ?? input.previous?.questionSet
      ?? null,
    resolvedAction,
    response: canonicalQuestionResponse(request.response ?? input.payload.response)
      ?? input.previous?.response
      ?? null,
  };
}

function runResultEntry(
  payload: Record<string, unknown>,
  ts: string,
): Extract<TranscriptEntry, { kind: "run_result" }> {
  const completion = record(payload.completionClaim) ?? {};
  const blocker = record(payload.blocker);
  const rawDisposition = text(payload.reportedWorkDisposition);
  const disposition = rawDisposition === "blocked"
    || rawDisposition === "needs_review"
    || rawDisposition === "yielded"
    ? rawDisposition
    : "done";
  return {
    kind: "run_result",
    ts,
    disposition,
    summary: text(payload.summary) ?? "Run completed",
    objectiveSatisfied: typeof completion.objectiveSatisfied === "boolean"
      ? completion.objectiveSatisfied
      : null,
    verification: (Array.isArray(payload.verification) ? payload.verification : [])
      .map(record)
      .flatMap((item) => item ? [{
        commandOrCheck: text(item.commandOrCheck) ?? "Verification",
        status: verificationStatus(item.status),
        ...(text(item.detail) ? { detail: text(item.detail)! } : {}),
        ...(text(item.artifactRef) ? { artifactRef: text(item.artifactRef)! } : {}),
      }] : [])
      .slice(0, 64),
    remainingWork: (Array.isArray(completion.remainingWork) ? completion.remainingWork : [])
      .map(record)
      .flatMap((item) => item && text(item.description) ? [{
        description: text(item.description)!,
        blocksCompletion: item.blocksCompletion === true,
      }] : [])
      .slice(0, 64),
    blocker: blocker ? {
      reasonCode: text(blocker.reasonCode) ?? "blocked",
      unblockAction: text(blocker.unblockAction) ?? "Resolve the blocker to continue.",
      scope: blocker.scope === "task_wide" ? "task_wide" : "current_track",
    } : null,
    artifacts: (Array.isArray(payload.artifacts) ? payload.artifacts : [])
      .map(record)
      .flatMap((item) => item && text(item.ref) ? [{
        kind: text(item.kind) ?? "artifact",
        ref: text(item.ref)!,
        ...(text(item.title) ? { title: text(item.title)! } : {}),
      }] : [])
      .slice(0, 64),
  };
}

function runTerminalEntry(
  payload: Record<string, unknown>,
  ts: string,
): Extract<TranscriptEntry, { kind: "run_terminal" }> | null {
  if (payload.schema !== RUN_TERMINAL_SCHEMA) return null;
  const rawTurnState = text(payload.turnTerminalState);
  const rawRunState = text(payload.runTerminalState);
  const rawDisposition = text(payload.reportedWorkDisposition);
  if (
    !rawTurnState
    || !["completed", "failed", "interrupted", "cancelled"].includes(rawTurnState)
    || !rawRunState
    || !["succeeded", "failed", "cancelled"].includes(rawRunState)
    || !rawDisposition
    || !["done", "blocked", "needs_review", "yielded"].includes(rawDisposition)
  ) return null;
  const stopReason = record(payload.stopReason);
  return {
    kind: "run_terminal",
    ts,
    turnState: rawTurnState as Extract<TranscriptEntry, { kind: "run_terminal" }>["turnState"],
    runState: rawRunState as Extract<TranscriptEntry, { kind: "run_terminal" }>["runState"],
    disposition: rawDisposition as Extract<TranscriptEntry, { kind: "run_terminal" }>["disposition"],
    ...(text(stopReason?.message) || text(stopReason?.code)
      ? { stopReason: text(stopReason?.message) ?? text(stopReason?.code)! }
      : {}),
  };
}

const NONTERMINAL_PROVIDER_ACTIVITY_STATUSES = new Set([
  "running",
  "pending",
  "in_progress",
  "waiting",
]);

const TERMINAL_PROVIDER_ACTIVITY_STATUSES = new Set([
  "completed",
  "failed",
  "cancelled",
  "interrupted",
  "closed",
  "denied",
]);

function providerActivityPresentation(
  event: HeartbeatRunEvent,
  payload: Record<string, unknown>,
): { id: string; name: string; summary: string; terminal: boolean; failed: boolean } | null {
  if (!Object.prototype.hasOwnProperty.call(PROVIDER_ACTIVITY_PRESENTATIONS, event.eventType)) {
    return null;
  }
  const presentation = PROVIDER_ACTIVITY_PRESENTATIONS[
    event.eventType as ProviderActivityEventType
  ];
  if (!presentation || payload.schema !== presentation.schema) return null;
  const identity = text(payload[presentation.idKey]);
  if (!identity) return null;
  const summary = presentation.summaryKeys
    .map((key) => text(payload[key]))
    .find((value): value is string => value !== null)
    ?? event.eventType;
  const status = text(payload.status);
  const failed = status === "failed" || status === "denied" || payload.severity === "error";
  const terminal = failed
    ? true
    : NONTERMINAL_PROVIDER_ACTIVITY_STATUSES.has(status ?? "")
      ? false
      : TERMINAL_PROVIDER_ACTIVITY_STATUSES.has(status ?? "")
      || event.eventType.endsWith(".completed")
      || event.eventType.endsWith(".failed")
      || (!event.eventType.endsWith(".started") && !event.eventType.endsWith(".progressed"));
  return {
    id: `${event.eventType.split(".")[0]}:${identity}`,
    name: presentation.name,
    summary,
    terminal,
    failed,
  };
}

function finiteCount(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
}

/** Context-window occupancy carried on a usage item, when the provider reported it. */
export function contextUsageFromUsagePayload(
  value: unknown,
): { usedTokens: number; windowTokens: number } | null {
  const context = record(record(value)?.context);
  const usedTokens = finiteCount(context?.usedTokens);
  const windowTokens = finiteCount(context?.windowTokens);
  if (usedTokens === null || windowTokens === null || windowTokens < 1) return null;
  return { usedTokens, windowTokens };
}

/**
 * Activity families that render as dedicated task-chat cards. They keep the
 * full canonical payload (sources, models, durations) instead of collapsing
 * into a one-line tool row. Families owned by other surfaces stay on the
 * generic path until they get their own presentation.
 */
const CARD_PROVIDER_ACTIVITY_FAMILIES: Partial<Record<ProviderActivityEventType, {
  family: Extract<TranscriptEntry, { kind: "provider_activity" }>["family"];
  title: string;
}>> = {
  "research.started": { family: "research", title: "Research" },
  "research.progressed": { family: "research", title: "Research" },
  "research.completed": { family: "research", title: "Research" },
  "model.route.changed": { family: "model_identity", title: "Model" },
  "model.verification.updated": { family: "model_identity", title: "Model" },
  "artifact.viewed": { family: "artifact", title: "Artifact" },
  "artifact.generated": { family: "artifact", title: "Artifact" },
  "review.mode.changed": { family: "review", title: "Review mode" },
  "wait.started": { family: "wait", title: "Intentional wait" },
  "wait.completed": { family: "wait", title: "Intentional wait" },
};

function cardProviderActivityEntry(
  event: HeartbeatRunEvent,
  payload: Record<string, unknown>,
  ts: string,
): Extract<TranscriptEntry, { kind: "provider_activity" }> | null {
  const card = CARD_PROVIDER_ACTIVITY_FAMILIES[event.eventType as ProviderActivityEventType];
  if (!card) return null;
  const presentation = providerActivityPresentation(event, payload);
  if (!presentation) return null;
  const rawStatus = text(payload.status);
  const status: Extract<TranscriptEntry, { kind: "provider_activity" }>["status"] = presentation.failed
    ? "failed"
    : rawStatus === "interrupted" || rawStatus === "cancelled"
      ? "interrupted"
      : !presentation.terminal
        ? "running"
        : "completed";
  return {
    kind: "provider_activity",
    ts,
    family: card.family,
    eventType: event.eventType,
    status,
    title: card.title,
    // No query, URL or reason: leave the row's label to speak for itself
    // rather than echoing a generic family title as if it were a subject.
    summary: presentation.summary === event.eventType ? "" : presentation.summary,
    payload,
  };
}

/**
 * The runner's own verification checks (one item per check in the proposed
 * run result) become check rows, so a failed check is visible where it ran.
 */
function verificationActivityEntry(
  payload: Record<string, unknown>,
  itemId: string | null,
  ts: string,
): Extract<TranscriptEntry, { kind: "provider_activity" }> | null {
  const check = record(payload.verification);
  const commandOrCheck = text(check?.commandOrCheck)?.trim();
  if (!check || !commandOrCheck) return null;
  const status = verificationStatus(check.status);
  const detail = text(check.detail)?.trim() || null;
  const reasonCode = status === "not_run" ? text(check.reasonCode)?.trim() || null : null;
  return {
    kind: "provider_activity",
    ts,
    family: "verification",
    eventType: "verification.recorded",
    status: status === "passed" ? "completed" : status === "failed" ? "failed" : "informational",
    title: "Verification",
    summary: commandOrCheck,
    payload: {
      verificationId: itemId ?? `${commandOrCheck}:${ts}`,
      commandOrCheck,
      status,
      detail,
      reasonCode,
    },
  };
}

function timestamp(event: HeartbeatRunEvent, envelope: Record<string, unknown>): string {
  const emittedAt = text(envelope.emittedAt);
  if (emittedAt) return emittedAt;
  const createdAt = event.createdAt instanceof Date ? event.createdAt.toISOString() : String(event.createdAt);
  return Number.isNaN(Date.parse(createdAt)) ? new Date(0).toISOString() : createdAt;
}

interface NativeToolItemDetails {
  name: string | null;
  input?: unknown;
  result?: string;
  isError: boolean;
  startedAt?: string;
}

function nativeToolItemDetails(
  payload: Record<string, unknown>,
): {
  kind: "tooluse" | "toolresult";
  details: NativeToolItemDetails;
} | null {
  const item = normalizedItem(payload);
  const kind = (text(item.type) ?? "").replaceAll("_", "").toLowerCase();
  if (kind !== "tooluse" && kind !== "toolresult") return null;
  const result = canonicalRunnerToolResult(item);
  const startedAt = [item.startedAt, item.createdAt].find((value): value is string =>
    typeof value === "string" && Number.isFinite(Date.parse(value)));
  return {
    kind,
    details: {
      name: text(item.name),
      // A completed-only record can still carry its call's authored time.
      // Completion/emission time is not a substitute for a missing start.
      ...(startedAt ? { startedAt } : {}),
      ...(Object.prototype.hasOwnProperty.call(item, "input")
        ? { input: item.input }
        : {}),
      ...(result !== undefined ? { result } : {}),
      isError: item.isError === true || item.is_error === true,
    },
  };
}

function serializedNativeToolResult(item: NativeToolItemDetails): string {
  return item.result ?? `${item.name ?? "Tool"} completed`;
}

/** Names the task-chat tool taxonomy already knows, for a process that only read, searched or listed. */
const PROCESS_OPERATION_NAMES: Record<string, string> = { read: "Read", search: "Grep", list: "Glob" };

function toolExecutionDetail(payload: Record<string, unknown>): TranscriptToolDetail {
  const status = text(payload.status);
  const number = (value: unknown) => (typeof value === "number" && Number.isSafeInteger(value) ? value : null);
  return {
    // An MCP source refines an earlier tool_use with the same id, even without a target. A progress
    // record can come without the call's name and source: it says nothing new about the call.
    ...(payload.transport === "mcp" && text(payload.namespace) ? { transport: payload.transport, namespace: text(payload.namespace)! } : {}),
    ...(text(payload.operation) ? { operation: text(payload.operation)! } : {}),
    ...(text(payload.subject) ? { subject: text(payload.subject)! } : {}),
    ...(text(payload.target) ? { target: text(payload.target)! } : {}),
    ...(text(payload.description) ? { description: text(payload.description)! } : {}),
    ...(text(payload.blockedReason) ? { blockedReason: text(payload.blockedReason)! } : {}),
    ...(status && status !== "running" && number(payload.exitCode) !== null
      ? { exitCode: number(payload.exitCode) }
      : {}),
    ...(status && status !== "running" && number(payload.durationMs) !== null
      ? { durationMs: number(payload.durationMs) }
      : {}),
  };
}

function toolPresentation(
  payload: Record<string, unknown>,
  item?: NativeToolItemDetails,
): { name: string; input: unknown } {
  const transport = text(payload.transport);
  const operation = text(payload.operation);
  const reportedName = text(payload.name) ?? item?.name ?? null;
  if (transport === "process") {
    return {
      // A read or listing without one concrete file stays a visible command.
      name: (operation && (operation === "search" || text(payload.target)) && PROCESS_OPERATION_NAMES[operation]) || "Bash",
      input: reportedName ? { command: reportedName } : { operation: operation ?? "execute" },
    };
  }
  return {
    name: reportedName ?? operation ?? "Tool",
    // Operation and namespace are classification data, not something a
    // person reads; only a concrete target belongs in the row's input summary.
    input: item?.input ?? (text(payload.target) ? { path: text(payload.target) } : {}),
  };
}

/**
 * Project persisted, provider-neutral PRP events into the legacy transcript
 * model already consumed by the task thread. Provider-native envelopes never
 * reach this boundary and unknown event kinds remain safely invisible.
 */
/** Diff lines for one edit call's bounded `fileChanges`, attached to its row. */
function fileChangeDiffEntries(
  value: readonly unknown[] | undefined,
  toolUseId: string,
  ts: string,
): TranscriptEntry[] {
  if (!value) return [];
  const entries: TranscriptEntry[] = [];
  for (const raw of value.slice(0, 32)) {
    const change = record(raw);
    const path = text(change?.path);
    if (!change || !path) continue;
    // The producer counted the whole patch; the patch itself may be shortened.
    const count = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
    entries.push({
      kind: "diff", ts, changeType: "file_header", text: path, toolUseId,
      additions: count(change.additions), deletions: count(change.deletions),
    });
    const diff = text(change.diff) ?? "";
    const classify = createUnifiedDiffClassifier();
    for (const line of diff.endsWith("\n") ? diff.slice(0, -1).split("\n") : diff ? diff.split("\n") : []) {
      const { kind, text: value } = classify(line);
      if (kind === "skip" || kind === "file") continue;
      entries.push({ kind: "diff", ts, changeType: kind, text: value, toolUseId });
    }
    if (change.diffTruncated === true) {
      entries.push({ kind: "diff", ts, changeType: "truncation", text: "Diff shortened for display.", toolUseId });
    }
  }
  return entries;
}

/**
 * The person's words for the runner connection's state (`native.runner_connection`,
 * payload.state). Restored, or a state this build does not know, draws nothing.
 */
function runnerConnectionLabel(payload: Record<string, unknown> | null): string | undefined {
  switch (payload?.state) {
    case "reconnecting": return "Lost connection to this conversation's computer; reconnecting…";
    case "lost": return "The computer running this conversation was lost. Resuming from your last saved turn.";
    // The run then ends; its failure and Retry line replace the status line.
    case "failed": return "Could not reconnect to this conversation's computer.";
    // Fork: the next turn waits until the one before is saved. "restored" ends it.
    case "saving_last_turn": return "Waiting until your last turn is saved…";
    // Fork: the last answer is only on a computer that doesn't respond. The server writes the same words into the run's log.
    case "not_responding": return `The agent’s computer isn’t responding. Waiting up to ${typeof payload.waitMinutes === "number" ? payload.waitMinutes : 10} minutes for it to come back, then your agent continues on a new one.`;
    case "back": return "The agent’s computer is back. Your agent is continuing where it left off.";
    default: return undefined;
  }
}

/** Current receipt-backed activity, not elapsed-time guesses or retrospective span starts. */
/** The receipt labels nativeRunActivityLabel gives before the agent's turn starts. */
export const NATIVE_PRE_TURN_ACTIVITY_LABELS: ReadonlySet<string> = new Set([
  "Preparing run…", "Workspace ready", "Conversation ready", "Sending message…", "Message sent",
]);

/** What one event's startup receipt says of the run's environment (the computer it runs on): reused or started fresh. */
export function nativeEnvironmentStartupReceipt(event: Pick<HeartbeatRunEvent, "eventType" | "payload">): "reused" | "fresh" | undefined {
  const outer = record(event.payload);
  if (event.eventType !== "run.startup.reuse" || outer?.schema !== "paperclip.startup-reuse.v1" || outer.layer !== "environment") return undefined;
  return outer.state === "reused" ? "reused" : outer.state === "fresh" ? "fresh" : undefined;
}

/** The run's environment receipt among its events, the latest one winning. */
export function nativeEnvironmentStartup(events: readonly HeartbeatRunEvent[]): "reused" | "fresh" | undefined {
  let state: "reused" | "fresh" | undefined;
  for (const event of events) state = nativeEnvironmentStartupReceipt(event) ?? state;
  return state;
}

export function nativeRunActivityLabel(events: readonly HeartbeatRunEvent[]): string | undefined {
  let stage = 0;
  let label: string | undefined;
  // While the computer is unreachable the person reads that, not a ticking 'Working'.
  // A later runner receipt proves the connection again, as does 'restored'.
  let connection: string | undefined;
  const advance = (next: number, value: string) => {
    if (next > stage) { stage = next; label = value; }
  };
  const identities = new Map<string, ItemIdentity>();
  const active = new Map<string, string>();
  const requests = new Set<string>();
  const seen = new Set<string>();
  // The agent is writing its answer until it starts other work. A reasoning or tool item that
  // only completes while the answer streams (a provider seals its thinking late) is not new work:
  // the line keeps reading 'Writing an answer' instead of falling back to 'Working'.
  let answering = false;
  const idle = () => answering ? "Writing an answer" : "Working";
  for (const event of [...events].sort((a, b) => a.seq - b.seq)) {
    const outer = record(event.payload);
    if (event.eventType === "native.runner_connection") {
      connection = runnerConnectionLabel(outer);
      continue;
    }
    if (event.eventType === "lifecycle" && ["snapshot.git", "snapshot.baseline", "pack", "stage.workspace"].includes(String(outer?.phase))) {
      advance(1, "Preparing run…");
    }
    if (event.eventType === "run.startup.reuse" && outer?.schema === "paperclip.startup-reuse.v1"
      && outer.layer === "workspace" && ["fresh", "reused"].includes(String(outer.state))) {
      advance(2, "Workspace ready");
    }
    const envelope = record(outer?.prpEvent);
    if (!envelope || envelope.schema !== "paperclip.prp.event.v1" || envelope.schemaVersion !== 1
      || envelope.runId !== event.runId || envelope.eventType !== event.eventType) continue;
    const sourceId = text(envelope.sourceEventId);
    if (sourceId && seen.has(sourceId)) continue;
    if (sourceId) seen.add(sourceId);
    const payload = record(envelope.payload);
    if (!payload) continue;
    connection = undefined;
    if (["session.started", "session.resumed", "run.attached"].includes(event.eventType)) advance(3, "Conversation ready");
    // Submitted precedes the provider request; only accepted acknowledges it.
    if (event.eventType === "turn.submitted") {
      active.clear();
      answering = false;
      stage = 4;
      label = "Sending message…";
    }
    if (event.eventType === "turn.accepted") advance(5, "Message sent");
    if (event.eventType === "turn.started") advance(6, "Working");
    const id = normalizedItemId(envelope, payload, record(event)?.sourceEventId);
    const identity = resolveItemIdentity(payload, id ? identities.get(id) : undefined);
    if (id && isItemIdentityEvent(event.eventType)) identities.set(id, identity);
    const tool = isItemIdentityEvent(event.eventType) ? nativeToolItemDetails(payload) : null;
    const toolId = text(payload.executionId) ?? id;
    if ((event.eventType.startsWith("tool.execution.") && payload.schema === TOOL_EXECUTION_SCHEMA) || tool) {
      if (!toolId) continue;
      if (event.eventType === "tool.execution.completed" || tool?.kind === "toolresult"
        || (event.eventType === "item.completed" && tool?.details.result !== undefined)) active.delete(`tool:${toolId}`);
      else if (["tool.execution.started", "tool.execution.progressed", "item.started", "item.delta"].includes(event.eventType)) {
        active.set(`tool:${toolId}`, payload.operation === "edit" ? "Editing files" : "Running a tool");
        answering = false;
      }
      stage = 6;
      label = [...active.values()].at(-1) ?? idle();
    } else if (id && identity.kind === "reasoning" && isItemIdentityEvent(event.eventType)) {
      if (event.eventType === "item.completed") active.delete(`thinking:${id}`);
      else if (event.eventType === "item.started" || normalizedItemText(payload)) {
        active.set(`thinking:${id}`, "Thinking");
        answering = false;
      }
      stage = 6;
      label = [...active.values()].at(-1) ?? idle();
    } else if (isAssistantItemKind(identity.kind) && ["item.delta", "item.completed"].includes(event.eventType) && normalizedItemText(payload)) {
      stage = 6;
      answering = event.eventType === "item.delta";
      label = "Writing an answer";
    }
    if (event.eventType.startsWith("runtime_request.")) {
      const request = runtimeRequestEntry({ eventType: event.eventType, envelope, payload, ts: timestamp(event, envelope) });
      if (request) {
        if (request.status === "pending") requests.add(request.requestId);
        else requests.delete(request.requestId);
        label = [...active.values()].at(-1) ?? (stage >= 6 ? "Working" : label);
      }
    }
  }
  return connection ?? (requests.size ? "Waiting for you" : label);
}

export function nativeRunEventsToTranscript(events: readonly HeartbeatRunEvent[]): TranscriptEntry[] {
  const entries: TranscriptEntry[] = [];
  // A subagent's spawning call also arrives as a tool lifecycle on some
  // transports. Its delegation card owns it, so the tool row is hidden.
  const delegationIds = new Set<string>();
  for (const event of events) {
    if (!event.eventType.startsWith("delegation.")) continue;
    const id = text(record(record(record(event.payload)?.prpEvent)?.payload)?.delegationId);
    if (id) delegationIds.add(id);
  }
  const startedToolIds = new Set<string>();
  const toolSignatures = new Map<string, string>();
  const completedToolIds = new Set<string>();
  let usageSummary: {
    ts: string;
    inputTokens: number;
    outputTokens: number;
    cachedTokens: number;
    costUsd: number;
  } | null = null;
  let cumulativeUsageSummary: {
    ts: string;
    inputTokens: number;
    outputTokens: number;
    cachedTokens: number;
    costUsd: number;
  } | null = null;
  const seenSourceEventIds = new Set<string>();
  // Fork: a server that takes a run over can store an event of the Runner a second time, as a new event. What the driver made of
  // one Runner event is numbered, so the same number of the same Runner event is the same thing.
  const seenRunnerDeliveries = new Set<string>();
  const orderedEvents = [...events]
    .sort((a, b) => a.seq - b.seq)
    .filter((event) => {
      const envelope = record(event.payload?.prpEvent);
      const sourceEventId = text(envelope?.sourceEventId);
      const delivery = record(envelope?.runnerDelivery);
      if (text(delivery?.sourceEventId)) {
        const delivered = JSON.stringify([event.runId, delivery!.sourceEventId, delivery!.ordinal, event.eventType, envelope!.itemId]);
        if (seenRunnerDeliveries.has(delivered)) return false;
        seenRunnerDeliveries.add(delivered);
      }
      if (!sourceEventId) return true;
      if (seenSourceEventIds.has(sourceEventId)) return false;
      seenSourceEventIds.add(sourceEventId);
      return true;
    }).flatMap((event) => {
      const envelope = record(event.payload?.prpEvent);
      const payload = record(envelope?.payload);
      if (!envelope || envelope.eventType !== event.eventType
        || !(/^(item|turn|session)\.(completed|failed|cancelled|interrupted|closed)$/.test(event.eventType) || event.eventType === "item.delta")
        || !Array.isArray(payload?.outputTails)) return [event];
      // Redaction can hold a possible key prefix until the item/turn ends, or until the item's next provider message
      // starts. Project its settled tail as display-only deltas before the event that settles it.
      const tails = payload.outputTails.flatMap((value, index): HeartbeatRunEvent[] => {
        const tail = record(value);
        const tailPayload = record(tail?.payload);
        if (!tailPayload || typeof tailPayload.text !== "string") return [];
        return [{ ...event, eventType: "item.delta", payload: { prpEvent: {
          ...envelope, eventType: "item.delta", itemId: tail?.itemId,
          sourceEventId: `${envelope.sourceEventId}:output-tail:${index}`, payload: tailPayload,
        } } }];
      });
      return [...tails, event];
    });
  const hasAcceptedResult = orderedEvents.some(
    (event) => event.eventType === "run.result.accepted",
  );
  const runtimeRequests = new Map<
    string,
    Extract<TranscriptEntry, { kind: "runtime_request" }>
  >();
  let hasRunResult = false;
  let responseWakeCandidate: {
    entry: Extract<TranscriptEntry, { kind: "run_result" }>;
    runId: string;
    sourceEventId: string;
    sourceInstanceId: string;
    normalizedSessionId: string;
    turnId: string | null;
    seq: number;
  } | null = null;
  const acceptedResultCounts = new Map<string, number>();
  const terminalsByRun = new Map<
    string,
    {
      entry: Extract<TranscriptEntry, { kind: "run_terminal" }>;
      seq: number;
      envelope: Record<string, unknown>;
    }
  >();
  type CompletedContent = {
    payload: Record<string, unknown>;
    ts: string;
    contentVersion: TranscriptEntry["contentVersion"];
    prpItemTurnId?: string;
  };
  const completedAgentMessages = new Map<string, CompletedContent>();
  const completedReasoning = new Map<string, CompletedContent>();
  const emittedCompletedItems = new Set<string>();
  const structuredFinalItemIds = new Set<string>();
  const truncatedFinalAgentMessageIds = new Set<string>();
  const assistantDeltaItemIds = new Set<string>();
  const completionItemIdentityById = new Map<string, ItemIdentity>();
  const nativeToolItemsById = new Map<string, NativeToolItemDetails>();
  // An edit call reports an optimistic patch when it starts and the exact one
  // when it lands. The row shows the latest one, wherever it first appears.
  const fileChangesByExecutionId = new Map<string, unknown[]>();
  // Messages whose `<proposed_plan>` block became a completed proposal show
  // it through the proposal card; any other message keeps its text.
  const proposedMessageIds = new Set<string>();
  for (const event of orderedEvents) {
    if (event.eventType !== "plan.proposed") continue;
    const payload = record(record(event.payload?.prpEvent)?.payload);
    const proposalId = text(payload?.proposalId);
    if (proposalId && payload?.status === "completed") proposedMessageIds.add(proposalId);
  }
  for (const event of orderedEvents) {
    if (!event.eventType.startsWith("tool.execution.")) continue;
    const payload = record(record(event.payload?.prpEvent)?.payload);
    const executionId = text(payload?.executionId);
    if (executionId && Array.isArray(payload?.fileChanges)) {
      fileChangesByExecutionId.set(executionId, payload.fileChanges);
    }
  }
  // A bridge call under its own id joins the provider's row for the same call.
  const bridgeCalls = createBridgeCallPairing();
  for (const event of orderedEvents) {
    const payload = record(record(event.payload?.prpEvent)?.payload);
    if (!payload) continue;
    if (event.eventType.startsWith("tool.execution.")) bridgeCalls.execution(event.eventType, payload);
    else if (event.eventType === "item.started") {
      const tool = nativeToolItemDetails(payload);
      const envelope = record(event.payload?.prpEvent);
      const toolItemId = tool?.kind === "tooluse" && envelope ? normalizedItemId(envelope, payload, record(event)?.sourceEventId) : null;
      if (tool && toolItemId) bridgeCalls.bridgeCall(toolItemId, tool.details.name);
    }
  }
  for (const event of orderedEvents) {
    if (!isItemIdentityEvent(event.eventType)) continue;
    const envelope = record(event.payload?.prpEvent);
    if (
      !envelope
      || envelope.schema !== "paperclip.prp.event.v1"
      || envelope.schemaVersion !== 1
      || envelope.runId !== event.runId
      || envelope.eventType !== event.eventType
    ) continue;
    const payload = record(envelope?.payload);
    if (!payload) continue;
    const itemId = normalizedItemId(envelope, payload, record(event)?.sourceEventId);
    if (!itemId) continue;
    const toolItem = nativeToolItemDetails(payload);
    if (toolItem) {
      const toolId = (itemId && bridgeCalls.pairedExecution(itemId)) ?? itemId;
      const previous = nativeToolItemsById.get(toolId);
      nativeToolItemsById.set(toolId, {
        name: toolItem.details.name ?? previous?.name ?? null,
        startedAt: toolItem.details.startedAt ?? previous?.startedAt ?? (event.eventType === "item.started" ? timestamp(event, envelope) : undefined),
        ...(toolItem.details.input !== undefined
          ? { input: toolItem.details.input }
          : previous?.input !== undefined
            ? { input: previous.input }
            : {}),
        ...(toolItem.details.result !== undefined
          ? { result: toolItem.details.result }
          : previous?.result !== undefined
            ? { result: previous.result }
            : {}),
        isError: toolItem.details.isError || previous?.isError === true,
      });
    }
    const identity = resolveItemIdentity(
      payload,
      completionItemIdentityById.get(itemId),
    );
    if (identity.kind) completionItemIdentityById.set(itemId, identity);
    const kind = identity.kind;
    if (event.eventType === "item.delta" && isAssistantItemKind(kind) && normalizedItemText(payload)) {
      assistantDeltaItemIds.add(itemId);
    }
    if (event.eventType !== "item.completed") continue;
    const completedText = normalizedItemText(payload);
    if (isAssistantItemKind(kind)) {
      if (isTruncatedAssistantSnapshot(payload, completedText)) {
        if (identity.assistantChannel === "final") truncatedFinalAgentMessageIds.add(itemId);
      } else if (completedText) {
        const turnId = text(envelope.turnId);
        completedAgentMessages.set(itemId, {
          payload, ts: timestamp(event, envelope), contentVersion: canonicalRunnerContentVersion(envelope),
          ...(envelope.sourceKind === "runner" && envelope.itemId === itemId &&
            text(envelope.sourceEventId)?.trim() && turnId?.trim() ? { prpItemTurnId: turnId } : {}),
        });
      }
    }
    if (kind === "reasoning" && completedText) {
      completedReasoning.set(itemId, { payload, ts: timestamp(event, envelope), contentVersion: canonicalRunnerContentVersion(envelope) });
    }
  }

  const itemIdentityById = new Map<string, ItemIdentity>();
  const inlineOffsets = new Map<string, number>();
  const inputItemIds = new Set<string>();
  // Context occupancy rides on usage items. A compaction divider takes its
  // "before" size from the last report and its "after" size from the next.
  let latestContextUsedTokens: number | null = null;
  let awaitingPostCompaction: Record<string, unknown> | null = null;
  const seenCompactions = new Set<string>();
  // A provider can report one compaction twice in its turn: as the compaction item, and as the
  // thread's notice (whose id is the thread and turn). Within a turn, an item and a notice
  // count as one compaction; the later receipt only adds token sizes the first lacked.
  const unpairedCompactions = new Map<string, { notice: Record<string, unknown>[]; item: Record<string, unknown>[] }>();
  // Which of a compaction's token sizes its receipts stated; an estimate fills only what none stated.
  const statedCompactionSizes = new WeakMap<Record<string, unknown>, { pre: boolean; post: boolean }>();
  const proposalMarkdownById = new Map<string, string>();
  const completedProposalIds = new Set<string>();
  let lastAssistantDeltaIndex = -1;
  let lastAssistantDeltaItemId: string | null = null;
  let lastAssistantDeltaMessageId: string | null = null;
  // The last entry of each streamed provider message (item and message id), so a settled tail joins its own message.
  const lastMessageEntryIndex = new Map<string, number>();
  // A streamed provider message whose text so far was all held (its deltas are empty): where its first entry would have
  // gone, so its settled tail is placed there, before what followed it.
  const heldMessageAnchors = new Map<string, { index: number; ts: TranscriptEntry["ts"]; eventSeq: number; contentVersion: TranscriptEntry["contentVersion"];
    /** The message began right after another message of its item: its text starts a new paragraph. */
    separate: boolean }>();
  for (const event of orderedEvents) {
    const envelope = record(event.payload?.prpEvent);
    if (
      !envelope
      || envelope.schema !== "paperclip.prp.event.v1"
      || envelope.schemaVersion !== 1
    ) continue;
    if (envelope.runId !== event.runId || envelope.eventType !== event.eventType) continue;
    const payload = record(envelope.payload);
    if (!payload) continue;
    const ts = timestamp(event, envelope);
    const contentVersion = canonicalRunnerContentVersion(envelope);
    // Keep the read cursor and durable content version independently. Retain
    // object identity: later lifecycle/compaction receipts update these rows.
    const append = (...rows: TranscriptEntry[]) => {
      for (const row of rows) {
        row.eventSeq ??= event.seq;
        row.contentVersion ??= contentVersion;
      }
      entries.push(...rows);
    };

    const itemId = normalizedItemId(envelope, payload, record(event)?.sourceEventId);
    const itemIdentity = resolveItemIdentity(
      payload,
      itemId ? itemIdentityById.get(itemId) : undefined,
    );
    if (itemId && itemIdentity.kind && isItemIdentityEvent(event.eventType)) {
      itemIdentityById.set(itemId, itemIdentity);
    }
    const itemKind = itemIdentity.kind;

    if (event.eventType === "turn.completed" || event.eventType === "turn.failed" || event.eventType === "turn.cancelled") {
      append({ kind: "system", text: "", ts, steeringEvent: { kind: "end", turnId: text(envelope.turnId) } });
      if (event.eventType === "turn.failed" && record(payload.error)?.code === "provider_policy_refusal") {
        entries[entries.length - 1]!.providerPolicyRefusal = true;
      }
      continue;
    }

    // Keep delivery evidence in the projection, not as a visible system row.
    // The ACK item names the question; userMessage marks when the session read
    // it. These are the same events used by unreadSteeredMessageIds on recovery.
    if (itemKind === "usermessage") {
      // Some saved streams retain only completed items. The first occurrence
      // is the read point; started+completed for one input must not split twice.
      // Empty input content is control evidence, never a chat bubble.
      if ((event.eventType === "item.started" || event.eventType === "item.completed") &&
          itemId && !inputItemIds.has(itemId)) {
        inputItemIds.add(itemId);
        append({ kind: "system", text: "", ts, steeringEvent: {
          kind: "input", turnId: text(envelope.turnId), inputId: itemId,
          ...(/^\/compact(?:\s|$)/.test(normalizedItemText(payload)?.trim() ?? "") ? { command: true } : {}),
        } });
      }
      continue;
    }
    if (event.eventType === "item.completed" && itemKind === "steeringacknowledgement") {
      append({ kind: "system", text: "", ts, steeringEvent: {
        kind: "ack", turnId: text(envelope.turnId),
        commentId: /:steer:(.+)$/.exec(itemId ?? "")?.[1],
      } });
      continue;
    }

    if (event.eventType === "item.completed" && payload.kind === "usage") {
      const context = contextUsageFromUsagePayload(payload.usage);
      if (context) {
        if (awaitingPostCompaction && context.usedTokens < (latestContextUsedTokens ?? Infinity)) {
          awaitingPostCompaction.postTokens = context.usedTokens;
          awaitingPostCompaction = null;
        }
        latestContextUsedTokens = context.usedTokens;
      }
    }

    if (event.eventType === "context.compacted" && payload.schema === "paperclip.context.compacted.v1") {
      // A reused provider id is not a replay of the same durable event.
      const providerEventId = canonicalRunnerEventId(envelope, ts);
      const compactionTurnId = text(envelope.turnId)?.trim();
      const receipt = compactionTurnId && text(payload.compactionId)?.endsWith(`:${compactionTurnId}`) ? "notice" : "item";
      // Within a turn, a compaction item's id names one compaction, so any repeat of it is a replay;
      // a thread notice reuses its id for each compaction in its turn, so only a repeat of the same
      // receipt is. A receipt without a turn keeps its existing rule.
      const key = compactionTurnId && receipt === "item" && text(payload.compactionId)
        ? JSON.stringify([payload.compactionId])
        : JSON.stringify([payload.compactionId, providerEventId]);
      if (seenCompactions.has(key)) continue;
      seenCompactions.add(key);
      const unpaired = compactionTurnId
        ? unpairedCompactions.get(compactionTurnId) ?? unpairedCompactions.set(compactionTurnId, { notice: [], item: [] }).get(compactionTurnId)!
        : undefined;
      const partner = unpaired?.[receipt === "notice" ? "item" : "notice"].shift();
      if (partner) {
        const stated = statedCompactionSizes.get(partner);
        const preTokens = finiteCount(payload.preTokens);
        const postTokens = finiteCount(payload.postTokens);
        if (stated && !stated.pre && preTokens !== null) { partner.preTokens = preTokens; stated.pre = true; }
        if (stated && !stated.post && postTokens !== null) {
          partner.postTokens = postTokens;
          stated.post = true;
          if (awaitingPostCompaction === partner) awaitingPostCompaction = null;
        }
        continue;
      }
      const compaction: Record<string, unknown> = {
        ...payload,
        preTokens: finiteCount(payload.preTokens) ?? latestContextUsedTokens,
        postTokens: finiteCount(payload.postTokens),
      };
      statedCompactionSizes.set(compaction, { pre: finiteCount(payload.preTokens) !== null, post: compaction.postTokens !== null });
      unpaired?.[receipt].push(compaction);
      if (compaction.postTokens === null) awaitingPostCompaction = compaction;
      append({
        kind: "provider_activity",
        ts,
        providerEventId,
        family: "context",
        eventType: event.eventType,
        status: "completed",
        title: "Context compacted",
        summary: "Context compacted",
        payload: compaction,
      });
      continue;
    }

    // A final answer has one owner. Inline reasoning/progress instead keeps
    // each delta's durable event time/cursor, so a long item can continue below
    // a steer without pulling its earlier words down (or later words up).
    // Completion supplies canonical text but must not erase those boundaries.
    if ((event.eventType === "item.delta" || event.eventType === "item.completed" ||
      (event.eventType === "item.started" && (itemKind === "reasoning" || normalizedItemText(payload)))) &&
      (isAssistantItemKind(itemKind) || itemKind === "reasoning")) {
      if (event.eventType === "item.delta" && !itemId) continue;
      const assistant = isAssistantItemKind(itemKind);
      const itemText = normalizedItemText(payload);
      const completion = itemId ? (itemKind === "reasoning" ? completedReasoning : completedAgentMessages).get(itemId) : undefined;
      // A clipped snapshot can identify the final channel without owning the text.
      const truncatedFinal = assistant && itemId !== null && truncatedFinalAgentMessageIds.has(itemId);
      // If a clipped final completion is the only saved text, let that row own
      // the message rather than promoting the earlier start into a duplicate.
      if (assistant && event.eventType === "item.started" && truncatedFinal && itemId &&
        !completion && !assistantDeltaItemIds.has(itemId)) continue;
      if (assistant && event.eventType === "item.completed" && itemId &&
        (completion || assistantDeltaItemIds.has(itemId)) && isTruncatedAssistantSnapshot(payload, itemText)) continue;
      // Hidden structured-final deltas never establish a visible position.
      if (assistant && event.eventType === "item.delta" && itemId &&
        suppressStructuredFinalDelta(itemText ?? "", truncatedFinal ? "final" : itemIdentity.assistantChannel, itemId, structuredFinalItemIds)) continue;
      const contentIdentity = completion ? resolveItemIdentity(completion.payload, itemIdentity) : itemIdentity;
      const channel = truncatedFinal ? "final" : contentIdentity.assistantChannel;
      const inline = itemKind === "reasoning" || channel !== "final";
      if (!inline && completion && itemId && emittedCompletedItems.has(itemId)) continue;
      let raw = (completion ? normalizedItemText(completion.payload) : itemText) ?? "";
      if (inline && itemId) {
        const offset = inlineOffsets.get(itemId) ?? 0;
        const length = event.eventType === "item.completed" ? raw.length - offset : (itemText ?? "").length;
        raw = completion ? raw.slice(offset, offset + Math.max(0, length)) : raw;
        inlineOffsets.set(itemId, offset + raw.length);
        if (event.eventType === "item.completed" && !raw) {
          const last = entries.findLast(entry => entry.kind === "thinking" && entry.itemId === itemId);
          if (last?.kind === "thinking") {
            last.lifecycle = "completed";
            last.contentVersion = completion?.contentVersion ?? contentVersion;
          }
        }
      }
      const summary = assistant && channel === "final" ? structuredResultSummary(raw) : null;
      const value = itemId && proposedMessageIds.has(itemId) ? withoutProposedPlanBlock(raw) : summary ?? raw;
      // One streamed item can carry several provider messages. Until its
      // completion supplies the canonical text, each starts its own paragraph.
      const streamedMessage = assistant && event.eventType === "item.delta" && !completion;
      const messageId = streamedMessage ? providerMessageId(payload) : null;
      // A held tail's place is its own message: the provider message when it has an id, else the item. It is kept by the
      // message's deltas whether or not the item's completion is known yet, so the transcript reads the same live and on
      // replay.
      const anchoredDelta = isAssistantItemKind(itemKind) && event.eventType === "item.delta" && !!itemId;
      const messageKey = anchoredDelta ? `${itemId}\u0000${providerMessageId(payload) ?? ""}` : null;
      const settledTail = /:output-tail:\d+$/.test(text(envelope.sourceEventId) ?? "");
      if (!value && messageKey && !settledTail && !lastMessageEntryIndex.has(messageKey) && !heldMessageAnchors.has(messageKey)) {
        heldMessageAnchors.set(messageKey, { index: entries.length, ts, eventSeq: event.seq, contentVersion,
          separate: lastAssistantDeltaIndex === entries.length - 1 && lastAssistantDeltaItemId === itemId
            && lastAssistantDeltaMessageId !== null && lastAssistantDeltaMessageId !== messageId });
      }
      if (!value && (itemKind !== "reasoning" || event.eventType !== "item.started")) continue;
      if (!inline && completion && itemId) emittedCompletedItems.add(itemId);
      const delta = inline || (!completion && event.eventType === "item.delta");
      // A held tail settled later (after a tool call or when the next message starts) belongs at the end of its own
      // message: it is placed right after that message's last entry, or where the message began when all its text so far
      // was held, never in a later row.
      const ownMessageIndex = messageKey && settledTail ? lastMessageEntryIndex.get(messageKey) : undefined;
      const heldAnchor = messageKey && settledTail && ownMessageIndex === undefined ? heldMessageAnchors.get(messageKey) : undefined;
      const anchor = ownMessageIndex !== undefined ? { index: ownMessageIndex + 1, ...entries[ownMessageIndex]! } : heldAnchor;
      if (anchor && anchor.index < entries.length && itemKind !== "reasoning") {
        const at = anchor.index;
        // It takes its message's time and position, so placement beside steers and turns is unchanged.
        const separate = heldAnchor?.separate === true && !value.startsWith("\n");
        entries.splice(at, 0, { kind: "assistant", ts: anchor.ts, text: separate ? `\n\n${value}` : value, delta: true,
          channel: contentIdentity.assistantChannel,
          eventSeq: anchor.eventSeq, contentVersion: anchor.contentVersion, ...(itemId ? { itemId } : {}) });
        for (const [key, index] of lastMessageEntryIndex) if (index >= at) lastMessageEntryIndex.set(key, index + 1);
        for (const held of heldMessageAnchors.values()) if (held.index > at) held.index += 1;
        heldMessageAnchors.delete(messageKey!);
        lastMessageEntryIndex.set(messageKey!, at);
        if (lastAssistantDeltaIndex >= at) lastAssistantDeltaIndex += 1;
        continue;
      }
      const startsNewMessage = lastAssistantDeltaIndex === entries.length - 1 && lastAssistantDeltaItemId === itemId
        && messageId !== null && lastAssistantDeltaMessageId !== null && messageId !== lastAssistantDeltaMessageId;
      append(itemKind === "reasoning" ? {
        kind: "thinking", ts, text: value, ...(delta ? { delta: true } : {}), completedAt: completion?.ts, contentVersion: completion?.contentVersion,
        lifecycle: event.eventType === "item.completed" ? "completed" : "started",
        channel: contentIdentity.reasoningChannel,
        ...(itemId ? { itemId } : {}),
      } : {
        kind: "assistant", ts, text: startsNewMessage && !value.startsWith("\n") ? `\n\n${value}` : value,
        ...(delta ? { delta: true } : {}), completedAt: completion?.ts, contentVersion: completion?.contentVersion,
        channel,
        // Do not lend completion ownership to a delta, a rendered summary, or promoted progress.
        ...(!delta && contentIdentity.assistantChannel === "final" && value === raw && completion?.prpItemTurnId ? { prpItemTurnId: completion.prpItemTurnId } : {}),
        ...(itemId ? { itemId } : {}),
      });
      if (messageKey) {
        lastMessageEntryIndex.set(messageKey, entries.length - 1);
        heldMessageAnchors.delete(messageKey);
      }
      if (streamedMessage) {
        lastAssistantDeltaIndex = entries.length - 1;
        lastAssistantDeltaItemId = itemId ?? null;
        lastAssistantDeltaMessageId = messageId;
      }
      continue;
    }

    if (event.eventType === "item.completed" && payload.kind === "verification") {
      const entry = verificationActivityEntry(payload, itemId, ts);
      if (entry) append(entry);
      continue;
    }

    // Some provider transports expose their complete dynamic-tool lifecycle
    // directly as item.started/item.completed events and do not emit the
    // parallel tool.execution.* activity stream. Project those canonical
    // tool items at their own stable item boundary so saved documents can be
    // embedded beside the write that created them instead of falling back to
    // the end of the run timeline.
    const nativeToolEvent = isItemIdentityEvent(event.eventType)
      ? nativeToolItemDetails(payload)
      : null;
    if (nativeToolEvent) {
      const toolId = itemId;
      if (!toolId) continue;
      // Shown on the provider's own row for the same call.
      if (bridgeCalls.pairedExecution(toolId)) continue;
      const nativeToolItem = nativeToolItemsById.get(toolId)
        ?? nativeToolEvent.details;
      const presentation = toolPresentation({}, nativeToolItem);
      if (!startedToolIds.has(toolId)) {
        startedToolIds.add(toolId);
        append({
          kind: "tool_call",
          ts,
          name: presentation.name,
          input: presentation.input,
          toolUseId: toolId,
          firstSeenAt: nativeToolItem.startedAt,
          ...(nativeToolItem.startedAt ? {} : { authoredAtUnknown: true }),
        });
      }
      if (
        event.eventType === "item.completed"
        && (nativeToolEvent.kind === "toolresult"
          || nativeToolEvent.details.result !== undefined)
        && !completedToolIds.has(toolId)
      ) {
        completedToolIds.add(toolId);
        append({
          kind: "tool_result",
          ts,
          toolUseId: toolId,
          toolName: presentation.name,
          content: serializedNativeToolResult(nativeToolItem),
          isError: nativeToolItem.isError,
        });
      }
      continue;
    }

    // Notices are provider diagnostics, not tool calls. Preserve their message
    // and category for the shared notice row instead of serializing an input blob.
    if (event.eventType === "provider.notice.recorded" && payload.schema === "paperclip.provider.notice.v1") {
      if (isRunLogOnlyProviderEvent(event.eventType, payload)) continue;
      append({
        kind: "provider_activity",
        ts,
        providerEventId: canonicalRunnerEventId(envelope, ts),
        family: "provider_notice",
        eventType: event.eventType,
        status: payload.severity === "error" ? "failed" : "informational",
        title: "Provider notice",
        summary: text(payload.summary)?.trim() || text(payload.message)?.trim() || "Provider notice",
        payload,
      });
      continue;
    }

    // The plan carries its steps to the turn plan card, so keep the full
    // snapshot instead of flattening it into a generic tool row.
    if (event.eventType === "plan.updated" && payload.schema === "paperclip.plan.updated.v1" && text(payload.planId)) {
      append({
        kind: "provider_activity",
        ts,
        family: "plan",
        eventType: event.eventType,
        status: payload.complete === true
          ? "completed"
          : Array.isArray(payload.steps) && payload.steps.some((step) => {
            const status = record(step)?.status;
            return status === "blocked" || status === "failed";
          })
            ? "failed"
            : "running",
        title: "Plan",
        summary: text(payload.explanation)?.trim() || "Plan",
        payload,
      });
      continue;
    }

    // A proposed plan document (Codex plan item, Claude ExitPlanMode) is the
    // candidate for the task's Plan document, not the turn checklist.
    if (event.eventType === "plan.proposed" && payload.schema === "paperclip.plan.proposed.v1" && text(payload.proposalId)) {
      const proposalId = text(payload.proposalId)!;
      const completed = payload.status === "completed";
      // A completed proposal is already the unwrapped document; show it as is.
      const markdown = text(payload.markdown) ?? proposedPlanMarkdown(proposalMarkdownById.get(proposalId) ?? "");
      if (completed) completedProposalIds.add(proposalId);
      proposalMarkdownById.set(proposalId, markdown);
      append(planProposalEntry(ts, event.eventType, proposalId, markdown, completed, payload));
      continue;
    }

    // Codex streams the proposed plan as plan-item deltas before the
    // completed plan.proposed event carries the whole document.
    if (event.eventType === "item.delta" && itemKind === "plan" && itemId) {
      if (completedProposalIds.has(itemId)) continue;
      const accumulated = (proposalMarkdownById.get(itemId) ?? "") + (normalizedItemText(payload) ?? "");
      proposalMarkdownById.set(itemId, accumulated);
      append(planProposalEntry(ts, "plan.proposed", itemId, proposedPlanMarkdown(accumulated), false, {}));
      continue;
    }

    // Governance records (hooks, automatic approval reviews) keep their full
    // payload so the task chat can show the decision, reason and target.
    if ((event.eventType === "hook.started" || event.eventType === "hook.completed")
      && payload.schema === "paperclip.hook.v1" && text(payload.hookId)) {
      const outcome = text(payload.outcome) ?? text(payload.status);
      append({
        kind: "provider_activity",
        ts,
        providerEventId: canonicalRunnerEventId(envelope, ts),
        family: "hook",
        eventType: event.eventType,
        status: outcome === "running" ? "running" : outcome === "failed" ? "failed" : "completed",
        title: "Hook",
        summary: text(payload.message)?.trim() || text(payload.summary)?.trim() || "",
        payload,
      });
      continue;
    }
    if ((event.eventType === "safety.review.started" || event.eventType === "safety.review.completed")
      && payload.schema === "paperclip.safety.review.v1" && text(payload.reviewId)) {
      const decision = text(payload.decision);
      append({
        kind: "provider_activity",
        ts,
        family: "safety",
        eventType: event.eventType,
        status: decision === "pending" || payload.status === "running"
          ? "running"
          : decision === "denied" || decision === "timed_out" ? "failed" : "completed",
        title: "Auto-review",
        summary: text(payload.rationale)?.trim() || text(payload.summary)?.trim() || "",
        payload,
      });
      continue;
    }
    // A delegation carries its children (subagent type, prompt, progress,
    // result) to the task-chat subagent card, so keep the full snapshot.
    if (
      event.eventType.startsWith("delegation.")
      && payload.schema === "paperclip.delegation.v1"
      && text(payload.delegationId)
    ) {
      const status = text(payload.status);
      append({
        kind: "provider_activity",
        ts,
        family: "delegation",
        eventType: event.eventType,
        status: status === "failed"
          ? "failed"
          : status === "interrupted"
            ? "interrupted"
            : status === "completed" || status === "closed"
              ? "completed"
              : "running",
        title: "Subagent",
        summary: "Subagent",
        payload,
      });
      continue;
    }

    const cardActivity = cardProviderActivityEntry(event, payload, ts);
    if (cardActivity) {
      append(cardActivity);
      continue;
    }

    const providerActivity = providerActivityPresentation(event, payload);
    if (providerActivity) {
      if (!startedToolIds.has(providerActivity.id)) {
        startedToolIds.add(providerActivity.id);
        append({
          kind: "tool_call",
          ts,
          name: providerActivity.name,
          toolUseId: providerActivity.id,
          input: { eventType: event.eventType, summary: providerActivity.summary },
        });
      }
      if (providerActivity.terminal) {
        append({
          kind: "tool_result",
          ts,
          toolUseId: providerActivity.id,
          toolName: providerActivity.name,
          content: providerActivity.summary,
          isError: providerActivity.failed,
        });
      }
      continue;
    }

    if (
      (event.eventType === "workspace.change.updated" || event.eventType === "workspace.diff.recorded")
      && payload.schema === "paperclip.workspace.diff.v1"
    ) {
      append(workspaceChangeEntry(payload, ts));
      continue;
    }

    if (
      event.eventType === "tool.execution.started" ||
      event.eventType === "tool.execution.progressed" ||
      event.eventType === "tool.execution.completed"
    ) {
      if (payload.schema !== TOOL_EXECUTION_SCHEMA) continue;
      const executionId = text(payload.executionId);
      if (!executionId || delegationIds.has(executionId)) continue;
      const nativeToolItem = nativeToolItemsById.get(executionId);
      const presentation = toolPresentation(payload, nativeToolItem);
      const parentToolUseId = text(payload.parentItemId);
      const detail = toolExecutionDetail(payload);
      // Providers refine a call as its input streams in ("Terminal" becomes
      // "node --test") and report the outcome at the end. Re-emit the call
      // whenever its canonical facts change; the adapter merges by id.
      const signature = JSON.stringify([presentation.name, detail]);
      const refines = Object.keys(detail).some((key) => key !== "operation");
      if (!startedToolIds.has(executionId) || (refines && toolSignatures.get(executionId) !== signature)) {
        // The latest patch is attached once, with the call's first row; a
        // refinement only updates the call's facts.
        const firstEmission = !toolSignatures.has(executionId);
        toolSignatures.set(executionId, signature);
        startedToolIds.add(executionId);
        const fileChanges = fileChangesByExecutionId.get(executionId);
        const editedPath = text(record(fileChanges?.[0])?.path);
        append({
          kind: "tool_call",
          ts,
          name: presentation.name,
          // An edit's opening event can precede its path; the patch names the file.
          input: editedPath && typeof presentation.input === "object"
            ? { ...presentation.input as Record<string, unknown>, path: editedPath }
            : presentation.input,
          toolUseId: executionId,
          detail,
          ...(parentToolUseId ? { parentToolUseId } : {}),
        });
        if (firstEmission) append(...fileChangeDiffEntries(fileChanges, executionId, ts));
      }
      if (event.eventType === "tool.execution.completed" && !completedToolIds.has(executionId)) {
        completedToolIds.add(executionId);
        const output = text(payload.output);
        const content = output ?? (nativeToolItem
          ? serializedNativeToolResult(nativeToolItem)
          : "");
        append({
          kind: "tool_result",
          ts,
          toolUseId: executionId,
          toolName: presentation.name,
          content,
          ...(payload.status === "interrupted"
            ? { toolInterrupted: true, isError: false }
            : { isError: payload.status === "failed" || nativeToolItem?.isError === true }),
        });
      }
      continue;
    }

    if (event.eventType === "usage.reported") {
      // A provider may report only session-cumulative usage. Preserve the
      // latest snapshot as explicitly session-scoped usage instead of either
      // summing cumulative values or relabelling them as a per-run delta.
      if (payload.runDeltaAvailable !== true) {
        const cumulative = record(payload.cumulative);
        if (cumulative) {
          cumulativeUsageSummary = {
            ts,
            inputTokens: finiteNumber(cumulative.inputTokens),
            outputTokens: finiteNumber(cumulative.outputTokens),
            cachedTokens: finiteNumber(cumulative.cacheReadTokens),
            costUsd: finiteNumber(cumulative.providerCostUsd),
          };
        }
        continue;
      }
      const measurement = record(payload.runDelta);
      if (!measurement) continue;
      const next = {
        ts,
        inputTokens: finiteNumber(measurement.inputTokens),
        outputTokens: finiteNumber(measurement.outputTokens),
        cachedTokens: finiteNumber(measurement.cacheReadTokens),
        costUsd: finiteNumber(measurement.providerCostUsd),
      };
      // Provider cumulative values are session-scoped and can include earlier
      // runs. Fold only the event's run delta into this run's transcript.
      usageSummary = usageSummary
        ? {
            ts,
            inputTokens: usageSummary.inputTokens + next.inputTokens,
            outputTokens: usageSummary.outputTokens + next.outputTokens,
            cachedTokens: usageSummary.cachedTokens + next.cachedTokens,
            costUsd: usageSummary.costUsd + next.costUsd,
          }
        : next;
      continue;
    }

    if (event.eventType.startsWith("runtime_request.")) {
      const requestId = text((record(payload.request) ?? payload).requestId)
        ?? text(payload.requestId);
      const entry = runtimeRequestEntry({
        eventType: event.eventType,
        envelope,
        payload,
        ts,
        ...(requestId ? { previous: runtimeRequests.get(requestId) } : {}),
      });
      if (entry) {
        runtimeRequests.set(entry.requestId, entry);
        append(entry);
      }
      continue;
    }

    if (event.eventType === "run.terminal") {
      const terminal = runTerminalEntry(payload, ts);
      if (terminal) {
        append(terminal);
        terminalsByRun.set(event.runId, {
          entry: terminal,
          seq: event.seq,
          envelope,
        });
      }
      continue;
    }

    if (
      event.eventType === "run.result.proposed" ||
      event.eventType === "run.result.accepted"
    ) {
      if (event.eventType === "run.result.proposed" && hasAcceptedResult)
        continue;
      const result =
        event.eventType === "run.result.accepted"
          ? record(payload.result)
          : payload;
      if (!result || result.schema !== RUN_RESULT_SCHEMA) continue;
      if (event.eventType === "run.result.accepted") {
        acceptedResultCounts.set(
          event.runId,
          (acceptedResultCounts.get(event.runId) ?? 0) + 1,
        );
      }
      if (!hasRunResult) {
        const entry = runResultEntry(result, ts);
        append(entry);
        const continuation = record(result.continuation);
        const sourceEventId = text(envelope.sourceEventId);
        const sourceInstanceId = text(envelope.sourceInstanceId);
        const normalizedSessionId = text(envelope.normalizedSessionId);
        // Never infer this authority from provider prose, a proposed result,
        // or a similarly named field supplied inside the semantic result.
        if (
          event.eventType === "run.result.accepted" &&
          envelope.sourceKind === "control_plane" &&
          entry.disposition === "yielded" &&
          text(result.summary)?.trim() &&
          continuation?.kind === "response_wake" &&
          text(continuation.idempotencyKey)?.trim() &&
          Array.isArray(result.attentionRequests) &&
          result.attentionRequests.length === 0 &&
          sourceEventId?.trim() &&
          sourceInstanceId?.trim() &&
          normalizedSessionId?.trim()
        ) {
          responseWakeCandidate = {
            entry,
            runId: event.runId,
            sourceEventId,
            sourceInstanceId,
            normalizedSessionId,
            turnId: text(envelope.turnId),
            seq: event.seq,
          };
        }
        hasRunResult = true;
      }
      continue;
    }
  }

  if (responseWakeCandidate) {
    const candidate = responseWakeCandidate;
    const terminal = terminalsByRun.get(candidate.runId);
    if (
      acceptedResultCounts.get(candidate.runId) === 1 &&
      terminal &&
      terminal.seq > candidate.seq &&
      terminal.envelope.sourceKind === "control_plane" &&
      text(terminal.envelope.sourceEventId)?.trim() &&
      terminal.envelope.sourceInstanceId === candidate.sourceInstanceId &&
      terminal.envelope.normalizedSessionId === candidate.normalizedSessionId &&
      text(terminal.envelope.turnId) === candidate.turnId &&
      terminal.entry.runState === "succeeded" &&
      terminal.entry.turnState === "completed" &&
      terminal.entry.disposition === "yielded" &&
      ![...runtimeRequests.values()].some(
        (request) => request.status === "pending",
      )
    ) {
      candidate.entry.acceptedResponseWake = {
        runId: candidate.runId,
        sourceEventId: candidate.sourceEventId,
      };
    }
  }

  if (usageSummary) {
    entries.push({
      kind: "result",
      ...usageSummary,
      text: "",
      subtype: "paperclip_runner_usage",
      isError: false,
      errors: [],
    });
  } else if (cumulativeUsageSummary) {
    entries.push({
      kind: "result",
      ...cumulativeUsageSummary,
      text: "Provider-reported session-cumulative usage; a per-run delta was unavailable.",
      subtype: "paperclip_runner_session_usage",
      isError: false,
      errors: [],
    });
  }

  return entries;
}
