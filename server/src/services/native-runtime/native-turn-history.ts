import { normalizePaperclipWakePayload, renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { buildNativeModelEnvelope, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { shortenNativeSessionHandoff } from "./native-session-handoff.js";
import { commandTextBytes, NATIVE_TURN_COMMAND_MAX_BYTES, shortenNativeReceiptResult } from "./native-turn-budget.js";
import { runnerApiOperation } from "./runner-api-catalog.js";

const record = (value: unknown): Record<string, unknown> | undefined =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;

/** CodexHarnessSession prepends invocations in the same order as Runner's skill descriptors. */
function skillPrefix(payload: Record<string, unknown>, provider: string): string | undefined {
  if (payload.skills === undefined) return "";
  if (provider !== "codex" || !Array.isArray(payload.skills) || payload.skills.length < 1 || payload.skills.length > 64) return;
  const names: string[] = [];
  for (const item of payload.skills) {
    const skill = record(item);
    if (skill?.type !== "skill" || typeof skill.path !== "string" || !skill.path
      || typeof skill.name !== "string" || !/^[a-zA-Z0-9_-]+$/.test(skill.name) || names.includes(skill.name)) return;
    names.push(skill.name);
  }
  return `${names.map(name => `$${name}`).join(" ")}\n\n`;
}

function receiptKind(operationId: string): "read" | "write" | undefined {
  try {
    const { method } = runnerApiOperation(operationId);
    if (method === "GET" || method === "HEAD") return "read";
    if (["POST", "PUT", "PATCH", "DELETE"].includes(method)) return "write";
  } catch { /* Unknown catalog operations stay whole. */ }
}

function shrinkEvidence(prompt: string, wakePayload: unknown, binding: NativeExecutionInput["binding"], overflowBytes: number): string | undefined {
  // Use the wake that rendered the prompt; a JSONB reload can change key order.
  const wake = normalizePaperclipWakePayload(wakePayload);
  const evidence = wake?.executionContinuation;
  if (!evidence || evidence.issueId !== binding.issueId || evidence.companyId !== binding.companyId
    || (wake?.issue?.id != null && wake.issue.id !== binding.issueId) || !Array.isArray(evidence.completedActions)) return;
  const { completedActions: actions, interactionOutcomes, completedWork, recoveryOutcomes } = evidence;
  const renderBlock = (completedActions: typeof actions, receiptsOnly = false) => {
    // An evidence-only wake has no rendered sections after the evidence. The
    // stock renderer owns escaping and fencing; only inspect this projection,
    // then require its exact bytes in the original server-built prompt.
    const projection = renderPaperclipWakePrompt({ executionContinuation: {
      version: evidence.version, coverage: {}, messages: [], completedActions,
      ...(receiptsOnly ? {} : { interactionOutcomes, completedWork, recoveryOutcomes }),
    } });
    const heading = "\n\n### Untrusted continuation evidence\n";
    const start = projection.indexOf(heading);
    if (start < 0) return;
    const [notice, opening, data, fence, ...tail] = projection.slice(start + heading.length).split("\n");
    if (!notice || !data || !fence || opening !== `${fence}text` || tail.length) return;
    return { block: `${projection.slice(start)}\n\n`, data };
  };
  const original = renderBlock(actions);
  if (!original) return;
  const { block } = original;
  const offset = prompt.indexOf(block);
  if (offset < 0 || prompt.indexOf(block, offset + 1) >= 0) return;
  const candidates = actions.flatMap((action, index) => {
    if (typeof action?.operationId !== "string" || !action.operationId || typeof action.runId !== "string" || !action.runId
      || typeof action.receiptId !== "string" || !action.receiptId) return [];
    const kind = receiptKind(action.operationId);
    if (!kind) return [];
    const result = shortenNativeReceiptResult(action.result, kind);
    if (result === action.result) return [];
    const shortened = { ...action, result };
    // Compare rendered data without the fence: the shared fence may already
    // be as long as another receipt requires, and sanitizing can remove bytes.
    const before = renderBlock([action], true), after = renderBlock([shortened], true);
    if (!before || !after || commandTextBytes(after.data) >= commandTextBytes(before.data)) return [];
    return [{ index, kind, bytes: commandTextBytes(JSON.stringify(action.result) ?? "null"), action: shortened }];
  }).sort((a, b) => Number(a.kind === "write") - Number(b.kind === "write") || b.bytes - a.bytes);
  if (!candidates.length) return;
  const render = (count: number) => {
    const completedActions = actions.slice();
    for (const { index, action } of candidates.slice(0, count)) completedActions[index] = action;
    return renderBlock(completedActions)?.block;
  };
  // Keep receipts in place; shorten the fewest in read-first, largest-first
  // order. Use the actual block encoding, including its shared evidence fence.
  const maxBytes = commandTextBytes(block) - overflowBytes;
  let low = 1, high = candidates.length;
  while (low < high) {
    const middle = Math.floor((low + high) / 2);
    const candidate = render(middle);
    if (candidate === undefined) return;
    if (commandTextBytes(candidate) <= maxBytes) high = middle;
    else low = middle + 1;
  }
  const shortened = render(low);
  if (shortened === undefined) return;
  return prompt.slice(0, offset) + shortened + prompt.slice(offset + block.length);
}

type TurnHistoryFit = {
  execution: NativeExecutionInput; wakePayload: unknown; handoff: string; attachmentPrompt: string;
  queuedInput: string | null; resumedSession: boolean; overflowBytes: number;
};

function composePrompt(handoff: string, prompt: string, attachment: string, queuedInput: string | null) {
  const supplemental = [attachment, queuedInput].filter(Boolean).join("\n\n");
  return `${handoff ? `${handoff}\n\n` : ""}${prompt}${supplemental ? `\n\n${supplemental}` : ""}`;
}

/** Preview only. Never shorten history just to make room for a queued message. */
export function nativeTurnHistoryCanFitQueue(base: ReturnType<typeof buildNativeModelEnvelope>, input: TurnHistoryFit): boolean {
  if (!("task" in base)) return false;
  const handoff = input.resumedSession ? "" : input.handoff;
  const render = (queuedInput: string | null) => JSON.stringify({ ...base, task: { ...base.task,
    prompt: composePrompt(handoff, base.task.prompt, input.attachmentPrompt, queuedInput) } });
  const bytes = (text: string) => Buffer.byteLength(JSON.stringify(text), "utf8");
  // The encoded ask alone must overflow even before any command-shell fields.
  if (bytes(render(null)) <= NATIVE_TURN_COMMAND_MAX_BYTES) return false;
  const text = render(input.queuedInput);
  const target = bytes(text) - input.overflowBytes;
  return !!fitNativeTurnHistory({ text }, candidate => typeof candidate.text === "string" && bytes(candidate.text) <= target, input);
}

/** An overflow-only fallback for the ordinary JSON model envelope; never edit its sources. */
export function fitNativeTurnHistory(payload: Record<string, unknown>, fits: (candidate: Record<string, unknown>) => boolean, input: TurnHistoryFit): Record<string, unknown> | undefined {
  const { execution, resumedSession, overflowBytes } = input;
  if (typeof payload.text !== "string" || !Number.isSafeInteger(overflowBytes) || overflowBytes <= 0) return;
  const base = resumedSession ? buildNativeModelEnvelope(execution, { resumedSession: true }) : buildNativeModelEnvelope(execution);
  // Compact event-only continuations and special recovery turns are not ordinary task envelopes.
  if (!("task" in base)) return;
  const prefix = skillPrefix(payload, execution.provider.kind);
  if (prefix === undefined || !payload.text.startsWith(`${prefix}{`)) return;
  const json = payload.text.slice(prefix.length);
  let envelope: Record<string, unknown> | undefined;
  try { envelope = record(JSON.parse(json)); } catch { return; }
  const task = record(envelope?.task);
  if (!envelope || !task || JSON.stringify(envelope) !== json) return;

  // Match the exact ordinary prompt with the additions Runner loaded. Other
  // fields (such as resolved paths and constraints) are carried unchanged.
  const handoff = resumedSession ? "" : input.handoff;
  const compose = (history: string, prompt: string) => composePrompt(history, prompt, input.attachmentPrompt, input.queuedInput);
  if (envelope.schema !== base.schema || task.identifier !== base.task.identifier || task.title !== base.task.title
    || task.prompt !== compose(handoff, base.task.prompt)) return;

  const tryPrompt = (history: string, prompt: string) => {
    const candidate = { ...payload, text: prefix + JSON.stringify({ ...envelope, task: { ...task, prompt: compose(history, prompt) } }) };
    return fits(candidate) ? candidate : undefined;
  };
  const handoffBytes = handoff ? commandTextBytes(handoff) : 0;
  const tryShorterHandoff = (prompt: string, shortage: number) => {
    if (handoffBytes <= shortage) return;
    const shortened = shortenNativeSessionHandoff(handoff, handoffBytes - shortage);
    return shortened && commandTextBytes(shortened) < handoffBytes ? tryPrompt(shortened, prompt) : undefined;
  };
  const handoffOnly = tryShorterHandoff(base.task.prompt, overflowBytes);
  if (handoffOnly) return handoffOnly;

  // Restrict the evidence match to the original server task prompt, never to
  // initial guidance, handoff, attachment text or newly queued user input.
  const prompt = execution.task.prompt;
  if (!base.task.prompt.endsWith(prompt)) return;
  const reduced = shrinkEvidence(prompt, input.wakePayload, execution.binding, overflowBytes);
  if (reduced === undefined) return;
  const savings = commandTextBytes(prompt) - commandTextBytes(reduced);
  if (savings <= 0) return;
  const reducedBase = base.task.prompt.slice(0, base.task.prompt.length - prompt.length) + reduced;
  return tryPrompt(handoff, reducedBase) ?? tryShorterHandoff(reducedBase, Math.max(1, overflowBytes - savings));
}
