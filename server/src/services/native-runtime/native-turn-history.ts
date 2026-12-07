import { normalizePaperclipWakePayload, renderPaperclipContinuationEvidence } from "@paperclipai/adapter-utils/server-utils";
import { buildNativeModelEnvelope, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { continuationApiResult } from "../execution-continuation.js";
import { shortenNativeSessionHandoff } from "./native-session-handoff.js";
import { commandTextBytes } from "./native-turn-budget.js";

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

function shrinkEvidence(prompt: string, wakePayload: unknown, binding: NativeExecutionInput["binding"], overflowBytes: number): string | undefined {
  const wake = normalizePaperclipWakePayload(wakePayload);
  const evidence = wake?.executionContinuation;
  if (!evidence || evidence.issueId !== binding.issueId || evidence.companyId !== binding.companyId
    || (wake?.issue?.id != null && wake.issue.id !== binding.issueId) || !Array.isArray(evidence.completedActions)) return;
  const block = `\n\n${renderPaperclipContinuationEvidence(evidence)}\n\n`;
  const offset = prompt.indexOf(block);
  if (offset < 0 || prompt.indexOf(block, offset + 1) >= 0) return;
  const actions = evidence.completedActions;
  const candidates = actions.flatMap((action, index) => {
    if (typeof action?.operationId !== "string" || !action.operationId || typeof action.runId !== "string" || !action.runId
      || typeof action.receiptId !== "string" || !action.receiptId) return [];
    const result = continuationApiResult(action.operationId, action.result, binding.companyId, { issueId: binding.issueId });
    return result === action.result ? [] : [{ index, action: { ...action, result } }];
  });
  if (!candidates.length) return;
  const render = (count: number) => {
    const completedActions = actions.slice();
    for (const { index, action } of candidates.slice(0, count)) completedActions[index] = action;
    return `\n\n${renderPaperclipContinuationEvidence({ ...evidence, completedActions })}\n\n`;
  };
  // Keep all remaining full receipts. Use the actual encoding, including the
  // evidence fence, to find how many of the oldest results need shortening.
  const maxBytes = commandTextBytes(block) - overflowBytes;
  let low = 1, high = candidates.length;
  while (low < high) {
    const middle = Math.floor((low + high) / 2);
    if (commandTextBytes(render(middle)) <= maxBytes) high = middle;
    else low = middle + 1;
  }
  return prompt.slice(0, offset) + render(low) + prompt.slice(offset + block.length);
}

/** An overflow-only fallback for the ordinary JSON model envelope; never edit its sources. */
export function fitNativeTurnHistory(payload: Record<string, unknown>, fits: (candidate: Record<string, unknown>) => boolean, input: {
  execution: NativeExecutionInput; wakePayload: unknown; handoff: string; attachmentPrompt: string;
  queuedInput: string | null; resumedSession: boolean; overflowBytes: number;
}): Record<string, unknown> | undefined {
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
  const supplemental = [input.attachmentPrompt, input.queuedInput].filter(Boolean).join("\n\n");
  const compose = (history: string, prompt: string) => `${history ? `${history}\n\n` : ""}${prompt}${supplemental ? `\n\n${supplemental}` : ""}`;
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
