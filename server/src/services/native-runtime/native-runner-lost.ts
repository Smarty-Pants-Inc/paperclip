// Fork: when the Runner is lost in the middle of a tool call, recovered on a
// new process, and the turn then fails with no provider cause, name what
// happened in the failed turn's message so the continuation knows not to
// repeat the same heavy batch.

export const NATIVE_RUNNER_LOST_TOOL_CALLS_MAX = 4;
const NATIVE_RUNNER_LOST_TOOL_NAME_MAX = 120;

/** A bounded, single-line tool-call name safe to show in a run message. */
export function normalizeNativeRunnerLostToolName(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const cleaned = value
    .replace(/[\u0000-\u001f\u007f-\u009f]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  if (!cleaned) return null;
  return Array.from(cleaned).slice(0, NATIVE_RUNNER_LOST_TOOL_NAME_MAX).join("");
}

/** The tool calls open when the Runner was replaced, bounded and deduplicated. */
export function nativeRunnerLostToolCalls(evidence: unknown): string[] {
  const record = evidence && typeof evidence === "object" && !Array.isArray(evidence)
    ? evidence as Record<string, unknown> : {};
  const raw = Array.isArray(record.toolCalls) ? record.toolCalls : [];
  const names: string[] = [];
  for (const value of raw) {
    const name = normalizeNativeRunnerLostToolName(value);
    if (!name || names.includes(name)) continue;
    names.push(name);
    if (names.length >= NATIVE_RUNNER_LOST_TOOL_CALLS_MAX) break;
  }
  return names;
}

export interface NativeRunnerLostEvidence {
  toolCalls: string[];
  observedAt: string;
  exitCode: number | null;
  signal: string | null;
}

export function nativeRunnerLostEvidence(input: {
  toolCalls: readonly string[];
  observedAt: string;
  exitCode: number | null;
  signal: string | null;
}): NativeRunnerLostEvidence | null {
  const toolCalls = nativeRunnerLostToolCalls({ toolCalls: input.toolCalls });
  if (toolCalls.length === 0) return null;
  return { toolCalls, observedAt: input.observedAt, exitCode: input.exitCode, signal: input.signal };
}

/**
 * Ours: a turn whose Runner was lost in the middle of a tool call keeps its
 * ordinary failure code, so the task's usual automatic continuation still
 * applies; only the message names the lost Runner, its tool call, and asks for
 * one batch of heavy work at a time.
 */
export function nativeRunnerLostTurnMessage(toolCalls: readonly string[]): string {
  const names = nativeRunnerLostToolCalls({ toolCalls });
  const call = names.length === 0
    ? "an unnamed tool call"
    : names.length === 1
      ? `tool call "${names[0]}"`
      : `tool calls ${names.map((name) => `"${name}"`).join(", ")}`;
  return `The runner was lost in the middle of the previous turn's ${call}, then Paperclip recovered the task on a new runner. `
    + "The turn failed before it finished, so its work may be incomplete. "
    + "Inspect what that tool call produced and the workspace before repeating any step. "
    + "Run heavy work one batch at a time so a runner lost mid-call does not make the continuation repeat the same load.";
}
