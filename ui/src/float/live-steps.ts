import type { HeartbeatRunEvent } from "@paperclipai/shared";
import { isCodeTool, toolCallTotals, type ToolCallEvent, type ToolCallTotals } from "@paperclipai/shared/tool-call-totals";
import type { TranscriptEntry } from "@/adapters";
import type { TaskChatActivityPhaseItem, TaskChatItem } from "@/components/task-chat/task-chat-model";
import { toolActivityPresentation, type ToolFamily } from "@/components/task-chat/tool-taxonomy";

/**
 * What a running turn did and does, read from what the page received: nothing here goes by a date, a guess or the
 * model's name. The live activity shows the newest step, and its totals count all of them.
 */
export type StepKind = "ready" | "wake" | "bytes" | "session" | "tools" | "start" | "think" | "read" | "cmd" | "net" | "ask" | "edit" | "write";
type Activity = TaskChatActivityPhaseItem["items"][number];

export interface LiveStep {
  id: string;
  kind: StepKind;
  /** Words of its own. A tool's words come from `item`, in Paperclip's own vocabulary. */
  label?: string;
  item?: Activity;
  startedAtMs: number;
  /** Null while it goes on. */
  endedAtMs: number | null;
  /** The code around other tool calls: it is what happens now only while none of those calls runs. */
  code?: boolean;
  /** The command's text, what came back from it so far with its real size, and the words of the thinking. */
  subject?: string;
  output?: string;
  outputBytes?: number;
  text?: string;
}

const FAMILY_KIND: Record<ToolFamily, StepKind> = {
  terminal: "cmd", grep: "read", search: "read", read: "read", edit: "edit", web: "net", mcp: "net", other: "net",
  plan: "edit", image: "edit", question: "ask", agent: "ask", safety: "think", wait: "session",
};
/** Provider activities that are work a person can follow. Notices, usage, memory and the like aren't steps. */
const PROVIDER_KIND: Partial<Record<string, StepKind>> = {
  research: "net", delegation: "ask", terminal: "cmd", verification: "cmd", artifact: "edit", plan_proposal: "edit",
};

const ms = (value: string | undefined) => { const time = value ? Date.parse(value) : NaN; return Number.isFinite(time) ? time : null; };
const record = (value: unknown) => (value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null);
const word = (value: unknown) => (typeof value === "string" && value ? value : null);

/** The run's tool events as the page has them, with what each call sent back so far. */
export function toolEvents(events: readonly HeartbeatRunEvent[] | undefined) {
  const calls: ToolCallEvent[] = [];
  const outputs = new Map<string, { output?: string; outputBytes: number }>();
  for (const event of events ?? []) {
    const execution = event.eventType.startsWith("tool.execution.");
    if (!execution && event.eventType !== "item.started") continue;
    const payload = record(record(event.payload?.prpEvent)?.payload);
    const item = record(payload?.item);
    if (!payload || (!execution && word(item?.type)?.replaceAll("_", "").toLowerCase() !== "tooluse")) continue;
    const id = word(payload.executionId) ?? word(item?.id);
    if (!id) continue;
    const outputBytes = typeof payload.outputBytes === "number" ? payload.outputBytes : null;
    calls.push({ eventType: event.eventType, id, name: word(payload.name) ?? word(item?.name), namespace: word(payload.namespace), outputBytes });
    if (outputBytes) outputs.set(id, { output: word(payload.output) ?? undefined, outputBytes });
  }
  return { calls, outputs };
}

/** The call behind an item of the thread, whichever of the run's two records drew it. */
export const callIdOf = (itemId: string) => itemId.slice(Math.max(itemId.indexOf(":tool:") + 6, itemId.indexOf(":tool_execution:") + 16));

/** While a run's own events aren't on the page yet, its log draws it, and a call comes as an activity of the provider. It is the same call. */
function asTool(item: TaskChatItem): TaskChatItem {
  if (item.kind !== "protocol" || item.surface !== "provider_activity" || item.family !== "tool_execution") return item;
  const detail = (label: string) => item.details.find((entry) => entry.label === label)?.value;
  const name = detail("Transport") === "process" ? "Bash" : detail("Name") ?? detail("Operation") ?? "Tool";
  return { id: item.id, kind: "tool", name, rawName: name, appToolName: item.appToolName, target: detail("Subject") ?? detail("Target"),
    ...(item.subjectIsArguments ? { targetIsArguments: true as const } : {}), startedAtMs: item.startedAtMs, finishedAtMs: item.updatedAtMs,
    status: item.status === "running" ? "in_progress" : item.status === "failed" ? "failed" : "completed", detail: item.output };
}

/** Every step of the run so far, in the order they began. */
export function liveSteps(items: readonly TaskChatItem[], entries: readonly TranscriptEntry[], tools: ReturnType<typeof toolEvents>): LiveStep[] {
  const steps: LiveStep[] = [];
  for (const given of items) {
    const item = asTool(given);
    const entry = "transcriptIndex" in item && item.transcriptIndex != null ? entries[item.transcriptIndex] : undefined;
    const closedAt = entry && "completedAt" in entry ? ms(entry.completedAt as string | undefined) : null;
    if (item.kind === "tool") {
      const name = item.rawName ?? item.name;
      const code = isCodeTool(name);
      const startedAtMs = item.startedAtMs ?? item.atMs ?? 0;
      const open = item.status === "pending" || item.status === "in_progress";
      const sent = tools.outputs.get(callIdOf(item.id));
      steps.push({ id: item.id, item, startedAtMs, code, ...(code ? { label: "Running code" } : {}),
        kind: code ? "cmd" : FAMILY_KIND[toolActivityPresentation({ name, target: item.target }).family],
        endedAtMs: open ? null : item.durationMs ? startedAtMs + item.durationMs : item.finishedAtMs ?? startedAtMs,
        subject: item.target, output: sent?.output ?? item.detail, outputBytes: sent?.outputBytes });
    } else if (item.kind === "thinking") {
      steps.push({ id: item.id, kind: "think", label: "Thinking", startedAtMs: item.atMs ?? 0,
        endedAtMs: item.streaming ? null : closedAt ?? ms(entry?.ts) ?? item.atMs ?? 0, text: item.lines.join("\n") });
    } else if (item.kind === "message" && item.author === "agent") {
      steps.push({ id: item.id, kind: "write", label: item.channel === "final" ? "Writing the answer" : "Writing",
        startedAtMs: item.authoredAtMs ?? item.atMs ?? 0, endedAtMs: item.streaming ? closedAt : closedAt ?? ms(entry?.ts) ?? item.atMs ?? 0, text: item.text });
    } else if (item.kind === "protocol" && item.surface === "provider_activity" && PROVIDER_KIND[item.family]) {
      steps.push({ id: item.id, kind: PROVIDER_KIND[item.family]!, item, startedAtMs: item.startedAtMs ?? 0,
        endedAtMs: item.status === "running" ? null : item.updatedAtMs ?? item.startedAtMs ?? 0, subject: item.summary, output: item.output });
    }
  }
  return steps;
}

/** Runs without stored tool events (a direct program) still have their calls in the transcript; what those sent back isn't known. */
export function liveTotals(steps: readonly LiveStep[], tools: ReturnType<typeof toolEvents>): ToolCallTotals {
  return tools.calls.length ? toolCallTotals(tools.calls) : { calls: steps.filter((step) => step.item?.kind === "tool").length, bytes: 0 };
}

/**
 * The newest thing that still goes on. Once a tool has sent its answer the model reads it and thinks; "Writing the
 * next step" is said only when its thinking, or what it wrote in between, has visibly ended and no tool runs.
 */
export function stepNow(steps: readonly LiveStep[]): LiveStep {
  const running = steps.filter((step) => step.endedAtMs === null && step.item);
  const tool = running.findLast((step) => !step.code) ?? running.at(-1);
  if (tool) return tool;
  const last = steps.at(-1);
  if (last && !last.item) {
    return last.endedAtMs === null ? last
      : { id: `${last.id}:next`, kind: "write", label: "Writing the next step", startedAtMs: last.endedAtMs, endedAtMs: null };
  }
  const since = steps.reduce((latest, step) => Math.max(latest, step.endedAtMs ?? 0), 0);
  return { id: `${last?.id ?? "turn"}:think`, kind: "think", label: "Thinking", startedAtMs: since, endedAtMs: null };
}
