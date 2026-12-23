// Fork: when the Runner is lost in the middle of a turn, say so, with the tool
// call it cut off, to whatever goes on with the task: the same run's next turn
// on a new Runner, and the next run when that run fails. Otherwise the agent
// repeats the step that lost the Runner without knowing it.

import { and, desc, eq, isNotNull, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import type { RunnerReplacedDiagnostic } from "./native-session-diagnostics.js";

const TOOL_CALLS_MAX = 4;
const OPEN_TOOL_CALLS_MAX = 512;
/**
 * The one label of every tool that runs a command. A provider can report such a
 * tool's `name` as its whole command line, so that field is never read for it.
 */
const COMMAND_TOOL_LABEL = "bash";
/** A declared tool's identifier. Free text (a display title, a command, a path) never matches. */
const TOOL_IDENTIFIER = /^[A-Za-z][A-Za-z0-9_-]{0,127}$/;

export interface NativeRunnerLostEvidence extends RunnerReplacedDiagnostic {
  /** Labels of the tool calls that were open, never their arguments or output. Empty when none was open or nameable. */
  toolCalls: string[];
  observedAt: string;
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/** Labels from a stored loss record or the open calls: identifiers only, bounded and without repeats. */
export function nativeRunnerLostToolCalls(evidence: unknown): string[] {
  const calls = record(evidence).toolCalls;
  const labels = (Array.isArray(calls) ? calls : [])
    .filter((label): label is string => typeof label === "string" && TOOL_IDENTIFIER.test(label));
  return [...new Set(labels)].slice(0, TOOL_CALLS_MAX);
}

/** The run's tool calls as its Runner reports them, and the loss of that Runner while they were open. */
export function createNativeRunnerLossObservation() {
  const open = new Map<string, string | null>();
  let turnStarted = false;
  let turnFailed = false;
  let lost: (RunnerReplacedDiagnostic & { observedAt: string }) | null = null;
  const start = (id: unknown, label: unknown) => {
    // The first report names the call; a progress report can leave its name or kind out.
    if (typeof id !== "string" || !id || open.has(id)) return;
    if (open.size >= OPEN_TOOL_CALLS_MAX) open.delete(open.keys().next().value!);
    open.set(id, typeof label === "string" ? label : null);
  };
  const forget = () => {
    open.clear();
    lost = null;
    turnStarted = turnFailed = false;
  };
  // After a loss, a call that ends any other way than normally is the one the loss cut off: keep it.
  const end = (id: unknown, normally: boolean) => {
    if (typeof id === "string" && (normally || !lost)) open.delete(id);
  };
  return {
    observe(event: { eventType: string; payload: unknown }): void {
      const payload = record(event.payload);
      switch (event.eventType) {
        case "turn.started":
          // A new turn leaves an earlier one's loss behind. A turn can report its start more than once.
          if (turnFailed) forget();
          turnStarted = true;
          return;
        case "turn.failed":
          turnFailed = true;
          return;
        case "turn.completed":
        case "turn.cancelled":
          forget();
          return;
        case "tool.execution.started":
        case "tool.execution.progressed":
          start(payload.executionId, payload.transport === "process" || payload.operation === "execute"
            ? COMMAND_TOOL_LABEL : payload.name);
          return;
        case "tool.execution.completed":
          end(payload.executionId, payload.status === "completed");
          return;
        // Paperclip's own tools: `{ kind, item: { id, name } }`.
        case "item.started":
        case "item.completed": {
          if (payload.kind !== "dynamicToolCall" && payload.kind !== "mcpToolCall") return;
          const item = record(payload.item);
          if (event.eventType === "item.started") start(item.id, item.name);
          else end(item.id ?? item.tool_use_id, item.is_error !== true);
        }
      }
    },
    runnerReplaced(exit: RunnerReplacedDiagnostic): void {
      lost = { ...exit, observedAt: new Date().toISOString() };
    },
    /** What to record when the turn has failed; null when no Runner was lost during it. */
    evidence(): NativeRunnerLostEvidence | null {
      return lost && turnStarted ? { toolCalls: nativeRunnerLostToolCalls({ toolCalls: [...open.values()] }), ...lost } : null;
    },
  };
}

/**
 * Ours: a turn whose Runner was lost keeps its ordinary failure code, so the
 * task's usual automatic continuation still applies; only the message names the
 * lost Runner and the tool call it interrupted when one was open. The cause is
 * not known here, so it names the two likely ones: smaller batches help when
 * memory ran out, and do nothing for a command that ends the Runner by itself.
 */
export function nativeRunnerLostTurnMessage(evidence: unknown): string {
  const names = nativeRunnerLostToolCalls(evidence).map(name => `"${name}"`);
  const during = names.length === 0 ? "" : `, during the tool call${names.length > 1 ? "s" : ""} ${names.join(", ")}`;
  return `The runner was lost in the middle of the turn${during}. `
    + "Paperclip went on with the task on a new runner, but that turn did not finish, so its work may be incomplete. "
    + "Two causes are likely: the box ran out of memory, or a command ended the runner itself, for example pkill or killall by name. "
    + `Find out which, and check what ${names.length > 0 ? "that tool call" : "the turn"} left behind, before you run the same thing again. `
    + "If memory ran out, run heavy work one batch at a time.";
}

/**
 * What to tell a run whose agent's last run on this task lost its Runner. It is read from that run, so every way to the
 * next run has it: the automatic retry, a due monitor or a comment that joined it, and the resume of a held task.
 */
export async function previousRunnerLoss(db: Pick<Db, "select">, task: { companyId: string; agentId: string; issueId: string }): Promise<string | null> {
  const [previous] = await db.select({ lost: sql<unknown>`${heartbeatRuns.resultJson}->'nativeRunnerLost'` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.nativeIssueId, task.issueId),
      eq(heartbeatRuns.agentId, task.agentId), isNotNull(heartbeatRuns.startedAt), isNotNull(heartbeatRuns.finishedAt)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return previous?.lost ? nativeRunnerLostTurnMessage(previous.lost) : null;
}
