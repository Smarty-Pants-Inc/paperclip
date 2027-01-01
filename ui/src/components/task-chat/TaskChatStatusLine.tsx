import { createContext, useContext, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import type { ExecutionAgentQueue, ExecutionProjection } from "@paperclipai/shared";
import { heartbeatsApi } from "@/api/heartbeats";
import { agentsApi } from "@/api/agents";
import { queryKeys } from "@/lib/queryKeys";
import { retryTransientOnly } from "@/lib/query-client";
import { useSecondTick } from "@/hooks/useSecondTick";
import { AgentAvatar, type AvatarAgent } from "@/components/AgentAvatar";
import { formatAnswerDuration } from "./TaskChatAnswerFooter";
import { taskChatAnswerElapsed, taskChatLiveElapsed } from "./answer-clock";
import { cn } from "@/lib/utils";
import { agentQueueWaitOf } from "@/lib/agent-queue-wait";
import type { TaskChatItem } from "./task-chat-model";
import { toolActivityPresentation } from "./tool-taxonomy";

/** Only this active run's clock moves to the dock. Finished headers stay intact. */
export const TaskChatStatusContext = createContext<string | null>(null);
export const useTaskChatStatusLine = () => useContext(TaskChatStatusContext);

/** Reuse the page's tool taxonomy; command/file details remain in the thread. */
export function taskChatActivityLabel(items: readonly TaskChatItem[]): string | undefined {
  for (let index = items.length - 1; index >= 0; index--) {
    const item = items[index]!;
    if (item.kind === "thinking" && item.streaming) return "Thinking";
    if (item.kind === "message" && item.author === "agent" && item.streaming) return "Writing the answer";
    if (item.kind === "tool" && ["pending", "in_progress"].includes(item.status)) {
      const { family } = toolActivityPresentation({ name: item.rawName ?? item.name });
      return family === "terminal" ? "Running a command" : family === "read" ? "Reading a file"
        : family === "edit" ? "Editing files" : "Using a tool";
    }
    if (item.kind === "protocol" && item.surface === "runtime_request" && item.status === "pending") return "Waiting for your answer";
  }
  return undefined;
}

const activityLabels: Readonly<Record<string, string>> = {
  "Starting": "Starting",
  "Confirming execution": "Working",
  "Checking recovery": "Working",
  "Queued": "Starting",
  "Preparing run": "Preparing the workspace",
  "Workspace ready": "Connecting to the model",
  "Conversation ready": "Connecting to the model",
  "Sending message": "Connecting to the model",
  "Message sent": "Connecting to the model",
  "Preparing your reply": "Resuming your conversation",
  "Reasoning": "Thinking",
  "Writing an answer": "Writing the answer",
  "Responding": "Writing the answer",
  "Waiting for you": "Waiting for your answer",
  "Waiting for previous run to stop": "Waiting for the previous run to stop",
};

export interface TaskChatLineState {
  label: string;
  working: boolean;
}

const RETRY_CAUSES: Readonly<Record<string, string>> = {
  overloaded: "the AI provider is busy", rate_limit: "the AI provider is limiting requests", timeout: "the AI provider took too long",
};
/** The line for a next try that has nothing to show yet: why the last one fell, never a code. */
export const retryingLabel = (providerFailureCategory: unknown) =>
  `Retrying: ${RETRY_CAUSES[String(providerFailureCategory)] ?? "the last reply broke off"}`;

/** A taken run slot in plain words: no queue arithmetic and no settings link in the chat. */
function slotWaitLabel(queue: ExecutionAgentQueue): string {
  const others = queue.position > 1 || queue.runningCount > 1;
  return `Waiting: your agent is finishing ${others ? "other tasks" : "another task"}`;
}

/** Wording only. The caller uses the existing Stop signal for visibility;
 * this component neither infers a retry nor changes execution authority. */
export function taskChatLineState({ status, execution, activityLabel, items, stopping, reconnecting, startupLabel, retrying }: {
  status: string;
  execution?: ExecutionProjection | null;
  activityLabel?: string;
  items: readonly TaskChatItem[];
  stopping: boolean;
  reconnecting: boolean;
  /** The run's startup step in words (run-startup-stage.ts), given only before the agent's turn starts. */
  startupLabel?: string | null;
  /** Fork: retryingLabel(), given only while the run is a next try with no step of its own yet. */
  retrying?: string;
}): TaskChatLineState {
  const clean = (label: string) => label.replace(/[.…]+$/, "");
  const normalize = (label: string) => activityLabels[clean(label)] ?? clean(label);
  if (stopping) return { label: "Stopping", working: true };
  const agentQueue = status === "queued" ? agentQueueWaitOf(execution) : null;
  if (agentQueue) return { label: slotWaitLabel(agentQueue), working: false };
  // A next try keeps the cause of the fall on its projection while it works. A named wait still speaks for itself.
  if (retrying && !reconnecting && (!execution || execution.phase === "working" || execution.phase === "reconnecting" ||
      (execution.phase === "queued" && !execution.cause))) return { label: retrying, working: true };
  if (execution && (execution.cause || ["waiting_for_answer", "waiting_for_access", "waiting_for_provider"].includes(execution.phase))) {
    return { label: normalize(execution.label), working: false };
  }
  if (reconnecting) return { label: "Reconnecting", working: true };
  const parsedLabel = taskChatActivityLabel(items);
  // Until the stream shows work, the run's startup step names the wait instead of 'Starting' or 'Working'.
  if (!parsedLabel && startupLabel) return { label: startupLabel, working: true };
  const label = activityLabel === "Running a tool"
    ? parsedLabel ?? "Using a tool"
    : activityLabel ? normalize(activityLabel)
    : parsedLabel ?? (status === "queued" ? "Starting" : "Working");
  return { label, working: !label.startsWith("Waiting") };
}

function StatusLineAvatar({ agent, name }: { agent?: AvatarAgent | null; name?: string | null }) {
  return <span className="inline-flex shrink-0" data-testid="task-chat-status-avatar">
    <AgentAvatar agent={agent} name={name ?? undefined} label={name ?? agent?.name ?? "Agent"} size={16} />
  </span>;
}

/** Resolve the run's owner, never the current draft recipient. A separate keyed
 * child drops the old avatar immediately when the run changes. Cache/query
 * ownership stays with the existing API; no timers or extra polling. */
function StatusLineRunAvatar({ runId }: { runId: string }) {
  const run = useQuery({ queryKey: queryKeys.runDetail(runId), queryFn: () => heartbeatsApi.get(runId), retry: retryTransientOnly(0) });
  const agentId = run.data?.agentId;
  const agent = useQuery({
    queryKey: queryKeys.agents.detail(agentId ?? ""),
    queryFn: () => agentsApi.get(agentId!, run.data!.companyId),
    enabled: Boolean(agentId && run.data?.companyId), retry: retryTransientOnly(0),
  });
  if (run.isError || agent.isError || !run.data || run.data.id !== runId ||
      !agent.data || agent.data.id !== agentId || agent.data.companyId !== run.data.companyId) return null;
  return <StatusLineAvatar agent={agent.data} name={agent.data.name} />;
}

/** Fixed 32px geometry outside the scroller; only the current label shimmers. */
export function TaskChatStatusLine({ state, clockKey, clockScope = "run", clockAfterMs = 0, startedAtMs, finishedAtMs, agent, agentName, waitAction }: {
  state: TaskChatLineState;
  waitAction?: ReactNode;
  clockKey: string;
  clockScope?: "run" | "turn" | "wait" | "provider wait";
  /** Fork: a short wait shows no clock. It appears once the wait has lasted this long, and counts from its start. */
  clockAfterMs?: number;
  startedAtMs: number | null;
  finishedAtMs?: number | null;
  /** Same running-agent identity supplied to the reply header, not draft recipient. */
  agent?: AvatarAgent | null;
  agentName?: string | null;
}) {
  const runId = useTaskChatStatusLine();
  useSecondTick(startedAtMs != null && finishedAtMs == null);
  // A running clock trails the browser so it never shows more than the saved "Worked for" that replaces it.
  // No saved number replaces the clock of a wait, so that one doesn't trail.
  const elapsedMs = finishedAtMs == null && clockScope !== "wait" ? taskChatLiveElapsed(startedAtMs)
    : taskChatAnswerElapsed({ startedAtMs, finishedAtMs: finishedAtMs ?? null });
  const duration = elapsedMs != null && elapsedMs < clockAfterMs ? null : formatAnswerDuration(elapsedMs);
  return <div className="task-chat-status-line" data-testid="task-chat-status-line" data-clock-key={clockKey}
    data-state={state.working ? "working" : "waiting"}>
    {agent || agentName ? <StatusLineAvatar agent={agent} name={agentName} />
      : runId ? <StatusLineRunAvatar key={runId} runId={runId} /> : null}
    <span role="status" aria-live="polite" aria-atomic="true" className={waitAction ? "shrink-0 whitespace-nowrap" : "@container min-w-0 flex-1 truncate"} title={state.label}>
      <span className={cn("task-chat-status-label", state.working && "task-chat-status-shimmer")}>{state.label}{state.working
        ? <span aria-hidden="true" className="task-chat-status-band"><span data-label={state.label} /></span> : null}</span>
    </span>
    {waitAction}
    {duration != null ? <span className="task-chat-status-clock ml-auto shrink-0 pl-2 tabular-nums"
      aria-label={`Elapsed ${clockScope} time`}>
      {duration}
    </span> : null}
  </div>;
}
