import { createContext, useContext, useEffect, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import type { ExecutionAgentQueue, ExecutionProjection } from "@paperclipai/shared";
import { heartbeatsApi } from "@/api/heartbeats";
import { agentsApi } from "@/api/agents";
import { queryKeys } from "@/lib/queryKeys";
import { useSecondTick } from "@/hooks/useSecondTick";
import { useTaskChatCreditSeal } from "./TaskChatAnswerPlacement";
import { AgentAvatar, type AvatarAgent } from "@/components/AgentAvatar";
import type { IssueChatComment } from "@/lib/issue-chat-messages";
import { cn } from "@/lib/utils";
import { agentQueueConfigureHref, agentQueueWaitOf } from "@/lib/agent-queue-wait";
import { Link } from "@/lib/router";
import type { TaskChatItem } from "./task-chat-model";
import { toolActivityPresentation } from "./tool-taxonomy";
import { RUN_STARTUP_STAGE_LABELS } from "./run-startup-stage";

/** Chat activity changes immediately after a 500 ms minimum display time.
 * Startup-stage labels have their own upstream delay and reading-time policy. */
function useChatStatusHeldLabel(label: string | null): string | null {
  const minDisplayMs = 500;
  const [shown, setShown] = useState(label);
  const shownAtRef = useRef(Date.now());
  // Once the hold has passed, show the change in this render, not a later one.
  const holdPassed = label !== shown && Date.now() - shownAtRef.current >= minDisplayMs;
  useEffect(() => {
    if (label === shown) return;
    const remainingMs = minDisplayMs - (Date.now() - shownAtRef.current);
    const show = () => {
      shownAtRef.current = Date.now();
      setShown(label);
    };
    if (remainingMs <= 0) {
      show();
      return;
    }
    const timer = setTimeout(show, remainingMs);
    return () => clearTimeout(timer);
  }, [label, shown, minDisplayMs]);
  return holdPassed ? label : shown;
}

/** Only this active run's clock moves to the dock. Finished headers stay intact. */
export const TaskChatStatusContext = createContext<string | null>(null);
export const useTaskChatStatusLine = () => useContext(TaskChatStatusContext);

/** The approved run-clock format, independent of the current step. */
export function formatTaskRunDuration(ms: number): string {
  const seconds = Math.max(0, Math.floor(ms / 1_000));
  const h = Math.floor(seconds / 3_600);
  const m = Math.floor(seconds % 3_600 / 60);
  const s = seconds % 60;
  return h ? `${h}h ${m}m ${s}s` : m ? `${m}m ${s}s` : `${s}s`;
}

/** Use saved provenance, never the latest bubble or a mount-local stopwatch.
 * Steering and queued follow-ups cannot replace the original send time. */
export function taskChatRunStartedAt(
  run: { id: string; startedAt?: Date | string | null; createdAt: Date | string },
  comments: readonly IssueChatComment[],
  requestCommentId?: string | null,
): number | null {
  let sentAt: number | null = null;
  for (const comment of comments) {
    if (comment.authorType !== "user" || comment.steeredIntoRunId ||
      (comment.id !== requestCommentId && comment.consumedByRunId !== run.id)) continue;
    const at = new Date(comment.createdAt).getTime();
    if (Number.isFinite(at) && (sentAt == null || at < sentAt)) sentAt = at;
  }
  if (sentAt != null) return sentAt;
  const startedAt = new Date(run.startedAt ?? run.createdAt).getTime();
  return Number.isFinite(startedAt) ? startedAt : null;
}

/** The current turn of an open run: a person's send after the run's last
 * answer starts a new turn (clock + label reset); a send before any answer
 * since the turn began is a steer and keeps both. */
export function taskChatTurnStart(
  run: { id: string; startedAt?: Date | string | null; createdAt: Date | string },
  comments: readonly IssueChatComment[],
  requestCommentId: string | null | undefined,
  transcript: readonly { kind: string; ts: string; channel?: string; delta?: boolean }[],
): { startedAtMs: number | null; newTurn: boolean } {
  const first = taskChatRunStartedAt(run, comments, requestCommentId);
  if (first == null) return { startedAtMs: null, newTurn: false };
  const answers = [
    ...transcript
      .filter((entry) => entry.kind === "assistant" && entry.channel === "final" && !entry.delta)
      .map((entry) => new Date(entry.ts).getTime()),
    ...comments.filter(comment => !comment.deletedAt && comment.authorType === "agent" &&
      comment.presentation?.kind !== "system_notice" && comment.body.trim() &&
      comment.clientRequestId?.startsWith(`native-final:${run.id}:`) &&
      (comment.createdByRunId ?? comment.runId ?? comment.derivedCreatedByRunId) === run.id)
      .map(comment => new Date(comment.createdAt).getTime()),
  ].filter(Number.isFinite);
  const sends = comments
    .filter((comment) => comment.authorType === "user" && (
      comment.id === requestCommentId || comment.consumedByRunId === run.id || comment.steeredIntoRunId === run.id ||
      (!comment.consumedByRunId && !comment.steeredIntoRunId)))
    .map((comment) => new Date(comment.createdAt).getTime())
    .filter((at) => Number.isFinite(at) && at > first)
    .sort((a, b) => a - b);
  let turnStart = first;
  for (const at of sends) {
    if (answers.some((answerAt) => answerAt > turnStart && answerAt < at)) turnStart = at;
  }
  return { startedAtMs: turnStart, newTurn: turnStart !== first };
}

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
  "Starting": RUN_STARTUP_STAGE_LABELS.getting_ready,
  "Queued": RUN_STARTUP_STAGE_LABELS.getting_ready,
  "Waiting to start": RUN_STARTUP_STAGE_LABELS.getting_ready,
  "Preparing run": RUN_STARTUP_STAGE_LABELS.preparing_workspace,
  "Workspace ready": RUN_STARTUP_STAGE_LABELS.connecting_tools,
  "Conversation ready": RUN_STARTUP_STAGE_LABELS.connecting_tools,
  "Sending message": RUN_STARTUP_STAGE_LABELS.connecting_tools,
  "Message sent": RUN_STARTUP_STAGE_LABELS.connecting_tools,
  "Preparing your reply": RUN_STARTUP_STAGE_LABELS.restoring_session,
  "Reasoning": "Thinking",
  "Writing an answer": "Writing the answer",
  "Responding": "Writing the answer",
  "Waiting for you": "Waiting for your answer",
  "Waiting for previous run to stop": "Waiting for the previous run to stop",
  "Reconnecting": "Working",
};

export interface TaskChatLineState {
  label: string;
  working: boolean;
  agentQueue?: ExecutionAgentQueue;
}

/** Wording only; execution recovery and transcript errors are not socket loss. */
export function taskChatLineState({ status, execution, activityLabel, items, stopping, reconnecting }: {
  status: string;
  execution?: ExecutionProjection | null;
  activityLabel?: string;
  items: readonly TaskChatItem[];
  stopping: boolean;
  reconnecting: boolean;
}): TaskChatLineState {
  const clean = (label: string) => label.replace(/[.…]+$/, "");
  const normalize = (label: string) => activityLabels[clean(label)] ?? clean(label);
  if (stopping) return { label: "Stopping", working: true };
  const agentQueue = status === "queued" ? agentQueueWaitOf(execution) : null;
  if (agentQueue) return { label: `Waiting in line · ${Math.max(0, agentQueue.position - 1)} ahead`, working: false, agentQueue };
  if (execution && (execution.cause || ["waiting_for_answer", "waiting_for_access", "waiting_for_provider"].includes(execution.phase))) {
    return { label: normalize(execution.label), working: false };
  }
  if (reconnecting) return { label: "Reconnecting", working: true };
  const parsedLabel = taskChatActivityLabel(items);
  const label = activityLabel === "Running a tool"
    ? parsedLabel ?? "Using a tool"
    : activityLabel ? normalize(activityLabel)
    : parsedLabel ?? (status === "queued" ? RUN_STARTUP_STAGE_LABELS.getting_ready : "Working");
  return { label, working: !label.startsWith("Waiting") };
}

export interface NewestChatInput {
  key: string;
  commentId?: string;
  clientRequestId?: string | null;
  atMs: number;
  agentId: string | null;
  sentWhileLive: boolean;
  localSend?: boolean;
  sendFailed?: boolean;
  sealed?: boolean;
  runId?: string;
  runStatus?: string;
  withdrawn?: boolean;
  returnedToComposer?: boolean;
  runStartedAtMs?: number | null;
  heardPoint?: { atMs: number; afterEventSeq?: number; identity?: string };
}

/** A person's newest message owns the dock until its answer; otherwise a live
 * self-started run owns its words. Hide an ending only when its notice is drawn. */
export function newestMessageStatus(input: NewestChatInput | null, facts: {
  sealed: boolean;
  selfStarted?: boolean;
  agentId?: string | null;
  heard: boolean;
  runId?: string | null;
  status?: string;
  terminalNoticeRunIds?: ReadonlySet<string>;
  execution?: ExecutionProjection | null;
  runPhaseLabel?: string | null;
  activityLabel?: string;
  items: readonly TaskChatItem[];
  notice?: string | null;
  stopping: boolean;
  socketLost: boolean;
  withdrawn?: boolean;
  clockKey: string;
  startedAtMs: number | null;
}) {
  const terminal = ["failed", "timed_out"].includes(facts.status ?? "") ||
    (!facts.stopping && ["cancelled", "interrupted"].includes(facts.status ?? ""));
  const threadOwnsEnding = terminal && Boolean(facts.runId && facts.terminalNoticeRunIds?.has(facts.runId));
  const result = { visible: !threadOwnsEnding && Boolean((input && !facts.sealed && !input.returnedToComposer) || facts.selfStarted), sealed: facts.sealed,
    agentId: facts.selfStarted ? facts.agentId : input?.agentId, runId: facts.runId, clockKey: facts.clockKey,
    startedAtMs: facts.startedAtMs };
  let state: TaskChatLineState;
  if (input?.sendFailed) state = { label: "Couldn't send", working: false };
  else if (facts.notice) state = { label: facts.notice, working: false };
  else if (facts.stopping) state = { label: "Stopping", working: true };
  else if (facts.withdrawn) state = { label: "Message withdrawn", working: false };
  else if (terminal) state = { label: ["cancelled", "interrupted"].includes(facts.status!) ? "Stopped" : "Couldn't finish", working: false };
  else if (facts.socketLost) state = { label: "Reconnecting", working: true };
  else if (facts.execution && (facts.execution.cause || agentQueueWaitOf(facts.execution) ||
    ["waiting_for_answer", "waiting_for_access", "waiting_for_provider"].includes(facts.execution.phase))) state = taskChatLineState({ status: facts.status ?? "queued",
    execution: facts.execution, items: [], stopping: false, reconnecting: false });
  else if (!facts.heard) state = { label: input?.sentWhileLive ? "Message on its way"
    : facts.runPhaseLabel ?? RUN_STARTUP_STAGE_LABELS.getting_ready, working: true };
  else state = taskChatLineState({ status: facts.status ?? "running", execution: facts.execution,
    activityLabel: facts.activityLabel ?? facts.runPhaseLabel ?? undefined,
    items: facts.items, stopping: false, reconnecting: false });
  return { ...result, state };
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
  const run = useQuery({ queryKey: queryKeys.runDetail(runId), queryFn: () => heartbeatsApi.get(runId), retry: false });
  const agentId = run.data?.agentId;
  const agent = useQuery({
    queryKey: queryKeys.agents.detail(agentId ?? ""),
    queryFn: () => agentsApi.get(agentId!, run.data!.companyId),
    enabled: Boolean(agentId && run.data?.companyId), retry: false,
  });
  if (run.isError || agent.isError || !run.data || run.data.id !== runId ||
      !agent.data || agent.data.id !== agentId || agent.data.companyId !== run.data.companyId) return null;
  return <StatusLineAvatar agent={agent.data} name={agent.data.name} />;
}

/** Fixed 32px geometry outside the scroller; only the current label shimmers. */
export function TaskChatStatusLine({ state, clockKey, startedAtMs, agent, agentName }: {
  state: TaskChatLineState;
  clockKey: string;
  startedAtMs: number | null;
  /** Same running-agent identity supplied to the reply header, not draft recipient. */
  agent?: AvatarAgent | null;
  agentName?: string | null;
}) {
  const runId = useTaskChatStatusLine();
  const label = useChatStatusHeldLabel(state.label) ?? state.label;
  useSecondTick(true);
  const elapsed = startedAtMs == null ? null : Math.max(0, Date.now() - startedAtMs);
  return useTaskChatCreditSeal(clockKey) ? null : <div className="task-chat-status-line" data-testid="task-chat-status-line" data-clock-key={clockKey}
    data-state={state.working ? "working" : "waiting"}>
    {agent || agentName ? <StatusLineAvatar agent={agent} name={agentName} />
      : runId ? <StatusLineRunAvatar key={runId} runId={runId} /> : null}
    <span role="status" aria-live="polite" aria-atomic="true" className="min-w-0 truncate" title={label}>
      <span className={cn("task-chat-status-label", state.working && "task-chat-status-shimmer")}>{label}</span>
    </span>
    {state.agentQueue ? <span className="inline-flex shrink-0 items-center gap-2 whitespace-nowrap">
      <span aria-hidden="true">·</span>
      <Link to={agentQueueConfigureHref(state.agentQueue)}
        className="text-foreground/80 underline-offset-2 hover:text-foreground hover:underline"
        aria-label={`Configure ${state.agentQueue.agentName}'s concurrent run limit`}>
        Configure
      </Link>
    </span> : null}
    <span className="task-chat-status-clock ml-auto shrink-0 pl-2 text-muted-foreground tabular-nums"
      title={elapsed == null ? "Saved send or start time unavailable" : undefined}
      aria-label={elapsed == null ? "Duration unavailable" : "Elapsed run time"}>
      {elapsed == null ? "—" : formatTaskRunDuration(elapsed)}
    </span>
  </div>;
}
