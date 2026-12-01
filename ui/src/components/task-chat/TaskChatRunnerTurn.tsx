import { groupImageResources } from "./image-resources";
import { TaskChatAnswerSlot, TaskChatPlacedGroup, taskChatAuthoredAt, useTaskChatAnswerLookup, useTaskChatAnswerBoundary, useTaskChatRunItemPlacement, type AnswerGroupPart } from "./TaskChatAnswerPlacement";
import { RunnerReasoningDisplay } from "./reasoning-display";
import { AgentQueueWait } from "@/components/AgentQueueWait";
import { agentQueueWaitOf } from "@/lib/agent-queue-wait";
import { WAITING_TO_START_LABEL, useWaitingToStart } from "./useWaitingToStart";
import { McpAppTurnViews, mcpAppRunRefreshKey } from "@/components/mcp-app/McpAppTurnViews";
import { ToolCallProgressRunProvider } from "./tool-call-progress";
<<<<<<< 75249ccb2638a4a4f5556a49d00b2acfa172fdd1
import { Fragment, useRef, type ReactNode } from "react";
import type { ExecutionProjection } from "@paperclipai/shared";
=======
import { useRef, type ReactNode } from "react";
import type { ExecutionProjection, RunStartupStage } from "@paperclipai/shared";
import { RUN_STARTUP_STAGE_LABELS, runStartupStageLabel, useHeldLabel } from "./run-startup-stage";
>>>>>>> 6678554a5acc0ff9a0c4b412acbab1c5586afec5
import { useSecondTick } from "@/hooks/useSecondTick";
import { useTaskChatStatusLine } from "./TaskChatStatusLine";
import { taskChatRunHasContent, useTaskChatSessionRun } from "./TaskChatSessionLog";
import { cn } from "@/lib/utils";
import type {
  TaskChatItem,
  TaskChatMessageItem,
  TaskChatRuntimeRequestDecision,
  TaskChatRuntimeRequestItem,
} from "./task-chat-model";
import { TaskChatAgentIdentity, TaskChatBubble } from "./TaskChatBubble";
import { pendingRunWaitLabel } from "@/lib/run-wait-label";
import { TaskChatAnswerFooter, TaskChatAnswerEndStateContext, answerEndState, answerCopyText, formatAnswerDuration as formatCompactDuration, type TaskChatAnswerNotice } from "./TaskChatAnswerFooter";
import { formatTaskChatTimestamp } from "./task-chat-adapter";
import { TaskChatRunnerActivityGroup } from "./TaskChatRunnerActivityGroup";
import { TaskChatSubagentTree } from "./TaskChatSubagentCard";
import { TaskChatRunHealthBanner, partitionRunHealthItems } from "./TaskChatRunHealthBanner";
import { TaskChatProtocolCard } from "./TaskChatProtocolCard";
import { TaskChatPlanPreviewCard } from "./TaskChatPlanPreviewCard";
import { CoordinatorChatTaskHandoff } from "../coordinator/CoordinatorChatTaskHandoffs";
import { TaskChatMarker } from "./TaskChatMarker";
import { TaskChatShimmerScope, useTaskChatShimmer } from "./TaskChatShimmer";
import {
  buildTurnTimelineRows,
  isTerminalRunStatus,
  omitProgressRepeatedByResponse,
  paperclipRunnerAcceptedResponseWake,
  paperclipRunnerFinalResponse,
  paperclipRunnerTimelineItems,
} from "./transcript-adapter";

function currentActivityStatusItems(
  items: readonly TaskChatItem[],
): readonly TaskChatItem[] {
  let boundaryIndex = -1;
  for (let index = items.length - 1; index >= 0; index -= 1) {
    const item = items[index];
    if (
      item.kind === "message" ||
      item.kind === "plan_document" ||
      item.kind === "task_handoff" ||
      (item.kind === "protocol" &&
        (item.surface === "runtime_request" ||
          item.surface === "run_result" ||
          item.surface === "run_terminal"))
    ) {
      boundaryIndex = index;
      break;
    }
  }
  return items.slice(boundaryIndex + 1);
}

function terminalStatusFailed(status: string): boolean {
  return (
    status === "failed" ||
    status === "cancelled" ||
    status === "timed_out" ||
    status === "interrupted"
  );
}

function RunnerTurnStatus({
  runId,
  status,
  startedAtMs,
  finishedAtMs,
  continuedAfterSteering = false,
  waitingLabel,
  working = false,
  personStopped = false,
}: {
  runId?: string | null;
  status: string;
  startedAtMs: number | null;
  finishedAtMs?: number | null;
  continuedAfterSteering?: boolean;
  waitingLabel?: string | null;
  working?: boolean;
  personStopped?: boolean;
}) {
  const shimmer = useTaskChatShimmer("working");
  const terminal = isTerminalRunStatus(status);
  const clockRunId = useTaskChatStatusLine();
  const currentRunId = useTaskChatSessionRun();
  const clockInDock = !terminal && !!runId && clockRunId === runId;
  useSecondTick(!terminal && !clockInDock && startedAtMs != null);
  const elapsedMs =
    startedAtMs == null
      ? null
      : Math.max(
          0,
          (terminal ? (finishedAtMs ?? Date.now()) : Date.now()) - startedAtMs,
        );
  const elapsed = formatCompactDuration(elapsedMs);

  const failed = terminalStatusFailed(status);
  const label = waitingLabel ?? (terminal ? (personStopped ? "Stopped" : failed ? "Couldn't finish" : "Worked") : "Working");
  const suffix = waitingLabel || clockInDock ? "" : terminal
    ? elapsed ? ` ${failed ? "after" : "for"} ${elapsed}` : ""
    : elapsed ? `${waitingLabel ? " · " : " for "}${elapsed}` : "";

  if (currentRunId && currentRunId === runId && !failed) return null;
  return (
    <span
      className={cn("min-w-0 truncate text-sm font-normal", working && shimmer ? "shimmer-text shimmer-text-muted" : "text-muted-foreground")}
      data-testid="task-chat-turn-status-header"
      data-turn-position="identity"
      aria-live="polite"
      aria-atomic="true"
    >
      {continuedAfterSteering ? <span data-conversation-meta="">Continued after steering · </span> : null}
      {label}<span data-conversation-meta="">{suffix}</span>
    </span>
  );
}

function RunnerCurrentActivityTail({ status, waitingLabel, startupLabel }: {
  status: string;
  waitingLabel?: string | null;
  /** The claimed run's startup step; work in progress, so it shimmers like Thinking. */
  startupLabel?: string | null;
}) {
  const shimmer = useTaskChatShimmer("working");
<<<<<<< 75249ccb2638a4a4f5556a49d00b2acfa172fdd1
  const dockRunId = useTaskChatSessionRun();
  if (dockRunId !== undefined || isTerminalRunStatus(status)) return null;
  return <div className="mt-2 flex min-h-8 min-w-0 items-center gap-2 px-1 py-1 text-xs text-muted-foreground" data-testid="task-chat-current-activity" data-turn-position="tail">
    <span className={cn(!waitingLabel && shimmer && "shimmer-text shimmer-text-muted")} aria-live="polite" data-testid="task-chat-current-activity-label">{waitingLabel ?? "Working"}</span>
=======
  const heldStartupLabel = useHeldLabel(waitingLabel ? null : startupLabel ?? null);
  if (isTerminalRunStatus(status)) return null;
  return <div className="mt-2 flex min-h-8 min-w-0 items-center gap-2 px-1 py-1 text-xs text-muted-foreground" data-testid="task-chat-current-activity" data-turn-position="tail">
    <span className={cn(!waitingLabel && shimmer && "shimmer-text shimmer-text-muted")} aria-live="polite" data-testid="task-chat-current-activity-label">{waitingLabel ?? heldStartupLabel ?? "Thinking"}</span>
>>>>>>> 6678554a5acc0ff9a0c4b412acbab1c5586afec5
  </div>;
}

/**
 * A queued turn is getting ready from submission, which is also the first
 * stage the server reports once it claims the run, so the line does not change
 * at the claim. A claimed run names its current stage until the agent works.
 */
function runnerStartupLabel(status: string, stage: RunStartupStage | null, sessionResumed: boolean): string | null {
  if (status === "queued") return RUN_STARTUP_STAGE_LABELS.getting_ready;
  return status === "running" ? runStartupStageLabel(stage, sessionResumed) : null;
}

interface RunnerHeaderProps {
  /** The identity is not a placeholder for work that has not produced content. */
  hasContent?: boolean;
  personStopped?: boolean;
  runId?: string | null;
  agentName?: string | null;
  agentIcon?: string | null;
  agent?: import("../AgentAvatar").AvatarAgent;
  status: string;
  execution?: ExecutionProjection | null;
  preparationLabel?: string;
  working?: boolean;
  startedAtMs: number | null;
  finishedAtMs?: number | null;
  continuedAfterSteering?: boolean;
}

function runnerWaitingLabel({ runId, status, execution, preparationLabel }: RunnerHeaderProps, waitingToStart = false) {
  if (status === "stopping") return "Stopping…";
  if (isTerminalRunStatus(status)) return null;
  if (execution && (execution.cause || !["working", "reconnecting", "queued"].includes(execution.phase))) return execution.label;
  if (preparationLabel) return preparationLabel === "Starting…" && waitingToStart ? WAITING_TO_START_LABEL : preparationLabel;
  if (execution && execution.phase !== "working") return execution.label;
  return status === "queued" && runId ? "Queued" : waitingToStart ? WAITING_TO_START_LABEL : status === "queued" ? "Starting…" : null;
}

/** A run's queued turn with no named hold, past the startup grace period. */
function useRunnerWaitingToStart({ runId, status, execution, preparationLabel, startedAtMs }: RunnerHeaderProps) {
  return useWaitingToStart(preparationLabel === "Starting…" || (!preparationLabel && status === "queued" && !!runId && !execution?.cause), startedAtMs);
}

function agentQueueWaitFor({ status, execution }: Pick<RunnerHeaderProps, "status" | "execution">) {
  return status === "queued" ? agentQueueWaitOf(execution) : null;
}

/** One identity stays mounted while admission discovers the run's renderer. */
export function TaskChatRunnerHeader({ statusContent, ...props }: RunnerHeaderProps & { statusContent?: ReactNode }) {
  const waitingToStart = useRunnerWaitingToStart(props);
  const dockRunId = useTaskChatSessionRun();
  const sessionOwnsStatus = dockRunId !== undefined;
  if (sessionOwnsStatus && !props.hasContent) return null;
  return <div className="flex min-h-8 min-w-0 items-center gap-2 pb-1 pt-2" data-testid="task-chat-runner-identity-row">
    {props.agentName ? <TaskChatAgentIdentity agentName={props.agentName} agentIcon={props.agentIcon} agent={props.agent} /> : null}
    {isTerminalRunStatus(props.status) || sessionOwnsStatus ? null : statusContent ?? (agentQueueWaitFor(props) ? <AgentQueueWait queue={agentQueueWaitFor(props)!} /> : null) ?? <RunnerTurnStatus runId={props.runId} status={props.status} startedAtMs={props.startedAtMs} finishedAtMs={props.finishedAtMs}
      continuedAfterSteering={props.continuedAfterSteering} waitingLabel={runnerWaitingLabel(props, waitingToStart)} working={props.working === true} personStopped={props.personStopped} />}
  </div>;
}

export function TaskChatRunnerTurn({
  runId,
  agentName,
  agentIcon,
  agent,
  items,
  finalResponse,
  savedResponses,
  readReceipt,
  status,
  execution,
  preparationLabel,
  startupStage = null,
  startupSessionResumed = false,
  startedAtMs,
  finishedAtMs,
  activityUnavailable = false,
  allowSummaryFallback = true,
  awaitingContinuation = false,
  continuationLabel = null,
  pendingWaitLabel = null,
  waitSummary = null,
  continuedAfterSteering = false,
  personStopped = false,
  footerNotice,
  footerRetry,
  showHeader = true,
  header,
  onRuntimeRequestDecision,
}: {
  /** Stable identity used to clear replay-latched final text for the next turn. */
  runId?: string | null;
  agentName?: string | null;
  agentIcon?: string | null;
  agent?: import("../AgentAvatar").AvatarAgent;
  items: readonly TaskChatItem[];
  /** Thread-owned final; null leaves saved replies in their own bubbles. */
  finalResponse?: TaskChatMessageItem | null;
  /** Every durable answer owned by this segment, in addition to its final. */
  savedResponses?: readonly TaskChatMessageItem[];
  readReceipt?: Pick<TaskChatMessageItem, "id" | "createdAtIso">;
  status: string;
  execution?: ExecutionProjection | null;
  /** Receipt-backed progress, or neutral feedback while Send/Retry has no run yet. */
  preparationLabel?: string;
  /** The claimed run's current startup step, until its agent turn starts. */
  startupStage?: RunStartupStage | null;
  startupSessionResumed?: boolean;
  startedAtMs: number | null;
  finishedAtMs?: number | null;
  activityUnavailable?: boolean;
  allowSummaryFallback?: boolean;
  /**
   * Accepted wait/interaction authority: the turn is waiting, so an early
   * provider final that only restates the wait is not presented as a reply.
   * Prose the agent wrote for the user stays visible.
   */
  awaitingContinuation?: boolean;
  /** Read-side reason/addressee evidence; a yield alone never names a person. */
  continuationLabel?: string | null;
  /** A retry admission wait owned by this exact run's interruption projection. */
  pendingWaitLabel?: string | null;
  /** The accepted yielded result's wait summary, when known. */
  waitSummary?: string | null;
  /** The visible tail resumes the same native run after an accepted steer. */
  continuedAfterSteering?: boolean;
  personStopped?: boolean;
  footerNotice?: TaskChatAnswerNotice;
  footerRetry?: ReactNode;
  /** The task thread keeps a shared header across native and legacy discovery. */
  showHeader?: boolean;
  /** The page's already-computed shared header stays at its base location. */
  header?: ReactNode;
  onRuntimeRequestDecision?: (
    item: TaskChatRuntimeRequestItem,
    decision: TaskChatRuntimeRequestDecision,
  ) => void | Promise<void>;
}) {
  const answerFor = useTaskChatAnswerLookup();
  const dockRunId = useTaskChatSessionRun();
  const placeWorkAt = useTaskChatRunItemPlacement(runId, true);
  const crossesAnswer = useTaskChatAnswerBoundary(runId);
  const { failures: mcpStartupFailures, rest: turnItems } = partitionRunHealthItems(items);
  const terminal = isTerminalRunStatus(status);
  const waitingToStart = useRunnerWaitingToStart({ runId, status, execution, preparationLabel, startedAtMs });
  const waitingLabel = runnerWaitingLabel({ runId, status, execution, preparationLabel, startedAtMs }, waitingToStart);
  const yielded = turnItems.some(
    (item) =>
      item.kind === "protocol" &&
      item.surface === "run_result" &&
      item.disposition === "yielded",
  );
  const acceptedWake = paperclipRunnerAcceptedResponseWake(turnItems, runId ?? undefined);
  const pendingWait = pendingWaitLabel ?? pendingRunWaitLabel(status, execution);
  const failed = terminalStatusFailed(status) && !pendingWait;
  const waitingForContinuation = !failed && !personStopped && (awaitingContinuation || (yielded && !acceptedWake));
  const observedFinal = paperclipRunnerFinalResponse(turnItems, {
    runId: runId ?? undefined,
    allowFallback: Boolean(acceptedWake) || (!awaitingContinuation && terminal && allowSummaryFallback),
    yielded: awaitingContinuation, waitSummary: awaitingContinuation ? waitSummary : null,
  });
  const observedProviderText = Boolean(
    observedFinal &&
    turnItems.some(
      (item) =>
        item.kind === "message" &&
        item.id === observedFinal.id &&
        item.channel !== "progress",
    ),
  );
  // A reconnect/replay can briefly rebuild the transcript without the final
  // item (or with an earlier, shorter prefix). Provider-authored final text
  // always replaces a structured summary fallback, even when it is shorter;
  // within either class, displayed answer text remains monotonic.
  const finalRef = useRef<{
    runId?: string | null;
    item?: TaskChatMessageItem;
    providerText?: boolean;
  }>({ runId });
  if (finalRef.current.runId !== runId) finalRef.current = { runId };
  // A provider final can arrive before the accepted yielded result. Clear any
  // replay latch once the control plane establishes that this turn is waiting
  // for continuation; only an authored (non-wait) final is re-latched below.
  if (!acceptedWake && (yielded || awaitingContinuation)) finalRef.current = { runId };
  if (
    observedFinal &&
    (!finalRef.current.item || observedFinal.id !== finalRef.current.item.id ||
      (observedProviderText && !finalRef.current.providerText) ||
      (observedProviderText === Boolean(finalRef.current.providerText) &&
        observedFinal.text.length >= finalRef.current.item.text.length))
  ) {
    finalRef.current.item = observedFinal;
    finalRef.current.providerText = observedProviderText;
  }
  // The thread's dedupe set and this rendered final must have the same owner.
  // Standalone turns retain their replay latch; controlled segments must not
  // replay an older final beside the saved bubble the thread kept visible.
  const final = finalResponse === undefined ? finalRef.current.item : finalResponse ?? undefined;
  const savedIds = new Set(savedResponses?.map(reply => reply.id));
  const timelineItems = paperclipRunnerTimelineItems(turnItems.filter(item =>
    item.kind !== "message" || !savedIds.has(answerFor(item.id)?.answerId ?? item.id),
  ).map((item) =>
    item.kind === "message" && item.id !== final?.id ? { ...item, interstitial: true } : item,
  ));
  const currentActivityItems = currentActivityStatusItems(timelineItems);
  const timelineRows = groupImageResources(buildTurnTimelineRows(
    omitProgressRepeatedByResponse(timelineItems, final?.text),
    !terminal && status !== "stopping",
    Boolean(final),
  ));

  const renderRow = (row: (typeof timelineRows)[number]) => <div
    key={`${runId ?? "run"}:${row.id}`}
    className="min-w-0"
    data-testid="task-chat-turn-timeline-row"
    data-timeline-row-id={row.id}
    data-thread-anchor={row.id}
  >
    <TaskChatAnswerSlot atMs={taskChatAuthoredAt(row) ?? -Infinity} />
    {row.kind === "activity_phase" ? <TaskChatRunnerActivityGroup item={row} />
      : row.kind === "plan_document" ? <TaskChatPlanPreviewCard source={{ kind: "saved", document: row.document }}
        testId={row.placement === "fallback" ? "task-chat-plan-preview-fallback" : "task-chat-plan-preview"} />
      : row.kind === "task_handoff" ? <CoordinatorChatTaskHandoff handoff={row.handoff} animateEntry={row.animateEntry} />
      : row.kind === "marker" ? <TaskChatMarker item={row} />
      : row.kind === "subagent_group" ? <TaskChatSubagentTree subagents={row.subagents} />
      : row.kind === "protocol" ? <TaskChatProtocolCard item={row} onRuntimeRequestDecision={onRuntimeRequestDecision} /> : null}
  </div>;
  const finalId = final ? readReceipt?.id ?? final.id : undefined;
  const parts: (AnswerGroupPart & { authoredAtMs?: number })[] = [];
  // A newer native final can advance the segment clock while an earlier saved
  // reply still owns this renderer. Its first-authored position stays fixed.
  const finalAuthoredAt = (finalId ? answerFor(finalId)?.authoredAtMs : undefined) ??
    (final ? taskChatAuthoredAt(final) : undefined);
  const showActivityUnavailable = activityUnavailable && !(dockRunId && dockRunId === runId);
  if (mcpStartupFailures.length || showActivityUnavailable) parts.push({ key: "health", content: <>
    <TaskChatRunHealthBanner failures={mcpStartupFailures} />
    {showActivityUnavailable ? <div className="px-1 py-1 text-xs text-muted-foreground" role="status" data-testid="task-chat-activity-unavailable">
      Live runner activity is temporarily unavailable. Retrying…
    </div> : null}
  </> });
  for (const row of timelineRows) {
    if (row.kind !== "activity_phase") {
      parts.push({ key: row.id, authoredAtMs: taskChatAuthoredAt(row), placement: placeWorkAt(taskChatAuthoredAt(row)), timeline: true, content: renderRow(row) });
      continue;
    }
    // Split at receipt and authored answer boundaries from the first frame.
    // Each tool stays whole, including its result and all later updates.
    const pieces: { interstitial?: TaskChatMessageItem; items: typeof row.items; placement?: AnswerGroupPart["placement"] }[] = [];
    if (row.interstitial) pieces.push({ interstitial: row.interstitial, items: [],
      placement: answerFor(row.interstitial.id) ? undefined : placeWorkAt(taskChatAuthoredAt(row.interstitial)) });
    for (const activity of row.items) {
      const placement = placeWorkAt(taskChatAuthoredAt(activity));
      const previous = pieces.at(-1);
      const previousAt = previous?.items.at(-1) ?? previous?.interstitial;
      const before = previousAt ? taskChatAuthoredAt(previousAt) : undefined;
      const after = taskChatAuthoredAt(activity);
      const crossesFinal = finalAuthoredAt !== undefined && before !== undefined && after !== undefined &&
        before <= finalAuthoredAt && finalAuthoredAt < after;
      if (previous && previous.placement?.questionId === placement?.questionId && !crossesFinal &&
          !crossesAnswer(before, after)) previous.items.push(activity);
      else pieces.push({ items: [activity], placement });
    }
    if (!pieces.length) pieces.push({ items: [], placement: undefined });
    for (const [index, piece] of pieces.entries()) {
      // A tool-only fragment must not inherit the phase's earlier prose.
      const fragment = pieces.length === 1 ? row : { ...row, ...piece, interstitial: piece.interstitial, id: `${row.id}:receipt:${index}` };
      const answerId = piece.interstitial && answerFor(piece.interstitial.id) ? piece.interstitial.id : undefined;
      parts.push({ key: fragment.id, authoredAtMs: taskChatAuthoredAt(fragment), answerId, retained: piece.items.length > 0, placement: piece.placement, timeline: true, content: renderRow(fragment) });
    }
  }
  // Earlier saved answers remain in this segment when a newer final arrives.
  // Their native first-authored times choose insertion points independently of
  // the current final's completion clock or the order of persistence receipts.
  for (const reply of savedResponses ?? []) {
    if (reply.id === final?.id) continue;
    const authoredAtMs = reply.authoredAtMs ?? taskChatAuthoredAt(reply);
    const laterIndex = authoredAtMs === undefined ? -1 : parts.findIndex(part =>
      part.authoredAtMs !== undefined && part.authoredAtMs > authoredAtMs);
    parts.splice(laterIndex < 0 ? parts.length : laterIndex, 0, {
      key: reply.id, answerId: reply.id, authoredAtMs,
      placement: answerFor(reply.id) ? undefined : placeWorkAt(authoredAtMs),
      content: <div className="w-full" data-testid="task-chat-saved-response">
        <TaskChatAnswerSlot atMs={authoredAtMs ?? -Infinity} />
        <TaskChatBubble item={{ ...reply, authorName: agentName ?? undefined, agentIcon, agent }}
          animateEntry={false} hideAgentIdentity footer={
            <TaskChatAnswerEndStateContext.Provider value={false}>
              <TaskChatAnswerFooter runId={runId} placedWithAnswer state=""
                at={reply.createdAtIso ?? reply.atMs} timestamp={reply.timestamp} copyText={reply.text} />
            </TaskChatAnswerEndStateContext.Provider>
          } />
      </div>,
    });
  }
  const hasContent = taskChatRunHasContent(timelineRows) || Boolean(final?.text.trim()) || Boolean(savedResponses?.length);
  // The parent supplies answer completion, or the stored terminal run end
  // only when no final exists. First draw and wall time never end the clock.
  const duration = formatCompactDuration(startedAtMs == null || finishedAtMs == null
    ? null : finishedAtMs - startedAtMs);
  // Only a successful answer owns its completion footer. Other terminal
  // notices belong after the run's work, even when its saved prose moves.
  const footerWithAnswer = Boolean(final) && status === "succeeded" && !waitingForContinuation;
  const footer = (terminal || pendingWait) && (hasContent || showHeader || failed || footerNotice) ? <TaskChatAnswerFooter runId={runId} placedWithAnswer={footerWithAnswer} failed={failed && !personStopped} waiting={Boolean(pendingWait) || waitingForContinuation}
    duration={duration}
    state={pendingWait ?? (status === "succeeded" && !waitingForContinuation && finishedAtMs == null
      ? "" : answerEndState({ duration, failed, personStopped,
        waitingLabel: waitingForContinuation ? continuationLabel : null }))}
    at={finishedAtMs ?? final?.createdAtIso ?? final?.atMs}
    timestamp={final?.timestamp} copyText={final?.text || answerCopyText(turnItems)}
    notice={pendingWait ? undefined : footerNotice} retry={pendingWait || waitingForContinuation ? undefined : footerRetry} /> : null;
  if (final) {
    // Saving changes the answer's identity, not where its prose was authored.
    // Insert before later source work even while no saved answer exists yet.
    const laterIndex = finalAuthoredAt === undefined ? -1 : parts.findIndex(part =>
      part.authoredAtMs !== undefined && part.authoredAtMs > finalAuthoredAt);
    parts.splice(laterIndex < 0 ? parts.length : laterIndex, 0, { key: finalId!, answerId: finalId, placement: answerFor(finalId!) ? undefined : placeWorkAt(finalAuthoredAt), content: <div className="w-full" data-testid="task-chat-final-response">
    <TaskChatAnswerSlot atMs={finalAuthoredAt ?? -Infinity} />
    <McpAppTurnViews runId={runId} refreshKey={mcpAppRunRefreshKey(turnItems, status)} />
    <TaskChatBubble
      item={{ ...final, id: finalId!, createdAtIso: readReceipt?.createdAtIso ?? final.createdAtIso, authorName: agentName ?? undefined, agentIcon, agent, timestamp: final.timestamp ?? formatTaskChatTimestamp(final.atMs) }}
      // A separate run ending still owns this answer's time/copy actions.
      // null suppresses the bubble's default clock without moving the ending.
      animateEntry={false} hideAgentIdentity footer={footerWithAnswer ? footer : footer ? null : undefined}
    />
  </div> });
  }
  if (dockRunId === undefined && (!final || final.streaming) && currentActivityItems.length === 0 && !waitingLabel && !agentQueueWaitFor({ status, execution }) && !terminal)
    parts.push({ key: "current-activity", content: <>
      {!final ? <McpAppTurnViews runId={runId} refreshKey={mcpAppRunRefreshKey(turnItems, status)} /> : null}
      <RunnerCurrentActivityTail status={status} waitingLabel={waitingLabel} />
    </> });

  const renderParts = (parts: readonly AnswerGroupPart[]) => {
    const groups: AnswerGroupPart[][] = [];
    for (const part of parts) {
      if (part.timeline && groups.at(-1)?.at(-1)?.timeline) groups.at(-1)!.push(part);
      else groups.push([part]);
    }
    return groups.map(group => group[0]!.timeline
      ? <div key={group[0]!.key} className="flex min-w-0 flex-col gap-2 py-1" data-testid="task-chat-turn-timeline">
        {group.map(part => <Fragment key={part.key}>{part.content}</Fragment>)}
      </div>
      : <Fragment key={group[0]!.key}>{group[0]!.content}</Fragment>);
  };

  return (
    <RunnerReasoningDisplay><TaskChatShimmerScope items={items}><ToolCallProgressRunProvider runId={runId}><div
      className="flex min-w-0 flex-col"
      data-testid="task-chat-runner-turn"
      data-phase={status === "queued" ? "startup" : undefined}
    >
<<<<<<< 75249ccb2638a4a4f5556a49d00b2acfa172fdd1
      <TaskChatPlacedGroup
        header={hasContent || dockRunId === undefined ? header ?? (showHeader ? <TaskChatRunnerHeader hasContent={hasContent} runId={runId} agentName={agentName} agentIcon={agentIcon} agent={agent}
          status={status} execution={execution} preparationLabel={preparationLabel} startedAtMs={startedAtMs}
          finishedAtMs={finishedAtMs} continuedAfterSteering={continuedAfterSteering} /> : null) : null}
        identity={<TaskChatAgentIdentity agentName={agentName ?? final?.authorName ?? "Agent"} agentIcon={agentIcon} agent={agent} />}
        parts={parts} renderParts={renderParts}
      />
      {!footerWithAnswer ? footer : null}
      {!final && !parts.some(part => part.key === "current-activity")
        ? <McpAppTurnViews runId={runId} refreshKey={mcpAppRunRefreshKey(turnItems, status)} /> : null}
    </div></ToolCallProgressRunProvider></TaskChatShimmerScope></RunnerReasoningDisplay>
=======
      {showHeader ? <TaskChatRunnerHeader runId={runId} agentName={agentName} agentIcon={agentIcon} agent={agent}
        status={status} execution={execution} preparationLabel={preparationLabel} startedAtMs={startedAtMs}
        finishedAtMs={finishedAtMs} continuedAfterSteering={continuedAfterSteering} /> : null}
      <TaskChatRunHealthBanner failures={mcpStartupFailures} />
      {activityUnavailable ? (
        <div
          className="px-1 py-1 text-xs text-muted-foreground"
          role="status"
          data-testid="task-chat-activity-unavailable"
        >
          Live runner activity is temporarily unavailable. Retrying…
        </div>
      ) : null}
      {timelineRows.length > 0 ? (
        <div
          className="flex min-w-0 flex-col gap-2 py-1"
          data-testid="task-chat-turn-timeline"
        >
          {timelineRows.map((row) => (
            <div
              className="min-w-0"
              key={`${runId ?? "run"}:${row.id}`}
              data-testid="task-chat-turn-timeline-row"
              data-timeline-row-id={row.id}
              data-thread-anchor={row.id}
            >
              {row.kind === "activity_phase" ? (
                <TaskChatRunnerActivityGroup item={row} />
              ) : row.kind === "plan_document" ? (
                <TaskChatPlanPreviewCard
                  source={{ kind: "saved", document: row.document }}
                  testId={
                    row.placement === "fallback"
                      ? "task-chat-plan-preview-fallback"
                      : "task-chat-plan-preview"
                  }
                />
              ) : row.kind === "marker" ? (
                <TaskChatMarker item={row} />
              ) : row.kind === "subagent_group" ? (
                <TaskChatSubagentTree subagents={row.subagents} />
              ) : row.kind === "protocol" ? (
                <TaskChatProtocolCard
                  item={row}
                  onRuntimeRequestDecision={onRuntimeRequestDecision}
                />
              ) : null}
            </div>
          ))}
        </div>
      ) : null}
      <McpAppTurnViews runId={runId} refreshKey={mcpAppRunRefreshKey(turnItems, status)} />
      {final ? (
        <div
          className="w-full"
          data-testid="task-chat-final-response"
        >
          <TaskChatBubble
            item={{ ...final, authorName: agentName ?? undefined, agentIcon, agent, timestamp: final.timestamp ?? formatTaskChatTimestamp(final.atMs) }}
            animateEntry={false}
            hideAgentIdentity={!continuedAfterSteering}
            actions={<TaskChatBubbleActions copyText={final.text} />}
          />
        </div>
      ) : null}
      {!final && currentActivityItems.length === 0 && !(status === "queued" && runId && (waitingLabel || agentQueueWaitFor({ status, execution })))
        ? <RunnerCurrentActivityTail status={status} waitingLabel={waitingLabel}
          startupLabel={runnerStartupLabel(status, startupStage, startupSessionResumed)} /> : null}
    </div></ToolCallProgressRunProvider></TaskChatShimmerScope>
>>>>>>> 6678554a5acc0ff9a0c4b412acbab1c5586afec5
  );
}
