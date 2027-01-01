import { groupImageResources } from "./image-resources";
import { TaskChatAnswerSlot, TaskChatPlacedGroup, taskChatAuthoredAt, taskChatAuthoredEventSeq, useTaskChatAnswerLookup, useTaskChatAnswerBoundary, useTaskChatRunItemPlacement, type AnswerGroupPart } from "./TaskChatAnswerPlacement";
import { RunnerReasoningDisplay, useFinishedInlineReasoning } from "./reasoning-display";
import { TaskChatCompactWorkRow, TaskChatRunnerTimeline, useTaskChatCompactWork } from "./TaskChatRunnerTimeline";
import { useTaskChatExpansion } from "./expansion-state";
import { useTaskChatReaderAway } from "./reader-position";
import { motionTokenMs } from "./motion-tokens";
import { AgentQueueWait } from "@/components/AgentQueueWait";
import { agentQueueWaitOf } from "@/lib/agent-queue-wait";
import { WAITING_TO_START_LABEL, useWaitingToStart } from "./useWaitingToStart";
import { McpAppTurnViews, mcpAppRunRefreshKey } from "@/components/mcp-app/McpAppTurnViews";
import { ToolCallProgressRunProvider } from "./tool-call-progress";
import { Fragment, lazy, Suspense, useLayoutEffect, useRef, type ReactNode } from "react";
import type { ExecutionProjection, RunStartupStage } from "@paperclipai/shared";
import { RUN_STARTUP_STAGE_LABELS, runStartupStageLabel, useHeldLabel } from "./run-startup-stage";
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
import { TaskChatAgentIdentity, TaskChatAnswerIdentity, TaskChatBubble } from "./TaskChatBubble";
import { pendingRunWaitLabel } from "@/lib/run-wait-label";
import { TaskChatAnswerFooter, TaskChatSealedAnswerFooter, answerEndState, answerCopyText, formatAnswerDuration as formatCompactDuration, type TaskChatAnswerNotice, type TaskChatRunClock } from "./TaskChatAnswerFooter";
import { taskChatLiveElapsed } from "./answer-clock";
import { MarkdownWordStreaming } from "../MarkdownWordStreaming";
import { formatTaskChatTimestamp } from "./task-chat-adapter";
import { TaskChatRunnerActivityGroup } from "./TaskChatRunnerActivityGroup";
import { TaskChatSubagentTree } from "./TaskChatSubagentCard";
import { TaskChatRunHealthBanner, partitionRunHealthItems } from "./TaskChatRunHealthBanner";
import { TaskChatPlanPreviewCard } from "./TaskChatPlanPreviewCard";
import { CoordinatorChatTaskHandoff } from "../coordinator/CoordinatorChatTaskHandoffs";
import { TaskChatMarker } from "./TaskChatMarker";
import { TaskChatShimmerScope, useTaskChatShimmer } from "./TaskChatShimmer";

const LazyPluginChatTurnEmbeds = lazy(() =>
  import("@/components/plugin-chat-embed/PluginChatTurnEmbeds").then((m) => ({
    default: m.PluginChatTurnEmbeds,
  })),
);
const LazyTaskChatTaskCreatedCard = lazy(() =>
  import("./TaskChatTaskCreatedCard").then((m) => ({
    default: m.TaskChatTaskCreatedCard,
  })),
);
const LazyTaskChatProtocolCard = lazy(() =>
  import("./TaskChatProtocolCard").then((m) => ({
    default: m.TaskChatProtocolCard,
  })),
);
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
      item.kind === "task_created" ||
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
  waitingForProvider,
  working = false,
  personStopped = false,
}: {
  runId?: string | null;
  status: string;
  startedAtMs: number | null;
  finishedAtMs?: number | null;
  continuedAfterSteering?: boolean;
  waitingLabel?: string | null;
  waitingForProvider: boolean;
  working?: boolean;
  personStopped?: boolean;
}) {
  const shimmer = useTaskChatShimmer("working");
  const terminal = isTerminalRunStatus(status);
  const clockRunId = useTaskChatStatusLine();
  const currentRunId = useTaskChatSessionRun();
  const clockInDock = !terminal && !!runId && clockRunId === runId;
  useSecondTick(!terminal && !clockInDock && startedAtMs != null);
  // A running clock trails the browser (answer-clock.ts), so its end never steps back.
  const elapsedMs =
    startedAtMs == null
      ? null
      : terminal ? Math.max(0, (finishedAtMs ?? Date.now()) - startedAtMs) : taskChatLiveElapsed(startedAtMs);
  const elapsed = formatCompactDuration(elapsedMs);

  const failed = terminalStatusFailed(status);
  const label = waitingLabel ?? (terminal ? (personStopped ? "Stopped" : failed ? "Couldn't finish" : "Worked") : "Working");
  const suffix = waitingLabel || clockInDock ? "" : terminal
    ? elapsed ? ` ${failed ? "after" : "for"} ${elapsed}` : ""
    : elapsed ? `${waitingLabel ? " · " : " for "}${elapsed}` : "";
  const statusVisibility = waitingForProvider ? undefined : "group-has-[[data-work-disclosure]]/runner:hidden";

  if (currentRunId && currentRunId === runId && !failed) return null;
  return (
    <span
      className={cn("min-w-0 truncate text-sm font-normal", working && shimmer ? "shimmer-text shimmer-text-muted" : "text-muted-foreground")}
      data-testid="task-chat-turn-status-header"
      data-turn-position="identity"
      aria-live="polite"
      aria-atomic="true"
    >
      {continuedAfterSteering ? <span data-conversation-meta="">Continued after steering<span className={statusVisibility}> · </span></span> : null}
      <span className={statusVisibility}>{label}<span data-conversation-meta="">{suffix}</span></span>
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
  const heldStartupLabel = useHeldLabel(waitingLabel ? null : startupLabel ?? null);
  const dockRunId = useTaskChatSessionRun();
  if (dockRunId !== undefined || isTerminalRunStatus(status)) return null;
  return <div className="mt-1 flex min-h-7 min-w-0 items-center gap-2 px-1 py-1 text-xs text-muted-foreground" data-testid="task-chat-current-activity" data-turn-position="tail">
    <span className={cn(!waitingLabel && shimmer && "shimmer-text shimmer-text-muted")} aria-live="polite" data-testid="task-chat-current-activity-label">{waitingLabel ?? heldStartupLabel ?? "Working"}</span>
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
  if (preparationLabel) return preparationLabel === "Starting…"
    ? waitingToStart ? WAITING_TO_START_LABEL : "Getting ready"
    : preparationLabel;
  if (execution && execution.phase !== "working") return execution.label;
  return status === "queued" && runId ? "Queued" : waitingToStart ? WAITING_TO_START_LABEL : null;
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
  const feedback = isTerminalRunStatus(props.status) || sessionOwnsStatus ? null
    : statusContent ?? (agentQueueWaitFor(props) ? <AgentQueueWait queue={agentQueueWaitFor(props)!} /> : null)
      ?? <RunnerTurnStatus runId={props.runId} status={props.status} startedAtMs={props.startedAtMs} finishedAtMs={props.finishedAtMs}
        continuedAfterSteering={props.continuedAfterSteering} waitingLabel={runnerWaitingLabel(props, waitingToStart)}
        waitingForProvider={props.status === "running" && props.execution?.phase === "waiting_for_provider"}
        working={props.working === true} personStopped={props.personStopped} />;
  // Standalone startup feedback is not an identity or a reserved header box.
  if (!props.hasContent) return feedback;
  return <TaskChatAnswerIdentity>
    {props.agentName ? <TaskChatAgentIdentity agentName={props.agentName} agentIcon={props.agentIcon} agent={props.agent} /> : null}
    {feedback}
  </TaskChatAnswerIdentity>;
}

function TaskChatRunnerReply({ item, anchorId, commentAnchorId, streaming, before, footer, hideBubble }: {
  item: TaskChatMessageItem;
  anchorId: string;
  commentAnchorId?: string;
  streaming: boolean;
  before: ReactNode;
  footer: ReactNode;
  hideBubble: boolean;
}) {
  const reply = useRef<HTMLDivElement>(null);
  const nextWordAt = useRef(0);
  // How many of this answer's words have faded in. A word's span can mount again (its Markdown is rebuilt when a
  // renderer input changes); a word already shown keeps full ink, and only words past this count fade.
  const shownWords = useRef({ id: item.id, count: 0 });
  useLayoutEffect(() => {
    if (shownWords.current.id !== item.id) shownWords.current = { id: item.id, count: 0 };
    if (!streaming) {
      nextWordAt.current = 0;
      return;
    }
    const all = reply.current?.querySelectorAll<HTMLElement>(".conversation-stream-word");
    if (!all) return;
    const words = [...all].slice(Math.min(shownWords.current.count, all.length));
    shownWords.current.count = all.length;
    if (!words.length) return;

    // Continue across transport batches, compressing a burst into at most one fade of queued starts.
    const now = performance.now();
    const fade = motionTokenMs("--motion-conversation-word-fade");
    const delay = Math.min(fade, Math.max(0, nextWordAt.current - now));
    const step = Math.min(motionTokenMs("--motion-conversation-word-stagger"), (fade - delay) / words.length);
    words.forEach((word, index) => {
      word.dataset.revealed = "";
      word.style.animationDelay = `${delay + index * step}ms`;
    });
    nextWordAt.current = now + delay + words.length * step;
  }, [streaming, item.id, item.text]);
  if (hideBubble) return <>{before}</>;
  return (
    // The answer's own anchor keeps the reader's line when work is drawn above
    // it or the reply moves into another segment of the same turn.
    <div className="w-full" data-testid="task-chat-final-response" data-thread-anchor={anchorId} data-thread-anchor-moves="">
      {before}
      <div ref={reply} id={commentAnchorId ? `comment-${commentAnchorId}` : undefined} data-stream-words="counted">
        <MarkdownWordStreaming.Provider value={streaming}>
          <TaskChatBubble
            item={{ ...item, timestamp: item.timestamp ?? formatTaskChatTimestamp(item.atMs) }}
            animateEntry={false}
            hideAgentIdentity
            footer={footer}
          />
        </MarkdownWordStreaming.Provider>
      </div>
    </div>
  );
}

export function TaskChatRunnerTurn(props: Parameters<typeof RunnerTurnContent>[0]) {
  return <RunnerReasoningDisplay><RunnerTurnContent {...props} /></RunnerReasoningDisplay>;
}

function RunnerTurnContent({
  runId,
  agentName,
  agentIcon,
  agent,
  items,
  finalResponse,
  savedFinalIsStopMarker = false,
  nativeStopMarkerId,
  unsavedNativeFinalIds,
  savedStopMarkerId,
  finalCommentAnchorId,
  savedResponseAnchorIds,
  savedResponses,
  readReceipt,
  status,
  execution,
  preparationLabel,
  startupStage = null,
  startupSessionResumed = false,
  startedAtMs,
  finishedAtMs,
  finalRunClock,
  activityUnavailable = false,
  workHistory,
  allowSummaryFallback = true,
  awaitingContinuation = false,
  continuationLabel = null,
  pendingWaitLabel = null,
  waitSummary = null,
  continuedAfterSteering = false,
  endingOwnedElsewhere = false,
  personStopped = false,
  footerNotice,
  footerRetry,
  stopReturnNotice = null,
  showHeader = true,
  header,
  fastReplyText,
  hasContinuation,
  renderFastReplyActions,
  turnId = `${runId}:turn`,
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
  /** The selected final is the receipt-identified saved marker. */
  savedFinalIsStopMarker?: boolean;
  /** The exact native and saved copies may also be present outside the final slot. */
  nativeStopMarkerId?: string;
  /** Native finals that no saved comment of the run carries (the thread's answer matcher). */
  unsavedNativeFinalIds?: readonly string[];
  savedStopMarkerId?: string;
  /** Saved-comment permalink whose standalone wrapper was removed. */
  finalCommentAnchorId?: string;
  /** Saved earlier answers in this segment whose standalone permalink was removed. */
  savedResponseAnchorIds?: readonly string[];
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
  finalRunClock?: TaskChatRunClock;
  activityUnavailable?: boolean;
  workHistory?: import("./task-chat-model").TaskChatTurnItem["workHistory"];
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
  /** A failed attempt whose ending the recovery or the retry that followed owns: no ending of its own. */
  endingOwnedElsewhere?: boolean;
  personStopped?: boolean;
  footerNotice?: TaskChatAnswerNotice;
  footerRetry?: ReactNode;
  /** After a Stop: the one line that says the person's queued messages are back in the input box. */
  stopReturnNotice?: string | null;
  /** The task thread keeps a shared header across native and legacy discovery. */
  showHeader?: boolean;
  /** The page's already-computed shared header stays at its base location. */
  header?: ReactNode;
  fastReplyText?: string;
  hasContinuation?: boolean;
  renderFastReplyActions?: (item: TaskChatMessageItem) => ReactNode;
  turnId?: string;
  onRuntimeRequestDecision?: (
    item: TaskChatRuntimeRequestItem,
    decision: TaskChatRuntimeRequestDecision,
  ) => void | Promise<void>;
}) {
  const inlineReasoning = useFinishedInlineReasoning();
  const [workHistoryExpanded, setWorkHistoryExpanded] = useTaskChatExpansion(`${turnId}:work`, false);
  const [stoppedWorkExpanded, setStoppedWorkExpanded] = useTaskChatExpansion(`${turnId}:stopped-work`, true);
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
  const cancelled = failed && status === "cancelled";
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
    item.kind !== "message" || (item.id !== nativeStopMarkerId && !savedIds.has(answerFor(item.id)?.answerId ?? item.id)),
  ).map((item) =>
    item.kind === "message" && item.id !== final?.id ? { ...item, interstitial: true } : item,
  ));
  // A turn can write several answers, and each was readable. An earlier one
  // that no saved comment carries stays as prose when the turn settles,
  // instead of being skipped as the answer and drawn nowhere. It changes
  // channel only in the settled rows, after the prose dedupe: that dedupe is
  // for progress that repeats the answer, never for an answer the agent wrote.
  const unsavedFinals = new Set(terminal ? unsavedNativeFinalIds : undefined);
  const answerPosition = turnItems.findLastIndex(item => item.kind === "message" && item.channel === "final" && Boolean(item.text.trim()));
  const unsavedFinalsAsProse = (items: readonly TaskChatItem[]) => unsavedFinals.size === 0 ? items : items.map(item =>
    item.kind === "message" && item.channel === "final" && unsavedFinals.has(item.id) &&
      turnItems.findIndex(candidate => candidate.id === item.id) < answerPosition ? { ...item, channel: "progress" as const } : item);
  // The latest streaming prose may acquire its final channel only at seal.
  // Give it the answer's shell now instead of replacing a timeline paragraph.
  const latestItem = timelineItems.at(-1);
  const streamingProse = latestItem?.kind === "message" && latestItem.author === "agent" &&
    latestItem.streaming && latestItem.text.trim() && !waitingForContinuation ? latestItem : undefined;
  const response = final ?? streamingProse;
  const savedMarkerResponse = response != null && response === final && savedFinalIsStopMarker && response.id === finalResponse?.id;
  // A saved final uses the handoff even if the native id also matches.
  const nativeMarkerResponse = !savedMarkerResponse && response != null && response === final && response.id === nativeStopMarkerId;
  // The parent supplies answer completion, or the stored terminal run end
  // only when no final exists. First draw and wall time never end the clock.
  const duration = formatCompactDuration(startedAtMs == null || finishedAtMs == null
    ? null : finishedAtMs - startedAtMs);
  // A saved failure receipt (a persisted end-state message, not a generated marker) is that run's own
  // ending: it keeps the footer even when the recovery or a retry owns the run's status (the page
  // defers to the receipt). Generated endings give way.
  const savedReceipt = footerNotice?.kind === "message" && Boolean(footerNotice.endStateRunId);
  const ownsEnding = !(endingOwnedElsewhere && failed && !personStopped && !savedReceipt);
  const showFooter = ownsEnding && Boolean((terminal || pendingWait) &&
    (personStopped || failed || pendingWait || (waitingForContinuation && continuationLabel) || footerNotice));
  // Only this segment's timed Stop footer replaces a saved marker. A wait
  // or another notice can occupy the footer without rendering that label.
  const replacesSavedStopMarker = showFooter && personStopped && duration != null && pendingWait == null && !footerNotice;
  const currentActivityItems = currentActivityStatusItems(timelineItems);
  const timelineRows = groupImageResources(buildTurnTimelineRows(
    unsavedFinalsAsProse(omitProgressRepeatedByResponse(timelineItems, nativeMarkerResponse || savedMarkerResponse ? undefined : response?.text)),
    !terminal && status !== "stopping",
    Boolean(final),
  ));
  // A reply that created tasks keeps every step drawn, so each card stays at the step that made it.
  const carriesTaskCards = timelineRows.some(row => row.kind === "task_handoff" || row.kind === "task_created");
  // Only a real final answer folds the work rows. Streaming prose is drawn (as the answer's shell) but is not
  // the end of the work, so it must not fold what is above it.
  const finalAnswered = !failed && !personStopped && !carriesTaskCards && Boolean(final || savedResponses?.length);
  // A settled turn with no answer (it failed, or it yielded to a card) and no loaded work opens its
  // work from the same disclosure as an answered run's.
  // Once the person opens it, the read work stays under this fold (the read settled: no message), so
  // that one click shows the work and the fold closes again, as an answered run's does.
  // The compact read holds a reply's notes but none of its tools or thoughts: the marks stand in for those.
  const workRead = timelineRows.some(row => row.kind === "activity_phase" && row.items.some(item => item.kind === "tool" ||
    item.kind === "thinking" || item.kind === "protocol" && item.surface === "provider_activity" && (failed || item.family === "tool_execution")));
  // Once a failed reply's work is read it is drawn unfolded, as on the open page.
  const failedWorkDisclosure = terminal && (failed && !workRead || workHistory?.withoutAnswer === true) && !personStopped &&
    !carriesTaskCards && Boolean(workHistory?.label) &&
    (!workHistory?.message || !timelineRows.some(row => row.kind === "activity_phase" && row.items.length > 0));
  // A reader who has scrolled away from the end of a running reply keeps its work rows drawn: folding them
  // would make the thread shorter under the text they are reading. The fold waits until they are back at
  // the end (the scroller is following again). A turn first drawn after it ended, or read by a reader at the
  // end, folds at once, as before.
  const foldWanted = finalAnswered || failedWorkDisclosure;
  const readerAway = useTaskChatReaderAway();
  const foldState = useRef({ drawnRunning: false, folded: false });
  if (!terminal) foldState.current.drawnRunning = true;
  if (!foldWanted) foldState.current.folded = false;
  const keepWorkDrawn = foldWanted && foldState.current.drawnRunning && !foldState.current.folded && readerAway;
  if (foldWanted && !keepWorkDrawn) foldState.current.folded = true;
  const completedDisclosure = finalAnswered && !keepWorkDrawn;
  const workDisclosure = foldWanted && !keepWorkDrawn;
  const noteTimes = timelineRows.flatMap(row => row.kind === "activity_phase" && row.interstitial ? [taskChatAuthoredAt(row.interstitial) ?? 0] : []);
  const compactRows = useTaskChatCompactWork(workHistory, terminal && !workRead && (completedDisclosure || failed && workDisclosure), noteTimes);
  // A failed reply's compact folds, folds with no thought between them, and notes open together.
  const separateFolds = !failed && compactRows?.some(row => row.kind === "thinking");
  const wordsOnly = (row: (typeof timelineRows)[number]) => Boolean(compactRows) && row.kind === "activity_phase" && !row.items.length;
  const inlineOwnsReasoning = inlineReasoning && timelineRows.some(row =>
    row.kind === "activity_phase" && row.items.some(item => item.kind === "thinking" && item.lines.some(line => line.trim())));
  const compactWorkDisclosure = workDisclosure && Boolean(workHistory?.label) && !compactRows && !inlineOwnsReasoning;
  const historyDisclosurePhaseId = timelineRows.filter(row => row.kind === "activity_phase").at(-1)?.id;

  const renderTimelineChild = (row: (typeof timelineRows)[number]) =>
    row.kind === "activity_phase" ? <TaskChatRunnerActivityGroup item={row}
      expanded={personStopped ? stoppedWorkExpanded : compactWorkDisclosure || failed && workHistory ? workHistoryExpanded : undefined}
      onExpandedChange={personStopped ? setStoppedWorkExpanded : compactWorkDisclosure || failed && workHistory ? setWorkHistoryExpanded : undefined} />
      : row.kind === "plan_document" ? <TaskChatPlanPreviewCard source={{ kind: "saved", document: row.document }}
        testId={row.placement === "fallback" ? "task-chat-plan-preview-fallback" : "task-chat-plan-preview"} />
      : row.kind === "task_handoff" ? <CoordinatorChatTaskHandoff handoff={row.handoff} animateEntry={row.animateEntry} />
      : row.kind === "task_created" ? <Suspense fallback={null}><LazyTaskChatTaskCreatedCard item={row} /></Suspense>
      : row.kind === "marker" ? <TaskChatMarker item={row} />
      : row.kind === "subagent_group" ? <TaskChatSubagentTree subagents={row.subagents} />
      : row.kind === "protocol" ? (
        <Suspense fallback={null}>
          <LazyTaskChatProtocolCard item={row} onRuntimeRequestDecision={onRuntimeRequestDecision} />
        </Suspense>
      ) : null;

  const renderRow = (row: (typeof timelineRows)[number], history?: typeof workHistory) => {
    const disclosureRow = row.kind === "activity_phase" || row.kind === "subagent_group";
    return <div
      key={`${runId ?? "run"}:${row.id}`}
      className="min-w-0"
      data-testid="task-chat-turn-timeline-row"
      data-timeline-row-id={row.id}
      data-thread-anchor={row.id}
    >
      <TaskChatAnswerSlot atMs={taskChatAuthoredAt(row) ?? -Infinity} />
      {disclosureRow && workDisclosure && !wordsOnly(row) ? <TaskChatRunnerTimeline
        turnId={`${turnId}:${row.id}`}
        rows={[row]}
        completed
        history={history}
        spanScope={inlineOwnsReasoning ? turnId : undefined}
        renderChild={renderTimelineChild}
        expanded={workHistoryExpanded}
        onExpandedChange={setWorkHistoryExpanded}
      /> : renderTimelineChild(row)}
    </div>;
  };
  const finalId = response ? readReceipt?.id ?? response.id : undefined;
  const parts: (AnswerGroupPart & { authoredAtMs?: number })[] = [];
  // A newer native final can advance the segment clock while an earlier saved
  // reply still owns this renderer. Its first-authored position stays fixed.
  const finalAuthoredAt = (finalId ? answerFor(finalId)?.authoredAtMs : undefined) ??
    (response ? taskChatAuthoredAt(response) : undefined);
  const showActivityUnavailable = activityUnavailable && !(dockRunId && dockRunId === runId);
  if (mcpStartupFailures.length || showActivityUnavailable) parts.push({ key: "health", content: <>
    <TaskChatRunHealthBanner failures={mcpStartupFailures} />
    {showActivityUnavailable ? <div className="px-1 py-1 text-xs text-muted-foreground" role="status" data-testid="task-chat-activity-unavailable">
      Live runner activity is temporarily unavailable. Retrying…
    </div> : null}
  </> });
  // The compact disclosure can fetch omitted work, but that work must render
  // back through its authored slots, not as one block above the reply.
  if (compactWorkDisclosure && !historyDisclosurePhaseId) {
    // Compactions split the folded work: each span opens the full history, and each divider is drawn
    // where it happened, as in the full read.
    const spans = workHistory?.spans?.length ? workHistory.spans : [{ label: workHistory?.label, divider: undefined }];
    for (const [index, span] of spans.entries()) {
      if (span.label) parts.push({ key: index ? `inspect-work-history:${index}` : "inspect-work-history", content: <TaskChatRunnerTimeline
        key={`${turnId}:${index}`} turnId={index ? `${turnId}:span:${index}` : turnId} rows={[]} completed
        history={workHistory && { ...workHistory, label: span.label }} renderChild={() => null}
        expanded={workHistoryExpanded} onExpandedChange={setWorkHistoryExpanded} /> });
      if (span.divider) parts.push({ key: span.divider.id, authoredAtMs: taskChatAuthoredAt(span.divider), timeline: true,
        content: renderRow(span.divider) });
    }
  }
  // A failed run read in compact form keeps only its prose: all of it, in authored order, sits once
  // under the one disclosure that can read the run's full history.
  const failedProseUnderOneFold = failedWorkDisclosure && compactWorkDisclosure && Boolean(historyDisclosurePhaseId) &&
    timelineRows.every(row => row.kind === "activity_phase");
  if (failedProseUnderOneFold) {
    const firstAt = taskChatAuthoredAt(timelineRows[0]!);
    parts.push({ key: "inspect-work-history", authoredAtMs: firstAt, timeline: true, content: <TaskChatRunnerTimeline
      key={turnId} turnId={turnId} rows={timelineRows} completed history={workHistory} renderChild={renderTimelineChild}
      expanded={workHistoryExpanded} onExpandedChange={setWorkHistoryExpanded} /> });
  }
  for (const row of failedProseUnderOneFold ? [] : timelineRows) {
    if (row.kind !== "activity_phase") {
      parts.push({ key: row.id, authoredAtMs: taskChatAuthoredAt(row), placement: placeWorkAt(taskChatAuthoredAt(row), taskChatAuthoredEventSeq(row)), timeline: true, content: renderRow(row) });
      continue;
    }
    // A finished reply folds a note away with its work, unless a thought follows it. A failed reply shows each one.
    if (wordsOnly(row) && !failed && compactRows!.find(next => next.atMs > (taskChatAuthoredAt(row) ?? 0))?.kind !== "thinking") continue;
    // Split at receipt and authored answer boundaries from the first frame.
    // Each tool stays whole, including its result and all later updates.
    const pieces: { interstitial?: TaskChatMessageItem; items: typeof row.items; placement?: AnswerGroupPart["placement"] }[] = [];
    if (row.interstitial) pieces.push({ interstitial: row.interstitial, items: [],
      placement: answerFor(row.interstitial.id) ? undefined : placeWorkAt(taskChatAuthoredAt(row.interstitial), taskChatAuthoredEventSeq(row.interstitial)) });
    for (const activity of row.items) {
      const placement = placeWorkAt(taskChatAuthoredAt(activity), taskChatAuthoredEventSeq(activity));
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
      // In a failed run read in compact form, every fold that can open reads the full history; only
      // the last one carries the work label.
      const fragmentHistory = !compactRows && !inlineOwnsReasoning && row.id === historyDisclosurePhaseId && index === pieces.length - 1
        // With more than one read fold, each is labelled by its own work, not the last one by the whole reply's.
        ? workHistory && row.items.length && timelineRows.filter(other => other.kind === "activity_phase").length > 1
          ? { ...workHistory, label: undefined } : workHistory
        : failedWorkDisclosure && compactWorkDisclosure && workHistory ? { ...workHistory, label: undefined } : undefined;
      parts.push({ key: fragment.id, authoredAtMs: taskChatAuthoredAt(fragment), answerId, retained: piece.items.length > 0, placement: piece.placement, timeline: true, content: renderRow(fragment, fragmentHistory) });
    }
  }
  if (compactRows && workHistory) for (const row of compactRows) {
    const index = parts.findIndex(part => part.authoredAtMs !== undefined && part.authoredAtMs > row.atMs);
    parts.splice(index < 0 ? parts.length : index, 0, {
      key: row.id, authoredAtMs: row.atMs, timeline: true,
      placement: placeWorkAt(row.atMs, row.eventSeq),
      content: <TaskChatCompactWorkRow row={row} turnId={turnId} history={workHistory}
        expanded={separateFolds && !(row.kind === "work" && row.notes) ? undefined : workHistoryExpanded} onExpandedChange={setWorkHistoryExpanded} />,
    });
  }
  // A fork segment can own earlier saved paragraphs not in the outer list.
  // Preserve their anchors and fold only this answer's paragraphs into Copy.
  const opening = fastReplyText && final && !failed && !personStopped ? [fastReplyText] : undefined;
  // Earlier saved answers remain in this segment when a newer final arrives.
  // Their native first-authored times choose insertion points independently of
  // the current final's completion clock or the order of persistence receipts.
  for (const reply of savedResponses ?? []) {
    const savedStopMarker = reply.id === savedStopMarkerId;
    if (reply.id === final?.id || (savedStopMarker && replacesSavedStopMarker)) continue;
    const grouped = opening && !savedStopMarker && !reply.chatMessage && reply.author === "agent" &&
      agent?.id && reply.agent?.id === agent.id && runId && reply.sourceRunId === runId;
    if (grouped) opening.push(reply.text);
    const authoredAtMs = reply.authoredAtMs ?? taskChatAuthoredAt(reply);
    const laterIndex = authoredAtMs === undefined ? -1 : parts.findIndex(part =>
      part.authoredAtMs !== undefined && part.authoredAtMs > authoredAtMs);
    parts.splice(laterIndex < 0 ? parts.length : laterIndex, 0, {
      key: reply.id, answerId: reply.id, authoredAtMs,
      placement: answerFor(reply.id) ? undefined : placeWorkAt(authoredAtMs),
      content: <div className="w-full" data-testid="task-chat-saved-response"
        id={savedResponseAnchorIds?.includes(reply.id) ? `comment-${reply.id}` : undefined}>
        <TaskChatAnswerSlot atMs={authoredAtMs ?? -Infinity} />
        <TaskChatBubble item={{ ...reply, authorName: agentName ?? undefined, agentIcon, agent }}
          animateEntry={false} hideAgentIdentity footer={savedStopMarker || grouped ? null :
            <TaskChatSealedAnswerFooter answer={reply} runId={runId} startedAtMs={startedAtMs} runClock={finalRunClock} />
          } />
      </div>,
    });
  }
  const hasContent = taskChatRunHasContent(timelineRows) || Boolean(response?.text.trim()) || Boolean(savedResponses?.length) ||
    compactWorkDisclosure || Boolean(compactRows?.length);
  // A response wake can complete the answer while leaving the conversation open.
  const answerRunClock = final && !failed && !personStopped && !savedMarkerResponse && !pendingWait &&
    !(waitingForContinuation && continuationLabel && !acceptedWake) ? finalRunClock : undefined;
  // A person's Stop has one run ending, even if the provider seals its answer
  // and later reports success. A failed or cancelled run also owns its ending:
  // its saved final never adds a second "Worked for" line under "Couldn't finish".
  // Keep the answer's reserved slot, not a second ending.
  const answer = response && { ...response, id: finalId!, createdAtIso: readReceipt?.createdAtIso ?? response.createdAtIso,
    fastReplyText: opening?.join("\n\n"), hasContinuation };
  const answerFooter = answer && !hasContinuation
    // The native completion ends the answer in every view; saving it keeps that time.
    ? <TaskChatSealedAnswerFooter answer={answer} actions={opening ? renderFastReplyActions?.(answer) : undefined}
        runId={runId} startedAtMs={startedAtMs} runClock={answerRunClock} endingOwnedByRun={personStopped || savedMarkerResponse || failed} /> : null;
  const footer = showFooter ? <TaskChatAnswerFooter runId={runId} failed={failed && !personStopped} cancelled={cancelled} waiting={Boolean(pendingWait) || waitingForContinuation}
    duration={duration}
    state={pendingWait ?? (status === "succeeded" && !personStopped && !waitingForContinuation && finishedAtMs == null
      ? "" : answerEndState({ duration, failed, cancelled, personStopped,
        waitingLabel: waitingForContinuation ? continuationLabel : null }))}
    at={finishedAtMs ?? final?.createdAtIso ?? final?.atMs}
    // A person's Stop ends at the press, but its reply is authored after it: placed by the press time, the line
    // would sort above the reply it ends. It stays under its own reply; its time and length still come from the press.
    placedWithAnswer={personStopped && Boolean(response)}
    timestamp={final?.timestamp} copyText={final?.text || answerCopyText(turnItems)}
    notice={pendingWait ? undefined : footerNotice} retry={pendingWait || waitingForContinuation ? undefined : footerRetry} /> : null;
  if (response) {
    // Saving changes the answer's identity, not where its prose was authored.
    // Insert before later source work even while no saved answer exists yet.
    const laterIndex = finalAuthoredAt === undefined ? -1 : parts.findIndex(part =>
      part.authoredAtMs !== undefined && part.authoredAtMs > finalAuthoredAt);
    parts.splice(laterIndex < 0 ? parts.length : laterIndex, 0, { key: "response-shell", answerId: finalId, placement: answerFor(finalId!) ? undefined : placeWorkAt(finalAuthoredAt), content: <TaskChatRunnerReply
      item={{ ...response, interstitial: false, id: finalId!, createdAtIso: readReceipt?.createdAtIso ?? response.createdAtIso, authorName: agentName ?? undefined, agentIcon, agent }}
      anchorId={response.id}
      commentAnchorId={finalId === finalCommentAnchorId ? finalCommentAnchorId : undefined}
      streaming={!terminal && Boolean(response.streaming)} footer={answerFooter}
      hideBubble={nativeMarkerResponse || (savedMarkerResponse && replacesSavedStopMarker)}
      before={<><TaskChatAnswerSlot atMs={finalAuthoredAt ?? -Infinity} />
        <McpAppTurnViews runId={runId} refreshKey={mcpAppRunRefreshKey(turnItems, status)} /></>}
    /> });
  }
  // The header owns named waits, including submission delays before a run ID exists.
  if (dockRunId === undefined && execution?.phase !== "waiting_for_provider" && (!final || final.streaming) && currentActivityItems.length === 0 && !waitingLabel && !agentQueueWaitFor({ status, execution }) && !terminal)
    parts.push({ key: "current-activity", content: <>
      {!final ? <McpAppTurnViews runId={runId} refreshKey={mcpAppRunRefreshKey(turnItems, status)} /> : null}
      <RunnerCurrentActivityTail status={status} waitingLabel={waitingLabel}
        startupLabel={runnerStartupLabel(status, startupStage, startupSessionResumed)} />
    </> });

  const renderParts = (parts: readonly AnswerGroupPart[]) => {
    const groups: AnswerGroupPart[][] = [];
    // Only the answer's own placement block can put its activity below it.
    // Never move work across a question, a steering boundary or a task card.
    const work = (part: AnswerGroupPart) => part.timeline || part.key.startsWith("inspect-work-history");
    const appendWork = opening && !carriesTaskCards && parts.some(part => part.key === "response-shell");
    const ordered = appendWork ? [...parts.filter(part => !work(part)), ...parts.filter(work)] : parts;
    for (const part of ordered) {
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
    <TaskChatShimmerScope items={items}><ToolCallProgressRunProvider runId={runId}><div
      className="group/runner flex min-w-0 flex-col"
      data-testid="task-chat-runner-turn"
      data-phase={status === "queued" ? "startup" : undefined}
    >
      <TaskChatPlacedGroup
        header={hasContent || dockRunId === undefined ? header ?? (showHeader ? <TaskChatRunnerHeader hasContent={hasContent} runId={runId} agentName={agentName} agentIcon={agentIcon} agent={agent}
          status={status} execution={execution} preparationLabel={preparationLabel} startedAtMs={startedAtMs}
          finishedAtMs={finishedAtMs} continuedAfterSteering={continuedAfterSteering} /> : null) : null}
        identity={fastReplyText ? null : <TaskChatAnswerIdentity><TaskChatAgentIdentity agentName={agentName ?? final?.authorName ?? "Agent"} agentIcon={agentIcon} agent={agent} /></TaskChatAnswerIdentity>}
        parts={parts} renderParts={renderParts}
      />
      {footer}
      <Suspense fallback={null}>
        <LazyPluginChatTurnEmbeds runId={runId} />
      </Suspense>
      {stopReturnNotice ? <p className="px-1 pt-1 text-xs text-muted-foreground" data-testid="task-chat-stop-returned">{stopReturnNotice}</p> : null}
      {!final && !parts.some(part => part.key === "current-activity")
        ? <McpAppTurnViews runId={runId} refreshKey={mcpAppRunRefreshKey(turnItems, status)} /> : null}
    </div></ToolCallProgressRunProvider></TaskChatShimmerScope>
  );
}
