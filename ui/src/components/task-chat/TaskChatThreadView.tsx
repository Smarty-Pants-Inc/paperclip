import { lazy, memo, Suspense, useLayoutEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { useSameEntries, useSharedRows } from "./stable-inputs";
import { TaskChatAnswerSlot, TaskChatChronologicalItem, TaskChatQuestionGroup, TaskChatQuestionOrder, taskChatAuthoredAt, taskChatAuthoredEventSeq, useTaskChatAnswerQuestions } from "./TaskChatAnswerPlacement";
import { groupImageResources } from "./image-resources";
import { groupFastReplies } from "./task-chat-adapter";
import type { IssueChatComment } from "@/lib/issue-chat-messages";
import { authoredBeforeHeard, type RunHeardPoint } from "./transcript-adapter";
import { McpAppTurnViews } from "@/components/mcp-app/McpAppTurnViews";
import { TaskBrowserActivity } from "../task-side-panel/TaskBrowserActivity";
const LazyTaskChatProjectCreatedCard = lazy(() =>
  import("./TaskChatProjectCreatedCard").then((m) => ({
    default: m.TaskChatProjectCreatedCard,
  })),
);
const LazyTaskChatSkillCreatedCard = lazy(() =>
  import("./TaskChatSkillCreatedCard").then((m) => ({
    default: m.TaskChatSkillCreatedCard,
  })),
);
const LazyTaskChatTaskCreatedCard = lazy(() =>
  import("./TaskChatTaskCreatedCard").then((m) => ({
    default: m.TaskChatTaskCreatedCard,
  })),
);
import { motionTokenMs } from "./motion-tokens";
import { usePrefersReducedMotion } from "@/hooks/usePrefersReducedMotion";
import { afterVisibleConversationPaint, useVisibleWelcomeEntry, type WelcomeAnimation } from "@/lib/onboarding-chat";
import type { IssueAttachment } from "@paperclipai/shared";
import { cn } from "@/lib/utils";
import { ANALYTICS_MASK_CLASS, ANALYTICS_WORK_CONTENT_CLASS } from "@/lib/analytics/privacy";
import { useStreamlinedTaskChatPresentation } from "./presentation-mode";
import type {
  TaskChatInteractionItem,
  TaskChatItem,
  TaskChatMarkerItem,
  TaskChatTurnItem,
  TaskChatMessageItem,
  TaskChatRuntimeRequestDecision,
  TaskChatRuntimeRequestItem,
} from "./task-chat-model";
import { TaskChatTurn } from "./TaskChatTurn";
import { TaskChatBubble } from "./TaskChatBubble";
import { TaskChatMarker } from "./TaskChatMarker";
import { TaskChatStatusPill } from "./TaskChatStatusPill";
import { TaskChatToolCard } from "./TaskChatToolCard";
import { TaskChatUsageReadout } from "./TaskChatUsageReadout";
import { TaskChatSubagentTree } from "./TaskChatSubagentCard";
import { TaskChatAnswerFooter, TaskChatAnswerFooterScope, answerEndState } from "./TaskChatAnswerFooter";
import { Button } from "@/components/ui/button";
import { TaskChatRunnerActivityGroup } from "./TaskChatRunnerActivityGroup";
import { TaskChatActivityPhase } from "./TaskChatActivityPhase";
import { TaskChatThinking } from "./TaskChatThinking";
import { TaskMessageScroller, type ScrollingHistory } from "./TaskMessageScroller";
import { TaskChatProtocolActivityRow } from "./TaskChatProtocolActivityRow";
import { TaskChatPlanPreviewCard } from "./TaskChatPlanPreviewCard";
import { compactAdjacentErrors, isRetryableFailureMarker } from "./adjacent-errors";
import { CoordinatorChatTaskHandoff } from "@/components/coordinator/CoordinatorChatTaskHandoffs";
import { CoordinatorChatDecisionReceipt } from "@/components/coordinator/CoordinatorChatDecisionReceipts";
import { CoordinatorChatPendingQuestion } from "@/components/coordinator/CoordinatorChatPendingQuestions";

const LazyPluginChatTurnEmbeds = lazy(() =>
  import("@/components/plugin-chat-embed/PluginChatTurnEmbeds").then((m) => ({
    default: m.PluginChatTurnEmbeds,
  })),
);
type TaskChatRecordActivityCardComponent =
  typeof import("./TaskChatRecordActivityCard")["TaskChatRecordActivityCard"];
let resolvedTaskChatRecordActivityCard: TaskChatRecordActivityCardComponent | null = null;
let taskChatRecordActivityCardPromise: Promise<TaskChatRecordActivityCardComponent> | null = null;

export function getResolvedTaskChatRecordActivityCard(): TaskChatRecordActivityCardComponent | null {
  return resolvedTaskChatRecordActivityCard;
}

export function loadTaskChatRecordActivityCard(): Promise<TaskChatRecordActivityCardComponent> {
  if (resolvedTaskChatRecordActivityCard) return Promise.resolve(resolvedTaskChatRecordActivityCard);
  if (!taskChatRecordActivityCardPromise) {
    taskChatRecordActivityCardPromise = import("./TaskChatRecordActivityCard").then((m) => {
      resolvedTaskChatRecordActivityCard = m.TaskChatRecordActivityCard;
      return m.TaskChatRecordActivityCard;
    });
  }
  return taskChatRecordActivityCardPromise;
}

const LazyTaskChatRecordActivityCard = lazy(() =>
  loadTaskChatRecordActivityCard().then((Component) => ({ default: Component })),
);

type TaskChatRoutineEditCardComponent =
  typeof import("./TaskChatRoutineEditCard")["TaskChatRoutineEditCard"];
let resolvedTaskChatRoutineEditCard: TaskChatRoutineEditCardComponent | null = null;
let taskChatRoutineEditCardPromise: Promise<TaskChatRoutineEditCardComponent> | null = null;

export function getResolvedTaskChatRoutineEditCard(): TaskChatRoutineEditCardComponent | null {
  return resolvedTaskChatRoutineEditCard;
}

export function loadTaskChatRoutineEditCard(): Promise<TaskChatRoutineEditCardComponent> {
  if (resolvedTaskChatRoutineEditCard) return Promise.resolve(resolvedTaskChatRoutineEditCard);
  if (!taskChatRoutineEditCardPromise) {
    taskChatRoutineEditCardPromise = import("./TaskChatRoutineEditCard").then((m) => {
      resolvedTaskChatRoutineEditCard = m.TaskChatRoutineEditCard;
      return m.TaskChatRoutineEditCard;
    });
  }
  return taskChatRoutineEditCardPromise;
}

const LazyTaskChatRoutineEditCard = lazy(() =>
  loadTaskChatRoutineEditCard().then((Component) => ({ default: Component })),
);
type TaskChatProtocolCardComponent =
  typeof import("./TaskChatProtocolCard")["TaskChatProtocolCard"];
let resolvedTaskChatProtocolCard: TaskChatProtocolCardComponent | null = null;
let taskChatProtocolCardPromise: Promise<TaskChatProtocolCardComponent> | null = null;

export function getResolvedTaskChatProtocolCard(): TaskChatProtocolCardComponent | null {
  return resolvedTaskChatProtocolCard;
}

export function loadTaskChatProtocolCard(): Promise<TaskChatProtocolCardComponent> {
  if (resolvedTaskChatProtocolCard) return Promise.resolve(resolvedTaskChatProtocolCard);
  if (!taskChatProtocolCardPromise) {
    taskChatProtocolCardPromise = import("./TaskChatProtocolCard").then((m) => {
      resolvedTaskChatProtocolCard = m.TaskChatProtocolCard;
      return m.TaskChatProtocolCard;
    });
  }
  return taskChatProtocolCardPromise;
}

const LazyTaskChatProtocolCard = lazy(() =>
  loadTaskChatProtocolCard().then((Component) => ({ default: Component })),
);

const EMPTY_ATTACHMENTS: IssueAttachment[] = [];

interface TaskChatThreadViewProps {
  scrollingHistory?: ScrollingHistory;
  transcriptKind?: "task" | "agent";
  entryFocusBlocked?: boolean;
  onboardingWelcomeAnimation?: WelcomeAnimation;
  historyVisible?: boolean;
  items: TaskChatItem[];
  /** Unacknowledged mid-run sends stay below the run, not inside its group. */
  pinnedInputIds?: ReadonlySet<string>;
  /** Fork: a chat's messages of persons in send order. None is ever drawn below one that comes after it here. */
  inputOrder?: ReadonlyMap<string, number>;
  inputHeardPoints?: ReadonlyMap<string, RunHeardPoint>;
  runOutputRuns?: ReadonlyMap<string, string>;
  /**
   * Content rendered above the first message INSIDE the scroll viewport (the
   * issue header when hosted by the live thread) — it scrolls away with the
   * messages instead of staying pinned above the thread.
   */
  header?: ReactNode;
  /**
   * Keeps `header` at the top of the scroll viewport while the messages scroll
   * under it (the task's title and description). `headerDetails` then holds
   * the rest of the header, which still scrolls away.
   */
  stickyHeader?: boolean;
  headerDetails?: ReactNode;
  onApprovalDecision?: (statusItemId: string, optionId: string) => void;
  onRuntimeRequestDecision?: (
    item: TaskChatRuntimeRequestItem,
    decision: TaskChatRuntimeRequestDecision,
  ) => void | Promise<void>;
  /**
   * Renders an interleaved issue-thread interaction (the live thread supplies
   * TaskChatInteractionCard bound to its accept/reject handlers). Interaction
   * items render nothing without it — the harness has no control plane.
   */
  renderInteraction?: (item: TaskChatInteractionItem) => ReactNode;
  /**
   * Renders the description-as-first-bubble placeholder (PAP-375). The live
   * thread binds TaskChatDescriptionBubble to the issue; brief items render
   * nothing without it.
   */
  renderBrief?: () => ReactNode;
  /**
   * Session replay: mask every header, item and tail row, except the brief
   * (the task description), which is work content and shows only when the
   * company holds no Google or Slack data. The live thread sets it because
   * its own container carries no mask.
   */
  replayMask?: boolean;
  /**
   * Renders the copy/👍/👎 action cluster prepended to an agent bubble's footer
   * line (PAP-413). The live thread binds it to the feedback-vote API; harness
   * fixtures omit it and the bubbles render actionless.
   */
  renderMessageActions?: (item: TaskChatMessageItem) => ReactNode;
  /** Renders an interrupt action beside a queued human message. */
  renderQueuedAction?: (item: TaskChatMessageItem) => ReactNode;
  /** A streaming turn keeps its chronological keyed slot when it settles. `input` is `turnInput`'s value for the item. */
  renderTurn?: (item: TaskChatTurnItem, opening?: string, input?: unknown) => ReactNode;
  /**
   * What `renderTurn` reads for one turn besides the item and the props a turn row compares. A turn row draws again only
   * when this value (`Object.is`) or one of those props changes, so a host keeps `renderTurn` stable and gives each turn its own input.
   */
  turnInput?: (item: TaskChatTurnItem) => unknown;
  fastReplies?: {
    comments: ReadonlyMap<string, IssueChatComment>;
    initialRunId?: string;
    tailRunId?: string | null;
    tailAgentId?: string | null;
    segmentId?: string | null;
  };
  /** Renders the authorized Pause action for an eligible stopped turn. */
  renderStoppedRunPause?: (item: TaskChatTurnItem) => ReactNode;
  /** One execution notice, replacing its current slot or following the last turn. */
  executionNotice?: { itemId?: string; content: ReactNode };
  /** Requeues a blocked task from its no-live-execution-path failure surfaces. */
  onTryAgainNoLiveExecutionPath?: () => Promise<void> | void;
  tryAgainNoLiveExecutionPathPending?: boolean;
  onRetryFailedRun?: (runId: string) => Promise<void> | void;
  retryFailedRunId?: string | null;
  /** Content appended inside the transcript scroller after the settled thread. */
  tail?: ReactNode | ((opening?: string) => ReactNode);
  /** Optional streaming-aware key when `tail` changes without changing `items`. */
  contentKey?: unknown;
  /** Identifies the reader's latest send, so the scroller brings it into view. */
  followKey?: unknown;
  className?: string;
  /** When false, render the list without the scroll container (e.g. previews). */
  scroll?: boolean;
  attachments?: IssueAttachment[];
  onOpenSkill?: (skillId: string, name: string) => void;
  onOpenBrowser?: (browserId: string) => void;
  companyId?: string | null;
  /** Live or settling run currently rendered in `tail`, which owns its plugin embeds. */
  activeTailRunId?: string | null;
  /** Fork: turn item id -> run id for the runner segments `renderTurn` draws; each segment mounts its own run's embeds. */
  runnerSegmentRunIdByItemId?: ReadonlyMap<string, string>;
}

/**
 * Maps each visible item id that should mount `<PluginChatTurnEmbeds>` to its
 * run id. Each run mounts embeds at most once:
 * - The active live/settling tail owns `activeTailRunId`.
 * - Otherwise, the latest non-fast-response agent reply bubble for a run owns it.
 * - When a settled run has no reply bubble (e.g. a yielded, stopped, or
 *   summary-fallback standalone turn), its latest standalone turn owns it.
 * - Fork: a run in `excludedRunIds` (drawn by a runner segment, which mounts its
 *   own embeds) has no owner here, like the active tail's run.
 */
export function resolvePluginEmbedRunByItemId(
  items: readonly TaskChatItem[],
  activeTailRunId?: string | null,
  excludedRunIds?: ReadonlySet<string>,
): Map<string, string> {
  const messageOwnerByRun = new Map<string, string>();
  const turnOwnerByRun = new Map<string, string>();
  for (const item of items) {
    if (
      item.kind === "message"
      && item.author === "agent"
      && item.origin !== "fast_response"
      && !item.chatMessage
    ) {
      const runId = item.sourceRunId ?? item.attachedTurn?.sourceRunId;
      if (runId && runId !== activeTailRunId && !excludedRunIds?.has(runId)) {
        messageOwnerByRun.set(runId, item.id);
      }
    } else if (
      item.kind === "turn"
      && item.sourceRunId
      && item.sourceRunId !== activeTailRunId
      && !excludedRunIds?.has(item.sourceRunId)
    ) {
      turnOwnerByRun.set(item.sourceRunId, item.id);
    }
  }
  const runByItemId = new Map<string, string>();
  for (const [runId, itemId] of messageOwnerByRun.entries()) {
    runByItemId.set(itemId, runId);
  }
  for (const [runId, itemId] of turnOwnerByRun.entries()) {
    if (!messageOwnerByRun.has(runId)) {
      runByItemId.set(itemId, runId);
    }
  }
  return runByItemId;
}

function TypewrittenWelcome({ item, historyVisible, onComplete }: {
  item: TaskChatMessageItem;
  historyVisible: boolean;
  onComplete: () => void;
}) {
  const { element, playing } = useVisibleWelcomeEntry(true, historyVisible);
  const reducedMotion = usePrefersReducedMotion();
  const [entranceStarted, setEntranceStarted] = useState(false);
  const [entranceFinished, setEntranceFinished] = useState(false);
  const [shown, setShown] = useState(0);
  const ends = useMemo(() => Array.from(
    new Intl.Segmenter(undefined, { granularity: "grapheme" }).segment(item.text),
    ({ index, segment }) => index + segment.length,
  ), [item.text]);
  const finished = shown >= ends.length;
  useLayoutEffect(() => {
    if (!playing || !entranceStarted || reducedMotion || finished) return;
    const step = Math.max(1, Math.ceil(ends.length / 120));
    const interval = motionTokenMs("--motion-welcome-character-interval");
    if (interval <= 0) {
      setShown(ends.length);
      return;
    }
    const timer = window.setInterval(() => setShown(count => Math.min(ends.length, count + step)), interval);
    return () => window.clearInterval(timer);
  }, [playing, entranceStarted, reducedMotion, finished, ends.length]);
  useLayoutEffect(() => {
    if (!playing || !(reducedMotion || (finished && entranceFinished))) return;
    return afterVisibleConversationPaint(onComplete);
  }, [playing, reducedMotion, finished, entranceFinished, onComplete]);

  const text = reducedMotion || finished ? item.text : item.text.slice(0, ends[shown - 1] ?? 0);
  return <div ref={element} data-testid="onboarding-welcome-animation" aria-busy={!reducedMotion && !finished}
    className={playing ? "tc-onboarding-welcome" : "invisible"}
    onAnimationStart={event => { if (event.target === event.currentTarget) setEntranceStarted(true); }}
    onAnimationEnd={event => { if (event.target === event.currentTarget) setEntranceFinished(true); }}>
    <TaskChatBubble item={{ ...item, text, timestamp: undefined, createdAtIso: undefined }} animateEntry={false}
      replayPartial={!reducedMotion && !finished} />
  </div>;
}

function renderItem(
  item: TaskChatItem,
  onApprovalDecision?: (statusItemId: string, optionId: string) => void,
  renderInteraction?: (item: TaskChatInteractionItem) => ReactNode,
  renderBrief?: () => ReactNode,
  renderMessageActions?: (item: TaskChatMessageItem) => ReactNode,
  renderQueuedAction?: (item: TaskChatMessageItem) => ReactNode,
  onRuntimeRequestDecision?: (
    item: TaskChatRuntimeRequestItem,
    decision: TaskChatRuntimeRequestDecision,
  ) => void | Promise<void>,
  activityAppearance: "classic" | "runner" = "classic",
  onTryAgainNoLiveExecutionPath?: () => Promise<void> | void,
  tryAgainNoLiveExecutionPathPending = false,
  retryableMarkerId?: string,
  onRetryFailedRun?: (runId: string) => Promise<void> | void,
  retryFailedRunId?: string | null,
  attachments: IssueAttachment[] = [],
  onOpenSkill?: (skillId: string, name: string) => void,
  onOpenBrowser?: (browserId: string) => void,
  unheard = false,
  renderStoppedRunPause?: (item: TaskChatTurnItem) => ReactNode,
  companyId?: string | null,
  pluginEmbedRunId?: string,
) {
  const footerActionFor = (turn: TaskChatTurnItem) => {
    const actions = turn.footerNotice?.kind === "message" ? renderMessageActions?.(turn.footerNotice) : null;
    if (actions) return actions;
    const marker = turn.footerRetryMarker;
    const retry = marker && marker.retryable !== false ? onTryAgainNoLiveExecutionPath ?? (marker?.runId && onRetryFailedRun ? () => onRetryFailedRun(marker.runId!) : undefined) : undefined;
    return retry ? <Button type="button" variant="outline" size="xs" disabled={retryFailedRunId === marker?.runId}
      data-testid="task-chat-run-failed-try-again"
      onClick={() => { void Promise.resolve().then(retry).catch(() => undefined); }}>
      {retryFailedRunId === marker?.runId ? "Trying again..." : "Try again"}</Button> : renderStoppedRunPause?.(turn) ?? null;
  };
  switch (item.kind) {
    case "pending_question": return <CoordinatorChatPendingQuestion item={item.question} />;
    case "task_handoff": return <CoordinatorChatTaskHandoff handoff={item.handoff} animateEntry={item.animateEntry} />;
    case "decision_receipt": return <CoordinatorChatDecisionReceipt receipt={item.receipt} />;
    case "browser": return <TaskBrowserActivity browser={item.browser} label={item.label} onOpen={onOpenBrowser} />;
    case "project_created": return <Suspense fallback={null}><LazyTaskChatProjectCreatedCard item={item} /></Suspense>;
    case "skill_created": return <Suspense fallback={null}><LazyTaskChatSkillCreatedCard item={item} onOpen={onOpenSkill} /></Suspense>;
    case "task_created": return <Suspense fallback={null}><LazyTaskChatTaskCreatedCard item={item} /></Suspense>;
    case "record_activity": {
      const RecordActivityCard =
        resolvedTaskChatRecordActivityCard ?? LazyTaskChatRecordActivityCard;
      return (
        <Suspense fallback={null}>
          <RecordActivityCard item={item} companyId={companyId} />
        </Suspense>
      );
    }
    case "routine_edit": {
      const RoutineEditCard =
        resolvedTaskChatRoutineEditCard ?? LazyTaskChatRoutineEditCard;
      return (
        <Suspense fallback={null}>
          <RoutineEditCard item={item} companyId={companyId} />
        </Suspense>
      );
    }
    case "message": {
      // Compute the actions once: the bubble renders them for a runless reply
      // (footer = actions + timestamp), while an attached turn hands them to
      // TaskChatTurn's `leading` slot so they ride the summary line and stay
      // put when the tool history expands (PAP-413). The two paths are mutually
      // exclusive at runtime, so only one host ever mounts the node.
      const actions = renderMessageActions?.(item);
      const attachedTurnItem = item.attachedTurn?.standaloneHeader
        ? {
            ...item.attachedTurn,
            hasSavedReply: true,
            agentName: item.attachedTurn.agentName ?? item.authorName,
            agentIcon: item.attachedTurn.agentIcon ?? item.agentIcon,
            agent: item.attachedTurn.agent ?? item.agent,
          }
        : item.attachedTurn;
      const turn = attachedTurnItem ? (
        <TaskChatTurn
          item={attachedTurnItem}
          hideFooter={attachedTurnItem.standaloneHeader}
          hideHeader={Boolean(item.fastReplyText)}
          timestampPrefix={
            attachedTurnItem.standaloneHeader ? undefined : item.timestamp
          }
          leading={attachedTurnItem.standaloneHeader ? undefined : actions}
          renderChild={(child) =>
            renderItem(
              child,
              onApprovalDecision,
              undefined,
              undefined,
              undefined,
              undefined,
              onRuntimeRequestDecision,
              item.attachedTurn?.standaloneHeader ? "runner" : "classic",
              undefined,
              false,
              undefined,
              undefined,
              undefined,
              attachments,
              onOpenSkill,
              onOpenBrowser,
            )
          }
        />
      ) : undefined;
      // MCP Apps views ride with the reply, outside the folded tool history.
      const appViews = item.author === "agent" && item.sourceRunId
        ? <McpAppTurnViews runId={item.sourceRunId} notBeforeMs={item.createdAtIso ? Date.parse(item.createdAtIso) : undefined} />
        : null;
      // Plugin chat embeds (e.g. Browser / Desktop) render directly below the agent's reply.
      const pluginEmbeds = pluginEmbedRunId
        ? <Suspense fallback={null}><LazyPluginChatTurnEmbeds runId={pluginEmbedRunId} /></Suspense>
        : null;
      const bubble = (
        <TaskChatBubble
          item={item}
          unheard={unheard}
          // Hydration and live-to-durable reconciliation may move a logical
          // message between parents. Mounting must never replay a fade.
          animateEntry={false}
          actions={
            item.attachedTurn?.standaloneHeader
              ? actions
              : item.attachedTurn
                ? undefined
                : actions
          }
          queuedAction={renderQueuedAction?.(item)}
          beforeTurn={item.attachedTurn?.standaloneHeader && !item.fastReplyText ? <>{turn}{appViews}</> : undefined}
          afterBody={item.attachedTurn?.standaloneHeader && item.fastReplyText ? <>{turn}{appViews}</> : undefined}
          attachedTurn={item.attachedTurn?.standaloneHeader ? undefined : turn}
          hideAgentIdentity={Boolean(item.fastReplyText || item.attachedTurn?.standaloneHeader)}
          footer={!item.hasContinuation && attachedTurnItem?.standaloneHeader && attachedTurnItem.settled ? <TaskChatAnswerFooter placedWithAnswer runId={attachedTurnItem.id.split(":turn")[0]} failed={attachedTurnItem.summary.failed && !attachedTurnItem.summary.personStopped} cancelled={attachedTurnItem.summary.cancelled} waiting={Boolean(attachedTurnItem.waitingLabel)}
            duration={attachedTurnItem.summary.durationLabel}
            state={answerEndState({ ...attachedTurnItem.summary, duration: attachedTurnItem.summary.durationLabel, waitingLabel: attachedTurnItem.waitingLabel })}
            endPending={attachedTurnItem.finalResponse?.nativeEndPending ?? item.nativeEndPending}
            at={attachedTurnItem.finishedAtMs ?? item.createdAtIso ?? item.atMs}
            timestamp={item.timestamp} copyText={item.text} actions={actions}
            notice={attachedTurnItem.footerNotice}
            retry={footerActionFor(attachedTurnItem)}
          /> : undefined}
          onTryAgainNoLiveExecutionPath={onTryAgainNoLiveExecutionPath}
          tryAgainNoLiveExecutionPathPending={
            tryAgainNoLiveExecutionPathPending
          }
          attachments={attachments}
        />
      );
      const before = appViews && !item.attachedTurn?.standaloneHeader ? appViews : null;
      return before || pluginEmbeds ? <>{before}{bubble}{pluginEmbeds}</> : bubble;
    }
    case "marker":
      return (
        <TaskChatMarker
          item={item}
          onTryAgain={
            item.id === retryableMarkerId && item.retryable !== false
              ? item.runId && onRetryFailedRun
                ? () => onRetryFailedRun(item.runId!)
                : onTryAgainNoLiveExecutionPath
              : undefined
          }
          tryAgainPending={
            item.runId
              ? retryFailedRunId === item.runId
              : tryAgainNoLiveExecutionPathPending
          }
        />
      );
    case "thinking":
      return <TaskChatThinking item={item} />;
    case "tool":
      return <TaskChatToolCard item={item} />;
    case "status":
      return (
        <TaskChatStatusPill
          item={item}
          onApprovalDecision={(optionId) =>
            onApprovalDecision?.(item.id, optionId)
          }
        />
      );
    case "usage":
      return <TaskChatUsageReadout item={item} />;
    case "activity_phase":
      // Legacy adapter transcripts and native runner transcripts now share the
      // same compact activity treatment. Keeping this decision at the common
      // renderer boundary also gives old persisted runs the current taxonomy,
      // alignment, one-line targets, and collapsed-by-default behavior.
      return <TaskChatRunnerActivityGroup item={item} />;
    case "interaction":
      return renderInteraction ? renderInteraction(item) : null;
    case "plan_document":
      return (
        <TaskChatPlanPreviewCard
          source={{ kind: "saved", document: item.document }}
          testId={
            item.placement === "fallback"
              ? "task-chat-plan-preview-fallback"
              : "task-chat-plan-preview"
          }
        />
      );
    case "brief":
      return renderBrief ? renderBrief() : null;
    case "subagent_group":
      return <TaskChatSubagentTree subagents={item.subagents} />;
    case "turn": {
      const pluginEmbeds = pluginEmbedRunId
        ? <Suspense fallback={null}><LazyPluginChatTurnEmbeds runId={pluginEmbedRunId} /></Suspense>
        : null;
      return (
        <>
          <TaskChatTurn
            item={item}
            leading={item.finalResponse?.fastReplyText ? renderMessageActions?.(item.finalResponse) : undefined}
            hideFooter={item.finalResponse?.hasContinuation}
            footerRetry={footerActionFor(item)}
            renderChild={(child) =>
              renderItem(
                child,
                onApprovalDecision,
                undefined,
                undefined,
                undefined,
                undefined,
                onRuntimeRequestDecision,
                item.standaloneHeader ? "runner" : "classic",
                undefined,
                false,
                undefined,
                undefined,
                undefined,
                attachments,
                onOpenSkill,
                onOpenBrowser,
              )
            }
          />
          {pluginEmbeds}
        </>
      );
    }
    case "protocol": {
      const ProtocolCard = resolvedTaskChatProtocolCard ?? LazyTaskChatProtocolCard;
      return (
        <Suspense fallback={null}>
          <ProtocolCard
            item={item}
            onRuntimeRequestDecision={onRuntimeRequestDecision}
          />
        </Suspense>
      );
    }
    default: {
      // Exhaustiveness guard: a new item kind must add a branch above.
      const _never: never = item;
      return _never;
    }
  }
}

/** What a row draws besides its item. A row compares only the fields its kind reads (`rowRenderFields`). */
type ThreadRowRender = Pick<TaskChatThreadViewProps, "onApprovalDecision" | "renderInteraction" | "renderBrief" | "renderMessageActions" |
  "renderQueuedAction" | "onRuntimeRequestDecision" | "onTryAgainNoLiveExecutionPath" | "tryAgainNoLiveExecutionPathPending" | "onRetryFailedRun" |
  "retryFailedRunId" | "attachments" | "onOpenSkill" | "onOpenBrowser" | "renderStoppedRunPause" | "companyId" | "renderTurn">;
const NO_PLACED_PINS: ReadonlySet<string> = new Set();
type ThreadRowProps = {
  item: TaskChatItem;
  render: ThreadRowRender;
  questionId?: string;
  endsQuestion?: string;
  notice?: { content: ReactNode };
  opening?: string;
  retry?: TaskChatMarkerItem;
  retryable: boolean;
  welcome?: WelcomeAnimation;
  historyVisible?: boolean;
  pluginEmbedRunId?: string;
  turnInput?: unknown;
  /** Fork: a waiting message drawn among the rows still says that the agent has not heard it. */
  unheard?: boolean;
  /** The row's content when the parent had to build it to know whether the row draws (streamlined layout). */
  content?: { node: ReactNode };
  className?: string;
  kindAttr?: string;
};
const ACTION_FIELDS: readonly (keyof ThreadRowRender)[] = ["onApprovalDecision", "renderMessageActions", "renderQueuedAction", "onRuntimeRequestDecision",
  "onTryAgainNoLiveExecutionPath", "tryAgainNoLiveExecutionPathPending", "onRetryFailedRun", "retryFailedRunId", "attachments", "onOpenSkill", "onOpenBrowser",
  "renderStoppedRunPause", "companyId"];
const TURN_FIELDS = [...ACTION_FIELDS, "renderTurn"] as const;
// A bubble without a run of its own reads only these (its turn's children and footer read the rest).
const BUBBLE_FIELDS = ["renderMessageActions", "renderQueuedAction", "onTryAgainNoLiveExecutionPath", "tryAgainNoLiveExecutionPathPending", "attachments"] as const;
const MARKER_FIELDS = ["onTryAgainNoLiveExecutionPath", "tryAgainNoLiveExecutionPathPending", "onRetryFailedRun", "retryFailedRunId"] as const;

/** The render inputs `threadRowContent` and `renderItem` read for this item's kind. */
function rowRenderFields(item: TaskChatItem): readonly (keyof ThreadRowRender)[] {
  switch (item.kind) {
    case "interaction": return ["renderInteraction"];
    case "brief": return ["renderBrief"];
    case "turn": return TURN_FIELDS;
    case "message": return item.attachedTurn ? ACTION_FIELDS : BUBBLE_FIELDS;
    case "marker": return MARKER_FIELDS;
    case "status": return ["onApprovalDecision"];
    case "protocol": return ["onRuntimeRequestDecision"];
    case "record_activity": return ["companyId"];
    case "skill_created": return ["onOpenSkill"];
    case "browser": return ["onOpenBrowser"];
    case "pending_question": case "task_handoff": case "decision_receipt": case "project_created": case "task_created": case "thinking":
    case "tool": case "usage": case "activity_phase": case "plan_document": case "subagent_group": return [];
    default: return ACTION_FIELDS;
  }
}

function sameThreadRow(previous: ThreadRowProps, next: ThreadRowProps) {
  const keys = Object.keys(next) as (keyof ThreadRowProps)[];
  return keys.length === Object.keys(previous).length && keys.every(key => key === "render" || Object.is(previous[key], next[key])) &&
    rowRenderFields(next.item).every(field => Object.is(previous.render[field], next.render[field]));
}

function threadRowContent({ item, render: r, notice, opening, retry, retryable, welcome, historyVisible = true, pluginEmbedRunId, turnInput, unheard = false }: ThreadRowProps): ReactNode {
  if (notice) return notice.content;
  const renderedTurn = item.kind === "turn" ? r.renderTurn?.(item, opening, turnInput) : undefined;
  if (renderedTurn !== undefined) return renderedTurn;
  const runId = retry?.retryable !== false ? retry?.runId : undefined;
  const runRetry = !r.onTryAgainNoLiveExecutionPath && r.onRetryFailedRun && runId ? () => r.onRetryFailedRun!(runId) : undefined;
  if (item.kind === "message" && welcome) return <TypewrittenWelcome item={item} historyVisible={historyVisible} onComplete={welcome.onComplete} />;
  return renderItem(
    item, r.onApprovalDecision, r.renderInteraction, r.renderBrief, r.renderMessageActions, r.renderQueuedAction, r.onRuntimeRequestDecision, "classic",
    runRetry ?? r.onTryAgainNoLiveExecutionPath, runRetry ? r.retryFailedRunId === runId : r.tryAgainNoLiveExecutionPathPending,
    retryable ? item.id : undefined, r.onRetryFailedRun, r.retryFailedRunId, r.attachments, r.onOpenSkill, r.onOpenBrowser,
    unheard, r.renderStoppedRunPause, r.companyId, pluginEmbedRunId,
  );
}

const threadRowKey = (item: TaskChatItem) => item.kind === "message" ? (item.renderKey ?? item.id) : item.id;

/** One history row and its answer-placement wrappers; it draws again only when `sameThreadRow` says its inputs changed. */
const TaskChatThreadRow = memo(function TaskChatThreadRow(row: ThreadRowProps) {
  const { item, questionId, endsQuestion } = row;
  return (
    <div data-conversation-typography="" data-thread-anchor={threadRowKey(item)}
      id={item.kind === "message" ? `comment-${item.id}` : undefined} className={row.className} data-thread-item-kind={row.kindAttr} data-pinned-input={row.unheard ? "" : undefined}>
      <TaskChatAnswerFooterScope questionId={questionId}><TaskChatQuestionGroup questionId={questionId}>
        {item.kind !== "message" || item.author !== "human" ? <TaskChatAnswerSlot atMs={taskChatAuthoredAt(item) ?? -Infinity} /> : null}
        <TaskChatChronologicalItem item={item}>{row.content ? row.content.node : threadRowContent(row)}</TaskChatChronologicalItem>
        {endsQuestion ? <TaskChatAnswerSlot questionId={endsQuestion} /> : null}
      </TaskChatQuestionGroup></TaskChatAnswerFooterScope>
    </div>
  );
}, sameThreadRow);

function isSystemLikeItem(item: TaskChatItem): boolean {
  return (
    item.kind === "marker" ||
    (item.kind === "message" && item.author === "system")
  );
}

function followsFastReply(previous?: TaskChatItem | null) {
  return previous?.kind === "message" ? previous.hasContinuation : previous?.kind === "turn" && previous.finalResponse?.hasContinuation;
}

export function taskChatItemSpacingClass(
  item: TaskChatItem,
  previousItem: TaskChatItem | null,
): string | undefined {
  if (!previousItem || followsFastReply(previousItem)) return undefined;
  const currentIsSystemLike = isSystemLikeItem(item);
  const previousIsSystemLike = isSystemLikeItem(previousItem);
  if (currentIsSystemLike && previousIsSystemLike) return "mt-2";
  if (currentIsSystemLike || previousIsSystemLike) return "mt-3";
  if (item.kind === "turn" || previousItem.kind === "turn") return "mt-3";
  if (item.kind === "interaction" || previousItem.kind === "interaction")
    return "mt-4";
  return "mt-6";
}

/**
 * Presentational render layer for the redesigned task thread. Consumed by both
 * the live thread (adapter over comment/run props) and the dev harness
 * (synthetic fixtures). Owns no data fetching — it maps a normalized
 * TaskChatItem[] onto the primitives inside the auto-follow scroller.
 */
export function TaskChatThreadView({
  scrollingHistory,
  transcriptKind,
  entryFocusBlocked,
  items,
  onboardingWelcomeAnimation,
  historyVisible = true,
  pinnedInputIds,
  inputOrder,
  inputHeardPoints,
  runOutputRuns,
  header,
  stickyHeader = false,
  headerDetails,
  onApprovalDecision,
  onRuntimeRequestDecision,
  renderInteraction,
  renderBrief,
  replayMask = false,
  renderMessageActions,
  renderQueuedAction,
  renderTurn,
  turnInput,
  renderStoppedRunPause,
  executionNotice,
  onTryAgainNoLiveExecutionPath,
  tryAgainNoLiveExecutionPathPending = false,
  onRetryFailedRun,
  retryFailedRunId = null,
  tail: renderTail,
  fastReplies,
  contentKey,
  followKey,
  className,
  scroll = true,
  attachments = EMPTY_ATTACHMENTS,
  onOpenSkill,
  onOpenBrowser,
  companyId,
  activeTailRunId,
  runnerSegmentRunIdByItemId,
}: TaskChatThreadViewProps) {
  const streamlined = useStreamlinedTaskChatPresentation();
  const answerQuestions = useTaskChatAnswerQuestions();
  const { items: compactedItems, retryMarkers } = useMemo(() => compactAdjacentErrors(items), [items]);
  const groupedItems = useMemo(() => {
    const grouped = groupImageResources(compactedItems);
    const owners = new Map<string, TaskChatTurnItem>();
    for (const item of grouped) {
      const turn = item.kind === "turn" ? item : item.kind === "message" ? item.attachedTurn : undefined;
      if (turn?.standaloneHeader && turn.settled) owners.set(turn.id.split(":turn")[0]!, turn);
    }
    const notices = new Map<TaskChatTurnItem, TaskChatItem>();
    for (const item of grouped) {
      if (executionNotice?.itemId === item.id) continue;
      const marker = item.kind === "marker" ? item : retryMarkers.get(item.id);
      const runId = item.kind === "message" ? item.endStateRunId ?? marker?.runId : marker?.runId;
      const owner = runId ? owners.get(runId) : undefined;
      if (owner && (item.kind === "message" || (item.kind === "marker" && item.variant === "interrupted" && item.tone !== "neutral" && !item.credentialAccess))) notices.set(owner, item);
    }
    const moved = new Set(notices.values());
    return grouped.filter(item => !moved.has(item)).map(item => {
      const turn = item.kind === "turn" ? item : item.kind === "message" ? item.attachedTurn : undefined;
      const notice = turn && notices.get(turn);
      if (!turn || (notice?.kind !== "marker" && notice?.kind !== "message")) return item;
      const decorated = { ...turn, footerNotice: notice, footerRetryMarker: notice.kind === "marker" ? notice : retryMarkers.get(notice.id) };
      return item.kind === "turn" ? decorated : { ...item, attachedTurn: decorated };
    });
  }, [compactedItems, retryMarkers, executionNotice]);
  const { items: builtItems, tailOpening, segmentOpening, placedPins } = useMemo<{ items: TaskChatItem[]; tailOpening?: string; segmentOpening?: string; placedPins?: ReadonlySet<string> }>(() => {
    const visible = groupedItems.filter(item => !pinnedInputIds?.has(item.id));
    // At the receipt, the bubble is already below everything authored before
    // it. Freeze it there; later run items can then be placed after it. This
    // is drawing order only, independent of admission/segment/status state.
    for (const [id, point] of inputHeardPoints ?? []) {
      const index = visible.findIndex(item => item.id === id && item.kind === "message" && item.author === "human");
      if (index < 0) continue;
      const [input] = visible.splice(index, 1);
      const before = visible.findLastIndex(item => runOutputRuns?.get(item.id) === point.runId &&
        authoredBeforeHeard(taskChatAuthoredAt(item) ?? Infinity, taskChatAuthoredEventSeq(item), point));
      visible.splice(Math.max(index, before + 1), 0, input!);
    }
    // Fork: the agent can hear a later message while an earlier one still waits. The earlier one then stands directly
    // before it, and stays there when its own reply comes: a message is never drawn below one that was sent after it.
    const placedPins = new Set<string>();
    if (inputOrder?.size) {
      const inputs = groupedItems.filter(item => inputOrder.has(item.id)).sort((a, b) => inputOrder.get(b.id)! - inputOrder.get(a.id)!);
      let later: TaskChatItem | undefined;
      for (const input of inputs) {
        const index = visible.indexOf(input);
        const laterIndex = later ? visible.indexOf(later) : -1;
        if (index < 0 && laterIndex < 0) continue;
        if (index < 0) { visible.splice(laterIndex, 0, input); placedPins.add(input.id); }
        else if (laterIndex >= 0 && index > laterIndex) { visible.splice(index, 1); visible.splice(laterIndex, 0, input); }
        later = input;
      }
    }
    // Adjacency is a property of the drawn rows, after pinning and heard-point
    // placement. A streaming segment occupies the tail's slot before its final.
    if (!fastReplies) return { items: visible, placedPins };
    const last = visible.at(-1);
    const openSegment = last?.kind === "turn" && last.id === fastReplies.segmentId &&
      last.sourceRunId === fastReplies.tailRunId && !last.finalResponse && !last.summary.failed;
    const grouped = groupFastReplies(openSegment ? visible.slice(0, -1) : visible, fastReplies.comments, fastReplies);
    return openSegment ? { items: [...grouped.items, last], segmentOpening: grouped.tailOpening, placedPins } : { ...grouped, placedPins };
  }, [groupedItems, pinnedInputIds, inputOrder, inputHeardPoints, runOutputRuns, fastReplies]);
  const unheardRows = useSameEntries(placedPins ?? NO_PLACED_PINS);
  const visibleItems = useSharedRows(builtItems, item => `${item.kind}:${item.id}`);
  const tail = typeof renderTail === "function" ? renderTail(tailOpening) : renderTail;
  const pinnedItems = useMemo(() => {
    const pinned = groupedItems.filter(item => pinnedInputIds?.has(item.id) && !placedPins?.has(item.id));
    return inputOrder?.size ? pinned.sort((a, b) => (inputOrder.get(a.id) ?? Infinity) - (inputOrder.get(b.id) ?? Infinity) || 0) : pinned;
  }, [groupedItems, pinnedInputIds, placedPins, inputOrder]);
  const pluginEmbedRunByItemId = useMemo(() => {
    const drawnByRunnerSegment = new Set<string>();
    for (const item of visibleItems) {
      const runId = item.kind === "turn" && renderTurn ? runnerSegmentRunIdByItemId?.get(item.id) : undefined;
      if (runId) drawnByRunnerSegment.add(runId);
    }
    return resolvePluginEmbedRunByItemId(visibleItems, activeTailRunId, drawnByRunnerSegment);
  }, [visibleItems, activeTailRunId, runnerSegmentRunIdByItemId, renderTurn]);
  const retryableMarkerId =
    onRetryFailedRun || onTryAgainNoLiveExecutionPath
      ? [...visibleItems]
          .reverse()
          .find(
            (item) => {
              const marker = item.kind === "marker" ? item : retryMarkers.get(item.id);
              return !!marker && isRetryableFailureMarker(marker);
            },
          )?.id
      : undefined;
  // Each row is a memoized component: a live event redraws only the rows whose item or inputs changed.
  const rowRender = useMemo<ThreadRowRender>(() => ({
    onApprovalDecision, renderInteraction, renderBrief, renderMessageActions, renderQueuedAction, onRuntimeRequestDecision, onTryAgainNoLiveExecutionPath,
    tryAgainNoLiveExecutionPathPending, onRetryFailedRun, retryFailedRunId, attachments, onOpenSkill, onOpenBrowser, renderStoppedRunPause, companyId, renderTurn,
  }), [onApprovalDecision, renderInteraction, renderBrief, renderMessageActions, renderQueuedAction, onRuntimeRequestDecision, onTryAgainNoLiveExecutionPath,
    tryAgainNoLiveExecutionPathPending, onRetryFailedRun, retryFailedRunId, attachments, onOpenSkill, onOpenBrowser, renderStoppedRunPause, companyId, renderTurn]);
  const builtContents = useRef(new Map<string, { row: ThreadRowProps; content: { node: ReactNode } }>());
  const rows = useMemo(() => {
    const replayClass = (item: TaskChatItem) => replayMask
      ? (item.kind === "brief" ? ANALYTICS_WORK_CONTENT_CLASS : ANALYTICS_MASK_CLASS)
      : undefined;
    const questionGroupEnds = new Map<string, string>();
    const questionByItemId = new Map<string, string | undefined>();
    let questionId: string | undefined;
    const isSessionBoundary = (item: TaskChatItem | undefined) => item?.kind === "marker" && item.variant === "session_start";
    visibleItems.forEach((item, index) => {
      // A new session is outside the preceding question's answer destination.
      // Close that group before the marker, including while its first input
      // has not arrived. Never let an old answer portal below the divider.
      if (isSessionBoundary(item)) questionId = undefined;
      if (item.kind === "message" && (item.author === "human" || answerQuestions?.has(item.id))) questionId = item.id;
      questionByItemId.set(item.id, questionId);
      const next = visibleItems[index + 1];
      if (questionId && (!next || isSessionBoundary(next) || (next.kind === "message" && (next.author === "human" || answerQuestions?.has(next.id))))) {
        questionGroupEnds.set(item.id, questionId);
      }
    });
    const rows: ThreadRowProps[] = [];
    // The streamlined layout leaves out a row that draws nothing, so the parent builds a row's content, but only when
    // the row's inputs changed (`sameThreadRow`); an unchanged row keeps the content it had.
    const contents = new Map<string, { row: ThreadRowProps; content: { node: ReactNode } }>();
    visibleItems.forEach((item, index) => {
      const welcome = item.kind === "message" && onboardingWelcomeAnimation?.phase === "welcome"
        && item.id === onboardingWelcomeAnimation.commentId ? onboardingWelcomeAnimation : undefined;
      const row: ThreadRowProps = {
        item, render: rowRender, questionId: questionByItemId.get(item.id), endsQuestion: questionGroupEnds.get(item.id),
        notice: executionNotice?.itemId === item.id ? executionNotice : undefined,
        opening: index === visibleItems.length - 1 ? segmentOpening : undefined,
        retry: item.id === retryableMarkerId ? retryMarkers.get(item.id) : undefined, retryable: item.id === retryableMarkerId,
        welcome, historyVisible: welcome ? historyVisible : undefined, pluginEmbedRunId: pluginEmbedRunByItemId.get(item.id),
        turnInput: item.kind === "turn" ? turnInput?.(item) : undefined,
        unheard: unheardRows.has(item.id) || undefined,
      };
      if (!streamlined) {
        rows.push({ ...row, className: cn(
          followsFastReply(visibleItems[index - 1]) && "-mt-5",
          index > 0 && item.kind === "interaction" && item.interaction.status !== "pending" && "-mt-3",
          replayClass(item),
        ), kindAttr: undefined });
        return;
      }
      const key = threadRowKey(item);
      const kept = builtContents.current.get(key);
      const content = kept && sameThreadRow(kept.row, row) ? kept.content : { node: threadRowContent(row) };
      contents.set(key, { row, content });
      if (content.node !== null) rows.push({ ...row, content });
    });
    builtContents.current = contents;
    if (streamlined) rows.forEach((row, index) => {
      row.className = cn(
        taskChatItemSpacingClass(row.item, rows[index - 1]?.item ?? null),
        row.item.kind === "turn" && "[&:has([data-testid=task-chat-runner-turn]:empty):not(:has([data-saved-answer-slot]:not(:empty)))]:mt-0",
        replayClass(row.item),
      );
      row.kindAttr = row.item.kind === "message" ? row.item.author : row.item.kind;
    });
    return rows;
  }, [
    visibleItems, segmentOpening, retryMarkers, streamlined, answerQuestions, rowRender, executionNotice, onboardingWelcomeAnimation, historyVisible,
    retryableMarkerId, replayMask, pluginEmbedRunByItemId, turnInput, unheardRows,
  ]);
  const headerRef = useRef<HTMLDivElement>(null);
  const hasHeader = Boolean(header);
  useLayoutEffect(() => {
    const pinned = stickyHeader ? headerRef.current : null;
    const viewport = pinned?.closest<HTMLElement>(".task-chat-scroll-viewport");
    if (!pinned || !viewport || typeof ResizeObserver === "undefined") return;
    // A link to a message on this page, or a focus move, lands below the pinned header, not under it.
    const sync = () => { viewport.style.scrollPaddingTop = `${pinned.offsetHeight}px`; };
    sync();
    const observer = new ResizeObserver(sync);
    observer.observe(pinned);
    return () => {
      observer.disconnect();
      viewport.style.scrollPaddingTop = "";
    };
  }, [stickyHeader, hasHeader]);
  const body = (
    <div
      className={cn(
        "paperclip-mobile-thread mx-auto flex w-full max-w-(--tc-shell-max-w) flex-col px-1 py-3 md:px-4 md:py-4",
        streamlined ? "md:px-0" : "gap-5",
        className,
      )}
    >
      {header ? (
        <div
          className={cn(
            "flex flex-col gap-6",
            streamlined ? "pb-4" : "pb-2",
            // Opaque and above the messages. The height cap is a guard: a header
            // taller than the viewport would leave no room to read the thread.
            stickyHeader && "sticky top-0 z-10 mb-4 max-h-(--sz-70vh) overflow-y-auto border-b border-border bg-background pt-3",
            replayMask && ANALYTICS_MASK_CLASS,
          )}
          ref={headerRef}
          data-testid="task-chat-thread-header"
          data-pinned-thread-header={stickyHeader ? "" : undefined}
        >
          {header}
        </div>
      ) : null}
      {headerDetails ? (
        <div className={cn("flex flex-col gap-6 empty:hidden", streamlined ? "pb-4" : "pb-2", replayMask && ANALYTICS_MASK_CLASS)}>
          {headerDetails}
        </div>
      ) : null}
      <TaskChatQuestionOrder items={visibleItems}>
      {rows.map(row => <TaskChatThreadRow key={threadRowKey(row.item)} {...row} />)}
      {tail ? <TaskChatQuestionGroup questionId={[...visibleItems].reverse().find(item => item.kind === "message" && (item.author === "human" || answerQuestions?.has(item.id)))?.id}><div data-conversation-typography="" className={cn("empty:hidden", streamlined && !followsFastReply(visibleItems.at(-1)) && "mt-4", !streamlined && followsFastReply(visibleItems.at(-1)) && "-mt-5", replayMask && ANALYTICS_MASK_CLASS)}>{tail}</div></TaskChatQuestionGroup> : null}
      {executionNotice && !executionNotice.itemId ? <div data-conversation-typography="" className={cn(streamlined && "mt-4", replayMask && ANALYTICS_MASK_CLASS)}>{executionNotice.content}</div> : null}
      {pinnedItems.map((item, index) => <div key={item.id} id={`comment-${item.id}`} data-conversation-typography="" data-thread-anchor={item.id} data-pinned-input="" data-thread-item-kind="human" className={cn(streamlined && taskChatItemSpacingClass(item, pinnedItems[index - 1] ?? visibleItems.at(-1) ?? null), replayMask && ANALYTICS_MASK_CLASS)}>
        <TaskChatQuestionGroup questionId={item.id}>
          {renderItem(item, onApprovalDecision, renderInteraction, renderBrief, renderMessageActions, renderQueuedAction, onRuntimeRequestDecision, "classic", onTryAgainNoLiveExecutionPath, tryAgainNoLiveExecutionPathPending, retryableMarkerId, onRetryFailedRun, retryFailedRunId, attachments, onOpenSkill, onOpenBrowser, true, renderStoppedRunPause, companyId)}
        </TaskChatQuestionGroup>
      </div>)}
      </TaskChatQuestionOrder>
    </div>
  );

  if (!scroll) return body;

  return (
    <TaskMessageScroller contentKey={contentKey ?? taskChatContentKey(items)} followKey={followKey}
      scrollingHistory={scrollingHistory} transcriptKind={transcriptKind} entryFocusBlocked={entryFocusBlocked}>
      {body}
    </TaskMessageScroller>
  );
}

// Cheap content signature so streaming growth (text lengthening without the
// item count changing) still advances the auto-follow key. Shared by the
// shared message scroller on desktop and mobile (TaskChatThread).
function signatureOf(it: TaskChatItem): number {
  if (it.kind === "message") return it.text.length + (it.attachedTurn ? 1 : 0);
  if (it.kind === "thinking") return it.lines.reduce((n, l) => n + l.length, 0);
  if (it.kind === "tool")
    return (it.diff?.lines?.length ?? 0) + (it.status === "completed" ? 1 : 0);
  if (it.kind === "plan_document") {
    return it.document.body.length + it.document.latestRevisionNumber;
  }
  if (it.kind === "turn") {
    if (it.settled) return 1 + (it.finalResponse?.text.length ?? 0);
    // The live parent row's header changes (gerund ↔ tool-state flashes,
    // streaming interstitial text growing) count too, so the collapsed
    // single-line turn still advances the key.
    const headerSig = it.liveStatus
      ? it.liveStatus.label.length +
        (it.liveStatus.detail?.length ?? 0) +
        (it.liveStatus.selfTalk?.length ?? 0)
      : 0;
    return it.items.reduce(
      (n, child) => n + signatureOf(child),
      it.items.length + headerSig + (it.finalResponse?.text.length ?? 0),
    );
  }
  if (it.kind === "activity_phase") {
    return it.items.reduce(
      (n, child) => n + signatureOf(child),
      it.summary.length + (it.interstitial?.text.length ?? 0),
    );
  }
  if (it.kind === "record_activity") {
    const { presentation } = it;
    const suppCount = it.supplementaryNotices?.length ?? 0;
    if (presentation.variant === "table") {
      return 1 + presentation.rows.length + presentation.totalCount + suppCount;
    }
    if (presentation.variant === "bulk") {
      return (
        1 +
        presentation.groups.reduce((n, g) => n + g.rows.length + g.totalCount, presentation.groups.length) +
        suppCount
      );
    }
    if (presentation.variant === "updated") {
      return 1 + presentation.diffs.length + (presentation.notesSummary ? 1 : 0) + suppCount;
    }
    if (presentation.variant === "cleanup") {
      return 1 + presentation.items.length + suppCount;
    }
    if (presentation.variant === "single") {
      return 1 + presentation.record.properties.length + (presentation.record.generation ?? 0) + suppCount;
    }
    return 1 + suppCount;
  }
  if (it.kind === "routine_edit") {
    if (it.presentation.variant === "diff") {
      return 1 + it.presentation.card.fieldChanges.length + (it.presentation.card.toRevisionNumber ?? 0);
    }
    return 1;
  }
  return 1;
}

export function taskChatContentKey(items: TaskChatItem[]): number {
  return items.reduce((acc, it) => acc + signatureOf(it), items.length);
}
