import {
  hasIndexedVisibleRunAnswer,
  hasVisibleRunAnswer,
  indexVisibleAgentCommentIdsByRun,
  LEGACY_WITHHELD_RUN_COMMENT,
  presentationDecisionCommentId,
  semanticProgressCommentIds,
} from "@/lib/run-answer-visibility";
import { TalkEmpty } from "@/float/TalkEmpty";
import { modelWaitOf } from "@/lib/agent-queue-wait";
import { isContinuationWait, nextTryLabel, pendingRunWaitLabel, runWaitLabel } from "@/lib/run-wait-label";
import { matchRunAnswers, type RunFinalOccurrence, type RunSavedComment } from "@/lib/run-answer-matching";
import { CONTINUATION_WAIT_LABEL } from "@/lib/runRetryState";
import { TaskChatAnswerPlacementProvider, taskChatAuthoredAt, type SavedAnswerPlacement } from "./task-chat/TaskChatAnswerPlacement";
import { TaskChatAgentIdentity, TaskChatNewestMessage, TaskChatOwnMessageActions, TaskChatQueuedLabel } from "./task-chat/TaskChatBubble";
import { TaskChatSendCountdown, TaskChatSendWaitingMessage, TaskChatWaitingMessageActions } from "./task-chat/TaskChatWaitingMessageActions";
import type { QueuedRowActions } from "./task-chat/TaskChatQueuedMessages";
import { preparationReceiptIds, runFileCardAttachments } from "./task-chat/image-resources";
import { RunFileCardsContext } from "./task-chat/RunFileCardsContext";
import type { ScrollingHistory } from "@/components/task-chat/TaskMessageScroller";
import { TaskChatShimmerScope } from "@/components/task-chat/TaskChatShimmer";
import { TaskChatStatusContext, TaskChatStatusLine, taskChatActivityLabel, taskChatLineState } from "@/components/task-chat/TaskChatStatusLine";
import { nativeTurn } from "@/components/task-chat/native-turn.fork";
import { taskChatAnswerClock } from "@/components/task-chat/answer-clock";
import { TaskChatSessionLogContext, taskChatRunHasContent } from "@/components/task-chat/TaskChatSessionLog";
import { useRunnerSubmission } from "@/hooks/useRunnerSubmission";
import { useOptionalCompany } from "@/context/CompanyContext";
import { useCompanyLiveEvent, useHasCompanyLiveConnection } from "@/context/LiveUpdatesProvider";
import { beaconRunStatus, beaconVisibilityState, claimPinnedMessageBeacon, isBeaconId, PINNED_MESSAGE_BEACON_AFTER_MS, pinnedMessageBeaconClaimed, sendPinnedMessageBeacon } from "@/lib/pinned-message-beacon";
import { TaskChatLoadingShell } from "@/components/task-chat/TaskChatLoadingShell";
import {
  recordIssueDetailReadiness,
  useScheduleIssueDetailContentPaint,
} from "@/lib/issue-detail-performance";
import { markAgentChatPainted } from "@/hooks/useChatInitialLoadSettled";
import { aiConnectionRouterBindingSchema, hasWorkspaceRestoreFailure } from "@paperclipai/shared";
import { usePaperclipRunnerTaskCommentPresentation } from "@/adapters/paperclip-runner/task-comment-presentation";
import { relativizeInventedHostLinks } from "@paperclipai/shared/agent-invented-host-links";
import { workspaceRestoreMarkerDetail } from "@/lib/workspace-restore-marker";
import { credentialAccessNotice } from "@/lib/credential-access-notice";
import type { ActivityEvent, Issue, IssueQueuedCommentQueue, TaskBrowser } from "@paperclipai/shared";
import { useSettledLegacyRunTranscriptCache } from "@/lib/issueDetailCache";
import { bindAccount } from "@/lib/account-scope";
import { hasUnverifiedSession } from "@/lib/cached-session";
import { useHoldUnverifiedSavedPaint, useUnverifiedSession } from "@/hooks/useUnverifiedSession";
import { useProjectCreatedItems } from "@/hooks/useProjectCreatedItems";
import { useRecordActivityItems } from "@/hooks/useRecordActivityItems";
import { useRoutineEditItems } from "@/hooks/useRoutineEditItems";
import { skillCreatedItems } from "@/components/task-chat/skill-created-items";
import { taskCreatedItems } from "@/components/task-chat/task-created-items";
import { recordedTaskHandoffs, type RecordedTaskHandoff } from "@/components/task-chat/task-creation-records";
import { useCoordinatorPresentation } from "@/components/coordinator/CoordinatorPresentation";
import { useConnectivity } from "@/lib/connectivity";
import { useSecondTick } from "@/hooks/useSecondTick";
import { CoordinatorChatHandoffStatus, CoordinatorChatTaskHandoff, standaloneChatHandoffs, useCoordinatorChatTaskHandoffs, useLiveChatHandoffIds } from "@/components/coordinator/CoordinatorChatTaskHandoffs";
import { CoordinatorChatReceiptStatus, useCoordinatorChatDecisionReceipts } from "@/components/coordinator/CoordinatorChatDecisionReceipts";
import { CoordinatorChatQuestionStatus, useCoordinatorChatPendingQuestions } from "@/components/coordinator/CoordinatorChatPendingQuestions";
import { requiresExecutionReconciliation } from "@paperclipai/shared";
import { TaskChatExpansionState, ToolDisplayContext } from "@/components/task-chat/expansion-state";
import { ReasoningDisplayAgentContext } from "@/components/task-chat/reasoning-display";
import { useRetryDrawn } from "@/hooks/useVerifiedTaskRetry";
import { TaskChatInitialOverflow, TaskChatScrollReady, taskChatHashAnchor, useTaskChatScrollNavigation } from "@/components/task-chat/scroll-navigation";
import {
  cloneElement,
  createContext,
  lazy,
  memo,
  startTransition,
  Suspense,
  useCallback,
  useContext,
  useEffect,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type ComponentProps,
  type ReactNode,
} from "react";
import { IssueAssigneePausedNotice } from "@/components/IssueAssigneePausedNotice";
import type { IssueChatThread } from "@/components/IssueChatThread";
import {
  useLiveRunTranscripts,
  type RunTranscriptSource,
} from "@/components/transcript/useLiveRunTranscripts";
import { useNativeRunTranscripts } from "@/components/transcript/useNativeRunTranscripts";
import type { NativeRunTranscriptSource } from "@/components/transcript/useNativeRunTranscripts";
import { readTranscriptRequest } from "@/components/transcript/read-transcript-request";
import { TaskChatLiveTail } from "@/components/task-chat/TaskChatLiveTail";
import { TaskChatMarker } from "@/components/task-chat/TaskChatMarker";
import { McpAppIssueProvider } from "@/components/mcp-app/McpAppIssueContext";
import { ProviderToolIconsProvider } from "@/components/ProviderToolIcon";
import { McpAppTurnViews, mcpAppRunRefreshKey } from "@/components/mcp-app/McpAppTurnViews";
const LazyPluginChatTurnEmbeds = lazy(() =>
  import("@/components/plugin-chat-embed/PluginChatTurnEmbeds").then((m) => ({
    default: m.PluginChatTurnEmbeds,
  })),
);
import { ToolCallProgressProvider } from "@/components/task-chat/tool-call-progress";
import { TaskChatAnswerFooter, TaskChatAnswerNoticeContext, answerEndState, answerCopyText, formatAnswerDuration } from "@/components/task-chat/TaskChatAnswerFooter";
import { TaskChatRunnerHeader, TaskChatRunnerTurn } from "@/components/task-chat/TaskChatRunnerTurn";
import { compactWorkLabel } from "@/components/task-chat/TaskChatRunnerTimeline";
import { ExecutionBlockerNotice, nativeFailureNoticeRunId, isConversationRecovery, isPersonStoppedRun, isExecutionRetryRefused, executionFailureDetail, type ExecutionRefusalRemedyControls } from "./ExecutionBlockerNotice";
import type { TranscriptContentVersion, TranscriptEntry } from "@/adapters/types";
import { isNoLiveExecutionPathNotice, isUnrecoveredFilesNotice } from "./task-chat/adjacent-errors";
import { partitionRunHealthItems } from "@/components/task-chat/TaskChatRunHealthBanner";
import {
  TaskChatTurnStatusIsland,
  taskChatTurnStatusModel,
} from "@/components/task-chat/TaskChatTurnStatusIsland";
import { commentsToTaskChatItems, replyCopyText } from "@/components/task-chat/task-chat-adapter";
import {
  taskChatStatusRelevance,
  withoutHistoricalRunStatus,
} from "@/components/task-chat/status-relevance";
import { selectBudgetedTranscriptRuns } from "@/components/task-chat/transcript-reveal-budget";
import {
  assembleThreadItems,
  attachSettledTurns,
  buildTurnSummary,
  buildTurnTimelineRows,
  coalesceSettledTurns,
  isTerminalRunStatus,
  embedPlanDocumentAtWriteBoundary,
  omitProgressRepeatedByResponseAcrossSegments,
  paperclipRunnerFinalResponse,
  paperclipRunnerAcceptedResponseWake,
  paperclipRunnerTimelineItems,
  prependIssueBrief,
  providerActivityKey,
  settledCompactionMarkers,
  compactionMarkerFromWorkMark,
  settledRunChildren,
  splitTranscriptAtAnchors,
  steeringDeliveryPoints,
  heardDeliveryPoints,
  authoredBeforeHeard,
  transcriptAuthoredCursor,
  type RunHeardPoint,
  transcriptToTaskChatItems,
  runtimeRequestSegmentContext,
  reconcileSegmentRuntimeRequests,
  type SettledTurnMergeMeta,
} from "@/components/task-chat/transcript-adapter";
import { TaskChatDescriptionBubble } from "@/components/task-chat/TaskChatDescriptionBubble";
import {
  TaskChatLiveRunPill,
  toolCountSummaryFromEntries,
} from "@/components/task-chat/TaskChatLiveRunPill";
import type {
  TaskChatInteractionItem,
  TaskChatItem,
  TaskChatMessageItem,
  TaskChatMarkerItem,
  TaskChatPlanDocumentItem,
  TaskChatRuntimeRequestDecision,
  TaskChatRuntimeRequestItem,
  TaskChatTurnItem,
} from "@/components/task-chat/task-chat-model";
import {
  latestPendingRuntimeRequest,
  runtimeRequestReplacesComposerSkip,
} from "@/components/task-chat/task-chat-model";
import { TaskChatQuestionInteractionsContext } from "@/components/task-chat/TaskChatQuestionInteractionsContext";
import { TaskChatSeenCardsContext, taskChatSeenCards, useSeenCardDraftCleanup } from "@/components/task-chat/TaskChatSeenCard";
import { getResolvedTaskChatInteractionCard, loadTaskChatInteractionCard } from "@/components/task-chat/interaction-card-chunk";
export { loadTaskChatInteractionCard };

const LazyTaskChatInteractionCard = lazy(() =>
  loadTaskChatInteractionCard().then((Component) => ({ default: Component })),
);
const LazyTaskChatProtocolCard = lazy(() =>
  loadTaskChatProtocolCard().then((Component) => ({ default: Component })),
);
import { TaskChatRequestHistoryContext } from "@/components/task-chat/TaskChatComposerTakeoverContext";
import {
  interactionThreadAnchorMs,
  isOutdatedPlanConfirmation,
  isSuppressedThreadInteraction,
} from "@/components/task-chat/interaction-thread-order";
import { embedTaskHandoffsAtCreateBoundaries, orderTaskCreationItems, taskCreationSourceRunId, type TaskCreationAnchors } from "@/components/task-chat/task-creation-order";
import {
  interactionReplacesComposerSkip,
  shouldHideInteractionCard,
} from "@/lib/issue-thread-interactions";
import { isOnboardingWelcomeChoice, isOverviewVerificationPlaceholder } from "@/lib/onboarding-chat";
import { markdownToPlainText } from "@/lib/markdown-plain-text";
import { TaskChatBubbleActions } from "@/components/task-chat/TaskChatBubbleActions";
import type {
  FeedbackVoteValue,
  IssueDocument,
  IssueThreadInteraction,
} from "@paperclipai/shared";
import {
  getResolvedTaskChatProtocolCard,
  getResolvedTaskChatRecordActivityCard,
  getResolvedTaskChatRoutineEditCard,
  loadTaskChatProtocolCard,
  loadTaskChatRecordActivityCard,
  loadTaskChatRoutineEditCard,
  TaskChatThreadView,
  taskChatContentKey,
} from "@/components/task-chat/TaskChatThreadView";
import { useLatestHandler, useSameEntries, useShared, useSharedRows } from "@/components/task-chat/stable-inputs";
import { TaskChatComposer, type ChatModelRetryControl, type TaskChatComposerPendingItem } from "@/components/task-chat/TaskChatComposer";
import { TaskChatComposerDock } from "@/components/task-chat/TaskChatComposerDock";
import {
  RunnerGoalWidget,
  useRunnerGoalControl,
} from "@/components/task-chat/RunnerGoalWidget";
import { queuedMessageSteersIntoLiveReply } from "@/components/task-chat/queued-message-steering";
import { agentChatDeliveryDefault, agentChatDeliveryNeedsExplicitSteer } from "@/components/task-chat/agent-chat-delivery";
import { isRequestHeld, useReportContinuation, useTaskChatStatus } from "@/components/task-chat/TaskChatStatusContext";
import { TaskChatInterruptedRuns, TaskChatOpenAnswer } from "@/components/task-chat/open-answer-context.fork";
import { stalledTurnRunIds, withoutStoppedByNobody } from "@/components/task-chat/stalled-turn.fork";
import { workAfterAnswer } from "@/components/task-chat/work-after-answer.fork";
import { isOperatorInterruptedRun } from "@/lib/interrupt-handoff";
import { WAITING_TO_START_LABEL, useWaitingToStart } from "@/components/task-chat/useWaitingToStart";
import { agentQueueWaitOf } from "@/lib/agent-queue-wait";
type TaskChatQueuedMessagesComponent =
  typeof import("@/components/task-chat/TaskChatQueuedMessages")["TaskChatQueuedMessages"];
let resolvedTaskChatQueuedMessages: TaskChatQueuedMessagesComponent | null = null;
let taskChatQueuedMessagesPromise: Promise<TaskChatQueuedMessagesComponent> | null = null;

export function loadTaskChatQueuedMessages(): Promise<TaskChatQueuedMessagesComponent> {
  if (resolvedTaskChatQueuedMessages) return Promise.resolve(resolvedTaskChatQueuedMessages);
  if (!taskChatQueuedMessagesPromise) {
    taskChatQueuedMessagesPromise = import("@/components/task-chat/TaskChatQueuedMessages").then(
      (m) => {
        resolvedTaskChatQueuedMessages = m.TaskChatQueuedMessages;
        return m.TaskChatQueuedMessages;
      },
    );
  }
  return taskChatQueuedMessagesPromise;
}

const LazyTaskChatQueuedMessages = lazy(() =>
  loadTaskChatQueuedMessages().then((Component) => ({ default: Component })),
);
import { QUEUED_MESSAGE_AUTO_STEER_DELAY_MS } from "@/components/task-chat/queued-message-auto-steer";
import { useSidebar } from "@/context/SidebarContext";
import { useStreamlinedUiEnabled } from "@/hooks/useStreamlinedUiEnabled";
import { useDismissedTaskQuestions } from "@/hooks/useDismissedTaskQuestions";
import { uiRefresh } from "@/lib/ui-refresh";
import { agentRouteRef, cn } from "@/lib/utils";
import { Link } from "@/lib/router";
import { agentDetailHref } from "@/pages/agent-detail-navigation";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { Button } from "@/components/ui/button";
import { useIssuePlanDocument } from "@/hooks/useIssuePlanDocument";
import { isRedundantAiRecoveryNotice, latestSameRunHandoffTimestamp } from "@/lib/issue-chat-messages";
import { isQueuedInterruptHandoff, queuedInterruptUnavailableReason } from "@/lib/issue-queued-comment-queue";
import { isLiveIssueRun, isTerminalIssueStatus } from "@/lib/liveIssueIds";
import {
  resolveTaskChatBlockers,
  resolveTaskChatLiveWork,
  TaskChatBlockerLinks,
  TaskChatLiveWorkLinks,
} from "@/components/task-chat/TaskChatBlockerLinks";
import { buildDocumentAnnotationHash } from "@/lib/document-annotation-hash";
import {
  documentDisplayTitle,
  selectAgentArtifactAttachments,
  workProductHref,
} from "@/lib/issue-artifacts";
import { heartbeatsApi, wasRunStoppedInThisTab, type RuntimeRequestResolution } from "@/api/heartbeats";
import { issuesApi, queuedInterruptWitness, type QueuedInterruptWitness } from "@/api/issues";
import { activityApi } from "@/api/activity";
import { ApiError } from "@/api/client";
import { queryKeys } from "@/lib/queryKeys";
import { rereadRunHistory } from "@/lib/issue-chat-history-queries";
import { hasStoppedCommentDraft } from "@/lib/composer-draft";
import { retryTransientOnly } from "@/lib/query-client";
import { skipToken, useQueries, useQuery, useQueryClient, type QueryClient } from "@tanstack/react-query";
import { useResolvedViewerId } from "@/hooks/useResolvedViewerId";
import { useLocalCommentSendIds } from "@/hooks/useLocalCommentSendIds";
import { localAutoSteerChoices } from "@/lib/local-comment-send";
import { useQueuedEditDraft } from "./task-chat/useQueuedEditDraft";
import { TaskChatPresentationProvider } from "@/components/task-chat/presentation-mode";
import { isRunStopConfirmed } from "@/lib/wait-for-stopped-runs";
import { safeNavigableUrl } from "@/lib/safe-url";
import { taskStatusIconProps } from "@/lib/task-status-presentation";
import { RUN_STARTUP_STAGE_LABELS, runStartupStageLabel, useHeldLabel } from "@/components/task-chat/run-startup-stage";
import { NATIVE_PRE_TURN_ACTIVITY_LABELS } from "@/components/transcript/native-run-events";
import { isFloat } from "@/float/float";

const EMPTY_BROWSERS: TaskBrowser[] = [];
const EMPTY_DOCUMENTS: NonNullable<TaskChatThreadProps["documents"]> = [];
const EMPTY_WORK_PRODUCTS: NonNullable<TaskChatThreadProps["workProducts"]> = [];
const EMPTY_ATTACHMENTS: NonNullable<TaskChatThreadProps["attachments"]> = [];
const EMPTY_BLOCKED_BY: NonNullable<TaskChatThreadProps["blockedBy"]> = [];
const COMPACT_RUN_LOG_READ_LIMIT_BYTES = 32_000;

/** Mirrors task-interruption-presentation.ts: a swarm-route failure needs the person when Antigravity says so. */
function swarmFailureNeedsAction(resultJson: Record<string, unknown> | null | undefined): boolean {
  const failure = resultJson?.providerFailure;
  if (!failure || typeof failure !== "object" || Array.isArray(failure)) return false;
  const { provider, retryability } = failure as Record<string, unknown>;
  return provider === "antigravity" && retryability === "requires_action";
}

function cutLogNote(runId: string): TaskChatMarkerItem {
  return {
    id: `${runId}:history-cut`, kind: "marker", variant: "interrupted", tone: "neutral", runId,
    retryable: false,
    label: "Earlier output from this run isn't shown: it's longer than the page loads.",
  };
}

function toMs(value: Date | string | null | undefined): number {
  if (!value) return 0;
  const ms = typeof value === "string" ? Date.parse(value) : value.getTime();
  return Number.isNaN(ms) ? 0 : ms;
}

// Normalize a source before its first paint, including a reload. Once loaded,
// the selected source owns text and authored placement, not the previous paint.
function canonicalTranscript(entries: TranscriptEntry[], preserveEventOrder = true): TranscriptEntry[] {
  const key = (entry: TranscriptEntry): string | undefined => {
    if ((entry.kind === "assistant" || entry.kind === "thinking") && entry.itemId) {
      // A later burst updates this authored item; its receipt must not split
      // the prose or reasoning around another item's later updates.
      return `${entry.kind}:${entry.itemId}`;
    }
    if ((entry.kind === "tool_call" || entry.kind === "tool_result") && entry.toolUseId) return `${entry.kind}:${entry.toolUseId}`;
    if (entry.kind === "runtime_request") return `${entry.kind}:${entry.requestId}`;
    if (entry.kind === "provider_activity") return `${entry.kind}:${providerActivityKey(entry)}`;
    if (entry.kind === "workspace_change") return `${entry.kind}:${entry.changeSetId}`;
    if (entry.kind === "workspace_file_reference") return `${entry.kind}:${entry.referenceId}`;
  };
  const result = new Map<string, TranscriptEntry>();
  const hooks = new Map<string, string>();
  for (const raw of entries) {
    let entry = raw.firstSeenAt ? { ...raw, ts: raw.firstSeenAt } : raw;
    // Unidentified records stay distinct, even when their prose is identical.
    let id = key(entry) ?? `unkeyed:${result.size}`;
    if (entry.kind === "provider_activity" && entry.family === "hook") {
      const lifecycle = providerActivityKey(entry, false);
      const activeId = hooks.get(lifecycle);
      const active = activeId ? result.get(activeId) : undefined;
      if (active?.kind === "provider_activity" && active.status === "running" &&
        (entry.eventType !== "hook.started" || entry.providerEventId === active.providerEventId)) {
        id = activeId!;
        entry = { ...entry, providerEventId: active.providerEventId, payload: { ...active.payload, ...entry.payload } };
      }
      hooks.set(lifecycle, id);
    }
    const first = result.get(id);
    // These are partial updates, not snapshots. Keep them at their first
    // authored position and let transcriptToTaskChatItems merge their facts;
    // last-record-only folding drops omitted ownership, input and detail.
    if (first && (entry.kind === "tool_call" || (entry.kind === "provider_activity" && entry.family !== "hook" &&
      entry.eventType !== "context.compacted" && entry.payload.category !== "provider_retry"))) {
      result.set(`update:${result.size}`, { ...entry, ts: first.ts });
      continue;
    }
    let next = first ? { ...entry, ts: first.ts } : entry;
    if ((entry.kind === "assistant" || entry.kind === "thinking") && first?.kind === entry.kind) {
      next = { ...next, eventSeq: first.eventSeq, firstSeenAt: first.firstSeenAt ?? first.ts,
        text: entry.delta ? first.text + entry.text : entry.text || first.text,
        channel: entry.channel === "unknown" ? first.channel : entry.channel,
        ...(entry.kind === "thinking" && first.kind === "thinking" && first.lifecycle === "completed" ? { lifecycle: "completed" as const } : {}),
      } as TranscriptEntry;
    } else if (entry.kind === "tool_result" && first?.kind === "tool_result") {
      next = { ...entry, ts: first.ts, content: entry.delta ? first.content + entry.content : entry.content || first.content };
    }
    result.set(id, next);
  }
  return [...result.values()].sort((a, b) =>
    preserveEventOrder && a.eventSeq !== undefined && b.eventSeq !== undefined
      ? a.eventSeq - b.eventSeq : toMs(a.ts) - toMs(b.ts));
}

function compareContentVersion(a: TranscriptContentVersion, b: TranscriptContentVersion): number {
  if (a.scope === b.scope && a.sequence !== undefined && b.sequence !== undefined && a.sequence !== b.sequence) {
    return a.sequence - b.sequence;
  }
  return toMs(a.at) - toMs(b.at) || Number(a.completed) - Number(b.completed);
}

function latestTranscriptContent(entries: TranscriptEntry[]): TranscriptContentVersion {
  let latest: TranscriptContentVersion | undefined;
  for (const entry of entries) {
    // A later usage/transport/governance receipt cannot make older words newer.
    if (["init", "system", "stderr", "user", "result", "run_result", "run_terminal"].includes(entry.kind)) continue;
    const version = entry.contentVersion ?? {
      at: entry.completedAt ?? entry.firstSeenAt ?? entry.ts,
      completed: Boolean(entry.completedAt) || (entry.kind === "thinking" && entry.lifecycle === "completed") || entry.kind === "tool_result",
    };
    if (!latest || compareContentVersion(version, latest) > 0) latest = version;
  }
  return latest ?? { at: "", completed: false };
}

function transcriptWords(entries: TranscriptEntry[]): string[] {
  const words: string[] = [];
  const toolOutputs = new Map<string, string>();
  for (const entry of canonicalTranscript(entries, false)) {
    if (entry.kind === "assistant" || entry.kind === "thinking") {
      words.push(JSON.stringify([entry.kind, entry.itemId, entry.channel, entry.text,
        entry.kind === "thinking" ? entry.lifecycle === "completed" : undefined]));
    }
    if (entry.kind === "tool_result" && entry.toolUseId) toolOutputs.set(entry.toolUseId, entry.content);
    // The log's provider card and native tool result carry the same output,
    // despite their intentionally different tool labels/presentation.
    if (entry.kind === "provider_activity" && entry.family === "tool_execution" &&
      typeof entry.payload.executionId === "string" && typeof entry.payload.output === "string") {
      toolOutputs.set(entry.payload.executionId, entry.payload.output);
    }
  }
  return [...words, ...[...toolOutputs].map(([id, output]) => JSON.stringify(["tool_result", id, output]))];
}

function containsTranscriptWords(candidate: TranscriptEntry[], current: TranscriptEntry[]): boolean {
  const words = new Map<string, number>();
  for (const word of transcriptWords(candidate)) words.set(word, (words.get(word) ?? 0) + 1);
  // A complete source may restore older rows missing from a bounded log read,
  // but may not replace or lose its words (including identical distinct rows).
  return transcriptWords(current).every(word => {
    const count = words.get(word) ?? 0;
    words.set(word, count - 1);
    return count > 0;
  });
}

// Recovery preserves agent prose (including streamed prefixes), but only
// tool-result identity: the parsers can format the same output differently.
function pickerContent(entries: TranscriptEntry[]) {
  const prose: Array<{ kind: "assistant" | "thinking"; text: string }> = [];
  const toolResults = new Set<string>();
  for (const entry of canonicalTranscript(entries, false)) {
    if (entry.kind === "assistant" || entry.kind === "thinking") {
      prose.push({ kind: entry.kind, text: entry.text });
    }
    if (entry.kind === "tool_result" && entry.toolUseId) toolResults.add(entry.toolUseId);
    if (entry.kind === "provider_activity" && entry.family === "tool_execution" &&
      typeof entry.payload.executionId === "string" && typeof entry.payload.output === "string") {
      toolResults.add(entry.payload.executionId);
    }
  }
  return { prose, toolResults };
}

function containsPickerContent(candidate: TranscriptEntry[], current: TranscriptEntry[]): boolean {
  const available = pickerContent(candidate);
  const drawn = pickerContent(current);
  if (![...drawn.toolResults].every(id => available.toolResults.has(id))) return false;
  // Longest first prevents a short prefix from consuming a longer row's match.
  return drawn.prose.sort((a, b) => b.text.length - a.text.length).every(item => {
    const exact = available.prose.findIndex(row => row.kind === item.kind && row.text === item.text);
    const index = exact >= 0 ? exact : available.prose.findIndex(row =>
      row.kind === item.kind && row.text.startsWith(item.text));
    if (index < 0) return false;
    available.prose.splice(index, 1);
    return true;
  });
}

function normalizedMessageText(value: string | null | undefined): string {
  return (value ?? "").trim().replace(/\s+/g, " ");
}

function formatResourceBytes(value: number): string {
  if (value < 1024) return `${value} B`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KB`;
  return `${(value / (1024 * 1024)).toFixed(1)} MB`;
}

function interactionTargetsPlanRevision(
  interaction: IssueThreadInteraction,
  planDocument: IssueDocument,
): boolean {
  if (interaction.kind !== "request_confirmation") return false;
  const target = interaction.payload.target;
  if (target?.type !== "issue_document" || target.key !== "plan") return false;
  if (target.issueId && target.issueId !== planDocument.issueId) return false;
  if (planDocument.latestRevisionId) {
    return target.revisionId === planDocument.latestRevisionId;
  }
  return target.revisionNumber === planDocument.latestRevisionNumber;
}

function isResolvedPlanConfirmation(interaction: IssueThreadInteraction) {
  return (
    interaction.kind === "request_confirmation" &&
    (interaction.status === "accepted" || interaction.status === "rejected") &&
    interaction.payload.target?.type === "issue_document" &&
    interaction.payload.target.key === "plan"
  );
}

// A runner-authored plan review is only the lifecycle receipt. Its full plan
// preview already belongs to the source turn's write_document boundary, so
// resolving or expiring the review must not insert a second large block there.
function runnerTurnOwnsPlanPreview(
  interaction: IssueThreadInteraction,
  renderedRunIds: ReadonlySet<string>,
  tailRunId: string | null,
): boolean {
  if (!interaction.sourceRunId || interaction.kind !== "request_confirmation")
    return false;
  const target = interaction.payload.target;
  return (
    target?.type === "issue_document" &&
    target.key === "plan" &&
    (renderedRunIds.has(interaction.sourceRunId) ||
      tailRunId === interaction.sourceRunId)
  );
}

function threadOwnsPlanPreview(
  interaction: IssueThreadInteraction,
  planDocument: IssueDocument | null | undefined,
  planDocumentSourceRunId: string | null,
  renderedRunIds: ReadonlySet<string>,
  tailRunId: string | null,
): boolean {
  if (
    !planDocument ||
    !interactionTargetsPlanRevision(interaction, planDocument)
  )
    return false;
  // Plans without a native-run owner are canonical chronological thread
  // entries. In particular, legacy adapters write them through shell/API
  // tools rather than a semantic write_document boundary, so the pending
  // confirmation must not replace that durable timeline position.
  if (!planDocumentSourceRunId) return true;
  return runnerTurnOwnsPlanPreview(interaction, renderedRunIds, tailRunId);
}

type RunnerTimeSegment = ReturnType<typeof splitTranscriptAtAnchors>[number];

/**
 * A runner turn also splits at the run's own saved notes, so the activity written before a note stays above it and
 * the rest below it, live and settled alike (#26942). A note splits only where the turn has activity on both sides
 * of it and before the turn's final, so a slot's last part always holds its final and its saved replies.
 * `slotOf` keeps each part's steering slot (every slot-keyed lookup reads it); `idSuffix` names a part before a note.
 */
function splitRunnerAtOwnNotes(slotSegments: readonly RunnerTimeSegment[], noteMs: readonly number[]) {
  const segments: RunnerTimeSegment[] = [];
  const slotOf: number[] = [];
  const idSuffix: string[] = [];
  for (const [slot, segment] of slotSegments.entries()) {
    const at = (entry: TranscriptEntry) => Date.parse(entry.ts);
    const times = segment.entries.map(at).filter(Number.isFinite);
    const finalMs = Math.min(...segment.entries.filter(entry => entry.kind === "assistant" && entry.channel === "final")
      .map(at).filter(Number.isFinite));
    const inside = noteMs.filter(ms => ms > segment.startMs && ms < segment.endMs && ms < finalMs &&
      times.some(time => time < ms) && times.some(time => time > ms));
    const parts = inside.length ? splitTranscriptAtAnchors(segment.entries, segment.startMs, inside) : [segment];
    const kept = parts.filter((part, index) => index === 0 || part.entries.length > 0);
    for (const [index, part] of kept.entries()) {
      // A part after a note sorts just after that note.
      segments.push({ ...part, startMs: index === 0 ? part.startMs : part.startMs + 1,
        endMs: index + 1 < kept.length ? kept[index + 1]!.startMs : segment.endMs });
      slotOf.push(slot);
      idSuffix.push(index + 1 < kept.length ? `:before-note:${index}` : "");
    }
  }
  return { segments, slotOf, idSuffix };
}

function replyRunId(comment: TaskChatThreadProps["comments"][number] | undefined): string | null | undefined {
  if (comment?.origin === "fast_response") return null;
  return comment?.runId ?? comment?.createdByRunId ?? comment?.derivedCreatedByRunId;
}

function nativeStopMarker(entry: TranscriptEntry | undefined, runEntries: readonly TranscriptEntry[]) {
  if (entry?.kind !== "assistant" || entry.channel !== "final" || entry.delta ||
      entry.text !== "Stopped." || !entry.contentVersion?.completed || !entry.contentVersion.sourceEventId) return;
  if (entry.prpItemTurnId) return entry.itemId === `${entry.prpItemTurnId}:stopped` ? entry : undefined;
  // Older completions can still prove the join with a separate turn end.
  if (runEntries.some(candidate => candidate.steeringEvent?.kind === "end" && candidate.steeringEvent.turnId &&
      entry.itemId === `${candidate.steeringEvent.turnId}:stopped`)) return entry;
}

function isSavedStopMarkerCandidate(comment: TaskChatThreadProps["comments"][number], runId: string) {
  return !comment.deletedAt && comment.authorType === "agent" && comment.presentation?.kind !== "system_notice" &&
    replyRunId(comment) === runId && comment.body === "Stopped.";
}

// Without a completed-final receipt, only a terminal run's own saved reply
// can supply the answer's seal. It never supplies the run's finish.
function savedReplyEndMs(runId: string, status: string, comment: TaskChatThreadProps["comments"][number] | undefined): number | undefined {
  if (!isTerminalRunStatus(status) || !comment || comment.deletedAt || comment.authorType !== "agent" ||
      comment.presentation?.kind === "system_notice" ||
      !(comment.createdByRunId === runId || comment.clientRequestId?.startsWith(`native-final:${runId}:`))) return;
  const endMs = toMs(comment.createdAt);
  return endMs > 0 ? endMs : undefined;
}

const NO_STOP_RECEIPTS: ReadonlyMap<string, string[]> = new Map();

/** When the person pressed Stop on this run (server time); NaN while unknown. A stopped turn ends here. */
function personStopPressedAtMs(meta: NonNullable<TaskChatThreadProps["linkedRuns"]>[number] | undefined): number {
  const at = (meta?.resultJson?.personStop as { requestedAt?: unknown } | undefined)?.requestedAt;
  const ms = typeof at === "string" ? toMs(at) : NaN;
  return ms > 0 ? ms : NaN;
}

function nativeReplyKey(comment: TaskChatThreadProps["comments"][number], knownIds: ReadonlySet<string>) {
  const runId = replyRunId(comment);
  const key = comment.clientRequestId;
  const prefix = `native-final:${runId}:`;
  if (!runId || !key?.startsWith(prefix)) return;
  const separator = key.lastIndexOf(":");
  if (separator < prefix.length) return;
  const suffix = key.slice(separator + 1);
  const questionIds = suffix === "opening" ? [] : suffix.split(",");
  if (!questionIds.every(id => knownIds.has(id) || /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(id))) return;
  return { runId, itemId: key.slice(prefix.length, separator), questionIds };
}

/** A run's completed final messages among these items, for matchRunAnswers. */
function runFinalOccurrences(items: readonly TaskChatItem[], entries: readonly TranscriptEntry[]): RunFinalOccurrence[] {
  return items.flatMap(item => {
    if (item.kind !== "message" || item.channel !== "final" || item.transcriptIndex == null || !item.text.trim()) return [];
    const entry = entries[item.transcriptIndex];
    if (entry?.kind !== "assistant" || entry.channel !== "final" || entry.delta) return [];
    return [{ key: item.id, sourceEventId: entry.contentVersion?.sourceEventId ?? null,
      itemId: entry.itemId ?? item.nativeItemId ?? null, text: item.text }];
  });
}

/**
 * A run's comments, except its progress notes, with the identity the server
 * recorded for each: the final events its decision or receipts name, and the
 * native items its reply key or reply receipt names.
 */
function runSavedComments(
  runId: string,
  comments: readonly TaskChatThreadProps["comments"][number][],
  resultJson: Record<string, unknown> | null | undefined,
  nativeReplyKeysByCommentId: ReadonlyMap<string, { itemId: string }>,
): RunSavedComment[] {
  const record = (value: unknown) => value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
  const result = record(resultJson);
  const receipts = record(result.continuousReplies);
  const keyPrefix = `native-final:${runId}:`;
  const progress = semanticProgressCommentIds(resultJson);
  return comments.filter(comment => !progress.has(comment.id)).map(comment => ({
    id: comment.id,
    body: comment.body,
    sourceEventIds: ["presentationDecision", "presentationSource", "stoppedFinalReceipt", "boardResponseReply"].flatMap(key => {
      const value = record(result[key]);
      return value.commentId === comment.id && typeof value.sourceEventId === "string" ? [value.sourceEventId] : [];
    }),
    itemIds: [
      // A key with its question suffix parses as a native reply key; an older unsuffixed key names the item.
      ...(nativeReplyKeysByCommentId.has(comment.id) ? [nativeReplyKeysByCommentId.get(comment.id)!.itemId]
        : comment.clientRequestId?.startsWith(keyPrefix) ? [comment.clientRequestId.slice(keyPrefix.length)] : []),
      ...Object.entries(receipts).flatMap(([itemId, receipt]) => record(receipt).commentId === comment.id ? [itemId] : []),
    ],
  }));
}

function hasConflictingStopMarkerOwner(
  comment: TaskChatThreadProps["comments"][number],
  runId: string,
  resultJson: Record<string, unknown> | null | undefined,
  parsedKey: string | undefined,
  markerItemId: string | undefined,
) {
  const keyPrefix = `native-final:${runId}:`;
  const keyedItem = parsedKey ?? (comment.clientRequestId?.startsWith(keyPrefix) ? comment.clientRequestId.slice(keyPrefix.length) : undefined);
  const different = (itemId: string) => markerItemId ? itemId !== markerItemId : !itemId.endsWith(":stopped");
  if (keyedItem && different(keyedItem)) return true;
  const replies = resultJson?.continuousReplies as Record<string, { commentId?: unknown } | null> | undefined;
  return replies != null && Object.entries(replies).some(([itemId, reply]) => reply?.commentId === comment.id && different(itemId));
}

function isRunnerResponseComment(params: {
  comment: TaskChatThreadProps["comments"][number];
  runId: string;
  runStartedAtMs: number | null;
  finalText: string | null;
  requireMatchingFinalText?: boolean;
}): boolean {
  const { comment, runId, runStartedAtMs, finalText, requireMatchingFinalText } = params;
  if (comment.deletedAt || comment.authorType === "user" || comment.origin === "fast_response") return false;
  const owner = replyRunId(comment);
  if (owner === runId && !requireMatchingFinalText) return true;
  if (!finalText || (owner && owner !== runId)) return false;
  const commentAtMs = toMs(comment.createdAt);
  if (!owner && runStartedAtMs != null && commentAtMs < runStartedAtMs - 5_000)
    return false;
  return (
    normalizedMessageText(comment.body) === normalizedMessageText(finalText)
  );
}

// PAP-462 B4: backstop for how long the just-settled run's transcript stays
// mounted when neither a settled turn nor a reply comment ever arrives to hand
// off to (e.g. a stopped run with no tool activity). Normal completions hand off
// well within this as soon as the settled turn/comment lands.
const SETTLING_TAIL_MAX_MS = 15_000;
const INITIAL_HISTORY_REVEAL_TIMEOUT_MS = 15_000;

// A timeout can release a stalled history read, but it cannot confirm the
// identity restored from disk. Keep the original deadline if verification is late.
function scheduleHistoryDeadline(client: QueryClient, expire: () => void) {
  const owner = hasUnverifiedSession(client) ? bindAccount(client) : null;
  let unsubscribe: (() => void) | undefined;
  const timer = window.setTimeout(() => {
    if (!owner || owner.isCurrentAccount()) return expire();
    if (!owner.isCurrentScope()) return;
    unsubscribe = client.getQueryCache().subscribe(event => {
      if (!owner.isCurrentScope()) return unsubscribe?.();
      if (event.type !== "updated" || event.action.type !== "success" || event.action.manual) return;
      if (!owner.isCurrentAccount()) return;
      unsubscribe?.();
      expire();
    });
  }, INITIAL_HISTORY_REVEAL_TIMEOUT_MS);
  return () => {
    window.clearTimeout(timer);
    unsubscribe?.();
  };
}

// Once saved history is ready, a run transcript may hold the first reveal only
// this long. A slow run-log read must not hide saved messages and the composer.
// Live runs then stream into the tail; settled compact runs keep a fixed
// "More run output" control instead of inserting output after the reveal.
export const INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS = 600;
const EMPTY_RUN_IDS: ReadonlySet<string> = new Set<string>();
const INITIAL_FONT_REVEAL_TIMEOUT_MS = 3000;
const EMPTY_LIVE_ISSUE_IDS: ReadonlySet<string> = new Set<string>();
const LONG_THREAD_BLOCKER_REPEAT_COUNT = 4;

export function shouldRepeatTaskChatBlockers(items: TaskChatItem[]): boolean {
  const conversationItems = items.filter(
    (item) =>
      item.kind === "brief" ||
      item.kind === "interaction" ||
      (item.kind === "message" && !item.interstitial),
  );
  return conversationItems.length >= LONG_THREAD_BLOCKER_REPEAT_COUNT;
}

function isNativePaperclipRunnerRun(
  run:
    | {
        adapterType?: string | null;
        runtimeMode?: string | null;
      }
    | null
    | undefined,
): boolean {
  return (
    run?.runtimeMode === "native" && run.adapterType === "paperclip_runner"
  );
}

function acceptedSemanticResult(
  value: unknown,
): Record<string, unknown> | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const resultJson = value as Record<string, unknown>;
  const semanticResult = resultJson.semanticResult;
  const candidates = [
    resultJson.nativeResult,
    resultJson.acceptedResult,
    semanticResult &&
    typeof semanticResult === "object" &&
    !Array.isArray(semanticResult)
      ? (semanticResult as Record<string, unknown>).result
      : null,
  ];
  for (const candidate of candidates) {
    if (!candidate || typeof candidate !== "object" || Array.isArray(candidate))
      continue;
    const result = candidate as Record<string, unknown>;
    if (result.schema !== "paperclip.run_result.v1") continue;
    return result;
  }
  return null;
}

function acceptedSemanticResultSummary(value: unknown): string | null {
  const result = acceptedSemanticResult(value);
  return typeof result?.summary === "string" && result.summary.trim()
    ? result.summary
    : null;
}

function acceptedSemanticResultDisposition(value: unknown): string | null {
  const result = acceptedSemanticResult(value);
  return typeof result?.reportedWorkDisposition === "string"
    ? result.reportedWorkDisposition
    : null;
}


function acceptedSemanticResultVerificationCaveats(value: unknown) {
  const runResult =
    value && typeof value === "object" && !Array.isArray(value)
      ? (value as Record<string, unknown>)
      : {};
  const finalizedCaveats = Array.isArray(runResult.verificationCaveats)
    ? runResult.verificationCaveats
    : [];
  if (finalizedCaveats.length > 0) {
    return finalizedCaveats.flatMap((candidate) => {
      if (
        !candidate ||
        typeof candidate !== "object" ||
        Array.isArray(candidate)
      )
        return [];
      const caveat = candidate as Record<string, unknown>;
      if (typeof caveat.commandOrCheck !== "string") return [];
      return [
        {
          commandOrCheck: caveat.commandOrCheck,
          reasonCode:
            typeof caveat.reasonCode === "string" ? caveat.reasonCode : null,
          detail: typeof caveat.detail === "string" ? caveat.detail : null,
        },
      ];
    });
  }
  const result = acceptedSemanticResult(value);
  const verification = Array.isArray(result?.verification)
    ? result.verification
    : [];
  return verification.flatMap((candidate) => {
    if (!candidate || typeof candidate !== "object" || Array.isArray(candidate))
      return [];
    const check = candidate as Record<string, unknown>;
    if (check.status !== "not_run" || typeof check.commandOrCheck !== "string")
      return [];
    return [
      {
        commandOrCheck: check.commandOrCheck,
        reasonCode:
          typeof check.reasonCode === "string" ? check.reasonCode : null,
        detail: typeof check.detail === "string" ? check.detail : null,
      },
    ];
  });
}

function resolvedWithoutUserFacingResponse(value: unknown): boolean {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const decision = (value as Record<string, unknown>).presentationDecision;
  return Boolean(
    decision &&
    typeof decision === "object" &&
    !Array.isArray(decision) &&
    (decision as Record<string, unknown>).schema ===
      "paperclip.run_presentation_decision.v1" &&
    (decision as Record<string, unknown>).chosenSource === "none",
  );
}

const NONE_WAITING: ReadonlySet<string> = new Set();
const NO_INPUT_ORDER: ReadonlyMap<string, number> = new Map();
/** From the end of a message's wait in the queue to the read that names its run. */
const LEFT_QUEUE_GRACE_MS = 8_000;
/** Of a message seen waiting: null until a render missed it in the queue, then when that was. */
const justWaited = (leftAt: number | null | undefined) => leftAt === null || (leftAt !== undefined && Date.now() - leftAt < LEFT_QUEUE_GRACE_MS);

export type TaskChatThreadProps = ComponentProps<typeof IssueChatThread> & {
  composerInactive?: boolean; // the dock is drawn but inert until the task's pause state is known
  /** Existing host controls only; explicit server remedies still own visibility. */
  refusalRemedyControls?: ExecutionRefusalRemedyControls;
  onFailureNoticeChange?: (runId: string | null) => void;
  /** The page's own task Retry for the failed run it names. The thread may draw it beside that run's saved notice. */
  taskRetryControl?: { runId: string; warning?: string; enabled: boolean; pending: boolean; onRetry: () => void; onDrawn?: (runId: string) => void } | null;
  modelRetryControl?: ChatModelRetryControl | null;
  /** Reported by the drawn control while it is on screen; the page then drops its own copy. */
  onRetryPlacementChange?: (runId: string | null) => void;
  /** A person's Stop hands back the messages the agent hadn't taken (resultJson.personStop.returned). */
  onRestoreStoppedMessages?: (commentIds: readonly string[], orderedIds: readonly string[]) => Promise<boolean>;
  onInterruptQueued?: (runId: string | null, expected?: QueuedInterruptWitness) => Promise<IssueQueuedCommentQueue | void>;
  /** Placement belongs to the page; hidden queue entries still drive delivery. */
  sentCommentIds?: ReadonlySet<string>;
  chatSteeringDisposition?: IssueQueuedCommentQueue["steeringDisposition"];
  chatSendWouldSteer?: boolean;
  /** The server's queue already holds this chat's messages (a pending wake, an admission wait or a message hold). */
  chatDeliveryHeld?: boolean;
  hiddenThreadCommentIds?: ReadonlySet<string>;
  hiddenQueuedCommentIds?: ReadonlySet<string>;
  /** Fork: a chat's saved messages that still wait for delivery; they stand in the log, not in the tray. */
  waitingInLogCommentIds?: ReadonlySet<string>;
  /** Fork: the server's own order of what it still holds, also of what this page no longer shows as queued. */
  serverQueueOrder?: readonly string[];
  /** Local send identities of queue discards confirmed by the server. */
  discardedQueuedRequestIds?: ReadonlySet<string>;
  onStopDeferredRun?: (runId: string) => Promise<void>;
  onRetainedSubmissionChange?: (requestId: string | null) => void;
  onRestoreReady?: () => void;
  conversationMode?: boolean;
  /** Whose chat this is: that person's messages look the same to everyone who opens it. */
  chatOwnerUserId?: string | null;
  secondaryQueriesReady?: boolean;
  creationActivity?: ActivityEvent[];
  createdTasks?: Issue[];
  compactHistory?: boolean;
  earlierNativeFailedRunId?: string;
  scrollingHistory?: ScrollingHistory;
  historyControl?: ReactNode;
  onExpandHistory?: () => void;
  initialHistoryPending?: boolean;
  preferImmediateReveal?: boolean;
  initialHistoryError?: boolean;
  onRetryInitialHistory?: () => void;
  onOpenSkill?: (skillId: string, name: string) => void;
  onDismissInteraction?: (interaction: IssueThreadInteraction) => Promise<void>;
};

type PendingComposerInput =
  | {
      key: string;
      kind: "runtime";
      item: TaskChatRuntimeRequestItem;
      label: string;
    }
  | {
      key: string;
      kind: "durable";
      interaction: TaskChatInteractionItem["interaction"];
      label: string;
    };

// A later message can steer the conversation without answering the agent's question.
function openRunQuestion(card: IssueThreadInteraction) {
  return card.kind === "ask_user_questions" && card.status === "pending" && Boolean(card.sourceRunId) &&
    !card.dismissedAt && !card.addresseeAgentId;
}

function durableInputLabel(
  interaction: TaskChatInteractionItem["interaction"],
): string {
  if (interaction.kind === "ask_user_questions")
    return interaction.title ?? "Questions";
  if (interaction.kind === "suggest_tasks")
    return interaction.title ?? "Suggested tasks";
  if (interaction.kind === "request_checkbox_confirmation")
    return interaction.title ?? "Choose options";
  if (interaction.kind === "request_item_verdicts")
    return interaction.title ?? "Review items";
  if (interaction.kind === "request_decision_view")
    return interaction.title ?? "Interactive review";
  if (interaction.kind === "connection_intent")
    return interaction.title ?? "Connect service";
  if (interaction.kind === "suggest_routine")
    return interaction.title ?? "Routine offer";
  if (interaction.kind === "propose_responsibility_bar")
    return interaction.title ?? "Proposed bar";
  if (interaction.kind === "propose_automation")
    return interaction.title ?? "Proposed automation";
  if (interaction.kind === "propose_dashboard_changes")
    return interaction.title ?? "Proposed dashboard changes";
  if (
    interaction.payload.target?.type === "issue_document" &&
    interaction.payload.target.key === "plan"
  ) {
    return interaction.title ?? "Review plan";
  }
  if (interaction.payload.toolAction)
    return interaction.title ?? "Approve tool action";
  if (interaction.payload.secretProposal)
    return interaction.title ?? "Review secret proposal";
  return interaction.title ?? "Confirmation";
}

function truncatePreviewSnippet(value: string): string {
  return value.length > 44 ? `${value.slice(0, 43).trimEnd()}…` : value;
}

export function extractToolActionPreviewSnippets(
  previewMarkdown: string,
  toolDisplayName: string,
): { meta: string | null; body: string | null } {
  const paragraphs = previewMarkdown
    .split(/\n\s*\n/)
    .map((part) => part.trim())
    .filter(Boolean);
  if (paragraphs.length === 0) return { meta: null, body: null };
  const first = paragraphs[0]!;
  const metaIndex = first.indexOf(" · ");
  const metaRaw =
    metaIndex >= 0
      ? markdownToPlainText(first.slice(metaIndex + 3)).replace(/\s+/g, " ").trim()
      : "";
  const meta = metaRaw ? truncatePreviewSnippet(metaRaw) : null;

  const bodyParts = paragraphs
    .slice(1)
    .filter((part) => !/^\*\*[^*\n]+:\*\*$/.test(part));
  if (bodyParts.length > 0) {
    const bodyRaw = markdownToPlainText(bodyParts.join(" ")).replace(/\s+/g, " ").trim();
    if (bodyRaw) return { meta, body: truncatePreviewSnippet(bodyRaw) };
  }

  if (!meta) {
    const firstPlain = markdownToPlainText(first).replace(/\s+/g, " ").trim();
    const normalizedName = toolDisplayName.trim();
    if (
      firstPlain &&
      firstPlain !== normalizedName &&
      firstPlain !== `${normalizedName}. This can permanently change or remove data.`
    ) {
      return { meta: null, body: truncatePreviewSnippet(firstPlain) };
    }
  }
  return { meta, body: null };
}

export function extractToolActionPreviewSnippet(previewMarkdown: string, toolDisplayName: string): string | null {
  const { meta, body } = extractToolActionPreviewSnippets(previewMarkdown, toolDisplayName);
  return meta ?? body;
}

export interface DisambiguatedQueueCandidate {
  id: string;
  baseLabel: string;
  active: boolean;
  toolAction?: {
    previewMarkdown: string;
    toolDisplayName: string;
  } | null;
}

export function disambiguateToolActionQueueItems(
  entries: readonly DisambiguatedQueueCandidate[],
): TaskChatComposerPendingItem[] {
  const baseCounts = new Map<string, number>();
  for (const entry of entries) {
    baseCounts.set(entry.baseLabel, (baseCounts.get(entry.baseLabel) ?? 0) + 1);
  }

  const extracted = entries.map((entry) => {
    if ((baseCounts.get(entry.baseLabel) ?? 0) <= 1 || !entry.toolAction) {
      return { snippets: null, primary: null as string | null };
    }
    const snippets = extractToolActionPreviewSnippets(
      entry.toolAction.previewMarkdown,
      entry.toolAction.toolDisplayName,
    );
    return { snippets, primary: snippets.meta ?? snippets.body };
  });

  const primaryCounts = new Map<string, number>();
  entries.forEach((entry, index) => {
    const primary = extracted[index]!.primary;
    if (!primary) return;
    const key = `${entry.baseLabel}\0${primary}`;
    primaryCounts.set(key, (primaryCounts.get(key) ?? 0) + 1);
  });

  return entries.map((entry, index) => {
    const { snippets, primary } = extracted[index]!;
    if (!primary) {
      return { id: entry.id, label: entry.baseLabel, active: entry.active };
    }
    const key = `${entry.baseLabel}\0${primary}`;
    const collidesOnPrimary = (primaryCounts.get(key) ?? 0) > 1;
    const detail =
      collidesOnPrimary && snippets?.body && snippets.body !== primary
        ? snippets.body
        : primary;
    return {
      id: entry.id,
      label: entry.baseLabel,
      ...(detail ? { detail } : {}),
      active: entry.active,
    };
  });
}

function pendingQueueItemBaseLabel(input: PendingComposerInput): string {
  if (
    input.kind === "durable" &&
    input.interaction.kind === "request_confirmation" &&
    input.interaction.payload.toolAction
  ) {
    const { appDisplayName, toolDisplayName } = input.interaction.payload.toolAction;
    const customTitle =
      input.interaction.title && input.interaction.title !== "Approve tool action"
        ? input.interaction.title
        : null;
    if (customTitle) return customTitle;
    if (appDisplayName && toolDisplayName) return `${appDisplayName} · ${toolDisplayName}`;
    return toolDisplayName || appDisplayName || "Approve tool action";
  }
  return input.label;
}

function buildPendingQueueItems(
  inputs: readonly PendingComposerInput[],
  activeKey: string,
): TaskChatComposerPendingItem[] {
  return disambiguateToolActionQueueItems(
    inputs.map((input) => ({
      id: input.key,
      baseLabel: pendingQueueItemBaseLabel(input),
      active: input.key === activeKey,
      toolAction:
        input.kind === "durable" &&
        input.interaction.kind === "request_confirmation" &&
        input.interaction.payload.toolAction
          ? input.interaction.payload.toolAction
          : null,
    })),
  );
}

/**
 * Chat-style task thread — the default task detail experience.
 *
 * Renders the Claude-Code-style thread for the live task. It shares
 * IssueChatThread's exact prop type — so the IssueDetail seam ternary
 * (`classic ? IssueChatThread : TaskChatThread`, flag:
 * `enableClassicTaskInterface`) type-checks with no casts.
 *
 * Two data sources feed the render layer, both reused from the existing thread:
 *   - the comment stream (incl. optimistic echoes) → author-typed bubbles, and
 *   - the live run transcript (useLiveRunTranscripts, the same poll+websocket
 *     source the current thread uses) → clean TaskChatLiveTail rows (tool cards,
 *     diffs, streamed reply markdown) while in flight, via the same
 *     transcriptToTaskChatItems converter the settled turns use (PAP-463).
 *
 * Once a run terminates, its settled turn anchors after the run's
 * last comment (comment.runId linkage) and — when it directly follows that
 * reply bubble — attaches to it: the "✓ Worked · …" summary renders appended
 * to the bubble's always-visible timestamp line (round 9), still expandable
 * to the tool history. Turns without a reply bubble keep the standalone
 * folded row. flag-OFF remains byte-for-byte IssueChatThread.
 */
// Server holds that settle by themselves after a Stop: run-control's execution_recovery and
// explicit-native-continuation's blocked() waits whose words say the message starts automatically
// or Paperclip is finishing / verifying on its own (not the ones that need the person).
const HELD_BY_RECOVERY_REASONS = new Set([
  "execution_recovery", "controller_settling", "execution_settling", "process_running", "process_identity_missing",
  "cleanup_pending", "local_cleanup", "remote_cleanup", "finalizing_saved_result", "execution_owner_active",
  "crash_continuation_pending", // Fork: the server goes on by itself after a crash (crash-start-owed.fork.ts).
]);

// The projection rebuilds plain presentation data when any transcript changes.
// Keep an unchanged run's element tree (and its local expansion state) intact;
// placement subscribers still update at that run's own ACK/answer boundaries.
function sameProjection(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (!a || !b || typeof a !== "object" || typeof b !== "object") return false;
  if (a instanceof Date || b instanceof Date) return a instanceof Date && b instanceof Date && a.getTime() === b.getTime();
  if (Array.isArray(a) !== Array.isArray(b)) return false;
  const left = a as Record<string, unknown>;
  const right = b as Record<string, unknown>;
  const keys = Object.keys(left);
  return keys.length === Object.keys(right).length && keys.every(key =>
    Object.prototype.hasOwnProperty.call(right, key) && sameProjection(left[key], right[key]));
}

const TaskChatRunnerSegment = memo(function TaskChatRunnerSegment({ presentation, agentName, agentIcon, agent, personStopped, footerNotice, footerRetry, stopReturnNotice, onRuntimeRequestDecision }: {
  presentation: Omit<ComponentProps<typeof TaskChatRunnerTurn>, "header" | "onRuntimeRequestDecision">;
  agentName: ComponentProps<typeof TaskChatRunnerTurn>["agentName"];
  agentIcon: ComponentProps<typeof TaskChatRunnerTurn>["agentIcon"];
  agent: ComponentProps<typeof TaskChatRunnerTurn>["agent"];
  personStopped: boolean;
  footerNotice?: ComponentProps<typeof TaskChatRunnerTurn>["footerNotice"];
  footerRetry?: ReactNode;
  stopReturnNotice?: string | null;
  onRuntimeRequestDecision: ComponentProps<typeof TaskChatRunnerTurn>["onRuntimeRequestDecision"];
}) {
  const headerName = presentation.fastReplyText ? null : agentName;
  const hasContent = taskChatRunHasContent(paperclipRunnerTimelineItems(presentation.items)) || Boolean(presentation.finalResponse?.text.trim()) ||
    Boolean(presentation.workHistory?.label);
  return <TaskChatShimmerScope runId={presentation.runId} items={presentation.items}>
    {presentation.items.length > 0 || !presentation.preparationLabel
      ? <TaskChatRunnerTurn {...presentation} showHeader={false} agentName={agentName} agentIcon={agentIcon} agent={agent}
          header={<TaskChatRunnerHeader hasContent={hasContent} {...presentation} agentName={headerName} agentIcon={agentIcon} agent={agent} personStopped={personStopped} />}
          personStopped={personStopped} footerNotice={footerNotice} footerRetry={footerRetry} stopReturnNotice={stopReturnNotice}
          onRuntimeRequestDecision={onRuntimeRequestDecision} />
      : <TaskChatRunnerHeader hasContent={hasContent} {...presentation} agentName={headerName} agentIcon={agentIcon} agent={agent} personStopped={personStopped} />}
  </TaskChatShimmerScope>;
}, (previous, next) => previous.agentName === next.agentName && previous.agentIcon === next.agentIcon &&
  previous.personStopped === next.personStopped && previous.footerNotice === next.footerNotice && previous.footerRetry === next.footerRetry &&
  previous.stopReturnNotice === next.stopReturnNotice &&
  previous.onRuntimeRequestDecision === next.onRuntimeRequestDecision &&
  sameProjection(previous.agent, next.agent) && sameProjection(previous.presentation, next.presentation));

// One bounded, in-memory preference list per app instance, independent of thread remounts.
const FULL_TOOL_CHATS = ["agent-chat-full-tool-chats"] as const;

const TaskRetryRevealContext = createContext(false);

/** The page's task Retry drawn in the thread. It tells the page it is on screen only once the history is revealed. */
function TaskRetryInlineControl({ control, onPlacement }: {
  control: NonNullable<TaskChatThreadProps["taskRetryControl"]>; onPlacement?: (runId: string | null) => void;
}) {
  const revealed = useContext(TaskRetryRevealContext);
  useRetryDrawn(revealed ? control.runId : null, control.onDrawn);
  useLayoutEffect(() => {
    if (!revealed) return;
    onPlacement?.(control.runId);
    return () => onPlacement?.(null);
  }, [revealed, control.runId, onPlacement]);
  return <>
    {control.warning && !control.pending && <span className="block text-sm" data-testid="retry-conversation">{control.warning}</span>}
    <Button type="button" variant="outline" size="xs" disabled={!control.enabled} onClick={control.onRetry}>
      {control.pending ? "Retrying…" : "Retry"}</Button>
  </>;
}

export function TaskChatThread(props: TaskChatThreadProps) {
  const coordinatorEnabled = useCoordinatorPresentation();
  const { status: connectionStatus, recoveredAt } = useConnectivity();
  const historyRecoveryGrace = recoveredAt !== null && Date.now() - recoveredAt < 10_000;
  useSecondTick(connectionStatus === "online" && historyRecoveryGrace);
  const { enabled: streamlinedPreference } = useStreamlinedUiEnabled();
  const streamlinedUiEnabled = coordinatorEnabled || streamlinedPreference;
  const {
    initialHistoryPending = false,
    preferImmediateReveal = false,
    initialHistoryError = false,
    onRetryInitialHistory,
    comments: suppliedComments,
    interactions: storedInteractions,
    documents = EMPTY_DOCUMENTS,
    workProducts = EMPTY_WORK_PRODUCTS,
    attachments = EMPTY_ATTACHMENTS,
    timelineEvents,
    issueId = null,
    agentMap: suppliedAgentMap,
    userLabelMap,
    userProfileMap,
    currentUserId,
    onAdd,
    onCancelRun,
    stopPending,
    stopScope,
    issueWorkMode = "standard",
    onWorkModeChange,
    composerRef,
    composerAccessory,
    footer,
    showComposer = true,
    composerPause,
    composerDisabledReason,
    emptyMessage = "No messages yet.",
    companyId,
    linkedRuns,
    liveRuns,
    activeRun,
    onAttachImage,
    imageUploadHandler: suppliedImageUploadHandler,
    mentions: suppliedMentions,
    enableReassign,
    conversationMode,
    canReadConversationDetails = true,
    reassignOptions,
    currentAssigneeValue,
    suggestedAssigneeValue,
    assigneeAdapterOverrides,
    issueStatus,
    issueAssigneeAgentId = null,
    onAcceptInteraction: suppliedOnAcceptInteraction,
    onRejectInteraction: suppliedOnRejectInteraction,
    onSubmitInteractionAnswers: suppliedOnSubmitInteractionAnswers,
    onCancelInteraction: suppliedOnCancelInteraction,
    onSkipInteraction,
    onSubmitInteractionVerdicts: suppliedOnSubmitInteractionVerdicts,
    onSubmitInteractionDecision: suppliedOnSubmitInteractionDecision,
    externalReferences,
    threadHeader,
    pinnedThreadHeader,
    browsers = EMPTY_BROWSERS,
    onOpenBrowser: suppliedOnOpenBrowser,
    hasOlderComments = false,
    issueBrief,
    feedbackVotes,
    feedbackDataSharingPreference = "prompt",
    feedbackTermsUrl = null,
    onVote: suppliedOnVote,
    draftKey,
    onInterruptQueued: suppliedOnInterruptQueued,
    onCancelQueued,
    interruptingQueuedRunId,
    onTryAgainNoLiveExecutionPath,
    tryAgainNoLiveExecutionPathPending = false,
    onRetryFailedRun,
    retryFailedRunId = null,
    queuedCommentQueue,
    sentCommentIds,
    hiddenThreadCommentIds,
    hiddenQueuedCommentIds,
    waitingInLogCommentIds: currentWaitingInLogCommentIds,
    serverQueueOrder,
    onRetainedSubmissionChange,
    onRestoreReady,
    onEditQueuedComment,
    onReorderQueuedComments,
    onSteerQueuedComment,
    queuedMessageAutoSteerDelayMs = QUEUED_MESSAGE_AUTO_STEER_DELAY_MS,
    onDiscardQueuedComment,
    blockedBy = EMPTY_BLOCKED_BY,
    blockerAttention,
    liveIssueIds,
    onResumeAssignee,
    resumeAssigneePending = false,
    assigneePaused,
    waitingReasons,
    onOpenSkill,
    onRestoreStoppedMessages,
  } = props;
  // Action handlers keep one identity across live updates, so the chat rows that take them draw again only when their own data changes.
  const onAcceptInteraction = useLatestHandler(suppliedOnAcceptInteraction);
  const onRejectInteraction = useLatestHandler(suppliedOnRejectInteraction);
  const onSubmitInteractionAnswers = useLatestHandler(suppliedOnSubmitInteractionAnswers);
  const onCancelInteraction = useLatestHandler(suppliedOnCancelInteraction);
  const onSubmitInteractionVerdicts = useLatestHandler(suppliedOnSubmitInteractionVerdicts);
  const onSubmitInteractionDecision = useLatestHandler(suppliedOnSubmitInteractionDecision);
  const imageUploadHandler = useLatestHandler(suppliedImageUploadHandler);
  const onVote = useLatestHandler(suppliedOnVote);
  const onInterruptQueued = useLatestHandler(suppliedOnInterruptQueued);
  const onOpenBrowser = useLatestHandler(suppliedOnOpenBrowser);
  const onStopRun = useLatestHandler(props.onStopRun);
  // A live event can rebuild these with the same entries.
  const agentMap = useShared(suppliedAgentMap);
  const mentions = useShared(suppliedMentions);
  const company = useOptionalCompany()?.companies.find(item => item.id === companyId);
  const companyPrefix = company?.issuePrefix ?? null;
  const companyState = company?.status === "active" ? "active"
    : company?.status === "paused" && company.pauseReason === "emergency_stop" ? "stopped" : undefined;
  const queryClient = useQueryClient();
  const { userId: reasoningViewerId } = useResolvedViewerId();
  // The draft key is stable even before the chat has its backing issue.
  const chatKey = conversationMode ? draftKey ?? issueId : null;
  const toolDisplayKey = chatKey == null ? null : JSON.stringify([currentUserId ?? null, companyId, chatKey]);
  const { data: fullToolDisplay = false } = useQuery<string[], Error, boolean>({
    queryKey: FULL_TOOL_CHATS,
    queryFn: skipToken,
    gcTime: Infinity,
    select: keys => toolDisplayKey !== null && keys.includes(toolDisplayKey),
  });
  const toolDisplay = useMemo(() => toolDisplayKey === null ? null : {
    full: fullToolDisplay,
    setFull: (full: boolean) => queryClient.setQueryData<string[]>(FULL_TOOL_CHATS, (old = []) => {
      const otherChats = old.filter(key => key !== toolDisplayKey);
      return full ? [...otherChats, toolDisplayKey].slice(-128) : otherChats;
    }),
  }, [toolDisplayKey, fullToolDisplay, queryClient]);
  // A reply's question can be on an unfetched history page. Fetch that exact
  // row, without gating the whole transcript on its availability. Admission,
  // ACK and save time are not a substitute for the question's send time.
  const replyQuestions = useMemo(() => {
    const knownIds = new Set(suppliedComments.map(comment => comment.id));
    const interactionIds = new Set(storedInteractions?.map(interaction => interaction.id));
    const ids = new Set<string>();
    for (const run of linkedRuns ?? []) {
      for (const id of run.firstTurnCommentIds ?? []) ids.add(id);
      for (const id of Object.keys(run.resultJson?.queuedSteeringAcknowledgements ?? {})) ids.add(id);
      const replies = run.resultJson?.continuousReplies;
      if (!replies || typeof replies !== "object" || Array.isArray(replies)) continue;
      for (const value of Object.values(replies)) {
        const reply = value as { commentId?: unknown; questionCommentIds?: unknown } | null;
        if (typeof reply?.commentId !== "string" || !Array.isArray(reply.questionCommentIds)) continue;
        const questions = reply.questionCommentIds.filter((id): id is string => typeof id === "string");
        for (const id of questions) ids.add(id);
      }
    }
    for (const comment of suppliedComments) {
      const key = nativeReplyKey(comment, knownIds);
      if (!key) continue;
      for (const id of key.questionIds) ids.add(id);
    }
    // Interaction-delivery IDs are not comments and have no comment endpoint.
    const missing = [...ids].filter(id => !knownIds.has(id) && !interactionIds.has(id) && /^[0-9a-f-]{36}$/i.test(id)).sort();
    return { missing, interactionIds };
  }, [suppliedComments, linkedRuns, storedInteractions]);
  const questionReads = useQueries({ queries: replyQuestions.missing.map(id => ({
    queryKey: ["issues", issueId, "reply-question", id],
    queryFn: ({ signal }: { signal: AbortSignal }) => readTranscriptRequest(async signal => {
      try {
        const comment = await issuesApi.getComment(issueId!, id, { signal });
        if (comment.issueId !== issueId) return null;
        if (comment.id !== id) throw new Error("Reply question could not be loaded.");
        return comment;
      } catch (error) {
        // Stale or invalid attribution is not a failure to load this task's history.
        if (error instanceof ApiError && (error.status === 404 || error.status === 410)) return null;
        throw error;
      }
    }, signal),
    enabled: Boolean(issueId), staleTime: Infinity, retry: retryTransientOnly(0),
  })) });
  const joinedQuestions = questionReads.map(read => read.data).filter((comment): comment is NonNullable<typeof comment> =>
    Boolean(comment && comment.issueId === issueId));
  const joinedQuestionKey = joinedQuestions.map(comment => `${comment.id}:${comment.updatedAt}`).join(",");
  // Query observers produce a fresh array; only changed server rows invalidate projection.
  const comments = useSharedRows(useMemo<TaskChatThreadProps["comments"]>(() => [...suppliedComments, ...joinedQuestions]
    .sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt) || a.id.localeCompare(b.id)),
  // eslint-disable-next-line react-hooks/exhaustive-deps
  [suppliedComments, joinedQuestionKey]), comment => comment.id);
  const commentsById = useSameEntries(useMemo(() => new Map(comments.map(comment => [comment.id, comment])), [comments]));
  const {
    data: planDocument,
    isLoading: planLoading,
    isError: planError,
    refetch: retryPlan,
  } = useIssuePlanDocument(issueId);
  const interactions = useMemo(() => storedInteractions?.filter(
    interaction => !isOutdatedPlanConfirmation(interaction, planDocument),
  ), [storedInteractions, planDocument]);
  const confirmedStoppedRunIds = useMemo(() => new Set((linkedRuns ?? []).filter((run) =>
    companyId && (run.runtimeMode === "legacy" || run.runtimeMode === "native") && isRunStopConfirmed({
      id: run.runId, companyId, status: run.status, runtimeMode: run.runtimeMode, resultJson: run.resultJson ?? null,
    }),
  ).map((run) => run.runId)), [companyId, linkedRuns]);
  const retryRefusedRunIds = useSameEntries(useMemo(() => {
    const ids = new Set((linkedRuns ?? []).filter(run => isExecutionRetryRefused(null, run.errorCode, run.resultJson)).map(run => run.runId));
    if (props.interruption?.observedRunId && isExecutionRetryRefused(props.interruption)) ids.add(props.interruption.observedRunId);
    return ids;
  }, [linkedRuns, props.interruption]));
  const newestLinkedRun = linkedRuns?.reduce<(typeof linkedRuns)[number] | undefined>((latest, run) =>
    !latest || toMs(run.createdAt) > toMs(latest.createdAt) ? run : latest, undefined);
  const retryAllowed = !isExecutionRetryRefused(props.interruption) &&
    !retryRefusedRunIds.has(props.interruption?.observedRunId ?? newestLinkedRun?.runId ?? "");
  const builtRetryFailedRunHandler =
    isTerminalIssueStatus(issueStatus) ||
    (interactions?.some((interaction) => interaction.status === "pending") &&
      !(newestLinkedRun?.runtimeMode === "native" && ["failed", "timed_out"].includes(newestLinkedRun.status))) ||
    requiresExecutionReconciliation(props.recoveryAction?.cause) ||
    props.scheduledRetry ||
    linkedRuns?.some((run) => {
      // A terminal diagnostic is not a live executor. Honor the current
      // interruption's explicit Retry permission, never an unresolved hold.
      if (run.runtimeMode === "native" && ["failed", "timed_out", "interrupted"].includes(run.status) &&
        run.execution?.phase === "recovery_needed" && !requiresExecutionReconciliation(run.execution.cause) &&
        !requiresExecutionReconciliation(run.errorCode) && props.interruption?.state === "failed" &&
        props.interruption.canRetry && props.interruption.observedRunId === run.runId &&
        isConversationRecovery(props.interruption, run.status)) return false;
      // The server accepts explicit new attempts for these stopped legacy
      // conversations. It still proves process/lease termination and ownership;
      // offering Retry does not certify prior action outcomes or resume them.
      // Keep this set aligned with conversation-continuation.ts on the server.
      if (
        run.runtimeMode === "legacy" &&
        (run.status === "failed" || run.status === "timed_out") &&
        run.execution?.phase === "recovery_needed" &&
        run.execution.cause === "legacy_execution_requires_reconciliation" &&
        [
          "claude_local", "codex_local", "cursor", "gemini_local", "opencode_local",
          "pi_local", "grok_local", "kimi_local", "hermes_local",
        ].includes(run.adapterType ?? "")
      ) return false;
      return [
        "working",
        "waiting_for_provider",
        "retry_scheduled",
        "reconnecting",
        "finishing",
        "queued",
        "recovery_needed",
      ].includes(run.execution?.phase ?? "");
    })
      ? undefined
      : onRetryFailedRun && ((runId: string) => retryRefusedRunIds.has(runId) ? Promise.resolve() : onRetryFailedRun(runId));
  const retryFailedRunHandler = useLatestHandler(builtRetryFailedRunHandler);
  const canRetryFailedRun = Boolean(retryFailedRunHandler);
  const ownerOnlyReadsEnabled = conversationMode === true && canReadConversationDetails;
  const decisionReceipts = useCoordinatorChatDecisionReceipts(issueId, ownerOnlyReadsEnabled);
  const pendingQuestions = useCoordinatorChatPendingQuestions(issueId, ownerOnlyReadsEnabled);
  const taskHandoffs = useCoordinatorChatTaskHandoffs(issueId, ownerOnlyReadsEnabled);
  const scrollingHistory: ScrollingHistory | undefined = props.scrollingHistory ? {
    hasMore: props.scrollingHistory.hasMore || !!decisionReceipts.hasNextPage || !!taskHandoffs.hasNextPage,
    loading: props.scrollingHistory.loading || decisionReceipts.isFetchingNextPage || taskHandoffs.isFetchingNextPage,
    error: props.scrollingHistory.error,
    load: () => Promise.all([
      props.scrollingHistory?.hasMore ? props.scrollingHistory.load() : undefined,
      decisionReceipts.status !== "error" && decisionReceipts.hasNextPage ? decisionReceipts.fetchNextPage() : undefined,
      taskHandoffs.status !== "error" && taskHandoffs.hasNextPage ? taskHandoffs.fetchNextPage() : undefined,
    ]),
  } : undefined;
  const conversationWindowStart = props.scrollingHistory?.hasMore && comments.length
    ? Math.min(...comments.map(comment => toMs(comment.createdAt))) : -Infinity;
  const liveHandoffIds = useLiveChatHandoffIds(`${currentUserId}:${issueId}`, taskHandoffs.handoffs, taskHandoffs.isSuccess);
  const createdProjectItems = useProjectCreatedItems(props.creationActivity ?? [], companyId);
  const createdSkillItems = useMemo(() => skillCreatedItems(props.creationActivity ?? []), [props.creationActivity]);
  const recordActivityItems = useRecordActivityItems(props.creationActivity ?? [], companyId);
  const routineEditItems = useRoutineEditItems(props.creationActivity ?? [], companyId);
  const createdTaskItems = useMemo(() => {
    const representedTaskIds = new Set(taskHandoffs.handoffs.map((handoff) => handoff.issueId));
    for (const interaction of interactions ?? []) {
      if (interaction.kind !== "suggest_tasks" || interaction.status !== "accepted" || isSuppressedThreadInteraction(interaction)) continue;
      for (const task of interaction.result?.createdTasks ?? []) representedTaskIds.add(task.issueId);
    }
    return taskCreatedItems(props.createdTasks ?? [], issueId, companyId, representedTaskIds);
  }, [props.createdTasks, issueId, companyId, taskHandoffs.handoffs, interactions]);
  const [pendingComposerAssignee, setPendingComposerAssignee] = useState<
    string | null
  >(null);
  const composerSuggestedAssignee = currentUserId && currentAssigneeValue === `user:${currentUserId}`
    ? suggestedAssigneeValue
    : undefined;
  const effectiveComposerAssignee = pendingComposerAssignee ?? composerSuggestedAssignee;
  const effectiveGoalAgentId = effectiveComposerAssignee === undefined
    ? issueAssigneeAgentId
    : effectiveComposerAssignee.startsWith("agent:")
      ? effectiveComposerAssignee.slice("agent:".length) || null
      : null;
  const effectiveGoalAgent = effectiveGoalAgentId ? agentMap?.get(effectiveGoalAgentId) ?? null : null;
  const runnerGoal = useRunnerGoalControl(
    issueId,
    effectiveGoalAgentId,
    effectiveGoalAgent,
    companyId,
    props.secondaryQueriesReady ?? true,
  );

  useEffect(() => {
    setPendingComposerAssignee(null);
  }, [currentAssigneeValue, issueId]);

  const reassignForRunnerGoal = useCallback(
    async (reassignment: {
      assigneeAgentId: string | null;
      assigneeUserId: string | null;
    }) => {
      if (!issueId)
        throw new Error("The task is not available for reassignment.");
      await issuesApi.update(issueId, {
        ...reassignment,
        deferWakeForGoal: true,
      });
      await queryClient.invalidateQueries({
        queryKey: queryKeys.issues.detail(issueId),
      });
    },
    [issueId, queryClient],
  );

  const attemptedAutoSteer = useRef(new Set<string>());
  const autoSteerChoices = localAutoSteerChoices(queryClient);
  // The wake records why it was saved, not whether the company is still stopped.
  // Keep custody and controls unchanged until the queue itself advances.
  const queuedMessageQueue = useMemo(() => {
    if (companyState !== "active" || queuedCommentQueue?.executionWait?.reason !== "company.inactive") return queuedCommentQueue;
    return {
      ...queuedCommentQueue,
      executionWait: { ...queuedCommentQueue.executionWait, message: "Message saved. Your agent will pick it up." },
    };
  }, [companyState, queuedCommentQueue]);
  // Ordinary chat delivery belongs to the server; only the sending tab runs the opt-in timer.
  const browserSteerDelayMs = conversationMode && !queuedMessageAutoSteerDelayMs ? null : queuedMessageAutoSteerDelayMs;
  const locallySubmittedCommentIds = useLocalCommentSendIds(companyId, issueId, browserSteerDelayMs == null ? null : queuedMessageQueue);
  const hasBacklog = Boolean(queuedMessageQueue?.entries.length || queuedMessageQueue?.pendingQueue?.entries.length);
  // Something already holds this chat's messages from the live reply: a pending wake (the queue exists), a wait on
  // admission, or a message's own hold. Then a Steer would become next-run delivery, so it is not offered.
  const chatDeliveryHeld = Boolean(props.chatDeliveryHeld || queuedMessageQueue?.queueId || queuedMessageQueue?.executionWait ||
    queuedMessageQueue?.pendingQueue?.executionWait ||
    [...(queuedMessageQueue?.entries ?? []), ...(queuedMessageQueue?.pendingQueue?.entries ?? [])].some(entry => entry.automaticHold));
  const resubmittedCommentIds = useMemo(() => {
    const ids = new Set<string>();
    if (!conversationMode || !currentUserId) return ids;
    for (const comment of comments) {
      if (comment.companyId !== companyId || comment.issueId !== issueId || comment.authorType !== "user" ||
        comment.authorUserId !== currentUserId || !comment.clientRequestId || comment.id.startsWith("optimistic-")) continue;
      for (const id of comment.metadata?.resubmittedCommentIds ?? []) ids.add(id);
    }
    for (const event of props.creationActivity ?? []) {
      if (event.companyId !== companyId || event.entityType !== "issue" || event.entityId !== issueId ||
        event.actorType !== "user" || event.actorId !== currentUserId || event.action !== "issue.comment_added") continue;
      const resent = event.details?.resubmittedCommentIds;
      if (Array.isArray(resent)) for (const id of resent) if (typeof id === "string") ids.add(id);
    }
    return ids;
  }, [conversationMode, currentUserId, companyId, issueId, comments, props.creationActivity]);
  const returnedCommentIds = useMemo(() => new Set((linkedRuns ?? []).flatMap(run => {
    const stop = run.resultJson?.personStop as { returned?: unknown } | undefined;
    return Array.isArray(stop?.returned) ? stop.returned.filter((id): id is string => typeof id === "string") : [];
  })), [linkedRuns]);
  const emptyQueuedCommentQueue = useMemo<IssueQueuedCommentQueue>(
    () => ({
      issueId: issueId ?? "",
      queueId: null,
      state: null,
      targetRunId: null,
      revision: "empty",
      protocol: "paperclip_runner_v1",
      steeringDisposition: "temporarily_unavailable",
      entries: [],
    }),
    [issueId],
  );
  const queuedCommentIds = useMemo(
    () =>
      new Set(
        [...(queuedMessageQueue?.entries ?? []), ...(queuedMessageQueue?.pendingQueue?.entries ?? [])]
          .filter(entry => !sentCommentIds?.has(entry.comment.id) && !hiddenQueuedCommentIds?.has(entry.comment.id))
          .map((entry) => entry.comment.id),
      ),
    [queuedMessageQueue, sentCommentIds, hiddenQueuedCommentIds],
  );
  const { edit, begin: startEdit, change: changeQueuedEdit, settle: settleQueuedEdit } =
    useQueuedEditDraft(currentUserId, companyId, issueId);
  // An empty display queue during a cold return is not a delivery receipt.
  const queuedEdit = edit && serverQueueOrder && !serverQueueOrder.includes(edit.commentId)
    ? { ...edit, stale: true } : edit;

  const beginQueuedEdit = useCallback(
    (commentId: string) => {
      const entry = queuedMessageQueue?.entries.find(
        (candidate) => candidate.comment.id === commentId,
      );
      if (!entry?.canEdit || !queuedMessageQueue || edit?.commentId === commentId) return;
      startEdit({ commentId, body: entry.comment.body, revision: queuedMessageQueue.revision });
    },
    [queuedMessageQueue, startEdit, edit?.commentId],
  );

  const saveQueuedEdit = useCallback(
    async (commentId: string, body: string) => {
      if (!queuedEdit || queuedEdit.commentId !== commentId) {
        throw new Error("This queued message is no longer editable.");
      }
      if (queuedEdit.stale) {
        await onAdd(body);
        return;
      }
      if (!onEditQueuedComment)
        throw new Error("This queued message is no longer editable.");
      try {
        await onEditQueuedComment(commentId, body, queuedEdit.revision);
      } catch (error) {
        const payload =
          typeof error === "object" && error !== null
            ? (error as { status?: unknown; body?: unknown; message?: unknown })
            : null;
        const responseBody =
          typeof payload?.body === "object" && payload.body !== null
            ? (payload.body as { code?: unknown; details?: unknown })
            : null;
        const details =
          typeof responseBody?.details === "object" &&
          responseBody.details !== null
            ? (responseBody.details as { code?: unknown })
            : null;
        const code =
          typeof details?.code === "string"
            ? details.code
            : typeof responseBody?.code === "string"
              ? responseBody.code
              : null;
        const stale =
          payload?.status === 409 &&
          (code === "queued_comment_stale_target" ||
            code === "queued_comment_not_pending");
        if (stale) settleQueuedEdit(body, { stale: true });
        // Keep the optimistic lock through navigation. Only a rejected save
        // (which refreshes the queue and warns the writer) permits a retry.
        if (payload?.status === 409 && issueId &&
          (code === "queued_comment_revision_conflict" || code === "queued_comment_stale_queue")) {
          const latest = queryClient.getQueryData<IssueQueuedCommentQueue>(queryKeys.issues.queuedComments(issueId));
          const revision = latest?.entries.some(entry => entry.comment.id === commentId && entry.canEdit)
            ? latest.revision : queuedEdit.revision;
          // Back may already have mounted a different composer. Publish the
          // warning and the revision it permits the writer to retry together.
          settleQueuedEdit(body, { revision, conflict: true });
        }
        throw error;
      }
    },
    [onAdd, onEditQueuedComment, queuedEdit, settleQueuedEdit, issueId, queryClient],
  );

  const liveWorkLinks = useMemo(
    () =>
      issueStatus === "blocked" && blockerAttention?.state === "covered"
        ? resolveTaskChatLiveWork(
            blockedBy,
            liveIssueIds ?? EMPTY_LIVE_ISSUE_IDS,
            blockerAttention.terminalBlocker,
          )
        : null,
    [
      blockedBy,
      blockerAttention?.state,
      blockerAttention?.terminalBlocker,
      issueStatus,
      liveIssueIds,
    ],
  );

  const blockerLinks = useMemo(
    () =>
      issueStatus === "blocked" && !liveWorkLinks
        ? resolveTaskChatBlockers(
            blockedBy,
            blockerAttention?.terminalBlockerIssueId,
            blockerAttention?.directBlockerIssueId,
            blockerAttention?.terminalBlocker,
          )
        : null,
    [
      blockedBy,
      blockerAttention?.directBlockerIssueId,
      blockerAttention?.terminalBlocker,
      blockerAttention?.terminalBlockerIssueId,
      issueStatus,
      liveWorkLinks,
    ],
  );

  const threadHeaderWithBlockers =
    threadHeader || blockerLinks || liveWorkLinks ? (
      <>
        {threadHeader}
        {liveWorkLinks ? (
          <TaskChatLiveWorkLinks liveWork={liveWorkLinks} placement="top" companyId={companyId} />
        ) : blockerLinks ? (
          <TaskChatBlockerLinks
            directBlocker={blockerLinks.directBlocker}
            ultimateBlocker={blockerLinks.ultimateBlocker}
            placement="top"
          />
        ) : null}
      </>
    ) : undefined;

  type LinkedRun = NonNullable<TaskChatThreadProps["linkedRuns"]>[number];
  const inspectionScope = JSON.stringify([companyId, currentUserId ?? reasoningViewerId, issueId]);
  const [inspectedHistory, setInspectedHistory] = useState({
    scope: inspectionScope, previews: new Map<string, LinkedRun["workPreview"]>(),
  });
  const inspected = inspectedHistory.scope === inspectionScope ? inspectedHistory.previews : null;
  const inspectedRunIds = inspected ?? EMPTY_RUN_IDS;
  const linkedRunMetaById = useMemo(() => {
    const map = new Map<string, LinkedRun>();
    for (const run of linkedRuns ?? []) {
      // More messages omits older previews. Keep the open disclosure's label and boundaries,
      // but never replace an explicit preview (including an empty one) or restore a missing run.
      const preview = run.workPreview === undefined ? inspected?.get(run.runId) : undefined;
      map.set(run.runId, preview ? { ...run, workPreview: preview } : run);
    }
    return map;
  }, [linkedRuns, inspected]);
  // A saved answer ends where its native answer ended: the runner's emit time of the item.completed
  // that produced it, which the run window projects by saved reply. The live transcript reads the
  // same event, so every view of an answer has one clock.
  const nativeAnswerEnds = useMemo(() => {
    const byComment = new Map<string, number>();
    for (const run of linkedRuns ?? []) {
      for (const completion of run.nativeAnswerCompletions ?? []) {
        const ms = toMs(completion.emittedAt);
        if (ms > 0 && completion.commentId) byComment.set(completion.commentId, ms);
      }
    }
    return { byComment };
  }, [linkedRuns]);
  // A native saved answer ends only at the time the server recorded for that saved reply, in every
  // view: never a transcript final matched by text (a run can repeat a text), never its save time.
  // Until the run has recorded it (a read between the reply's save and its decision, or a skewed
  // clock the server left out), the footer shows no number rather than a guess that could change.
  const savedAnswerEnd = (native: boolean, commentId: string | undefined): Pick<TaskChatMessageItem, "completedAtMs" | "nativeEndPending"> => {
    if (!native) return {};
    const endMs = commentId ? nativeAnswerEnds.byComment.get(commentId) : undefined;
    return endMs != null ? { completedAtMs: endMs, nativeEndPending: undefined } : { completedAtMs: undefined, nativeEndPending: true };
  };

  const statusRelevance = useMemo(
    () => taskChatStatusRelevance(issueStatus, [
      ...(linkedRuns ?? []).map((run) => ({ ...run, id: run.runId })),
      ...(liveRuns ?? []),
      ...(activeRun ? [activeRun] : []),
    ], props.recoveryAction),
    [issueStatus, linkedRuns, liveRuns, activeRun, props.recoveryAction],
  );

  const overviewRunId = useMemo(() => {
    const card = interactions?.find(interaction =>
      isOnboardingWelcomeChoice(interaction) && interaction.status === "answered"
      && interaction.kind === "ask_user_questions" && interaction.result?.answers.some(answer =>
        answer.questionId === "what_next" && answer.optionIds.includes("show_capabilities")));
    return card ? comments.find(comment => comment.id === `interaction-response:${card.id}`)?.consumedByRunId : null;
  }, [comments, interactions]);

  const verificationCaveatsByRunId = useMemo(() => {
    const map = new Map<
      string,
      ReturnType<typeof acceptedSemanticResultVerificationCaveats>
    >();
    for (const run of linkedRuns ?? []) {
      const caveats = acceptedSemanticResultVerificationCaveats(run.resultJson);
      const visible = run.runId === overviewRunId ? caveats.filter(check => !isOverviewVerificationPlaceholder(check)) : caveats;
      if (visible.length > 0) map.set(run.runId, visible);
    }
    return map;
  }, [linkedRuns, overviewRunId]);

  // Historical placeholder comments remain untouched in storage. Projection
  // prefers the accepted semantic result so runs such as DOT-20 recover their
  // real upstream response without a data migration.
  const imageReceipts = useMemo(
    () => preparationReceiptIds(comments, attachments, workProducts),
    [comments, attachments, workProducts],
  );
  const runFileCards = useMemo(() => runFileCardAttachments(workProducts), [workProducts]);
  // A Stop's returned messages go back to the box of the tab that pressed it. Another screen that showed
  // the run live (filled below, from the live run) leaves them to that tab and stops drawing them: they
  // are leaving the thread, and its own copy of a row the first box deleted would read as sent.
  const shownLiveRunIds = useRef(new Set<string>());
  const returnedToAnotherScreen = useMemo(() => new Set([...linkedRunMetaById].flatMap(([runId, meta]) => {
    const returned = (meta.resultJson?.personStop as { returned?: unknown } | undefined)?.returned;
    return Array.isArray(returned) && shownLiveRunIds.current.has(runId) && !wasRunStoppedInThisTab(runId)
      ? returned.filter((id): id is string => typeof id === "string") : [];
  })), [linkedRunMetaById]);
  // Ours: in a person's chat, a Seen card hangs at the foot of its message (read from what the chat loaded; no fetch).
  const { byMessageId: seenByMessageId, hiddenIds: seenHiddenIds } = useMemo(
    () => conversationMode ? taskChatSeenCards(interactions, comments) : { byMessageId: new Map(), hiddenIds: new Set<string>() },
    [conversationMode, interactions, comments],
  );
  useSeenCardDraftCleanup(interactions, seenHiddenIds, currentUserId);
  const seenCards = useMemo(
    () => ({ byMessageId: seenByMessageId, hiddenIds: seenHiddenIds, userId: currentUserId, submit: onSubmitInteractionAnswers }),
    [seenByMessageId, seenHiddenIds, currentUserId, onSubmitInteractionAnswers],
  );
  const projectedComments = useMemo(
    () => {
      return comments.flatMap((comment) => {
        if (comment.questionReceipt && seenHiddenIds.has(comment.questionReceipt.id)) return [];
        if (hiddenThreadCommentIds?.has(comment.id) || returnedToAnotherScreen.has(comment.id) || imageReceipts.has(comment.id)) return [];
        const failure = retryRefusedRunIds.has(props.interruption?.observedRunId ?? "") ? props.interruption?.failure : undefined;
        if (failure && props.interruption?.observedRunId === nativeFailureNoticeRunId(comment)) return [{
          ...comment, body: `${failure.title}\n\n${executionFailureDetail(failure, linkedRunMetaById.get(props.interruption.observedRunId ?? "")?.resultJson)}`,
          presentation: { ...comment.presentation!, title: failure.title, detailsDefaultOpen: true },
        }];
        if (comment.authorType === "system" && comment.metadata?.recoveryResponsibility === "system") return [];
        if (statusRelevance.isHistoricalNotice(comment) && !nativeFailureNoticeRunId(comment)) return [];
        if (isRedundantAiRecoveryNotice(comment, interactions)) return [];
        const runId = replyRunId(comment);
        if (comment.body !== LEGACY_WITHHELD_RUN_COMMENT || !runId)
          return [comment];
        const resultJson = linkedRunMetaById.get(runId)?.resultJson;
        // Historical native runs wrote a placeholder comment even when the
        // accepted result only yielded for interaction. Do not turn that
        // control-plane wait into an ordinary assistant bubble.
        if (acceptedSemanticResultDisposition(resultJson) === "yielded") {
          return [];
        }
        const summary = acceptedSemanticResultSummary(resultJson);
        return [summary ? { ...comment, body: summary } : comment];
      });
    },
    [comments, hiddenThreadCommentIds, returnedToAnotherScreen, interactions, linkedRunMetaById, statusRelevance, imageReceipts, props.interruption, retryRefusedRunIds, seenHiddenIds],
  );

  const failureNoticeIds = useSameEntries(useMemo(() => new Map(projectedComments.flatMap(comment => {
    const runId = nativeFailureNoticeRunId(comment);
    return runId && linkedRunMetaById.has(runId) ? [[runId, comment.id] as const] : [];
  })), [projectedComments, linkedRunMetaById]));
  const noticeOwnedRunId = failureNoticeIds.has(props.interruption?.observedRunId ?? "") ? props.interruption!.observedRunId : null;
  useLayoutEffect(() => {
    props.onFailureNoticeChange?.(noticeOwnedRunId);
    return () => props.onFailureNoticeChange?.(null);
  }, [props.onFailureNoticeChange, noticeOwnedRunId]);

  const replyCommentsByRun = useMemo(() => {
    const byRun = new Map<string, typeof projectedComments>();
    for (const comment of projectedComments) {
      const runId = replyRunId(comment);
      if (!runId || comment.deletedAt || comment.authorType !== "agent" || comment.presentation?.kind === "system_notice") continue;
      const owned = byRun.get(runId) ?? [];
      owned.push(comment);
      byRun.set(runId, owned);
    }
    return byRun;
  }, [projectedComments]);
  // Every comment a run saved, deleted ones too, in saved order: the answer
  // matcher's input. A deleted comment still carries its final, so that final
  // is not drawn again as prose.
  const answerCommentsByRun = useMemo(() => {
    const byRun = new Map<string, typeof projectedComments>();
    for (const comment of projectedComments) {
      const runId = replyRunId(comment);
      if (!runId || comment.authorType !== "agent" || comment.presentation?.kind === "system_notice") continue;
      const owned = byRun.get(runId) ?? [];
      owned.push(comment);
      byRun.set(runId, owned);
    }
    for (const owned of byRun.values()) owned.sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt) || a.id.localeCompare(b.id));
    return byRun;
  }, [projectedComments]);
  // Ours: the server saves the text a run wrote before its own card as a reply. That bubble owns it, so the turn does not repeat it.
  // Both sides are compared as saved: a made-up-host link made relative, and the space around blank lines ignored.
  const withoutProseBeforeCard = (segments: readonly (readonly TaskChatItem[])[], runId: string | null) => {
    const saved = replyCommentsByRun.get(runId ?? "")?.find(comment =>
      comment.clientRequestId?.startsWith(`native-prose-before-card:${runId}:`));
    if (!saved) return segments;
    const asSaved = (text: string) => relativizeInventedHostLinks(text, { companyPrefix, ownOrigin: null })
      .trim().replace(/\s*\n\s*\n\s*/g, "\n\n");
    const compared = segments.map(items => items.map(item => item.kind === "message" ? { ...item, text: asSaved(item.text) } : item));
    const kept = new Set(omitProgressRepeatedByResponseAcrossSegments(compared, asSaved(saved.body)).flat().map(item => item.id));
    return segments.map(items => items.filter(item => item.kind !== "message" || kept.has(item.id)));
  };

  // A saved answer to a question card waits in the queue as a receipt until a run reads it, while its answered bubble
  // already shows in the thread. The status line does not call it a message on its way, and its queue row says what
  // it is rather than reading like another sent message.
  const { waitingAnswerIds, waitingAnswerCommentIds } = useMemo(() => {
    const bubbles = new Set(projectedComments.map(comment => comment.id));
    const waitingAnswerIds = new Set<string>();
    const waitingAnswerCommentIds = new Set<string>();
    for (const { source, comment } of [...(queuedMessageQueue?.entries ?? []), ...(queuedMessageQueue?.pendingQueue?.entries ?? [])]) {
      if (source?.kind !== "interaction" || source.interactionKind !== "ask_user_questions") continue;
      // IssueDetail reconciles the queue comment into the thread even when only the answer bubble is visible.
      // Neither copy is a new send. Only relabel the row when its bubble is present.
      const bubbleId = `interaction-response:${source.interactionId}`;
      waitingAnswerCommentIds.add(comment.id);
      waitingAnswerCommentIds.add(bubbleId);
      if (bubbles.has(bubbleId)) waitingAnswerIds.add(source.interactionId);
    }
    return { waitingAnswerIds, waitingAnswerCommentIds };
  }, [projectedComments, queuedMessageQueue]);
  const answerReaderName = (issueAssigneeAgentId ? agentMap?.get(issueAssigneeAgentId)?.name : null) ?? "the agent";
  const commentItems = useMemo(
    () =>
      commentsToTaskChatItems(projectedComments, {
        agentMap,
        userLabelMap,
        userProfileMap,
        currentUserId,
        chatOwnerUserId: props.chatOwnerUserId,
        issueAssigneeAgentId,
        verificationCaveatsByRunId,
      }),
    [
      projectedComments,
      agentMap,
      userLabelMap,
      userProfileMap,
      currentUserId,
      props.chatOwnerUserId,
      issueAssigneeAgentId,
      verificationCaveatsByRunId,
    ],
  );

  const messageItemsById = useMemo(() => new Map(commentItems
    .filter((item): item is TaskChatMessageItem => item.kind === "message")
    .map(item => [item.id, item])), [commentItems]);

  const [terminalStatuses, setTerminalStatuses] = useState(new Map<string, string>());
  const previousLinkedRunMeta = useRef(linkedRunMetaById);
  useLayoutEffect(() => {
    // A newer polled recovery supersedes the old turn's terminal receipt.
    const recoveredIds = new Set([...linkedRunMetaById].filter(([id, run]) =>
      run.status === "running" && isTerminalRunStatus(previousLinkedRunMeta.current.get(id)?.status ?? "")).map(([id]) => id));
    previousLinkedRunMeta.current = linkedRunMetaById;
    if (recoveredIds.size) setTerminalStatuses(current => new Map([...current].filter(([id]) => !recoveredIds.has(id))));
  }, [linkedRunMetaById]);

  // Current query results determine live and recovery ownership. A retained
  // transcript source can bridge a gap, but must not influence that choice.
  const observedRuns = useMemo<RunTranscriptSource[]>(() => {
    const map = new Map<string, RunTranscriptSource>();
    for (const r of linkedRuns ?? []) {
      map.set(r.runId, {
        id: r.runId,
        createdAt: r.createdAt,
        status: r.status,
        adapterType: r.adapterType ?? "",
        runtimeMode: r.runtimeMode,
        hasStoredOutput: r.hasStoredOutput,
        logBytes: r.logBytes,
      });
    }
    for (const r of liveRuns ?? []) {
      if (isTerminalRunStatus(map.get(r.id)?.status ?? "")) continue;
      map.set(r.id, {
        id: r.id,
        createdAt: r.createdAt,
        status: r.status,
        adapterType: r.adapterType,
        runtimeMode: r.runtimeMode,
        hasStoredOutput: map.get(r.id)?.hasStoredOutput,
        logBytes: r.logBytes,
        lastOutputBytes: r.lastOutputBytes,
      });
    }
    if (activeRun && !isTerminalRunStatus(map.get(activeRun.id)?.status ?? "")) {
      map.set(activeRun.id, {
        id: activeRun.id,
        createdAt: activeRun.createdAt,
        status: activeRun.status,
        adapterType: activeRun.adapterType,
        runtimeMode: activeRun.runtimeMode,
        logBytes: activeRun.logBytes,
        lastOutputBytes: activeRun.lastOutputBytes,
      });
    }
    return [...map.values()].map((run) => {
      // A stale live snapshot must not restart a settled segment's clock or tail.
      const status = terminalStatuses.get(run.id) ?? linkedRunMetaById.get(run.id)?.status;
      return status && isTerminalRunStatus(status) ? { ...run, status } : run;
    });
  }, [linkedRuns, liveRuns, activeRun, linkedRunMetaById, terminalStatuses]);

  const observedRequestComments = useMemo(() => {
    const byRun = new Map((linkedRuns ?? []).map(run => { const request = run as typeof run & { wakeCommentId?: string; contextCommentId?: string };
      return [run.runId, request.wakeCommentId ?? request.contextCommentId] as const; }));
    for (const run of [...(liveRuns ?? []), ...(activeRun ? [activeRun] : [])]) {
      const commentId = run.contextWakeCommentId ?? run.contextCommentId;
      if (commentId) byRun.set(run.id, commentId);
    }
    return byRun;
  }, [linkedRuns, liveRuns, activeRun]);
  const requestedMissingComments = useRef("");
  useEffect(() => {
    if (!issueId) return;
    const missing = observedRuns.flatMap(run => {
      const commentId = observedRequestComments.get(run.id);
      return commentId && !commentsById.has(commentId) && !isTerminalRunStatus(run.status) ? [commentId] : [];
    });
    const key = `${issueId}:${[...new Set(missing)].sort().join(",")}`;
    if (requestedMissingComments.current === key) return;
    requestedMissingComments.current = key;
    if (missing.length) void queryClient.invalidateQueries({ queryKey: queryKeys.issues.comments(issueId) }, { cancelRefetch: false });
  }, [issueId, observedRuns, observedRequestComments, commentsById, queryClient]);
  const [stoppedRunIds, setStoppedRunIds] = useState(() => new Set<string>());
  const [stoppingRunId, setStoppingRunId] = useState<string | null>(null);
  useEffect(() => {
    if (stoppingRunId && isTerminalRunStatus(terminalStatuses.get(stoppingRunId) ?? linkedRunMetaById.get(stoppingRunId)?.status ?? "")) {
      setStoppingRunId(null);
    }
  }, [stoppingRunId, terminalStatuses, linkedRunMetaById]);
  // Another screen's press reaches this one on the live run row, before the run history says so at the run's end.
  const livePersonStopAtMs = useMemo(() => {
    const pressed = new Map<string, number>();
    for (const run of [...(liveRuns ?? []), ...(activeRun ? [activeRun] : [])]) {
      const at = "personStopRequestedAt" in run && typeof run.personStopRequestedAt === "string" ? toMs(run.personStopRequestedAt) : NaN;
      if (at > 0) pressed.set(run.id, at);
    }
    return pressed;
  }, [liveRuns, activeRun]);
  const isUserStop = useCallback((id: string) => {
    return stoppedRunIds.has(id) || isPersonStoppedRun(linkedRunMetaById.get(id)) || livePersonStopAtMs.has(id);
  }, [linkedRunMetaById, stoppedRunIds, livePersonStopAtMs]);
  const stopPressedAtMs = useCallback((id: string) => {
    const saved = personStopPressedAtMs(linkedRunMetaById.get(id));
    return Number.isFinite(saved) ? saved : livePersonStopAtMs.get(id) ?? NaN;
  }, [linkedRunMetaById, livePersonStopAtMs]);
  // Retries of one request join runs; session continuity across new messages does not.
  const observedRunChains = useMemo(() => {
    const predecessors = new Map<string, string | null | undefined>();
    const explicitRetries = new Map<string, string>();
    for (const run of linkedRuns ?? []) {
      predecessors.set(run.runId, run.retryOfRunId ?? run.execution?.predecessorRunId);
      if (run.retryOfRunId) explicitRetries.set(run.runId, run.retryOfRunId);
    }
    for (const run of [...(liveRuns ?? []), ...(activeRun ? [activeRun] : [])]) {
      if ("retryOfRunId" in run && typeof run.retryOfRunId === "string") explicitRetries.set(run.id, run.retryOfRunId);
      predecessors.set(run.id, explicitRetries.get(run.id) ?? run.execution?.predecessorRunId ?? predecessors.get(run.id));
    }
    for (const [runId, predecessorId] of predecessors) {
      const request = observedRequestComments.get(runId);
      const previousRequest = predecessorId && observedRequestComments.get(predecessorId);
      const explicitRetry = !!predecessorId && explicitRetries.get(runId) === predecessorId;
      if (!explicitRetry && !(request && request === previousRequest)) {
        predecessors.delete(runId);
      }
    }
    const previousByComment = new Map<string, string>();
    const humanCommentIds = new Set(comments.filter(comment => comment.authorUserId && !comment.authorAgentId).map(comment => comment.id));
    for (const run of [...observedRuns].sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt))) {
      const commentId = observedRequestComments.get(run.id);
      if (!commentId || !humanCommentIds.has(commentId)) continue;
      if (previousByComment.has(commentId) && !explicitRetries.has(run.id)) predecessors.set(run.id, previousByComment.get(commentId));
      previousByComment.set(commentId, run.id);
    }
    // A failed continuous run may have taken this request by Steer, not at admission.
    const failedSteeringRuns = linkedRuns?.filter(candidate =>
      ["failed", "timed_out", "interrupted"].includes(candidate.status) && candidate.resultJson?.queuedSteeringAcknowledgements);
    for (const run of observedRuns) {
      const request = observedRequestComments.get(run.id);
      const previous = request && failedSteeringRuns?.findLast(candidate => candidate.runId !== run.id &&
        Object.prototype.hasOwnProperty.call(candidate.resultJson!.queuedSteeringAcknowledgements, request) &&
        toMs(candidate.createdAt) < toMs(run.createdAt));
      if (previous && !predecessors.get(run.id)) predecessors.set(run.id, previous.runId);
    }
    // A post-card wake can name the same request as the completed run. That
    // is continuation, not a retry: importing its transcript into the new
    // tail would draw its saved reply a second time and remove its old slot.
    // Success without a saved final is not ownership. Index comments once;
    // progress receipts and presentation decisions are checked per owner.
    const replyOwners = new Set(observedRuns.filter(run => hasVisibleRunAnswer(
      replyCommentsByRun.get(run.id) ?? [], run.id, linkedRunMetaById.get(run.id)?.resultJson,
    )).map(run => run.id));
    const chains = new Map<string, string[]>();
    for (const run of observedRuns) {
      const ids = [run.id];
      let predecessor = predecessors.get(run.id);
      while (predecessor && !ids.includes(predecessor) && !isUserStop(predecessor) &&
        (explicitRetries.get(ids[0]!) === predecessor || !replyOwners.has(predecessor))) {
        ids.unshift(predecessor);
        predecessor = predecessors.get(predecessor);
      }
      chains.set(run.id, ids);
    }
    return chains;
  }, [observedRuns, linkedRuns, liveRuns, activeRun, observedRequestComments, linkedRunMetaById, comments, replyCommentsByRun, isUserStop]);

  // The single in-flight run whose turn we stream live (non-terminal).
  const liveRun = useMemo(() => {
    if (isTerminalIssueStatus(issueStatus)) return null;
    const isCurrentLive = (r: { id: string; status: string }) => isLiveIssueRun(r, issueStatus) &&
      !isTerminalRunStatus(terminalStatuses.get(r.id) ?? linkedRunMetaById.get(r.id)?.status ?? "");
    if (activeRun && isCurrentLive(activeRun)) return activeRun;
    const live = (liveRuns ?? []).find(isCurrentLive);
    if (live) return live;
    const recovering = linkedRuns?.find((r) => !["succeeded", "cancelled"].includes(terminalStatuses.get(r.runId) ?? "") && !statusRelevance.isHistoricalRun(r.runId) && ["reconnecting", "retry_scheduled"].includes(r.execution?.phase ?? "") &&
      ![...observedRunChains.values()].some((ids) => ids.at(-1) !== r.runId && ids.includes(r.runId)));
    return recovering ? { ...recovering, id: recovering.runId, agentName: recovering.agentName ?? "", adapterType: recovering.adapterType ?? "", currentStatusMessage: null } : null;
  }, [activeRun, issueStatus, liveRuns, linkedRuns, linkedRunMetaById, observedRunChains, statusRelevance, terminalStatuses]);

  // The active-run and history queries settle independently. Keep the last live
  // transcript and its placement inputs subscribed until saved history takes over.
  const [lastLive, setLastLive] = useState<{
    issueId: typeof issueId;
    companyId: typeof companyId;
    run: NonNullable<typeof liveRun>;
    requestId: string | undefined;
    chain: string[] | undefined;
  } | null>(null);
  const liveRequestId = liveRun ? observedRequestComments.get(liveRun.id) : undefined;
  const liveChain = liveRun ? observedRunChains.get(liveRun.id) : undefined;
  useLayoutEffect(() => {
    if (liveRun) setLastLive({ issueId, companyId, run: liveRun, requestId: liveRequestId, chain: liveChain });
    else setLastLive(previous => previous && previous.issueId === issueId && previous.companyId === companyId ? previous : null);
  }, [issueId, companyId, liveRun, liveRequestId, liveChain]);
  const settling = !liveRun && lastLive && lastLive.issueId === issueId && lastLive.companyId === companyId ? lastLive : null;
  const settlingRun = settling?.run ?? null;
  const retainedSource = settling && !observedRuns.some(run => run.id === settling.run.id) ? settling : null;
  const runs = useMemo<RunTranscriptSource[]>(() => {
    if (!retainedSource) return observedRuns;
    const { run } = retainedSource;
    const status = terminalStatuses.get(run.id);
    return [...observedRuns, status && isTerminalRunStatus(status) ? { ...run, status } : run];
  }, [observedRuns, retainedSource, terminalStatuses]);
  const requestCommentByRun = useMemo(() => retainedSource?.requestId
    ? new Map(observedRequestComments).set(retainedSource.run.id, retainedSource.requestId)
    : observedRequestComments, [observedRequestComments, retainedSource]);
  const runChainIdsById = useMemo(() => retainedSource?.chain
    ? new Map(observedRunChains).set(retainedSource.run.id, retainedSource.chain)
    : observedRunChains, [observedRunChains, retainedSource]);

  const liveSeenRef = useRef<Set<string>>(new Set());
  const openedAt = useMemo(() => Date.now(), [issueId]);
  const scrollNavigation = useTaskChatScrollNavigation();
  const requestedTranscripts = useRef({ issueId, ids: new Set<string>() });
  if (requestedTranscripts.current.issueId !== issueId) {
    requestedTranscripts.current = { issueId, ids: new Set<string>() };
  }
  // Runs whose transcript outlasted INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS on the
  // first open of this issue. Latched per issue so the decision never flips.
  // `deferred` holds only runs that had already settled at that moment, so a
  // live transcript that finishes later stays visible.
  const [slowTranscripts, setSlowTranscripts] = useState<{
    issueId: typeof issueId; ids: ReadonlySet<string>; deferred: ReadonlySet<string>;
  } | null>(null);
  const slowTranscriptsForIssue = slowTranscripts && slowTranscripts.issueId === issueId ? slowTranscripts : null;
  const slowTranscriptRunIds = slowTranscriptsForIssue?.ids ?? EMPTY_RUN_IDS;
  const slowSettledTranscriptRunIds = slowTranscriptsForIssue?.deferred ?? EMPTY_RUN_IDS;
  const inspectRun = useCallback((id: string) => {
    const preview = linkedRunMetaById.get(id)?.workPreview;
    setInspectedHistory(previous => {
      const prior = previous.scope === inspectionScope ? previous.previews : undefined;
      if (prior?.has(id) && prior.get(id) === preview) return previous;
      return { scope: inspectionScope, previews: new Map(prior).set(id, preview) };
    });
  }, [inspectionScope, linkedRunMetaById]);
  const compactTranscriptDeferral = Boolean(props.compactHistory && !conversationMode && props.onExpandHistory && !scrollNavigation.hash);
  // Persistent agent chats also open with a bounded comment window whose older
  // completed turns already have saved replies; skip fetching their historical
  // run transcripts on open just like compact task opens do.
  const deferSavedCompletedTranscripts = Boolean(
    props.compactHistory && (conversationMode || props.onExpandHistory) && !scrollNavigation.hash,
  );
  const visibleAgentCommentIdsByRun = useMemo(() => indexVisibleAgentCommentIdsByRun(
    projectedComments.filter(comment => comment.origin !== "fast_response"),
  ), [projectedComments]);
  const nativeTaskCardsByRun = useMemo(() => {
    const byRun = new Map(runs.filter(isNativePaperclipRunnerRun).map(run => [run.id, [] as typeof createdTaskItems] as const));
    for (const card of createdTaskItems) if (card.originRunId) byRun.get(card.originRunId)?.push(card);
    return byRun;
  }, [runs, createdTaskItems]);
  // Creation cards, heard steers and a person's Stop sit inside their run's work,
  // so a compact open needs that run's tool calls and read points, not only its answer.
  // So does an earlier answer of a turn that wrote a later one: only the last is saved,
  // and the earlier one is drawn from the transcript, as it was live.
  const placedWorkRunIds = useMemo(() => new Set([
    ...taskHandoffs.handoffs.map(handoff => handoff.sourceRunId),
    ...[...nativeTaskCardsByRun].flatMap(([id, cards]) => cards.length ? [id] : []),
    ...projectedComments.map(comment => comment.deletedAt ? undefined : comment.steeredIntoRunId),
    ...(linkedRuns ?? []).filter(run => isPersonStoppedRun(run)).map(run => run.runId),
    ...(linkedRuns ?? []).filter(run => run.workPreview?.some(mark => mark.kind === "answer")).map(run => run.runId),
  ]), [taskHandoffs.handoffs, nativeTaskCardsByRun, projectedComments, linkedRuns]);
  const deferredTranscriptRunIds = useMemo(() => {
    const deferred = new Set<string>();
    if (!deferSavedCompletedTranscripts) return deferred;
    if (compactTranscriptDeferral) {
      for (const run of runs) if (slowSettledTranscriptRunIds.has(run.id)) deferred.add(run.id);
    }
    const pendingInteractionRunIds = new Set<string>();
    if (interactions) {
      for (const interaction of interactions) {
        if (interaction.status === "pending" && interaction.sourceRunId) {
          pendingInteractionRunIds.add(interaction.sourceRunId);
        }
      }
    }
    for (const run of runs) {
      if (requestedTranscripts.current.ids.has(run.id) || run.status !== "succeeded" ||
        !run.createdAt || toMs(run.createdAt) > openedAt) continue;
      const meta = linkedRunMetaById.get(run.id);
      if (acceptedSemanticResultDisposition(meta?.resultJson) === "yielded" ||
        pendingInteractionRunIds.has(run.id)) continue;
      if (hasIndexedVisibleRunAnswer(visibleAgentCommentIdsByRun, run.id, meta?.resultJson)) deferred.add(run.id);
    }
    for (const id of inspectedRunIds.keys()) deferred.delete(id);
    for (const id of placedWorkRunIds) if (id) deferred.delete(id);
    return deferred;
  }, [inspectedRunIds, placedWorkRunIds, issueId, runs, visibleAgentCommentIdsByRun, linkedRunMetaById, interactions, compactTranscriptDeferral, deferSavedCompletedTranscripts, slowSettledTranscriptRunIds, openedAt]);
  const transcriptRuns = useMemo(() => runs.filter(run => {
    // In Agent Chat, deferred runs already have a reply in the loaded window.
    if (deferredTranscriptRunIds.has(run.id)) return fullToolDisplay;
    return !(deferSavedCompletedTranscripts &&
      initialHistoryPending && isTerminalRunStatus(run.status) && !requestedTranscripts.current.ids.has(run.id));
  }), [issueId, runs, deferredTranscriptRunIds, fullToolDisplay, deferSavedCompletedTranscripts, initialHistoryPending]);
  useLayoutEffect(() => {
    // Full-only reads must not turn off Condensed's normal deferral.
    for (const run of transcriptRuns) {
      if (!deferredTranscriptRunIds.has(run.id)) requestedTranscripts.current.ids.add(run.id);
    }
  }, [transcriptRuns, deferredTranscriptRunIds]);
  // Use the standard event and log readers in Full, without expanding the comment window.
  const compactRunHistory = props.compactHistory === true && !fullToolDisplay;
  const compactNativeRunIds = useMemo(() => new Set(runs.filter(run =>
    compactRunHistory && run.runtimeMode === "native" && !placedWorkRunIds.has(run.id) &&
    !inspectedRunIds.has(run.id) && (!run.createdAt || toMs(run.createdAt) <= openedAt),
  ).map(run => run.id)), [runs, compactRunHistory, placedWorkRunIds, inspectedRunIds, openedAt]);
  const settledLegacyCache = useSettledLegacyRunTranscriptCache<TranscriptEntry>({
    companyId,
    runs: transcriptRuns,
    compactHistory: compactRunHistory,
    isTerminalStatus: isTerminalRunStatus,
    finishedAtByRunId: linkedRunMetaById,
  });
  const cachedSettledTranscripts = settledLegacyCache.cachedByRunId;
  const nativeRuns = useMemo(
    () => transcriptRuns
      .filter(run => run.runtimeMode === "native")
      .map(run => ({
        ...run, conversationOnly: compactNativeRunIds.has(run.id),
      })),
    [transcriptRuns, compactNativeRunIds],
  );
  const predecessorSources = useMemo<readonly NativeRunTranscriptSource[]>(() => {
    const id = props.earlierNativeFailedRunId;
    return id && !nativeRuns.some(run => run.id === id)
      ? [{ id, status: "failed", runtimeMode: "native", conversationOnly: true }]
      : [];
  }, [nativeRuns, props.earlierNativeFailedRunId]);
  const { transcriptByRun: predecessorTranscriptByRun } = useNativeRunTranscripts(predecessorSources, { companyId });
  const {
    transcriptByRun: nativeTranscriptByRun,
    activityLabelByRun: nativeActivityLabelByRun, eventsByRun: nativeEventsByRun,
    environmentStartupByRun: nativeEnvironmentStartupByRun,
    errorsByRun: nativeTranscriptErrorsByRun,
    catchingUpRunIds: nativeCatchingUpRunIds,
    isInitialHydrating: nativeEventsAreInitiallyHydrating,
    hydratedRunIds: hydratedNativeRunIds,
    terminalHydratedRunIds,
    terminalFullRunIds,
    stopReturnedByRun: nativeStopReturnedByRun = NO_STOP_RECEIPTS,
    retry: retryNativeEvents,
  } = useNativeRunTranscripts(nativeRuns, { companyId });
  // The messages a person's Stop returned, in Pi's order, per stopped run: only the server's saved
  // receipt (personStop.returned). Pi's raw receipt is not enough: the server settles it after
  // publishing it, applies its own rule (the stopper's messages sent before the press), and a task
  // Pause gets the same receipt but keeps the messages for its Resume.
  const stopReturnedByRun = useMemo(() => {
    const returned = new Map<string, string[]>();
    for (const [runId, meta] of linkedRunMetaById) {
      const stop = meta.resultJson?.personStop as { returned?: unknown } | undefined;
      const ids = Array.isArray(stop?.returned) ? stop.returned.filter((id): id is string => typeof id === "string") : [];
      if (ids.length) returned.set(runId, ids);
    }
    return returned;
  }, [linkedRunMetaById]);
  // The page reads the run again only when it ends, seconds after the receipt. When Pi's receipt
  // lands, read the run history again (and on the run's next events while the saved receipt is
  // still missing, a few times at most), so the box fills when the server has settled it.
  const stopReceiptReads = useRef(new Map<string, { count: number; at: number }>());
  useEffect(() => {
    if (!issueId) return;
    for (const [runId, receiptIds] of nativeStopReturnedByRun) {
      // A saved receipt can list an earlier part only: read again until it covers this one.
      const saved = new Set(stopReturnedByRun.get(runId) ?? []);
      if (receiptIds.every(id => saved.has(id))) continue;
      const events = nativeTranscriptByRun.get(runId)?.length ?? 0;
      const reads = stopReceiptReads.current.get(runId);
      if (reads && (reads.count >= 3 || reads.at === events)) continue;
      stopReceiptReads.current.set(runId, { count: (reads?.count ?? 0) + 1, at: events });
      // The page may key this task's run history by its id or by its identifier: read each key
      // whose rows hold this run, never another task's.
      const refs = new Set([issueId, ...queryClient.getQueryCache().findAll({ queryKey: ["issues", "runs"] }).flatMap(query => {
        const ref = query.queryKey[2];
        const data = query.state.data as { runs?: { runId?: string }[] } | { runId?: string }[] | undefined;
        const rows = Array.isArray(data) ? data : data?.runs;
        return typeof ref === "string" && rows?.some(row => row?.runId === runId) ? [ref] : [];
      })]);
      for (const ref of refs) void rereadRunHistory(queryClient, ref);
    }
  }, [issueId, nativeStopReturnedByRun, nativeTranscriptByRun, stopReturnedByRun, queryClient]);
  // Pi's Stop (Esc): the messages it hadn't taken go back into their author's input box, once. Several
  // people can stop one run, so each returned message goes to the person who wrote it, not to the run's
  // first stopper. Keyed on state (the returned messages still exist), so a reload restores too. They go
  // to the screen the Stop was pressed on: another of the author's screens that showed the run live
  // leaves them, since its box's copy would outlast the person clearing or sending it from the first.
  const restoredStopCommentIds = useRef(new Set<string>());
  if (liveRun) shownLiveRunIds.current.add(liveRun.id);
  // The returned messages this screen itself put back in its box (the one line below reads them).
  const [restoredHere, setRestoredHere] = useState<ReadonlySet<string>>(new Set());
  useLayoutEffect(() => {
    const availableIds = new Set(comments.filter(comment => !comment.deletedAt && comment.authorUserId === currentUserId).map(comment => comment.id));
    for (const [runId, orderedIds] of stopReturnedByRun) {
      if (!onRestoreStoppedMessages || !currentUserId) continue;
      if (shownLiveRunIds.current.has(runId) && !wasRunStoppedInThisTab(runId)) continue;
      const returned = orderedIds.filter(id => availableIds.has(id) && !restoredStopCommentIds.current.has(`${issueId}:${id}`));
      if (!returned.length) continue;
      // Track IDs, not runs: [a] arriving first must not complete receipt [a,b].
      const keys = returned.map(id => `${issueId}:${id}`);
      keys.forEach(key => restoredStopCommentIds.current.add(key));
      setRestoredHere(current => new Set([...current, ...returned]));
      const forget = () => {
        keys.forEach(key => restoredStopCommentIds.current.delete(key));
        setRestoredHere(current => new Set([...current].filter(id => !returned.includes(id))));
      };
      void onRestoreStoppedMessages(returned, orderedIds).then(done => { if (!done) forget(); }, forget);
    }
  }, [issueId, stopReturnedByRun, comments, currentUserId, onRestoreStoppedMessages]);
  // The one line that says so, for the person they went back to. It is drawn in the same paint as
  // this screen's box refill and the bubbles leaving (the page hides a message only once its box
  // took it), never before; after a reload, for messages this browser's box took (its durable record).
  // Returned messages this screen saw in its thread: if one leaves without this screen putting it in
  // its box (another screen took it), this screen's box does not have it, so no line here.
  const seenLiveReturns = useRef(new Set<string>());
  const stopReturnNoticeByRun = useSameEntries(useMemo(() => {
    const notices = new Map<string, string>();
    const live = new Set(comments.filter(comment => !comment.deletedAt).map(comment => comment.id));
    for (const ids of stopReturnedByRun.values()) for (const id of ids) if (live.has(id)) seenLiveReturns.current.add(id);
    for (const [runId, ids] of stopReturnedByRun) {
      const stop = linkedRunMetaById.get(runId)?.resultJson?.personStop as { userId?: unknown } | undefined;
      if (!currentUserId || stop?.userId !== currentUserId || !ids.every(id => restoredHere.has(id)
        ? !live.has(id) || hiddenThreadCommentIds?.has(id)
        : !live.has(id) && !seenLiveReturns.current.has(id) && draftKey != null && hasStoppedCommentDraft(draftKey, id))) continue;
      notices.set(runId, ids.length === 1 ? "Your message went back to the input box" : `Your ${ids.length} messages went back to the input box`);
    }
    return notices;
  }, [stopReturnedByRun, comments, restoredHere, hiddenThreadCommentIds, linkedRunMetaById, currentUserId, draftKey]));
  const providerRefusalByRun = useMemo(() => {
    const refusals = new Map<string, TranscriptEntry>();
    for (const transcripts of [predecessorTranscriptByRun, nativeTranscriptByRun]) {
      for (const [runId, entries] of transcripts) {
        const refusal = entries.find(entry => entry.providerPolicyRefusal);
        if (refusal) refusals.set(runId, refusal);
      }
    }
    return refusals;
  }, [predecessorTranscriptByRun, nativeTranscriptByRun]);
  const logRuns = useMemo(() => transcriptRuns.filter(run => {
    // A settled legacy run's transcript is served from the warm cache (upstream #25416).
    if (cachedSettledTranscripts.has(run.id)) return false;
    const nativeRun = nativeRuns.find(candidate => candidate.id === run.id);
    const nativeHistoryEmpty = hydratedNativeRunIds?.has(run.id) && (nativeTranscriptByRun.get(run.id)?.length ?? 0) === 0;
    const nativeHistoryUnavailable = nativeTranscriptErrorsByRun.has(run.id) || nativeHistoryEmpty;
    if (nativeRun?.conversationOnly && !nativeHistoryUnavailable) return false;
    return run.runtimeMode !== "native" || run.status === "running" || run.status === "queued" || nativeHistoryUnavailable;
  }), [transcriptRuns, cachedSettledTranscripts, nativeRuns, nativeTranscriptErrorsByRun, hydratedNativeRunIds, nativeTranscriptByRun]);
  const settledNativeRunIds = new Set(nativeRuns.filter(run =>
    isTerminalRunStatus(run.status) && terminalHydratedRunIds.has(run.id) &&
    !nativeTranscriptErrorsByRun.has(run.id) && !nativeCatchingUpRunIds?.has(run.id) &&
    (nativeTranscriptByRun.get(run.id)?.length ?? 0) > 0,
  ).map(run => run.id));
  const {
    transcriptByRun: logTranscriptByRun,
    isInitialHydrating: logsAreInitiallyHydrating,
    hydratedRunIds: rawHydratedLogRunIds,
    truncatedRunIds: rawTruncatedRunIds,
    catchingUpRunIds: logCatchingUpRunIds,
    incompleteRunIds: incompleteLogRunIds,
    errorsByRun: logErrorsByRun,
    retry: retryLogs,
  } = useLiveRunTranscripts({ runs: logRuns, companyId, settledNativeRunIds, logReadLimitBytes: compactRunHistory ? COMPACT_RUN_LOG_READ_LIMIT_BYTES : undefined });
  const hydratedLogRunIds = useMemo(() => {
    if (!rawHydratedLogRunIds || cachedSettledTranscripts.size === 0) return rawHydratedLogRunIds;
    const merged = new Set(rawHydratedLogRunIds);
    for (const [runId] of cachedSettledTranscripts) merged.add(runId);
    return merged;
  }, [rawHydratedLogRunIds, cachedSettledTranscripts]);
  const truncatedRunIds = useMemo(() => {
    if (!rawTruncatedRunIds || cachedSettledTranscripts.size === 0) return rawTruncatedRunIds;
    const merged = new Set(rawTruncatedRunIds);
    for (const [runId, cached] of cachedSettledTranscripts) {
      if (cached.truncated) merged.add(runId);
    }
    return merged;
  }, [rawTruncatedRunIds, cachedSettledTranscripts]);
  // Only a complete read is worth keeping: a log still catching up or known incomplete is not recorded.
  const recordableLogRunIds = useMemo(() => {
    if (!rawHydratedLogRunIds) return rawHydratedLogRunIds;
    if (!logCatchingUpRunIds?.size && !incompleteLogRunIds?.size) return rawHydratedLogRunIds;
    return new Set([...rawHydratedLogRunIds].filter(id => !logCatchingUpRunIds?.has(id) && !incompleteLogRunIds?.has(id)));
  }, [rawHydratedLogRunIds, logCatchingUpRunIds, incompleteLogRunIds]);
  const nativeHydrated = (id: string) => hydratedNativeRunIds ? hydratedNativeRunIds.has(id) : !nativeEventsAreInitiallyHydrating;
  const logHydrated = (id: string) => hydratedLogRunIds ? hydratedLogRunIds.has(id) : !logsAreInitiallyHydrating;
  const historyKey = conversationMode && draftKey ? draftKey : issueId;
  const [expiredHistoryWait, setExpiredHistoryWait] = useState<{ historyKey: typeof historyKey } | null>(null);
  const historyWaitExpired = expiredHistoryWait !== null && expiredHistoryWait.historyKey === historyKey;
  const drawnByRunRef = useRef(new Map<string, TranscriptEntry[]>());
  // Live runs whose native events have been drawn: the log must not take them back on a tie.
  const liveNativeDrawnRef = useRef(new Set<string>());
  const selectedTranscriptByRun = useMemo(() => {
    const next = new Map(logTranscriptByRun);
    for (const [runId, cached] of cachedSettledTranscripts) {
      next.set(runId, cached.entries);
    }
    for (const run of nativeRuns) {
      // A reload must not briefly draw the older source just because its HTTP
      // read won the race. Existing paint still bridges later refresh gaps.
      if ((!nativeHydrated(run.id) &&
        !(historyWaitExpired && isTerminalRunStatus(run.status) && !nativeEventsAreInitiallyHydrating)) ||
        (!["queued", "scheduled_retry"].includes(run.status) && !logHydrated(run.id) && logsAreInitiallyHydrating)) {
        // A running reply's log grows while it is read, which can take long. Its own events are complete by now: draw
        // them alone until the log is read, never a half-read log.
        const events = run.status === "running" && nativeHydrated(run.id) && !nativeTranscriptErrorsByRun.has(run.id)
          ? nativeTranscriptByRun.get(run.id) : undefined;
        if (events?.length) next.set(run.id, events);
        else next.delete(run.id);
        continue;
      }
      const nativeTranscript = nativeTranscriptByRun.get(run.id) ?? [];
      const logTranscript = logTranscriptByRun.get(run.id) ?? [];
      const freshness = compareContentVersion(latestTranscriptContent(nativeTranscript), latestTranscriptContent(logTranscript));
      // Read cursors and output share native sequence numbers. A newer log
      // watermark must not replace that layout, including on settled reloads.
      // A failed native read still permits the durable log fallback below.
      const hasReadLayout = steeringDeliveryPoints(nativeTranscript).byQuestion.size > 0;
      // Derived only from this memo's output after commit (or that output's
      // retained paint through a read gap); this is the previous drawn source.
      const drawn = drawnByRunRef.current.get(run.id);
      // Recovery may trail agent prose or tool results already shown by the
      // fallback. Tool-result identity matters here, not parser formatting.
      const canReturnToNative = !hasReadLayout || !drawn?.length ||
        steeringDeliveryPoints(drawn).byQuestion.size > 0 || containsPickerContent(nativeTranscript, drawn);
      const ownsReadLayout = hasReadLayout && !nativeTranscriptErrorsByRun.has(run.id);
      // While a run is live, the two sources are read at different moments and alternate on equal content. Once
      // the native events were drawn they stay, until the log is strictly newer: switching back and forth changes
      // the drawn items (and their ids) under the reader.
      const stayNative = !isTerminalRunStatus(run.status) && liveNativeDrawnRef.current.has(run.id) &&
        !nativeTranscriptErrorsByRun.has(run.id) && freshness >= 0;
      if (canReturnToNative && nativeTranscript.length > 0 && (stayNative || ownsReadLayout || !logTranscript.length || freshness > 0 ||
        (freshness === 0 && (containsTranscriptWords(nativeTranscript, logTranscript) ||
          // A bounded log can serialize the same tool result differently. At
          // the same content watermark, complete native history keeps its
          // chronology instead of replacing it with an already-covered tail.
          (truncatedRunIds.has(run.id) && nativeHydrated(run.id) &&
            // A held run can be fully paged without being terminal.
            (!isTerminalRunStatus(run.status) || terminalHydratedRunIds.has(run.id)) &&
            !nativeTranscriptErrorsByRun.has(run.id) && containsPickerContent(nativeTranscript, logTranscript))) &&
          (!nativeTranscriptErrorsByRun.has(run.id) || !containsTranscriptWords(logTranscript, nativeTranscript))) ||
        // A shared later watermark can hide a growing answer. Prefer native as
        // soon as it extends the log's words, but not when the log watermark leads.
        (freshness >= 0 && !nativeTranscriptErrorsByRun.has(run.id) && containsPickerContent(nativeTranscript, logTranscript) &&
          !containsPickerContent(logTranscript, nativeTranscript)))) {
        next.set(run.id, nativeTranscript);
      }
    }
    const overview = overviewRunId ? next.get(overviewRunId) : undefined;
    if (overviewRunId && overview) {
      next.set(overviewRunId, overview.filter(entry => !(entry.kind === "provider_activity"
        && entry.family === "verification" && entry.payload.status === "not_run"
        && isOverviewVerificationPlaceholder(entry.payload))));
    }
    return next;
  }, [
    overviewRunId,
    cachedSettledTranscripts,
    logTranscriptByRun,
    nativeRuns,
    nativeTranscriptByRun,
    nativeTranscriptErrorsByRun,
    hydratedNativeRunIds,
    hydratedLogRunIds,
    terminalHydratedRunIds,
    truncatedRunIds,
    historyWaitExpired,
    nativeEventsAreInitiallyHydrating,
    logsAreInitiallyHydrating,
  ]);
  useLayoutEffect(() => {
    for (const run of nativeRuns) {
      if (!isTerminalRunStatus(run.status) && selectedTranscriptByRun.get(run.id) === nativeTranscriptByRun.get(run.id)
        && nativeTranscriptByRun.get(run.id)?.length) liveNativeDrawnRef.current.add(run.id);
      else liveNativeDrawnRef.current.delete(run.id);
    }
  }, [nativeRuns, selectedTranscriptByRun, nativeTranscriptByRun]);
  // Read provenance from the selector's exact array, not from retained paint.
  const selectedNativeRunIds = new Set(nativeRuns.filter(run => {
    const selected = selectedTranscriptByRun.get(run.id);
    return selected && selected === nativeTranscriptByRun.get(run.id);
  }).map(run => run.id));
  // Missing output belongs to the selected source and to this run, not the
  // page-wide failed-read state. Complete native history can cover a lost log.
  const missingOutputRunIds = useMemo(() => new Set(transcriptRuns.filter(run =>
    incompleteLogRunIds?.has(run.id) && selectedTranscriptByRun.get(run.id) !== nativeTranscriptByRun.get(run.id),
  ).map(run => run.id)), [transcriptRuns, incompleteLogRunIds, selectedTranscriptByRun, nativeTranscriptByRun]);
  const transcriptHistoryErrors = new Set(transcriptRuns.filter(run => run.runtimeMode === "native"
    ? nativeTranscriptErrorsByRun.has(run.id) && (logTranscriptByRun.get(run.id)?.length ?? 0) === 0
    : Boolean(logErrorsByRun?.has(run.id))
  ).map(run => run.id));
  const drawnCutLogRunIdsRef = useRef(new Set<string>());
  const { rawTranscriptByRun, cutLogRunIds } = useMemo(() => {
    const next = new Map(selectedTranscriptByRun);
    const cutLogRunIds = new Set<string>();
    for (const run of transcriptRuns) {
      const selected = next.get(run.id) ?? [];
      const nativeSelected = selected === nativeTranscriptByRun.get(run.id);
      const loaded = nativeSelected
        ? nativeHydrated(run.id) && !nativeTranscriptErrorsByRun.has(run.id)
        : logHydrated(run.id) && !logErrorsByRun?.has(run.id);
      // Only bridge a loading/failed-read gap. The freshness-selected source
      // owns content and placement; never union it with old paint.
      const retained = !loaded && drawnByRunRef.current.has(run.id);
      next.set(run.id, retained
        ? drawnByRunRef.current.get(run.id)!
        : run.runtimeMode === "native" ? canonicalTranscript(selected) : selected);
      // The note follows the drawn source through refresh gaps, just like its words.
      if (retained ? drawnCutLogRunIdsRef.current.has(run.id) : !nativeSelected && truncatedRunIds.has(run.id)) {
        cutLogRunIds.add(run.id);
      }
    }
    // Keep the original attempt in place; omit only identity-and-payload-equal replay groups.
    // Whole groups prevent a replayed call being removed while its changed result survives alone.
    const groupKey = (entry: TranscriptEntry) => entry.kind === "assistant" || entry.kind === "thinking"
      ? entry.itemId && `${entry.kind}:${entry.channel}:${entry.itemId}`
      : entry.kind === "tool_call" || entry.kind === "tool_result" ? entry.toolUseId && `tool:${entry.toolUseId}` : undefined;
    const groups = (entries: readonly TranscriptEntry[]) => {
      const grouped = new Map<string, TranscriptEntry[]>();
      for (const entry of entries) {
        const key = groupKey(entry);
        if (!key) continue;
        const group = grouped.get(key) ?? [];
        group.push(entry);
        grouped.set(key, group);
      }
      return grouped;
    };
    const rawTranscriptByRun = new Map([...next].map(([id, entries]) => {
      const prior = new Set((runChainIdsById.get(id) ?? []).slice(0, -1).flatMap(previous =>
        [...groups(next.get(previous) ?? []).values()].map(group => JSON.stringify(group))));
      const replayed = new Set([...groups(entries)].filter(([, group]) => prior.has(JSON.stringify(group))).map(([key]) => key));
      return [id, entries.filter(entry => !replayed.has(groupKey(entry) ?? ""))];
    }));
    return { rawTranscriptByRun, cutLogRunIds };
  }, [
    runChainIdsById,
    selectedTranscriptByRun,
    transcriptRuns,
    nativeTranscriptByRun,
    hydratedNativeRunIds,
    nativeTranscriptErrorsByRun,
    hydratedLogRunIds,
    logErrorsByRun,
    truncatedRunIds,
  ]);
  // Hydration flags include real initial reads. Do not call an in-flight read
  // unavailable merely because its reveal budget expired. Once no read is
  // pending, a terminal run with no usable source needs its own honest note.
  const unavailableRunIds = useMemo(() => new Set(transcriptRuns.filter(run =>
    historyWaitExpired && isTerminalRunStatus(run.status) &&
    !logsAreInitiallyHydrating && !(run.runtimeMode === "native" && nativeEventsAreInitiallyHydrating) &&
    (!logHydrated(run.id) || (run.runtimeMode === "native" && !nativeHydrated(run.id))) &&
    !(nativeHydrated(run.id) && nativeTranscriptByRun.get(run.id)?.length) &&
    !rawTranscriptByRun.get(run.id)?.length &&
    !nativeTranscriptErrorsByRun.has(run.id) && !logErrorsByRun?.has(run.id),
  ).map(run => run.id)), [transcriptRuns, historyWaitExpired, logsAreInitiallyHydrating,
    nativeEventsAreInitiallyHydrating, hydratedLogRunIds, hydratedNativeRunIds,
    nativeTranscriptByRun, rawTranscriptByRun, nativeTranscriptErrorsByRun, logErrorsByRun]);
  const deliveryPointsByRun = useMemo(() => new Map(runs.map(run => {
    const reads = [activeRun?.id === run.id ? activeRun : undefined,
      liveRuns?.find(live => live.id === run.id), linkedRunMetaById.get(run.id),
      settlingRun?.id === run.id ? settlingRun : undefined];
    const start = reads.find(read => read?.startedAt)?.startedAt ?? reads.find(read => read?.createdAt)?.createdAt;
    const delivery = steeringDeliveryPoints(rawTranscriptByRun.get(run.id) ?? [], start ? toMs(start) : undefined);
    // A fresher text log can supply output without carrying the opening read.
    delivery.opening ??= steeringDeliveryPoints(nativeTranscriptByRun.get(run.id) ?? []).opening;
    return [run.id, delivery];
  })), [runs, rawTranscriptByRun, nativeTranscriptByRun, activeRun, liveRuns, linkedRunMetaById, settlingRun]);
  const tailOwner = liveRun ?? settlingRun;
  // Ask about this run before testing for rows: a replay can temporarily clear the raw map.
  const heldPaperclipRunnerRunId = tailOwner &&
    isNativePaperclipRunnerRun(liveRun ?? runs.find(run => run.id === tailOwner.id)) ? tailOwner.id : null;
  const tailOwnerStartedAtMs = tailOwner ? toMs(tailOwner.startedAt ?? tailOwner.createdAt) : null;
  const heldRunnerResult = heldPaperclipRunnerRunId ? linkedRunMetaById.get(heldPaperclipRunnerRunId)?.resultJson : null;
  const heldRunnerAwaitingContinuation = Boolean(heldPaperclipRunnerRunId && (
    acceptedSemanticResultDisposition(heldRunnerResult) === "yielded" ||
    interactions?.some((interaction) => interaction.sourceRunId === heldPaperclipRunnerRunId && interaction.status === "pending")
  ));
  const heldRunnerWaitSummary = acceptedSemanticResultSummary(heldRunnerResult);
  const { finalText: heldPaperclipRunnerFinalText, requireMatchingFinalText: matchRunnerFinal, replayEntries } = usePaperclipRunnerTaskCommentPresentation({
    runId: heldPaperclipRunnerRunId,
    provider: tailOwner ? agentMap?.get(tailOwner.agentId)?.adapterConfig?.provider : undefined,
    entries: heldPaperclipRunnerRunId ? rawTranscriptByRun.get(heldPaperclipRunnerRunId) : undefined,
    terminalHydrated: heldPaperclipRunnerRunId !== null && terminalHydratedRunIds.has(heldPaperclipRunnerRunId),
    awaitingContinuation: heldRunnerAwaitingContinuation,
    waitSummary: heldRunnerWaitSummary,
  });
  // Keep replayed presentation separate from the source of delivery receipts.
  const replayedTranscriptByRun = useMemo(() => heldPaperclipRunnerRunId && replayEntries
    ? new Map(rawTranscriptByRun).set(heldPaperclipRunnerRunId, replayEntries)
    : rawTranscriptByRun, [rawTranscriptByRun, heldPaperclipRunnerRunId, replayEntries]);
  // Fork: a turn that Paperclip stopped for want of progress reads as the agent left it.
  const transcriptByRun = useMemo(() => withoutStoppedByNobody(replayedTranscriptByRun, stalledTurnRunIds(comments)), [replayedTranscriptByRun, comments]);
  const tailHasTranscript = tailOwner != null && (transcriptByRun.get(tailOwner.id)?.length ?? 0) > 0;
  const requireMatchingFinalText = matchRunnerFinal && Boolean(liveRun || tailHasTranscript);
  const compactReasoningByRun = useMemo(() => new Map(runs.flatMap(run => {
    const marks = linkedRunMetaById.get(run.id)?.workPreview;
    const read = !fullToolDisplay && (compactNativeRunIds.has(run.id) || deferredTranscriptRunIds.has(run.id));
    if (!companyId || !reasoningViewerId || !isNativePaperclipRunnerRun(run) || run.status !== "succeeded" ||
        placedWorkRunIds.has(run.id) || (!read && !inspectedRunIds.has(run.id)) ||
        terminalFullRunIds?.has(run.id) || !marks?.some(mark => mark.kind === "reasoning") ||
        transcriptByRun.get(run.id)?.some(entry => entry.kind === "thinking" && entry.text.trim())) return [];
    return [[run.id, { marks, source: { companyId, viewerId: reasoningViewerId, runId: run.id, read, startedAt: run.createdAt ? toMs(run.createdAt) : 0 } }] as const];
  })), [runs, companyId, reasoningViewerId, linkedRunMetaById, compactNativeRunIds, deferredTranscriptRunIds,
    fullToolDisplay, placedWorkRunIds, inspectedRunIds, terminalFullRunIds, transcriptByRun]);

  useCompanyLiveEvent((event) => {
    const { runId, status } = event.payload;
    // A failed attempt can precede its automatic retry. The linked-run read
    // invalidated by this event can show their relationship; the socket can't.
    if (status === "failed" || status === "timed_out") return;
    if (event.companyId === companyId && event.type === "heartbeat.run.status" &&
      typeof runId === "string" && typeof status === "string" && isTerminalRunStatus(status) &&
      (runs.some((run) => run.id === runId) || queuedMessageQueue?.targetRunId === runId || statusSend?.deferredRunId === runId))
      setTerminalStatuses((current) => new Map(current).set(runId, status));
  });
  // Recovery owns status, never a predecessor's saved activity or reply.
  // The attempts whose ending belongs to the recovery or to the retry that followed, whatever of
  // their history is loaded (opening an attempt's work never adds a second ending to its request).
  const endingOwnedElsewhereIds = useMemo(() => {
    const covered = new Set([...runChainIdsById.values()].flatMap(ids => ids.slice(0, -1)));
    if (props.interruption?.responsibility === "system" &&
      ["working", "retry_scheduled", "failed"].includes(props.interruption.state)) {
      for (const id of props.interruption.sourceRunIds) covered.add(id);
    }
    return new Set(runs.filter(run => covered.has(run.id) && !isUserStop(run.id) &&
      ["failed", "cancelled", "timed_out", "interrupted"].includes(terminalStatuses.get(run.id) ?? run.status)).map(run => run.id));
  }, [runChainIdsById, props.interruption, runs, isUserStop, terminalStatuses]);
  const coveredAttemptIds = useMemo(() => new Set([...endingOwnedElsewhereIds].filter(id =>
    !transcriptToTaskChatItems(transcriptByRun.get(id) ?? [], { runId: id, running: false }).length)),
  [endingOwnedElsewhereIds, transcriptByRun]);
  const stoppingReply = !!liveRun && !isTerminalRunStatus(linkedRunMetaById.get(liveRun.id)?.status ?? liveRun.status) &&
    (stoppingRunId === liveRun.id || (stopPending && stoppedRunIds.has(liveRun.id)) || Boolean(linkedRunMetaById.get(liveRun.id)?.resultJson?.personStop));
  settledLegacyCache.useRecordEffect({
    transcriptByRun: logTranscriptByRun,
    hydratedLogRunIds: recordableLogRunIds,
    truncatedRunIds: rawTruncatedRunIds,
    logErrorsByRun,
  });

  // Runs observed non-terminal while mounted: their turns ANIMATE the fold when
  // they settle. Runs already terminal at mount collapse instantly.
  useEffect(() => {
    if (liveRun) liveSeenRef.current.add(liveRun.id);
  }, [liveRun]);

  // Each terminal run's turn anchors immediately after the run's last comment
  // (its reply bubble), via the comment.runId linkage — the summary line lands
  // below the bubble, where the live "Running…" pill sat. A run with no linked
  // comment (stopped run, or reply not yet fetched) instead slots into the
  // backbone chronologically at its start time (PAP-367).
  const lastCommentIdByRun = useMemo(() => {
    const map = new Map<string, string>();
    for (const comment of projectedComments) {
      const runId = replyRunId(comment);
      if (comment.deletedAt || !runId || !comment.id) continue;
      map.set(runId, comment.id);
    }
    // A settled Paperclip turn normally attaches to its durable final reply.
    // Same-turn steering splits that causal interval into timestamped segments,
    // so each segment must stay unanchored and interleave around the injected
    // human bubble through the chronological assembler.
    for (const comment of projectedComments) {
      const runId = comment.steeredIntoRunId;
      if (!comment.deletedAt && runId && comment.conversationAnchorAt) {
        map.delete(runId);
      }
    }
    return map;
  }, [projectedComments]);

  // Native saved keys carry the same question IDs as continuousReplies, even
  // when the comment query beats the run receipt (or the question's own page).
  const nativeReplyKeysByCommentId = useMemo(() => {
    const knownIds = new Set([...commentsById.keys(), ...[...requestCommentByRun.values()].filter((id): id is string => Boolean(id))]);
    const result = new Map<string, { runId: string; itemId: string; questionIds: string[] }>();
    for (const comment of comments) {
      const key = nativeReplyKey(comment, knownIds);
      if (key) result.set(comment.id, key);
    }
    return result;
  }, [comments, commentsById, requestCommentByRun]);

  const savedStopMarkerOwners = useMemo(() => {
    const owners = new Map<string, string>();
    for (const comment of projectedComments) {
      const receipt = comment.stoppedFinalReceipt;
      if (typeof receipt?.sourceEventId !== "string" || !receipt.sourceEventId.trim() || receipt.commentId !== comment.id ||
          receipt.runId !== comment.createdByRunId || !isSavedStopMarkerCandidate(comment, receipt.runId)) continue;
      const resultJson = linkedRunMetaById.get(receipt.runId)?.resultJson;
      const compact = resultJson?.stoppedFinalReceipt as { commentId?: unknown; sourceEventId?: unknown } | undefined;
      const completion = transcriptByRun.get(receipt.runId)?.find(entry => entry.contentVersion?.sourceEventId === receipt.sourceEventId);
      // Contradictory ownership preserves the comment; missing transcript does not weaken its receipt.
      if ((compact?.commentId === comment.id && compact.sourceEventId !== receipt.sourceEventId) ||
          (completion && (completion.kind !== "assistant" || completion.channel !== "final" || completion.delta ||
            completion.text !== "Stopped." || !completion.itemId?.endsWith(":stopped"))) ||
          hasConflictingStopMarkerOwner(comment, receipt.runId, resultJson, nativeReplyKeysByCommentId.get(comment.id)?.itemId,
            completion?.kind === "assistant" ? completion.itemId : undefined)) continue;
      owners.set(comment.id, receipt.runId);
    }
    return owners;
  }, [projectedComments, linkedRunMetaById, transcriptByRun, nativeReplyKeysByCommentId]);

  // A finished UNKNOWN run has no read boundary to recover. Its saved answer
  // credit chooses drawing order only; it must not invent a heard point.
  const finishedUnknownRunIds = useMemo(() => new Set(runs.filter(run =>
    isTerminalRunStatus(run.status) && activeRun?.id !== run.id &&
    !liveRuns?.some(live => live.id === run.id) &&
    (deliveryPointsByRun.get(run.id)?.protocol ?? "UNKNOWN") === "UNKNOWN",
  ).map(run => run.id)), [runs, activeRun, liveRuns, deliveryPointsByRun]);

  // Preserve already-sealed older answer groups, without inventing a heard point.
  const sealedHistoricalInputs = useMemo(() => {
    const ids = new Set<string>();
    for (const key of nativeReplyKeysByCommentId.values()) {
      const run = linkedRunMetaById.get(key.runId);
      if (finishedUnknownRunIds.has(key.runId)) {
        for (const id of key.questionIds) ids.add(id);
      } else if (run && isTerminalRunStatus(run.status) && activeRun?.id !== key.runId &&
          !liveRuns?.some(live => live.id === key.runId) && (linkedRuns ?? []).some(later => later.agentId === run.agentId && toMs(later.createdAt) > toMs(run.createdAt)))
        for (const id of key.questionIds) if (toMs(commentsById.get(id)?.createdAt) <= toMs(run.finishedAt)) ids.add(id);
    }
    return ids;
  }, [nativeReplyKeysByCommentId, linkedRunMetaById, activeRun, liveRuns, linkedRuns, commentsById, finishedUnknownRunIds]);

  // One heard result owns pin/fade, segmentation, saved text and work placement.
  const lastHeardPoints = useRef<{ issueId: string | null; points: RunHeardPoint[]; owners: Map<string, string> }>({ issueId, points: [], owners: new Map() });
  const { points: heardPoints, owners: inputRunIds } = useMemo(() => {
    const safe = new Map((lastHeardPoints.current.issueId === issueId ? lastHeardPoints.current.points : [])
      .filter(point => runs.some(run => run.id === point.runId)).map(point => [`${point.runId}:${point.questionId}`, point]));
    const owners = new Map([...(lastHeardPoints.current.issueId === issueId ? lastHeardPoints.current.owners : [])]
      .filter(([, id]) => runs.some(run => run.id === id)));
    for (const comment of comments) {
      if (comment.authorType !== "user") continue;
      const owner = owners.get(comment.id) ?? owners.get(comment.clientId ?? "") ??
        (comment.clientStatus || comment.id.startsWith("optimistic-") ? activeRun?.id : undefined);
      if (owner) { owners.set(comment.id, owner); if (comment.clientId) owners.set(comment.clientId, owner); }
    }
    for (const run of runs) {
      for (const entry of rawTranscriptByRun.get(run.id) ?? []) {
        const event = entry.steeringEvent;
        if (event?.kind === "ack" && event.commentId) owners.set(event.commentId, run.id);
      }
      const delivery = deliveryPointsByRun.get(run.id) ?? steeringDeliveryPoints([]);
      if (delivery.hasInputs) for (const [id, point] of safe)
        if (point.runId === run.id && point.identity.startsWith("ack:")) safe.delete(id);
      // Status-only live reads must not erase receipts carried by another read.
      // Merge by input identity, never by the ACK event's own sequence number.
      const receipts: Record<string, { acknowledgedAt?: string; afterEventSeq?: number }> = {};
      for (const read of [linkedRunMetaById.get(run.id), ...(liveRuns ?? []).filter(live => live.id === run.id),
        ...(activeRun?.id === run.id ? [activeRun] : [])]) {
        const acknowledgements = read?.resultJson?.queuedSteeringAcknowledgements as typeof receipts | undefined;
        for (const [id, receipt] of Object.entries(acknowledgements ?? {}))
          if (receipt) receipts[id] = { ...receipts[id], ...receipt };
      }
      for (const id of Object.keys(receipts ?? {})) owners.set(id, run.id);
      for (const [questionId, point] of heardDeliveryPoints(delivery, receipts))
        safe.set(`${run.id}:${questionId}`, { ...point, runId: run.id, questionId });
    }
    const points = [...safe.values()].sort((a, b) => a.runId.localeCompare(b.runId) ||
      (a.afterEventSeq ?? Infinity) - (b.afterEventSeq ?? Infinity) || a.atMs - b.atMs || a.questionId.localeCompare(b.questionId));
    for (const point of points) owners.set(point.questionId, point.runId);
    for (const id of owners.keys()) if (id.startsWith("optimistic-") && !commentsById.has(id)) owners.delete(id);
    return { points, owners };
  }, [issueId, runs, linkedRuns, liveRuns, activeRun, linkedRunMetaById, rawTranscriptByRun, deliveryPointsByRun, comments, commentsById]);
  useLayoutEffect(() => { lastHeardPoints.current = { issueId, points: heardPoints, owners: inputRunIds }; }, [issueId, heardPoints, inputRunIds]);
  const inputHeardPoints = useMemo(() => new Map(heardPoints.map(point => [point.questionId, point])), [heardPoints]);

  const placementItemRuns = useMemo(() => {
    const result = new Map<string, string>();
    for (const event of props.creationActivity ?? []) {
      if (!event.runId) continue;
      if (event.action === "project.created") result.set(`project-created:${event.entityId}`, event.runId);
      if (event.action === "company.skill_created") result.set(`skill-created:${event.entityId}`, event.runId);
    }
    for (const task of props.createdTasks ?? []) if (task.createdFrom?.run?.id) result.set(`task-created:${task.id}`, task.createdFrom.run.id);
    for (const comment of comments) {
      if (comment.authorType !== "system" && comment.presentation?.kind !== "system_notice") continue;
      const runId = comment.createdByRunId ?? comment.metadata?.sourceRunId;
      if (runId) result.set(comment.id, runId);
    }
    return result;
  }, [props.creationActivity, props.createdTasks, comments]);
  const placementRunIdentities = useMemo(() => new Map(runs.map(run => {
    const meta = linkedRunMetaById.get(run.id);
    const agent = meta?.agentId ? agentMap?.get(meta.agentId) : undefined;
    return [run.id, <TaskChatAgentIdentity key={run.id} agentName={meta?.agentName ?? agent?.name ?? "Agent"} agentIcon={agent?.icon} agent={agent} />] as const;
  })), [runs, linkedRunMetaById, agentMap]);

  // Explicit saved question slots affect drawing only. In particular they do
  // not alter segment ownership, response selection, clocks or live controls.
  const savedAnswerPlacements = useMemo<SavedAnswerPlacement[]>(() => {
    const answers: SavedAnswerPlacement[] = [];
    for (const comment of comments) {
      if (comment.deletedAt || comment.authorType !== "agent" || comment.presentation?.kind === "system_notice") continue;
      const key = nativeReplyKeysByCommentId.get(comment.id);
      if (!key?.questionIds.length) continue;
      const questions = key.questionIds.map(id => commentsById.get(id));
      // Missing/unknown slots retain the baseline rendering, without guessing
      // from an ACK, a read cursor or the time the answer was saved.
      if (questions.some(question => !question || question.deletedAt)) continue;
      let question = questions.reduce((latest, candidate) => {
        const latestHeard = inputHeardPoints.get(latest!.id);
        const candidateHeard = inputHeardPoints.get(candidate!.id);
        const heardOrder = latestHeard?.runId === key.runId && candidateHeard?.runId === key.runId
          ? (candidateHeard.afterEventSeq ?? Infinity) - (latestHeard.afterEventSeq ?? Infinity) || candidateHeard.atMs - latestHeard.atMs
          : 0;
        const order = heardOrder || toMs(candidate!.createdAt) - toMs(latest!.createdAt) || candidate!.id.localeCompare(latest!.id);
        return order > 0 ? candidate : latest;
      })!;
      const nativeAnswer = rawTranscriptByRun.get(key.runId)?.find(entry => entry.kind === "assistant" && entry.itemId === key.itemId && entry.channel !== "progress");
      const authoredAtMs = nativeAnswer?.kind === "assistant" ? Date.parse(nativeAnswer.firstSeenAt ?? nativeAnswer.ts) : undefined;
      // Saved attribution identifies the answer, not its drawing position.
      // Keep the run's own output in authored order even before a later
      // input's receipt arrives. Hearing that input changes its interleaving,
      // not the relative order of already-drawn answers and work.
      const chronological = authoredAtMs !== undefined && Number.isFinite(authoredAtMs);
      if (authoredAtMs !== undefined && Number.isFinite(authoredAtMs) &&
          (!sealedHistoricalInputs.has(question.id) || heardPoints.some(point => point.runId === key.runId))) {
        // Credit names the answer; its first authored event chooses the slot.
        const openingId = requestCommentByRun.get(key.runId) ?? linkedRunMetaById.get(key.runId)?.firstTurnCommentIds?.[0];
        // Opening inputs share one heard point. A joint answer belongs after
        // the last named opening input, not the first request in that batch.
        const openingIds = new Set([openingId, ...(linkedRunMetaById.get(key.runId)?.firstTurnCommentIds ?? [])]);
        question = questions.filter(candidate => openingIds.has(candidate!.id) ||
          (candidate!.consumedByRunId === key.runId && !candidate!.steeredIntoRunId))
          .reduce((latest, candidate) => toMs(candidate!.createdAt) > toMs(latest!.createdAt) ||
            (toMs(candidate!.createdAt) === toMs(latest!.createdAt) && candidate!.id > latest!.id) ? candidate : latest,
          commentsById.get(openingId ?? "") ?? question)!;
        const orderedHeardPoints = [...heardPoints].sort((a, b) =>
          (a.afterEventSeq ?? Infinity) - (b.afterEventSeq ?? Infinity) || a.atMs - b.atMs ||
          toMs(commentsById.get(a.questionId)?.createdAt) - toMs(commentsById.get(b.questionId)?.createdAt) || a.questionId.localeCompare(b.questionId));
        for (const point of orderedHeardPoints) {
          if (point.runId !== key.runId || authoredBeforeHeard(authoredAtMs, nativeAnswer ? transcriptAuthoredCursor(nativeAnswer) : undefined, point)) continue;
          const heardQuestion = commentsById.get(point.questionId);
          if (heardQuestion && !heardQuestion.deletedAt) question = heardQuestion;
        }
      }
      answers.push({ answerId: comment.id, questionId: question.id, chronological, runId: key.runId, transcriptPrefix: `${key.runId}:msg:${key.itemId}:`, atMs: toMs(comment.createdAt),
        authoredAtMs: Number.isFinite(authoredAtMs) ? authoredAtMs : undefined });
    }
    return answers.sort((a, b) => toMs(commentsById.get(a.answerId)?.createdAt) - toMs(commentsById.get(b.answerId)?.createdAt) || a.answerId.localeCompare(b.answerId));
  }, [comments, commentsById, nativeReplyKeysByCommentId, rawTranscriptByRun, heardPoints, inputHeardPoints, requestCommentByRun, linkedRunMetaById, sealedHistoricalInputs]);

  const openingInputsByRun = useMemo(() => {
    const inputs = new Map<string, { questionIds: Set<string>; atMs: number; placementMs: number; read?: boolean }>();
    for (const run of runs) {
      const meta = linkedRunMetaById.get(run.id);
      const readMs = deliveryPointsByRun.get(run.id)?.opening?.atMs;
      // The first input is the stable opening position. A run can be admitted
      // before a later comment joins its starting input; admission is too early.
      // Older packs retain their original placement, never an ACK boundary.
      const atMs = readMs && Number.isFinite(readMs) ? readMs : toMs(meta?.createdAt ?? run.createdAt);
      inputs.set(run.id, {
        atMs,
        placementMs: atMs,
        ...(readMs && Number.isFinite(readMs) ? { read: true } : {}),
        questionIds: new Set([requestCommentByRun.get(run.id), ...(meta?.firstTurnCommentIds ?? [])]
          .filter((id): id is string => Boolean(id))),
      });
    }
    // IssueDetail also exposes the structured first-turn/starting-request
    // provenance on comments before the polled run receipt catches up.
    for (const comment of comments) if (comment.consumedByRunId && !comment.steeredIntoRunId) {
      inputs.get(comment.consumedByRunId)?.questionIds.add(comment.id);
    }
    // A retained session's first read (or admission) can predate this request.
    // Bound only opening placement by every loaded starting input's send time;
    // keep the read clock and all later session-read splits unchanged.
    for (const [runId, input] of inputs) for (const id of input.questionIds) {
      const comment = commentsById.get(id);
      if (!comment || comment.deletedAt) continue;
      // Until the run's own read of its opening input arrives, a chat follow-up that waited for this run is drawn
      // at the run's start (its saved anchor, as commentAnchor places it), and the opening work after it. A read
      // keeps its own position, as before.
      const savedAnchorMs = !input.read && conversationMode && comment.followUpRequested && comment.consumedByRunId === runId &&
        !comment.steeredIntoRunId && comment.conversationAnchorAt ? toMs(comment.conversationAnchorAt) : 0;
      input.placementMs = Math.max(input.placementMs, toMs(comment.createdAt), Number.isFinite(savedAnchorMs) ? savedAnchorMs : 0);
    }
    return inputs;
  }, [runs, linkedRunMetaById, deliveryPointsByRun, requestCommentByRun, comments, commentsById, conversationMode]);

  // A scheduled run may have no live record or transcript yet. Give the wait to the
  // single status line, not to each segment of the preceding turn or the live tail.
  const continuation = useMemo(() => {
    const schedule = props.scheduledRetry;
    // The task can arrive before its run window. Never replace a newer run with an old schedule.
    const compact = schedule && !linkedRunMetaById.has(schedule.runId) &&
      (!newestLinkedRun || newestLinkedRun.runId === schedule.retryOfRunId) ? schedule : null;
    const current: LinkedRun | undefined = liveRun
      ? linkedRunMetaById.get(liveRun.id) ?? { ...liveRun, runId: liveRun.id } : newestLinkedRun;
    const run = compact && !liveRun ? { ...compact, execution: undefined, agentName: compact.agentName ?? undefined } : current;
    if (!run) return null;
    const scheduled = schedule?.runId === run.runId ? schedule : null;
    const interruption = props.interruption?.observedRunId === run.runId ? props.interruption : null;
    const execution = run.execution ?? liveRun?.execution;
    const parentId = run.retryOfRunId ?? execution?.predecessorRunId ?? scheduled?.retryOfRunId;
    const parentObservation = parentId && props.interruption?.observedRunId === parentId ? props.interruption : null;
    const parentStatus = parentId ? terminalStatuses.get(parentId) ?? linkedRunMetaById.get(parentId)?.status ?? parentObservation?.observedRunStatus : undefined;
    const noLongerWaiting = liveRun?.status === "running" || liveRun?.startedAt || terminalStatuses.has(run.runId) ||
      run.status === "running" || isTerminalRunStatus(run.status) || statusRelevance.isHistoricalRun(run.runId) ||
      isUserStop(run.runId) || (parentId && isUserStop(parentId)) || parentObservation?.observedRunPersonStopped ||
      scheduled?.status === "running" || scheduled?.status === "cancelled" || interruption?.observedRunStatus === "running";
    // When the task still lists a schedule after start or Stop, retire its notices too.
    const candidate = noLongerWaiting && scheduled?.status === "scheduled_retry" ? scheduled : { ...run, execution };
    const wait = interruption?.observedRunStatus === "running" ? { ...interruption, observedRunStatus: undefined } : interruption;
    return isContinuationWait(candidate, parentStatus, wait, scheduled?.scheduledRetryReason)
      ? { runId: run.runId, pending: noLongerWaiting ? null : run } : null;
  }, [liveRun, linkedRunMetaById, newestLinkedRun, terminalStatuses, statusRelevance, isUserStop, props.scheduledRetry, props.interruption]);
  const continuationRun = continuation?.pending;

  const waitForRun = useCallback((id: string, status: string, execution: LinkedRun["execution"]) => {
    if (id === continuation?.runId) return null;
    const run = linkedRunMetaById.get(id);
    const started = (status === "queued" || status === "scheduled_retry" || status === "retry_scheduled") &&
      (run?.startedAt || run?.status === "running" || (props.scheduledRetry?.runId === id && props.scheduledRetry.status === "running"));
    return pendingRunWaitLabel(started ? "running" : status, execution,
      props.interruption?.observedRunId === id ? props.interruption : null);
  }, [continuation, linkedRunMetaById, props.scheduledRetry, props.interruption]);

  // A send is not a receipt. Keep unread mid-run input below the complete
  // rendered run (including its live tail and terminal notice). Recompute from
  // durable provenance on reload; never latch a browser-local delivery guess.
  const waitingInLogCommentIds = useSameEntries(currentWaitingInLogCommentIds ?? NONE_WAITING);
  // Fork: between two replies the queue can be read empty while the next message is on its way to the agent. A message seen
  // waiting here keeps its place below until a run has it, or for the moments the server needs to start that run: the
  // running reply can also take it by reading the chat, and then no run ever names it. After that, and after a reload,
  // the ordinary rules below decide.
  const seenWaitingInLog = useRef(new Map<string, number | null>());
  const [leftQueueRead, setLeftQueueRead] = useState(0);
  waitingInLogCommentIds.forEach(id => seenWaitingInLog.current.set(id, null));
  useEffect(() => {
    const left = [...seenWaitingInLog.current].filter(([id, at]) => at === null && !waitingInLogCommentIds.has(id));
    if (!left.length) return;
    for (const [id] of left) seenWaitingInLog.current.set(id, Date.now());
    window.setTimeout(() => setLeftQueueRead(read => read + 1), LEFT_QUEUE_GRACE_MS);
  }, [waitingInLogCommentIds]);
  const pinnedInputIds = useMemo(() => {
    const acknowledged = new Set(inputHeardPoints.keys());
    const queuedTargets = new Map([
      ...(queuedMessageQueue?.entries ?? []), ...(queuedMessageQueue?.pendingQueue?.entries ?? []),
    ].map(entry => [entry.comment.id, queuedMessageQueue?.targetRunId]));
    const runsById = new Map(runs.map(run => [run.id, run]));
    // Positive evidence that a run took its opening input: its read of it, agent work it drew, a saved answer, or
    // its success. An end alone is not: a run can be cancelled or fail before its provider ever starts (a busy connection).
    const runTookOpening = (runId: string) => Boolean(deliveryPointsByRun.get(runId)?.opening) ||
      runsById.get(runId)?.status === "succeeded" || (replyCommentsByRun.get(runId)?.length ?? 0) > 0 ||
      [rawTranscriptByRun.get(runId), nativeTranscriptByRun.get(runId)].some(entries => entries?.some(entry => !entry.steeringEvent &&
        (entry.kind === "thinking" || entry.kind === "tool_call" || entry.kind === "tool_result" || entry.kind === "diff" ||
          (entry.kind === "assistant" && Boolean(entry.text.trim())))));
    const pinned = new Set<string>();
    let olderUnheard = false;
    for (const comment of [...comments].sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt) || a.id.localeCompare(b.id))) {
      if (comment.deletedAt || comment.authorType !== "user" || comment.conversationSessionGeneration != null || returnedCommentIds.has(comment.id) || acknowledged.has(comment.id) || sealedHistoricalInputs.has(comment.id)) continue;
      // Fork: a message that waits in the log stays below everything already delivered, in the order sent.
      if (waitingInLogCommentIds.has(comment.id) ||
        (justWaited(seenWaitingInLog.current.get(comment.id)) && !comment.consumedByRunId && !comment.steeredIntoRunId &&
          !runs.some(run => openingInputsByRun.get(run.id)?.questionIds.has(comment.id)))) {
        pinned.add(comment.id);
        olderUnheard = true;
        continue;
      }
      const runId = comment.steeredIntoRunId ?? comment.queueTargetRunId ?? queuedTargets.get(comment.id) ?? inputRunIds.get(comment.id);
      // Without answer credit, a finished UNKNOWN run keeps ordinary time order.
      // Only a live UNKNOWN run can leave its unread input faded at the tail.
      const afterStop = queuedMessageQueue?.afterStopCommentIds?.has(comment.id);
      if (!afterStop && runId && finishedUnknownRunIds.has(runId)) continue;
      // A run whose prompt names this message has it once it shows it took it (runTookOpening; a read can come much
      // later). The consumer row can lag or name a retried attempt that never started, so judge every naming run
      // but the one the message was steered into: a later run can open with it. No evidence, no release.
      const heardOpening = runs.some(candidate => candidate.id !== comment.steeredIntoRunId &&
        (openingInputsByRun.get(candidate.id)?.questionIds.has(comment.id) || linkedRunMetaById.get(candidate.id)?.wakeCommentIds?.includes(comment.id)) &&
        runTookOpening(candidate.id));
      if (heardOpening) continue;
      const run = runId ? runsById.get(runId) : undefined;
      const midRun = run && !openingInputsByRun.get(run.id)?.questionIds.has(comment.id) &&
        toMs(comment.createdAt) > toMs(run.createdAt);
      // An admission (or a newer send with no run yet) is not its own receipt.
      // Until heard, later inputs join the same send-ordered pending tail.
      if (afterStop || midRun || olderUnheard) {
        pinned.add(comment.id);
        olderUnheard = true;
      }
    }
    return pinned;
  }, [comments, runs, inputHeardPoints, inputRunIds, deliveryPointsByRun, openingInputsByRun, queuedMessageQueue, returnedCommentIds, sealedHistoricalInputs, finishedUnknownRunIds,
    rawTranscriptByRun, nativeTranscriptByRun, replyCommentsByRun, linkedRunMetaById, waitingInLogCommentIds, leftQueueRead]);

  // Fork: a message that waited here is drawn at the start of the run that opens with it, also before the saved anchor that
  // says the same arrives; without this it would jump above the reply it waited for.
  const waitedInputRunStarts = useSameEntries(useMemo(() => new Map((conversationMode ? comments : []).flatMap(comment => {
    if (!seenWaitingInLog.current.has(comment.id) || pinnedInputIds.has(comment.id) || comment.conversationAnchorAt || comment.steeredIntoRunId) return [];
    const run = runs.find(run => openingInputsByRun.get(run.id)?.questionIds.has(comment.id));
    return run ? [[comment.id, toMs(run.createdAt)] as const] : [];
  })), [conversationMode, comments, runs, openingInputsByRun, pinnedInputIds]));

  // Fork: the one order of the messages persons sent in a chat, for the waiting and the delivered alike. It is the order
  // sent, unless the waiting ones were put into another order. Then those that open a reply of their own stand in the order
  // the server delivers them, also after delivery, and one the running reply took stands after the last one sent before it.
  const waitingOrder = useRef<string[]>([]);
  const inputOrder = useSameEntries(useMemo(() => {
    if (!conversationMode) return NO_INPUT_ORDER;
    const openedAt = new Map(runs.flatMap(run => [...(openingInputsByRun.get(run.id)?.questionIds ?? [])].map(id => [id, toMs(run.createdAt)] as const)));
    const openedBy = new Map(runs.flatMap(run => [...(openingInputsByRun.get(run.id)?.questionIds ?? [])].map(id => [id, run.id] as const)));
    // The waiting ones as last known: one that just left the queue keeps its place until its run is named.
    const listed = [...new Set([...(serverQueueOrder ?? []), ...(queuedMessageQueue?.entries ?? []).map(({ comment }) => comment.id)])];
    const known = new Set(waitingOrder.current);
    const moved = listed.filter(id => known.has(id));
    const listedNow = new Set(listed);
    waitingOrder.current = [...waitingOrder.current.map(id => listedNow.has(id) ? moved.shift()! : id), ...listed.filter(id => !known.has(id))];
    const place = new Map(waitingOrder.current.map((id, index) => [id, index]));
    const messages = comments.filter(comment => !comment.deletedAt && comment.authorType === "user" && !returnedCommentIds.has(comment.id))
      .map(comment => {
        const sentAt = toMs(comment.createdAt);
        const steered = Boolean(comment.steeredIntoRunId) || inputHeardPoints.has(comment.id) && !openedAt.has(comment.id);
        const opened = openedAt.get(comment.id) ?? (comment.consumedByRunId
          ? toMs(comment.conversationAnchorAt ?? linkedRunMetaById.get(comment.consumedByRunId)?.createdAt ?? comment.createdAt) : undefined);
        // Delivered ones first, by their reply; then the waiting ones in their order; then one still on its way into the queue.
        const turn: [number, number, number?] | null = steered ? null : opened !== undefined ? [0, opened]
          : place.has(comment.id) ? [1, place.get(comment.id)!]
          : waitingInLogCommentIds.has(comment.id) ? [2, 0] : null;
        return { id: comment.id, sentAt, turn };
      }).sort((a, b) => a.sentAt - b.sentAt || a.id.localeCompare(b.id));
    // The page can learn of the later reply first: its reads of the queue and of the runs come apart. That a message still waited is
    // known up to the run that the last look at the queue waits for. A reply since then doesn't put it behind the later message,
    // unless the two were seen waiting in that order. Between two replies the look names no run: that it still lists the answered message says the same.
    const lookedBehind = runs.find(run => run.id === queuedMessageQueue?.targetRunId);
    const opened = messages.filter(message => message.turn?.[0] === 0);
    for (const waiting of messages) if (waiting.turn && waiting.turn[0] > 0) {
      const seenNow = listedNow.has(waiting.id) || waitingInLogCommentIds.has(waiting.id);
      const position = place.get(waiting.id);
      let nextStart: number | undefined;
      let beforeLaterSend = false;
      for (const reply of opened) {
        const start = reply.turn![1];
        if (seenNow && !listedNow.has(reply.id) && !(lookedBehind && openedBy.get(reply.id) !== lookedBehind.id && start > toMs(lookedBehind.createdAt))) continue;
        const other = place.get(reply.id);
        if (position !== undefined && other !== undefined) {
          if (position < other && (nextStart === undefined || start < nextStart)) nextStart = start;
        } else if (reply.sentAt > waiting.sentAt) beforeLaterSend = true;
      }
      // A missing reply keeps its queue position before the next known reply, not its original send time.
      if (nextStart !== undefined) waiting.turn = [0, nextStart, position! - place.size];
      else if (beforeLaterSend) waiting.turn = null;
    }
    const byTurn = messages.filter(message => message.turn).sort((a, b) => a.turn![0] - b.turn![0] || a.turn![1] - b.turn![1] ||
      (a.turn![2] ?? 0) - (b.turn![2] ?? 0) || a.sentAt - b.sentAt);
    const inSendOrder = byTurn.every((message, index) => index === 0 || message.sentAt >= byTurn[index - 1]!.sentAt);
    if (!inSendOrder) for (const message of messages) if (!message.turn) {
      byTurn.splice(byTurn.findLastIndex(other => other.sentAt <= message.sentAt) + 1, 0, message);
    }
    return new Map((inSendOrder ? messages : byTurn).map(({ id }, index) => [id, index] as const));
  }, [conversationMode, comments, returnedCommentIds, queuedMessageQueue, serverQueueOrder, runs, openingInputsByRun, inputHeardPoints, linkedRunMetaById, waitingInLogCommentIds]));

  const { steeringAnchorsByRun, steeringAnchorByCommentId: builtSteeringAnchorByCommentId, steeringSlotsByRun, steeringSlotByQuestionId, steeringOpeningSlotByCommentId } = useMemo(() => {
    type Slot = { id: string; atMs: number | undefined; readMs: number; afterEventSeq?: number };
    const steeringSlotsByRun = new Map<string, Slot[]>();
    const steeringAnchorByCommentId = new Map<string, number>();
    const steeringOpeningSlotByCommentId = new Map<string, { ms: number; rank: number }>();
    const sentBeforeOpeningByRun = new Map<string, { id: string; sentMs: number; openingMs: number }[]>();
    const steeringSlotByQuestionId = new Map<string, number>();
    const receiptsByCommentId = new Map([...inputRunIds].map(([id, runId]) => [id, { runId }]));
    for (const comment of comments) {
      if (comment.deletedAt) continue;
      // Delivery provenance, not the author, identifies steering input (which
      // may come from another agent or a bridge). Reserve identity here;
      // only the stream's read point can split activity.
      const receipt = receiptsByCommentId.get(comment.id);
      const runId = receipt?.runId ?? comment.steeredIntoRunId;
      if (runId) receiptsByCommentId.set(comment.id, { runId });
    }
    // Reserve the named question's slot before a lagging ACK query arrives.
    // These are server facts, not a browser memory of which query won a race.
    const reserveQuestions = (runId: string, questionIds: readonly string[]) => {
      const admissionMs = toMs(linkedRunMetaById.get(runId)?.createdAt);
      for (const id of questionIds) {
        if (openingInputsByRun.get(runId)?.questionIds.has(id) || receiptsByCommentId.has(id) || replyQuestions.interactionIds.has(id)) continue;
        const sentMs = toMs(commentsById.get(id)?.createdAt);
        // Earlier input belongs to the opening slot, including cards whose
        // continuation is a new run rather than an in-run steer.
        if (sentMs > 0 && sentMs <= admissionMs) continue;
        receiptsByCommentId.set(id, { runId });
      }
    };
    for (const run of linkedRuns ?? []) {
      const replies = run.resultJson?.continuousReplies;
      if (!replies || typeof replies !== "object" || Array.isArray(replies)) continue;
      for (const reply of Object.values(replies)) {
        const ids = (reply as { questionCommentIds?: unknown } | null)?.questionCommentIds;
        if (Array.isArray(ids)) reserveQuestions(run.runId, ids.filter((id): id is string => typeof id === "string"));
      }
    }
    for (const { runId, questionIds } of nativeReplyKeysByCommentId.values()) reserveQuestions(runId, questionIds);
    const interactionsById = new Map(interactions?.map(interaction => [interaction.id, interaction]));
    // Each question owns a slot; an unread reservation cannot split activity.
    for (const [commentId, { runId }] of receiptsByCommentId) {
      const point = inputHeardPoints.get(commentId);
      // The page may have taken a message for a steered one while it was on its way into the live run. Once it is one of
      // the turn's opening messages, and no steer of it was heard, it has no slot of its own.
      if (!point && openingInputsByRun.get(runId)?.questionIds.has(commentId)) continue;
      const read = point?.runId === runId ? point : undefined;
      // Unknown reserves a slot but cannot split output or release the pin.
      const readMs = read?.atMs ?? Infinity;
      const interaction = interactionsById.get(commentId);
      const sentMs = toMs(commentsById.get(commentId)?.createdAt ?? interaction?.resolvedAt ?? interaction?.createdAt) || read?.atMs;
      const atMs = sentMs;
      // A steered input sent before the session read the run's opening message still follows the opening's work.
      const opening = openingInputsByRun.get(runId);
      const openingMs = opening && !opening.questionIds.has(commentId) ? opening.placementMs : undefined;
      if (sentMs !== undefined && openingMs !== undefined && Number.isFinite(openingMs) && sentMs <= openingMs) {
        sentBeforeOpeningByRun.set(runId, [...(sentBeforeOpeningByRun.get(runId) ?? []), { id: commentId, sentMs, openingMs }]);
      }
      steeringAnchorByCommentId.set(commentId, readMs);
      const slots = steeringSlotsByRun.get(runId) ?? [];
      slots.push({ id: commentId, atMs, readMs, afterEventSeq: read?.afterEventSeq });
      steeringSlotsByRun.set(runId, slots);
    }
    const steeringAnchorsByRun = new Map<string, number[]>();
    for (const [runId, slots] of steeringSlotsByRun) {
      slots.sort((a, b) => (a.afterEventSeq ?? Infinity) - (b.afterEventSeq ?? Infinity) || a.readMs - b.readMs ||
        (a.atMs ?? Infinity) - (b.atMs ?? Infinity) || a.id.localeCompare(b.id));
      slots.forEach((slot, index) => steeringSlotByQuestionId.set(`${runId}:${slot.id}`, index + 1));
      steeringAnchorsByRun.set(runId, slots.map(slot => slot.readMs));
    }
    // Explicit slot order at the opening (no clock arithmetic): the opening's work, then each such input in send
    // order, each followed by its own slot's work. Inputs take even ranks; their slots' work takes the next odd rank.
    for (const inputs of sentBeforeOpeningByRun.values()) {
      inputs.sort((a, b) => a.sentMs - b.sentMs || a.id.localeCompare(b.id))
        .forEach(({ id, openingMs }, index) => steeringOpeningSlotByCommentId.set(id, { ms: openingMs, rank: 2 * (index + 1) }));
    }
    return { steeringAnchorsByRun, steeringAnchorByCommentId, steeringSlotsByRun, steeringSlotByQuestionId, steeringOpeningSlotByCommentId };
  }, [comments, commentsById, runs, linkedRuns, linkedRunMetaById, openingInputsByRun, nativeReplyKeysByCommentId, deliveryPointsByRun, inputHeardPoints, inputRunIds, replyQuestions, interactions]);
  const steeringAnchorByCommentId = useSameEntries(builtSteeringAnchorByCommentId);
  const runnerSegmentId = useCallback((runId: string, index: number) => {
    const slot = steeringSlotsByRun.get(runId)?.[index - 1];
    return `${runId}:turn:${slot ? `question:${slot.id}` : index}`;
  }, [steeringSlotsByRun]);

  const visibleQueuedMessageQueue = useMemo(() => {
    if (!queuedMessageQueue || waitingAnswerIds.size === 0) return queuedMessageQueue ?? emptyQueuedCommentQueue;
    // Outside chat or on a real hold, keep the receipt's actions. A Stop-held answer keeps the queue's own
    // instruction, which says what the person must do, so its row does not promise the next turn.
    const stopHeld = queuedMessageQueue.executionWait?.reason === "person_stop_answer";
    const relabel = (entry: IssueQueuedCommentQueue["entries"][number]): IssueQueuedCommentQueue["entries"][number] => {
      const { source } = entry;
      if (source?.kind !== "interaction" || !waitingAnswerIds.has(source.interactionId)) return entry;
      // The card's title comes from the receipt's own line ("Answered: <title>"). Without one the row keeps its
      // readable line; it is never replaced by a generic label.
      const line = source.summary?.trim() || entry.comment.body.split("\n")[0]?.trim() || "";
      const title = /^Answered:\s*\S/.test(line) ? line.replace(/^Answered:\s*/, "") : "";
      if (!title) return entry;
      // "Your" only for the person who answered; anyone else reads whose answers they are not.
      const answers = `${entry.comment.authorUserId != null && entry.comment.authorUserId === currentUserId ? "your answers" : "answers"} to “${title}”`;
      // Who reads it comes first: a long card title is what the row's length limit cuts.
      return { ...entry, source: { ...source, summary: stopHeld ? `${answers[0]!.toUpperCase()}${answers.slice(1)}`
        : `Waiting for ${answerReaderName}’s next turn: ${answers}` } };
    };
    const { pendingQueue } = queuedMessageQueue;
    return { ...queuedMessageQueue, entries: queuedMessageQueue.entries.map(relabel),
      pendingQueue: pendingQueue ? { ...pendingQueue, entries: pendingQueue.entries.map(relabel) } : pendingQueue };
  }, [queuedMessageQueue, emptyQueuedCommentQueue, waitingAnswerIds, answerReaderName, currentUserId]);

  // A diagnostic, once per message per page load: a message whose visible pin is 15 s old while a run linked to it
  // (by the run-history row or by the run's own snapshot) has drawn work. The clock starts when the pinned row is
  // drawn and the check runs at its deadline, then again on every render after it (new work, a read), never on a
  // poll. Ids and flags only; never the message text.
  const beaconSocketConnected = useHasCompanyLiveConnection(companyId);
  const pinnedSince = useRef(new Map<string, number>());
  // The two links are read from separate sources and never from a value derived from both: the window is the
  // run-history row (the issue's runs read); the snapshot is the run's own live context (live run, active run, or the
  // live run this page kept while it settled).
  const snapshotRequestsByRun = useMemo(() => {
    const byRun = new Map<string, Set<string>>();
    const add = (runId: string, ids: Array<string | null | undefined>) => {
      for (const id of ids) if (id) byRun.set(runId, (byRun.get(runId) ?? new Set<string>()).add(id));
    };
    for (const run of [...(liveRuns ?? []), ...(activeRun ? [activeRun] : [])]) add(run.id, [run.contextWakeCommentId, run.contextCommentId]);
    if (retainedSource) add(retainedSource.run.id, [retainedSource.requestId]);
    return byRun;
  }, [liveRuns, activeRun, retainedSource]);
  // Runs after every commit, once the DOM shows what this render drew; its deadline timer is replaced each time.
  useLayoutEffect(() => {
    if (!isBeaconId(companyId) || !isBeaconId(issueId)) return;
    const input = { pinnedInputIds, runs, deliveryPointsByRun, rawTranscriptByRun, nativeTranscriptByRun,
      linkedRunMetaById, snapshotRequestsByRun, socketConnected: beaconSocketConnected };
    let timer: number | undefined;
    const check = () => {
      const since = pinnedSince.current;
      const now = Date.now();
      let nextDue = Infinity;
      // Only a pin this page drew: the message row in the pinned tail, not a computed id that no row shows.
      const shown = new Set([...input.pinnedInputIds].filter(id => isBeaconId(id) &&
        document.querySelector(`[data-pinned-input][data-thread-anchor="${id}"]`) !== null));
      for (const id of [...since.keys()]) if (!shown.has(id)) since.delete(id);
      for (const id of shown) {
        if (!since.has(id)) since.set(id, now);
        if (pinnedMessageBeaconClaimed(id)) continue;
        const due = since.get(id)! + PINNED_MESSAGE_BEACON_AFTER_MS;
        if (now < due) { nextDue = Math.min(nextDue, due); continue; }
        const drewWork = (runId: string) => [input.rawTranscriptByRun.get(runId), input.nativeTranscriptByRun.get(runId)]
          .some(entries => entries?.some(entry => !entry.steeringEvent && (entry.kind === "thinking" || entry.kind === "tool_call" ||
            entry.kind === "tool_result" || entry.kind === "diff" || (entry.kind === "assistant" && Boolean(entry.text.trim())))));
        const linked = input.runs.flatMap(run => {
          const row = input.linkedRunMetaById.get(run.id);
          const linkedByWindow = Boolean(row && (row.wakeCommentId === id || row.contextCommentId === id ||
            row.wakeCommentIds?.includes(id) || row.firstTurnCommentIds?.includes(id)));
          const linkedBySnapshot = Boolean(input.snapshotRequestsByRun.get(run.id)?.has(id));
          return (linkedByWindow || linkedBySnapshot) && isBeaconId(run.id) ? [{ runId: run.id, linkedByWindow, linkedBySnapshot }] : [];
        });
        const hit = linked.find(candidate => drewWork(candidate.runId));
        if (!hit || !claimPinnedMessageBeacon(id)) continue;
        const row = input.linkedRunMetaById.get(hit.runId);
        void sendPinnedMessageBeacon(companyId, issueId, {
          commentId: id,
          runId: hit.runId,
          linkedByWindow: hit.linkedByWindow,
          linkedBySnapshot: hit.linkedBySnapshot,
          openingReadSeen: Boolean(input.deliveryPointsByRun.get(hit.runId)?.opening),
          outputSeen: true,
          windowRowStatus: beaconRunStatus(row?.status),
          windowRowStartedAt: Boolean(row?.startedAt),
          socketConnected: input.socketConnected,
          visibilityState: beaconVisibilityState(),
          secondsPinned: Math.min(86_400, Math.floor((now - since.get(id)!) / 1000)),
        }).catch(() => {});
      }
      if (nextDue < Infinity) timer = window.setTimeout(check, nextDue - now);
    };
    check();
    return () => window.clearTimeout(timer);
  });

  // Reply ownership comes from the server's question map (also encoded in the
  // saved native key). Neither browser storage nor the order in which history,
  // comments and ACKs arrived may choose a different slot on another device.
  const { continuousReplyPlacements, replyPlacementByCommentId } = useMemo(() => {
    const replyPlacementByCommentId = new Map<string, { segmentIndex: number; atMs: number }>();
    const placements = new Map<string, { bySegment: Map<number, string[]> }>();
    const authoredByKey = new Map<string, Extract<TranscriptEntry, { kind: "assistant" }>>();
    const authoredSlotsByRun = new Map<string, Map<string, number>>();
    for (const [runId, entries] of transcriptByRun) {
      const authoredSlots = new Map<string, number>();
      const slots = steeringSlotsByRun.get(runId) ?? [];
      splitTranscriptAtAnchors(entries, 0, slots.map(slot => slot.readMs),
        slots.map(slot => slot.afterEventSeq)).forEach((segment, index) => {
        for (const entry of segment.entries) if (entry.kind === "assistant" && entry.channel === "final" && entry.itemId) {
          if (!authoredSlots.has(entry.itemId)) authoredSlots.set(entry.itemId, index);
        }
      });
      authoredSlotsByRun.set(runId, authoredSlots);
      for (const entry of entries) {
        if (entry.kind !== "assistant" || !entry.itemId || toMs(entry.ts) <= 0) continue;
        const key = `native-final:${runId}:${entry.itemId}`;
        if (!authoredByKey.has(key)) authoredByKey.set(key, entry);
      }
    }
    const placementForRun = (runId: string) => {
      let placement = placements.get(runId);
      if (!placement) {
        placement = { bySegment: new Map() };
        placements.set(runId, placement);
      }
      return placement;
    };
    const runsById = new Map(runs.map(run => [run.id, run]));
    const placeReply = (commentId: string, runId: string, itemId: string | undefined, questionIds?: string[]) => {
      const comment = commentsById.get(commentId);
      if (comment && (comment.deletedAt || comment.authorType !== "agent" || comment.presentation?.kind === "system_notice")) return;
      const run = linkedRunMetaById.get(runId) ?? runsById.get(runId);
      const openingMs = openingInputsByRun.get(runId)?.placementMs || toMs(run?.createdAt) ||
        toMs(commentsById.get(requestCommentByRun.get(runId) ?? "")?.createdAt) || 1;
      // A resumed turn replies below ALL its attributed inputs. The server
      // freezes the IDs, not their order (explicit answers can name them in
      // any order). Select the last question in canonical send order when
      // the transcript is unavailable. If the item has already been authored,
      // its stream position below wins over later attribution metadata.
      const slots = steeringSlotsByRun.get(runId) ?? [];
      let questionSlot: number | undefined;
      for (const id of questionIds ?? []) {
        const index = steeringSlotByQuestionId.get(`${runId}:${id}`);
        if (index === undefined) continue;
        const slot = slots[index - 1]!;
        const previous = questionSlot === undefined ? undefined : slots[questionSlot - 1];
        if (!previous || slot.atMs === undefined || (previous.atMs !== undefined &&
            (slot.atMs > previous.atMs || (slot.atMs === previous.atMs && slot.id > previous.id)))) questionSlot = index;
      }
      // Legacy per-run (unsuffixed) completions belong to the opening request.
      // A saved answer needs no transcript wait: the server already supplies
      // its owner. Timeout, Stop and recovery therefore cannot change it.
      // A saved receipt may enrich already-authored text, never relocate it.
      const segmentIndex = (itemId ? authoredSlotsByRun.get(runId)?.get(itemId) : undefined) ?? questionSlot ?? 0;
      const nativeAnswer = itemId ? authoredByKey.get(`native-final:${runId}:${itemId}`) : undefined;
      const authoredMs = nativeAnswer ? toMs(nativeAnswer.firstSeenAt ?? nativeAnswer.ts) : 0;
      const atMs = authoredMs || (segmentIndex === 0 ? openingMs : (slots[segmentIndex - 1]?.atMs ?? toMs(comment?.createdAt)));
      const placement = placementForRun(runId);
      if (comment && atMs !== undefined) {
        const replies = placement.bySegment.get(segmentIndex) ?? [];
        if (!replies.includes(commentId)) replies.push(commentId);
        placement.bySegment.set(segmentIndex, replies);
        replyPlacementByCommentId.set(commentId, { segmentIndex, atMs });
      }
    };
    for (const run of linkedRuns ?? []) {
      const replies = run.resultJson?.continuousReplies;
      if (!replies || typeof replies !== "object" || Array.isArray(replies)) continue;
      for (const [itemId, value] of Object.entries(replies)) {
        if (!value || typeof value !== "object") continue;
        const reply = value as { questionCommentIds?: unknown; commentId?: unknown };
        if (!Array.isArray(reply.questionCommentIds) || typeof reply.commentId !== "string" ||
          (commentsById.has(reply.commentId) && replyRunId(commentsById.get(reply.commentId)) !== run.runId)) continue;
        placeReply(reply.commentId, run.runId, itemId,
          reply.questionCommentIds.filter((id): id is string => typeof id === "string"));
      }
    }
    // The comment page can beat its receipt. Look up the native key, removing
    // optional suffixes longest-first, rather than scanning every transcript.
    for (const comment of comments) {
      const runId = replyRunId(comment);
      if (!runId || !comment.clientRequestId?.startsWith(`native-final:${runId}:`) ||
        replyPlacementByCommentId.has(comment.id)) continue;
      let key = comment.clientRequestId;
      const prefix = `native-final:${runId}:`;
      while (!authoredByKey.has(key) && key.lastIndexOf(":") >= prefix.length) {
        key = key.slice(0, key.lastIndexOf(":"));
      }
      const nativeKey = nativeReplyKeysByCommentId.get(comment.id);
      const itemId = nativeKey?.itemId ?? authoredByKey.get(key)?.itemId;
      placeReply(comment.id, runId, itemId, nativeKey?.questionIds);
    }
    return { continuousReplyPlacements: placements, replyPlacementByCommentId };
  }, [linkedRuns, steeringSlotByQuestionId, steeringSlotsByRun, nativeReplyKeysByCommentId, transcriptByRun, projectedComments,
    comments, commentsById, linkedRunMetaById, runs, requestCommentByRun, openingInputsByRun]);

  // The run's own saved notes: its agent comments that are not a reply to the person (no native reply key or
  // placement, and the answer matcher pairs it with none of the run's finals). They split its turn
  // (splitRunnerAtOwnNotes).
  const ownNoteMs = useCallback((runId: string, runEntries: readonly TranscriptEntry[]) => {
    // One occurrence per final message: its completed text, or its streamed text so far.
    const finals = new Map<string, RunFinalOccurrence>();
    const completed = new Set<string>();
    runEntries.forEach((entry, index) => {
      if (entry.kind !== "assistant" || entry.channel !== "final") return;
      const key = entry.itemId ?? `entry:${index}`;
      if (!entry.delta) {
        completed.add(key);
        finals.set(key, { key, sourceEventId: entry.contentVersion?.sourceEventId ?? null, itemId: entry.itemId ?? null, text: entry.text });
      } else if (!completed.has(key)) {
        finals.set(key, { key, itemId: entry.itemId ?? null, text: `${finals.get(key)?.text ?? ""}${entry.text}` });
      }
    });
    const { finalsByComment } = matchRunAnswers([...finals.values()].filter(final => final.text.trim()),
      runSavedComments(runId, answerCommentsByRun.get(runId) ?? [], linkedRunMetaById.get(runId)?.resultJson, nativeReplyKeysByCommentId),
      companyPrefix);
    return (replyCommentsByRun.get(runId) ?? []).filter(comment => !replyPlacementByCommentId.has(comment.id) &&
      !nativeReplyKeysByCommentId.has(comment.id) && !comment.clientRequestId?.startsWith(`native-final:${runId}:`) &&
      !finalsByComment.has(comment.id))
      .map(comment => toMs(comment.createdAt)).filter(Number.isFinite).sort((a, b) => a - b);
  }, [replyCommentsByRun, answerCommentsByRun, linkedRunMetaById, replyPlacementByCommentId, nativeReplyKeysByCommentId, companyPrefix]);

  // Execution time belongs to the run, not to any message or steering segment.
  const runClocksById = useMemo(() => new Map(runs.flatMap(run => {
    const meta = linkedRunMetaById.get(run.id);
    const active = activeRun?.id === run.id ? activeRun : undefined;
    const live = liveRuns?.find(candidate => candidate.id === run.id);
    const startedAtMs = toMs(active?.startedAt ?? live?.startedAt ?? meta?.startedAt) ||
      (settlingRun?.id === run.id ? toMs(settlingRun.startedAt) : null);
    if (startedAtMs == null || startedAtMs <= 0) return [];
    const finishedAtMs = toMs(meta?.finishedAt ?? active?.finishedAt ?? live?.finishedAt);
    return [[run.id, { startedAtMs, finishedAtMs: finishedAtMs >= startedAtMs ? finishedAtMs : null }] as const];
  })), [runs, linkedRunMetaById, activeRun, liveRuns, settlingRun]);

  // Each answer still has its own send and completion for status and placement.
  const answerClocksByRun = useMemo(() => new Map(runs.map(run => {
    const meta = linkedRunMetaById.get(run.id);
    const startedAt = (activeRun?.id === run.id ? activeRun.startedAt : undefined) ??
      liveRuns?.find(live => live.id === run.id)?.startedAt ?? meta?.startedAt ??
      (settlingRun?.id === run.id ? settlingRun.startedAt : undefined);
    const request = commentsById.get(requestCommentByRun.get(run.id) ?? "");
    const openingSends = [...(openingInputsByRun.get(run.id)?.questionIds ?? [])]
      .map(id => commentsById.get(id)).filter(comment => comment?.authorType === "user" && !comment.deletedAt);
    const sentAt = request?.authorType === "user" ? toMs(request.serverCreatedAt ?? request.createdAt) :
      openingSends.length ? Math.min(...openingSends.map(comment => toMs(comment!.serverCreatedAt ?? comment!.createdAt))) : null;
    const slots = steeringSlotsByRun.get(run.id) ?? [];
    const clocks = splitTranscriptAtAnchors(transcriptByRun.get(run.id) ?? [], 0,
      slots.map(slot => slot.readMs), slots.map(slot => slot.afterEventSeq)).map((segment, index) => {
      const finals = segment.entries.filter(entry => entry.kind === "assistant" && entry.channel === "final" && !entry.delta);
      const saved = (continuousReplyPlacements.get(run.id)?.bySegment.get(index) ?? [])
        .map(id => commentsById.get(id)).filter(comment => comment && !comment.deletedAt);
      const final = finals.at(-1);
      const end = final?.kind === "assistant" ? toMs(final.completedAt ?? final.ts) :
        saved.length ? toMs(saved.at(-1)!.createdAt) : null;
      const question = index > 0 ? commentsById.get(slots[index - 1]!.id) : undefined;
      return taskChatAnswerClock(index === 0 ? sentAt : question?.authorType === "user"
        ? toMs(question.serverCreatedAt ?? question.createdAt) : null, startedAt ? toMs(startedAt) : null, end);
    });
    return [run.id, clocks] as const;
  })), [runs, linkedRunMetaById, activeRun, liveRuns, commentsById, requestCommentByRun, openingInputsByRun,
    steeringSlotsByRun, transcriptByRun, continuousReplyPlacements, settlingRun]);

  // A native-runner Plan is part of the turn that wrote its current revision.
  // Legacy adapters do not expose the semantic write_document boundary needed
  // for stable embedding, so their Plans remain chronological thread entries.
  // Prefer a native review request's explicit run binding; while that request
  // is still being created, infer the native owner from the document timestamp.
  const planDocumentOwnerRunId = useMemo(() => {
    // Coordinator keeps saved plans in document chronology. A run may write
    // several documents (or use shell tools with no semantic write boundary);
    // attaching the plan to its last write can put it after the resulting work.
    if (!planDocument || coordinatorEnabled) return null;
    const candidates = new Map<
      string,
      {
        id: string;
        adapterType: string;
        runtimeMode?: string | null;
        agentId?: string | null;
        createdAt?: Date | string | null;
        startedAt?: Date | string | null;
        finishedAt?: Date | string | null;
      }
    >();
    for (const run of linkedRuns ?? []) {
      candidates.set(run.runId, {
        ...run,
        id: run.runId,
        adapterType: run.adapterType ?? "",
      });
    }
    for (const run of liveRuns ?? []) candidates.set(run.id, run);
    if (activeRun) candidates.set(activeRun.id, activeRun);

    const linkedReview = (interactions ?? []).find((interaction) => {
      if (!interaction.sourceRunId) return false;
      const sourceRun = candidates.get(interaction.sourceRunId);
      return (
        isNativePaperclipRunnerRun(sourceRun) &&
        interactionTargetsPlanRevision(interaction, planDocument)
      );
    });
    if (linkedReview?.sourceRunId) return linkedReview.sourceRunId;

    const documentAtMs = toMs(planDocument.updatedAt);
    const matchingRuns = [...candidates.values()].filter((run) => {
      if (!isNativePaperclipRunnerRun(run)) return false;
      if (
        planDocument.updatedByAgentId &&
        run.agentId &&
        planDocument.updatedByAgentId !== run.agentId
      ) {
        return false;
      }
      const startedAtMs = toMs(run.startedAt ?? run.createdAt);
      const finishedAtMs = run.finishedAt
        ? toMs(run.finishedAt)
        : Number.POSITIVE_INFINITY;
      return (
        startedAtMs <= documentAtMs + 1_000 &&
        documentAtMs <= finishedAtMs + 1_000
      );
    });
    matchingRuns.sort(
      (a, b) =>
        toMs(b.startedAt ?? b.createdAt) - toMs(a.startedAt ?? a.createdAt),
    );
    return matchingRuns[0]?.id ?? null;
  }, [activeRun, coordinatorEnabled, interactions, linkedRuns, liveRuns, planDocument]);

  const planDocumentSourceRunId = planDocumentOwnerRunId &&
    !deferredTranscriptRunIds.has(planDocumentOwnerRunId) &&
    ((transcriptByRun.get(planDocumentOwnerRunId)?.length ?? 0) > 0 ||
      !runs.some(run => run.id === planDocumentOwnerRunId && isTerminalRunStatus(run.status)))
    ? planDocumentOwnerRunId : null;

  const planTurnItem = useMemo<TaskChatPlanDocumentItem | null>(() => {
    if (!planDocument || !planDocumentSourceRunId) return null;
    return {
      id: `plan-doc:${planDocument.latestRevisionId ?? planDocument.id}`,
      kind: "plan_document",
      document: planDocument,
    };
  }, [planDocument, planDocumentSourceRunId]);

  // Comments, interactions, and the plan-doc marker merged into one
  // chronological backbone (same sort keys and same-run handoff shift as the
  // legacy buildIssueChatMessages), so plan-mode confirmation/question cards
  // land where they happened in the conversation.
  const orderedEntries = useMemo(() => {
    const entries: {
      ms: number;
      order: number;
      /** Explicit order within one instant, after the turns there with a lower rank (see assembleThreadItems). */
      rank?: number;
      id: string;
      item: TaskChatItem;
    }[] = [];
    // commentsToTaskChatItems skips deleted comments — mirror its filter so the
    // two lists stay index-aligned.
    const FAST_RESPONSE_ORDER_OFFSET = 0.0005;
    const deletedCommentIds = new Set(
      projectedComments
        .filter((comment) => Boolean(comment.deletedAt))
        .map((comment) => comment.id),
    );
    const visibleComments = projectedComments.filter(
      (comment) => !comment.deletedAt,
    );
    // One placement rule for a comment, used by its own entry and by its fast-response receipt, so the
    // receipt always sits directly after its message (#26328). Person input keeps send order (J87).
    const commentAnchor = (comment: (typeof visibleComments)[number], item: (typeof commentItems)[number] | undefined) => {
      const isInput = comment.authorType === "user" || steeringAnchorByCommentId.has(comment.id);
      const useSavedAnchor = (item?.kind === "marker" && item.variant === "session_start") ||
        (conversationMode && comment.followUpRequested && comment.consumedByRunId && !comment.steeredIntoRunId);
      return {
        ms: item?.kind === "message" && isUnrecoveredFilesNotice(item)
          ? toMs(comment.createdAt)
          : !isInput && replyPlacementByCommentId.has(comment.id)
          ? replyPlacementByCommentId.get(comment.id)!.atMs
          : (!isInput || useSavedAnchor) && comment.conversationAnchorAt
            ? toMs(comment.conversationAnchorAt)
            // A steered input sent before the opening read sits at the opening, after its work (rank).
            : steeringOpeningSlotByCommentId.get(comment.id)?.ms ?? Math.max(toMs(comment.createdAt), (isInput && waitedInputRunStarts.get(comment.id)) || 0),
        rank: isInput ? steeringOpeningSlotByCommentId.get(comment.id)?.rank ?? 0 : 0,
        // A standalone opening reply can share its request's exact send time.
        // Input wins that tie even when the saved reply has no sequence yet.
        order: 1 + Math.min(isInput ? 0 : Math.max(comment.conversationAnchorSequence ?? 0,
          replyPlacementByCommentId.get(comment.id)?.segmentIndex === 0 ? 1 : 0), 999) / 1000,
      };
    };
    const sourceAnchorByCommentId = new Map<
      string,
      { ms: number; order: number; rank: number }
    >();
    visibleComments.forEach((comment, index) => {
      if (comment.origin === "fast_response" || queuedCommentIds.has(comment.id)) return;
      sourceAnchorByCommentId.set(comment.id, commentAnchor(comment, commentItems[index]));
    });
    visibleComments.forEach((comment, index) => {
      // Run membership does not mean a turn draws this reply: a resumed run's
      // transcript may contain only its newest turn. Dedupe after assembling
      // the turns, by the saved replies actually selected as their finals.
      // The live or settling runner lane draws its final from the transcript, which selects no saved
      // reply: keep the just-saved copy of that same final out of the backbone (#26311). Only an
      // identical text is that copy; a resumed run's earlier replies differ and stay.
      if (heldPaperclipRunnerRunId && heldPaperclipRunnerFinalText &&
        normalizedMessageText(comment.body) === normalizedMessageText(heldPaperclipRunnerFinalText) &&
        isRunnerResponseComment({ comment, runId: heldPaperclipRunnerRunId, runStartedAtMs: tailOwnerStartedAtMs,
          finalText: heldPaperclipRunnerFinalText })) return;
      if (
        comment.origin === "fast_response" &&
        comment.fastResponseSourceCommentId &&
        (queuedCommentIds.has(comment.fastResponseSourceCommentId) ||
          deletedCommentIds.has(comment.fastResponseSourceCommentId))
      ) {
        return;
      }
      const item = commentItems[index];
      if (!item || (queuedCommentIds.has(comment.id) && (returnedCommentIds.has(comment.id) || !steeringAnchorByCommentId.has(comment.id)))) return;
      // The generation stamp can arrive before the consuming run. Never draw that divider at send time.
      if (conversationMode && item.kind === "marker" && item.variant === "session_start" &&
        comment.authorType === "user" && !comment.conversationAnchorAt) return;
      const sourceAnchor =
        comment.origin === "fast_response" && comment.fastResponseSourceCommentId
          ? sourceAnchorByCommentId.get(comment.fastResponseSourceCommentId)
          : undefined;
      const anchor = commentAnchor(comment, item);
      entries.push({
        // A fast-response receipt always renders immediately after its source comment (upstream).
        // Otherwise: steering input keeps send order. Session reads split output only.
        ms: sourceAnchor ? sourceAnchor.ms : anchor.ms,
        order: sourceAnchor ? sourceAnchor.order + FAST_RESPONSE_ORDER_OFFSET : anchor.order,
        rank: sourceAnchor ? sourceAnchor.rank : anchor.rank,
        id: comment.clientId ?? item.id,
        item,
      });
    });
    for (const interaction of interactions ?? []) {
      // Withdrawn/superseded confirmations are retracted calls to action — drop
      // them so a dead card never stacks above the one that replaced it.
      if (isSuppressedThreadInteraction(interaction)) continue;
      // A never-rendered card — a degenerate `ask_user_questions` (e.g. the
      // onboarding `Test / A` placeholder) or a stale sibling superseded by a
      // newer question (PAP-437) — is filtered here so it leaves no empty slot
      // or gap in the ordered backbone (PAP-424, plan from PAP-420).
      const isSupersededQuestionReceipt =
        interaction.kind === "ask_user_questions" &&
        interaction.status !== "pending" &&
        interaction.result?.expirationReason ===
          "superseded_by_newer_interaction";
      if (
        shouldHideInteractionCard(interaction) &&
        !isSupersededQuestionReceipt
      )
        continue;
      // The plan preview is already embedded at this run's write_document
      // boundary. Pending controls live in the composer takeover, so mounting
      // the interaction's second preview here would make the plan jump and
      // duplicate during the live-to-settled handoff.
      if (
        interaction.status === "pending" &&
        planDocument &&
        planDocumentSourceRunId === interaction.sourceRunId &&
        interactionTargetsPlanRevision(interaction, planDocument)
      ) {
        continue;
      }
      const welcome = isOnboardingWelcomeChoice(interaction)
        ? visibleComments.find(comment => comment.id === interaction.sourceCommentId)
        : undefined;
      const createdAtMs = welcome
        ? Math.max(toMs(interaction.createdAt), toMs(welcome.conversationAnchorAt ?? welcome.createdAt))
        : toMs(interaction.createdAt);
      // A routine offer follows the same run's completion message even when
      // the agent made it before that message was saved.
      const handoffAtMs =
        (interaction.kind === "request_confirmation" || interaction.kind === "suggest_routine"
          || interaction.kind === "propose_responsibility_bar" || interaction.kind === "propose_automation"
          || interaction.kind === "propose_dashboard_changes") && interaction.sourceRunId
          ? latestSameRunHandoffTimestamp({
              interactionCreatedAtMs: createdAtMs,
              sourceRunId: interaction.sourceRunId,
              comments,
              timelineEvents: timelineEvents ?? [],
              linkedRuns: linkedRuns ?? [],
              liveRuns: liveRuns ?? [],
            })
          : null;
      const id = `interaction:${interaction.id}`;
      entries.push({
        // Question forms and plan previews remain where they were asked. Their
        // separately projected human responses stay at resolvedAt.
        ms: isResolvedPlanConfirmation(interaction)
          ? (handoffAtMs ?? createdAtMs)
          : interactionThreadAnchorMs(interaction, handoffAtMs ?? createdAtMs),
        order: 2,
        id,
        item: { id, kind: "interaction", interaction },
      });
    }
    for (const document of documents) {
      if (document.key === "plan") continue;
      const id = `resource:document:${document.id}`;
      entries.push({
        ms: toMs(document.updatedAt),
        order: 3,
        id,
        item: {
          id,
          kind: "protocol",
          surface: "resource",
          resourceKind: "document",
          title: documentDisplayTitle(document),
          subtitle: `Document · rev ${document.latestRevisionNumber}`,
          href: buildDocumentAnnotationHash({
            documentKey: document.key,
            threadId: null,
            commentId: null,
          }),
          timestamp: new Date(document.updatedAt).toISOString(),
          document,
        },
      });
    }
    for (const workProduct of workProducts) {
      const id = `resource:deliverable:${workProduct.id}`;
      const href = workProductHref(workProduct);
      entries.push({
        ms: toMs(workProduct.createdAt),
        order: 3,
        id,
        item: {
          id,
          kind: "protocol",
          surface: "resource",
          resourceKind: "deliverable",
          title: workProduct.title,
          subtitle: [
            workProduct.type.replaceAll("_", " "),
            workProduct.status,
            workProduct.reviewState !== "none" ? workProduct.reviewState : null,
          ]
            .filter(Boolean)
            .join(" · "),
          href: safeNavigableUrl(href),
          timestamp: new Date(workProduct.createdAt).toISOString(),
          workProduct,
        },
      });
    }
    for (const attachment of selectAgentArtifactAttachments(
      attachments,
      workProducts,
    )) {
      const id = `resource:attachment:${attachment.id}`;
      entries.push({
        ms: toMs(attachment.createdAt),
        order: 3,
        id,
        item: {
          id,
          kind: "protocol",
          surface: "resource",
          resourceKind: "attachment",
          title: attachment.originalFilename ?? "Agent attachment",
          subtitle: `${attachment.contentType} · ${formatResourceBytes(attachment.byteSize)}`,
          href: safeNavigableUrl(attachment.openPath ?? attachment.contentPath),
          timestamp: new Date(attachment.createdAt).toISOString(),
          attachment,
        },
      });
    }
    if (planDocument && !planDocumentSourceRunId) {
      const id = `plan-doc:${planDocument.latestRevisionId ?? planDocument.id}`;
      entries.push({
        ms: toMs(planDocument.updatedAt),
        order: 0,
        id,
        item: {
          id,
          kind: "plan_document",
          document: planDocument,
        },
      });
    }
    for (const item of createdProjectItems) {
      entries.push({ id: item.id, item, ms: toMs(item.timestamp), order: 2 });
    }
    for (const item of createdSkillItems) {
      entries.push({ id: item.id, item, ms: toMs(item.timestamp), order: 2 });
    }
    for (const item of recordActivityItems) {
      entries.push({ id: item.id, item, ms: toMs(item.timestamp), order: 2 });
    }
    for (const item of routineEditItems) {
      entries.push({ id: item.id, item, ms: toMs(item.timestamp), order: 2 });
    }
    for (const item of createdTaskItems) {
      entries.push({ id: item.id, item, ms: toMs(item.timestamp), order: 3 });
    }
    // Older sessions arrive with their surrounding messages when history is
    // paged in; otherwise they would collect above the loaded conversation.
    const historyStart = hasOlderComments
      ? Math.min(...visibleComments.map((comment) => toMs(comment.conversationAnchorAt ?? comment.createdAt)))
      : -Infinity;
    for (const [index, browser] of browsers.entries()) {
      if (toMs(browser.createdAt) < historyStart) continue;
      const id = `browser:${browser.sessionId}`;
      entries.push({
        id,
        ms: toMs(browser.createdAt),
        order: 2,
        item: {
          id,
          kind: "browser",
          browser,
          label: browsers.length > 1 ? `Browser ${index + 1}` : "Browser",
          timestamp: browser.createdAt,
        },
      });
    }
    return entries.sort(
      (a, b) => a.ms - b.ms || (a.rank ?? 0) - (b.rank ?? 0) || a.order - b.order || a.id.localeCompare(b.id),
    );
  }, [
    conversationMode,
    createdProjectItems,
    createdSkillItems,
    recordActivityItems,
    routineEditItems,
    createdTaskItems,
    browsers,
    hasOlderComments,
    comments,
    projectedComments,
    commentItems,
    interactions,
    documents,
    workProducts,
    attachments,
    timelineEvents,
    linkedRuns,
    liveRuns,
    planDocument,
    planDocumentSourceRunId,
    queuedCommentIds,
    steeringAnchorByCommentId,
    steeringOpeningSlotByCommentId,
    replyPlacementByCommentId,
    returnedCommentIds,
    heldPaperclipRunnerRunId,
    heldPaperclipRunnerFinalText,
    tailOwnerStartedAtMs,
    waitedInputRunStarts,
  ]);

  const legacyTimelineAnchorsByRun = useMemo(() => {
    const windows = new Map<
      string,
      {
        adapterType: string;
        runtimeMode?: string | null;
        startMs: number;
        endMs: number;
      }
    >();
    for (const run of linkedRuns ?? []) {
      windows.set(run.runId, {
        adapterType: run.adapterType ?? "",
        runtimeMode: run.runtimeMode,
        startMs: toMs(run.startedAt ?? run.createdAt),
        endMs: run.finishedAt ? toMs(run.finishedAt) : Number.POSITIVE_INFINITY,
      });
    }
    for (const run of liveRuns ?? []) {
      windows.set(run.id, {
        adapterType: run.adapterType,
        runtimeMode: run.runtimeMode,
        startMs: toMs(run.startedAt ?? run.createdAt),
        endMs: run.finishedAt ? toMs(run.finishedAt) : Number.POSITIVE_INFINITY,
      });
    }
    if (activeRun) {
      windows.set(activeRun.id, {
        adapterType: activeRun.adapterType,
        runtimeMode: activeRun.runtimeMode,
        startMs: toMs(activeRun.startedAt ?? activeRun.createdAt),
        endMs: activeRun.finishedAt
          ? toMs(activeRun.finishedAt)
          : Number.POSITIVE_INFINITY,
      });
    }

    const anchorsByRun = new Map<string, number[]>();
    for (const [runId, window] of windows) {
      if (
        isNativePaperclipRunnerRun(window) ||
        !Number.isFinite(window.startMs)
      ) {
        continue;
      }
      const anchors = orderedEntries
        .map((entry) => entry.ms)
        .filter(
          (entryMs) =>
            Number.isFinite(entryMs) &&
            entryMs > window.startMs &&
            entryMs <= window.endMs,
        );
      if (anchors.length > 0) {
        anchorsByRun.set(
          runId,
          [...new Set(anchors)].sort((a, b) => a - b),
        );
      }
    }
    return anchorsByRun;
  }, [activeRun, linkedRuns, liveRuns, orderedEntries]);

  // Boolean gate (stable across the host's per-render brief objects) so the
  // heavy assembly memo doesn't recompute on every parent render.
  const hasBrief = Boolean(issueBrief);

  const recordedHandoffs = useMemo(() => conversationMode ? recordedTaskHandoffs(
    [logTranscriptByRun, transcriptByRun], taskHandoffs.handoffs, props.creationActivity ?? [],
  ) : [], [conversationMode, logTranscriptByRun, transcriptByRun, taskHandoffs.handoffs, props.creationActivity]);
  const currentTaskIds = useMemo(() => new Set([
    ...taskHandoffs.handoffs.map(task => task.issueId), ...(props.createdTasks ?? []).map(task => task.id),
  ]), [taskHandoffs.handoffs, props.createdTasks]);
  // Only a settled, complete current-task read can establish absence. A readable
  // task needs no deletion read; absence alone (including denial) is not deletion.
  const deletedTaskIds = useQueries({
    queries: (taskHandoffs.isSuccess && !taskHandoffs.isFetching && !taskHandoffs.hasNextPage
      ? recordedHandoffs.filter(task => !task.deleted && !currentTaskIds.has(task.issueId)) : []).map(task => ({
      queryKey: ["task-card-deletion", companyId, currentUserId, task.issueId],
      queryFn: async ({ signal }: { signal: AbortSignal }) => {
        const events = await activityApi.list(companyId!, { entityType: "issue", entityId: task.issueId, limit: 500 }, { signal, cache: "no-store" });
        return events.some(event => event.action === "issue.deleted" && event.entityType === "issue" && event.entityId === task.issueId)
          ? task.issueId : null;
      },
      enabled: Boolean(companyId),
      retry: retryTransientOnly(0),
      retryOnMount: false,
      // Deletion is permanent; activity bursts and remounts must not repeat this read.
      staleTime: Infinity,
    })),
    combine: results => results.flatMap(result => result.isSuccess && result.data ? [result.data] : []),
  });
  const creationHistory = useRef<{ scope: string; records: Map<string, RecordedTaskHandoff>; observed: Set<string>; anchors: TaskCreationAnchors }>({ scope: "", records: new Map(), observed: new Set(), anchors: new Map() });
  const creationScope = `${companyId}:${currentUserId}:${issueId}`;
  if (creationHistory.current.scope !== creationScope) creationHistory.current = { scope: creationScope, records: new Map(), observed: new Set(), anchors: new Map() };
  const taskHandoffItems = useMemo(() => {
    if (!conversationMode) return [];
    const records = creationHistory.current.records;
    const deleted = new Set(deletedTaskIds);
    for (const handoff of recordedHandoffs) {
      const drawn = records.get(handoff.issueId);
      records.set(handoff.issueId, { ...(drawn ?? handoff), status: handoff.status,
        deleted: drawn?.deleted || handoff.deleted || deleted.has(handoff.issueId) });
    }
    if (taskHandoffs.isSuccess && !taskHandoffs.hasNextPage) {
      const currentIds = new Set(taskHandoffs.handoffs.map(handoff => handoff.issueId));
      for (const id of creationHistory.current.observed) {
        const record = records.get(id);
        if (record && !currentIds.has(id)) records.set(id, { ...record, deleted: true });
      }
      for (const id of currentIds) creationHistory.current.observed.add(id);
    }
    // History owns identity and placement; current server reads only decorate it.
    const currentTasks = new Map(taskHandoffs.handoffs.map(task => [task.issueId, taskStatusIconProps({ ...task, id: task.issueId })]));
    for (const task of props.createdTasks ?? []) currentTasks.set(task.id, taskStatusIconProps(task));
    return standaloneChatHandoffs([...records.values()], interactions ?? [])
      .filter(handoff => toMs(handoff.createdAt) >= conversationWindowStart)
      .map(handoff => ({ id: handoff.id, kind: "task_handoff" as const,
        handoff: { ...handoff, currentTask: currentTasks.get(handoff.issueId) ?? null },
        animateEntry: liveHandoffIds.has(handoff.id) }));
  }, [creationScope, conversationMode, recordedHandoffs, deletedTaskIds, props.createdTasks,
    taskHandoffs.handoffs, taskHandoffs.isSuccess, taskHandoffs.hasNextPage, interactions, conversationWindowStart, liveHandoffIds]);
  // One function for every run: `sameProjection` compares it, so a new one on each rebuild redraws every saved answer.
  const inspectHistory = useLatestHandler((id: string) => {
    inspectRun(id);
    if (nativeTranscriptErrorsByRun.has(id)) retryNativeEvents?.();
    if (logErrorsByRun?.has(id)) retryLogs?.();
  })!;
  const { items, settledRunIds: builtSettledRunIds, settledReplyRunIds, emptyStoppedRunIds, runnerSegmentsById, runnerSegmentRunIdByItemId, cutLogNoteRunIds, stopMarkerCommentIds: builtStopMarkerCommentIds, stopMarkerRunIds } = useMemo(() => {
    const stopMarkerCommentIds = new Set(savedStopMarkerOwners.keys());
    const stopMarkerRunIds = new Set(savedStopMarkerOwners.values());
    const embeddedHandoffIds = new Set<string>();
    // A native segment owns the same renderer in the chronological body while
    // streaming, after a steering bubble, and after persistence. No tail handoff.
    const runnerSegmentsById = new Map<string, ComponentProps<typeof TaskChatRunnerTurn>>();
    // Runs whose settled turn made it into the assembled thread — the live tail
    // hands off to this as its "the settled turn has rendered" signal (PAP-462
    // B4), so the transcript stays mounted through the settle gap without ever
    // double-rendering beside its own settled turn.
    const settledRunIds = new Set<string>();
    const settledReplyRunIds = new Set<string>();
    const emptyStoppedRunIds = new Set<string>();
    const sourceRunByItemId = new Map<string, string>();
    const commentsById = new Map(projectedComments.map(comment => [comment.id, comment]));
    // A run's saved reply never sorts after the person message that opened the next run. Without a
    // transcript (a compact read after a reload) the reply's only time is its save, which can come
    // after that message even though the reply was written, and drawn live, before it.
    const nextRunInputMsByRun = new Map<string, number>();
    {
      const ordered = [...runs].sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt));
      const savedMsByRun = new Map<string, number[]>();
      for (const comment of projectedComments) {
        const runId = comment.authorType === "agent" && !comment.deletedAt ? replyRunId(comment) : null;
        if (runId) savedMsByRun.set(runId, [...(savedMsByRun.get(runId) ?? []), toMs(comment.createdAt)]);
      }
      for (const [index, run] of ordered.entries()) {
        const next = ordered[index + 1];
        // Where that message is drawn: a queued follow-up sits at its consuming run's start, like its own entry.
        const sent = [...(next ? openingInputsByRun.get(next.id)?.questionIds ?? [] : [])]
          .map(id => commentsById.get(id)).filter(comment => comment?.authorType === "user")
          .map(comment => toMs(conversationMode && comment!.followUpRequested && comment!.consumedByRunId &&
            !comment!.steeredIntoRunId && comment!.conversationAnchorAt ? comment!.conversationAnchorAt : comment!.createdAt))
          .filter(Number.isFinite);
        const cap = Math.min(...sent) - 1;
        // A note this run saved after that message (any save but its last) means its final came later too.
        const noteSavedAfter = [...savedMsByRun.get(run.id) ?? []].sort((a, b) => a - b).slice(0, -1).some(at => at >= cap);
        if (sent.length && !noteSavedAfter) nextRunInputMsByRun.set(run.id, cap);
      }
    }
    const beforeNextRunInput = (runId: string, ms: number) => Math.min(ms, nextRunInputMsByRun.get(runId) ?? Infinity);
    for (const { item } of orderedEntries) {
      if (item.kind !== "message" || item.author !== "agent") continue;
      const comment = commentsById.get(item.id);
      const runId = replyRunId(comment);
      if (runId) sourceRunByItemId.set(item.id, runId);
    }
    const entriesWithFailures = [...orderedEntries];
    for (const [runId, refusal] of providerRefusalByRun) {
      const id = `${runId}:provider-policy-refusal`;
      sourceRunByItemId.set(id, runId);
      entriesWithFailures.push({ id, ms: toMs(refusal.ts), order: 3, item: {
        id, kind: "marker", variant: "interrupted", tone: "neutral", runId,
        label: "Provider refused the request", retryable: false, createdAtIso: refusal.ts,
      } });
    }
    for (const question of pendingQuestions.questions) {
      const id = `pending-question:${question.subject.id}`;
      entriesWithFailures.push({ id, ms: toMs(question.createdAt), order: 4, item: { id, kind: "pending_question", question } });
    }
    for (const receipt of decisionReceipts.receipts) {
      if (toMs(receipt.resolvedAt) < conversationWindowStart) continue;
      entriesWithFailures.push({ id: `decision-receipt:${receipt.id}`, ms: toMs(receipt.resolvedAt), order: 4,
        item: { id: `decision-receipt:${receipt.id}`, kind: "decision_receipt", receipt } });
    }
    for (const item of taskHandoffItems) {
      entriesWithFailures.push({ id: item.id, ms: toMs(item.handoff.createdAt), order: 4, item });
    }
    // Settled turns for every terminal run whose transcript we have. Provider
    // commentary, grouped activity (including reasoning summaries), and
    // terminal request receipts remain in transcript order. Final text is
    // owned by a posted completion comment when one exists. Yielded interaction
    // runs remain activity/waiting state and never occupy a final-response slot.
    const settledTurns: {
      turn: TaskChatTurnItem;
      sourceRunId: string;
      anchorCommentId: string | null;
      startMs: number;
      rank?: number;
    }[] = [];
    // Raw summary inputs per turn id, so back-to-back same-agent runs can
    // coalesce into one "Worked" row in the final pass (PAP-362).
    const turnMergeMetaById = new Map<string, SettledTurnMergeMeta>();
    let previousExecutionWaitKey: string | null = null;
    for (const source of runs) {
      // Recovery (or the retry that followed) owns a covered attempt's status. If the attempt did work
      // that the compact read left out, its work stays openable on its own, without an ending.
      const coveredWork = coveredAttemptIds.has(source.id) && isNativePaperclipRunnerRun(source) &&
        compactNativeRunIds.has(source.id) && (linkedRunMetaById.get(source.id)?.workPreview?.length ?? 0) > 0;
      if (coveredAttemptIds.has(source.id)) {
        settledRunIds.add(source.id);
        if (!coveredWork) continue;
      }
      // Keep the same segment owner while activeRun disappears ahead of the
      // terminal summary; otherwise a second settling tail bypasses dedupe.
      const openSegments = isNativePaperclipRunnerRun(source) && (source.status === "queued" || source.id === liveRun?.id ||
        (!liveRun && (source.id === settlingRun?.id || liveSeenRef.current.has(source.id)) && !isTerminalRunStatus(source.status)));
      if (!isTerminalRunStatus(source.status) && !openSegments) continue;
      if (liveRun && runChainIdsById.get(liveRun.id)?.includes(source.id) && !openSegments && !isNativePaperclipRunnerRun(source)) continue;
      const entries = transcriptByRun.get(source.id) ?? [];
      const meta: NonNullable<TaskChatThreadProps["linkedRuns"]>[number] | undefined = linkedRunMetaById.get(source.id) ??
        (openSegments && liveRun ? { ...liveRun, runId: source.id } :
          settlingRun?.id === source.id ? { ...settlingRun, runId: source.id } : undefined);
      if (missingOutputRunIds.has(source.id)) {
        const item: TaskChatMarkerItem = {
          id: `${source.id}:history-missing`, kind: "marker", variant: "interrupted",
          tone: "neutral", runId: source.id, retryable: false,
          label: "Part of this run's output is missing.",
        };
        entriesWithFailures.push({ id: item.id, ms: toMs(meta?.startedAt ?? meta?.createdAt), order: 3, item });
      }
      if (unavailableRunIds.has(source.id)) {
        const item: TaskChatMarkerItem = {
          id: `${source.id}:history-unavailable`, kind: "marker", variant: "interrupted",
          tone: "neutral", runId: source.id, retryable: false,
          label: "This run's output couldn't be loaded.",
        };
        entriesWithFailures.push({ id: item.id, ms: toMs(meta?.startedAt ?? meta?.createdAt), order: 3, item });
        // Only the drawn work is unavailable. Keep assembling the empty-output
        // run's failure/retry, credential notice and other per-run items below.
      }
      const credentialAccess = credentialAccessNotice(meta ? {
        ...meta,
        agentName: meta.agentName || agentMap?.get(meta.agentId)?.name,
      } : undefined, currentUserId, userLabelMap);
      const historical = statusRelevance.isHistoricalRun(source.id);
      const acceptedSummary = acceptedSemanticResultSummary(meta?.resultJson);
      const parsedSource = transcriptToTaskChatItems(entries, {
        runId: source.id,
        agentName: meta?.agentName,
        running: false,
      });
      // Stop receipts are not output. Decide from display rows at the first
      // terminal frame, not the later receipt returning the request to the box.
      if (isUserStop(source.id) &&
          (isTerminalRunStatus(source.status) || entries.some(entry => entry.kind === "run_terminal")) &&
          !lastCommentIdByRun.has(source.id) &&
          !continuousReplyPlacements.get(source.id)?.bySegment.size &&
          !(source.id === planDocumentSourceRunId && planTurnItem) &&
          buildTurnTimelineRows(paperclipRunnerTimelineItems(parsedSource), false).length === 0 &&
          !paperclipRunnerFinalResponse(parsedSource, { runId: source.id, fallbackSummary: acceptedSummary })) {
        settledRunIds.add(source.id);
        emptyStoppedRunIds.add(source.id);
        const openingIds = openingInputsByRun.get(source.id)?.questionIds;
        const returned = (meta?.resultJson?.personStop as { returned?: unknown } | undefined)?.returned;
        if (source.status === "cancelled" && meta?.startedAt && openingIds?.size && Array.isArray(returned) &&
            !meta.firstTurnCommentIds?.length && !meta.workPreview?.length &&
            entries.every(entry => !entry.steeringEvent && (entry.kind === "system" || entry.kind === "stderr" || entry.kind === "stdout"))) {
          const returnedIds = new Set(returned);
          if ([...openingIds].every(id => returnedIds.has(id))) continue;
        }
      }
      // A workspace admission attempt never started provider work. Its live
      // successor owns the waiting indicator; retain this attempt in the run log.
      if (source.status === "cancelled" && (meta?.errorCode === "workspace_busy" || meta?.errorCode === "agent_directory_busy")) {
        settledRunIds.add(source.id);
        continue;
      }
      // /new is represented by its durable comment boundary, not an empty
      // model response or a completed-run notice.
      if (meta?.resultJson?.conversationReset === true) { settledRunIds.add(source.id); continue; }
      // A queued continuation can become unnecessary while another turn finishes
      // the task or settles its check. Keep that cancellation in the run log, not the conversation.
      // Apply this before native stop markers are assembled as well.
      if (
        source.status === "cancelled" &&
        entries.length === 0 &&
        (meta?.errorCode === "issue_not_in_progress" ||
          meta?.errorCode === "chat_completion_superseded" ||
          ((meta?.errorCode === "issue_terminal_status" || meta?.errorCode === "issue_monitor_settled") && !meta.startedAt))
      ) {
        settledRunIds.add(source.id);
        continue;
      }
      // Historical pre-admission cancellations describe a wait, not failed
      // work. Collapse repeated observations of that hold, retaining real
      // execution and any transcript/comment content between wait episodes.
      const executionWait =
        source.status === "cancelled" &&
        !meta?.startedAt &&
        meta?.errorCode === "execution_reconciliation_required" &&
        entries.length === 0 &&
        !lastCommentIdByRun.has(source.id);
      if (executionWait) {
        settledRunIds.add(source.id);
        if (historical || props.interruption) continue;
        const wait = meta?.resultJson?.executionWait;
        const waitKey = wait && typeof wait === "object" && "recoveryActionId" in wait
          ? String(wait.recoveryActionId)
          : "execution_reconciliation_required";
        if (previousExecutionWaitKey !== waitKey) {
          const id = `${source.id}:execution-wait`;
          entriesWithFailures.push({
            ms: toMs(meta?.finishedAt ?? meta?.createdAt),
            order: 3,
            id,
            item: {
              id, kind: "marker", variant: "interrupted", tone: "neutral",
              label: "Waiting to resume",
              detail: "The previous execution needs to be checked before work can continue. See the task’s execution hold for the next action. Individual checks remain in the run history.",
            },
          });
        }
        previousExecutionWaitKey = waitKey;
        continue;
      }
      previousExecutionWaitKey = null;
      const compactionMarkers = settledCompactionMarkers(entries, source.id);
      for (const marker of compactionMarkers) {
        entriesWithFailures.push({ id: marker.id, ms: toMs(marker.createdAtIso), order: 3, item: marker });
      }
      // A run that posted a card yielded to that card. Its wake summary
      // describes the wait, not an answer, so it never becomes the turn's
      // reply, even after the card is answered.
      const sourceHasAttentionCard = (interactions ?? []).some(
        (interaction) =>
          interaction.sourceRunId === source.id &&
          !isSuppressedThreadInteraction(interaction),
      );
      // The native transcript can prove this answer before the run row settles.
      // Use that proof for reply placement, not to advance the run's status.
      const responseWakeForSavedReply =
        (source.status === "succeeded" || (openSegments && !isTerminalRunStatus(source.status))) &&
        !sourceHasAttentionCard &&
        paperclipRunnerAcceptedResponseWake(parsedSource, source.id);
      const sourceAcceptedResponseWake = source.status === "succeeded" && responseWakeForSavedReply;
      const sourceYielded =
        (acceptedSemanticResultDisposition(meta?.resultJson) === "yielded" ||
          entries.some(
            (entry) =>
              entry.kind === "run_result" && entry.disposition === "yielded",
          )) &&
        !sourceAcceptedResponseWake;
      const sourcePendingWait = waitForRun(source.id, source.status, meta?.execution);
      const sourceWaitLabel = sourcePendingWait ?? (source.status === "succeeded" && sourceYielded ? runWaitLabel(
        acceptedSemanticResult(meta?.resultJson), meta?.resultJson,
        (interactions ?? []).filter(item => !isSuppressedThreadInteraction(item)), source.id, currentUserId,
      ) : null);
      const waitingOnQuestion = conversationMode && sourceYielded && sourceHasAttentionCard &&
        interactions?.some(card => card.sourceRunId === source.id && openRunQuestion(card));
      const sourceIsPaperclipRunner = isNativePaperclipRunnerRun(source);
      const sourceAllowSummaryFallback = !sourceIsPaperclipRunner ||
        (source.status === "cancelled" && isUserStop(source.id)) || terminalHydratedRunIds.has(source.id) ||
        entries.some((entry) => entry.kind === "run_terminal");
      const decidedCommentId = presentationDecisionCommentId(meta?.resultJson);
      const stoppedFinalReceipt = meta?.resultJson?.stoppedFinalReceipt as
        { commentId?: unknown; sourceEventId?: unknown } | undefined;
      const progressCommentIds = semanticProgressCommentIds(meta?.resultJson);
      const answerIds = visibleAgentCommentIdsByRun.get(source.id);
      const sourcePresentationCommentId = decidedCommentId === undefined
        ? answerIds?.findLast(id => !progressCommentIds.has(id)) ?? null
        : decidedCommentId && answerIds?.includes(decidedCommentId) ? decidedCommentId : null;
      const sourceHasPresentationComment = sourcePresentationCommentId !== null;
      const sourcePresentationItem = sourcePresentationCommentId ? messageItemsById.get(sourcePresentationCommentId) : undefined;
      const sourcePresentationIsStopMarker = sourcePresentationItem != null && stopMarkerCommentIds.has(sourcePresentationItem.id);
      // A yielded wait is not an answer, but prose the agent wrote before it
      // yielded (explaining the question card it posted, say) is. It streamed
      // into view live, so the settled turn keeps it in place.
      const sourceYieldedResponse =
        sourceIsPaperclipRunner && sourceYielded && !sourceHasPresentationComment
          ? paperclipRunnerFinalResponse(parsedSource, {
              runId: source.id,
              agentName: meta?.agentName,
              allowFallback: false,
              yielded: true,
              waitSummary: acceptedSummary,
            })
          : undefined;
      // Historical response fallback accepts unclassified authored text. That
      // preserves words; it cannot prove a failed run completed a final response.
      const sourceHasNativeOutput =
        sourceIsPaperclipRunner &&
        (Boolean(sourceYieldedResponse) || !sourceYielded) &&
        (sourceHasPresentationComment || Boolean(sourceYieldedResponse) ||
          Boolean(acceptedSummary) ||
          entries.some(
            (entry) =>
              (entry.kind === "assistant" && entry.channel !== "progress" && Boolean(entry.text.trim())) ||
              (entry.kind === "run_result" && Boolean(entry.summary.trim())),
          ));
      const sourceHasNativeResponse = sourceHasNativeOutput &&
        (sourceHasPresentationComment || Boolean(acceptedSummary) || entries.some((entry) =>
          (entry.kind === "assistant" && entry.channel === "final" && !entry.delta && Boolean(entry.text.trim())) ||
          (entry.kind === "run_result" && Boolean(entry.summary.trim())),
        ));
      const sourceHasNativeStop =
        sourceIsPaperclipRunner && !sourcePendingWait &&
        (source.status === "failed" ||
          source.status === "timed_out" ||
          source.status === "cancelled" ||
          source.status === "interrupted");
      if (sourceHasNativeStop && !isUserStop(source.id) && !failureNoticeIds.has(source.id)) {
        const hasRetrySuccessor = [...runChainIdsById].some(([id, chain]) => id !== source.id && chain.includes(source.id));
        // Whether the run did work comes from the run (its work preview), not from which of its rows are
        // loaded: a compact read after a reload leaves its tool rows out, and must draw the same ending.
        // A failed full read and an omitted preview are not evidence that the run did no work.
        const unreadableFailure = !props.compactHistory && source.status === "failed" && meta &&
          meta.workPreview === undefined && nativeTranscriptErrorsByRun.has(source.id);
        const keepFailure = (parsedSource.length > 0 || (meta?.workPreview?.length ?? 0) > 0 || unreadableFailure) &&
          (!historical || hasRetrySuccessor);
        settledRunIds.add(source.id);
        const code =
          meta?.errorCode ??
          (source.status === "timed_out"
            ? "native_runner_timed_out"
            : "native_runner_process_exited");
        const failure = retryRefusedRunIds.has(source.id) && props.interruption?.observedRunId === source.id ? props.interruption.failure : undefined;
        const label = failure?.title ?? (
          code === "native_provider_runtime_missing" && source.status === "failed"
            ? "Runtime missing"
            : code === "native_provider_model_rejected" && source.status === "failed"
            ? "Model unavailable"
            : code === "antigravity_swarm_unavailable" && source.status === "failed"
            ? swarmFailureNeedsAction(meta?.resultJson) ? "Swarm did not start" : "Swarm did not finish"
            : code === "native_provider_approval_required" && source.status === "failed"
            ? "Approval required"
            : code === "native_provider_usage_limit" && source.status === "failed"
            ? "Usage limit reached"
            : code === "sandbox_disk_full" && source.status === "failed"
            ? "Disk full"
            : source.status === "cancelled"
              ? "Run cancelled"
              : source.status === "interrupted"
                ? "Run interrupted"
                : source.status === "timed_out"
                  ? "Run timed out"
                  : "Run failed");
        const responseBoundary = sourceHasNativeResponse
          ? " after returning a final response"
          : "";
        const detail = failure ? executionFailureDetail(failure, meta?.resultJson) : (
          source.status === "cancelled"
            ? `The run was cancelled${responseBoundary}.`
            : source.status === "interrupted"
              ? `The run was interrupted${responseBoundary}.`
              : code === "native_provider_runtime_missing"
                ? "The selected provider runtime is missing a required package. Reinstall or rebuild Paperclip with its bundled provider dependencies, restart the server, then test the agent's runtime before retrying."
              : code === "native_provider_approval_required"
                ? "This operation requires approval, but this runner has no interactive approval handler. Review the operation and update the agent's permission setting before retrying."
                : code === "native_provider_model_rejected"
                ? `${props.interruption?.observedRunId === source.id && props.interruption.rejectedModel
                    ? `The provider rejected the model "${props.interruption.rejectedModel}".`
                    : meta?.error || "The provider rejected the selected model."} ${props.modelRetryControl?.runId === source.id
                  ? "Choose a different model below, then press Retry to send the original message again."
                  : "Choose a supported model or clear the task's model override, then retry."}`
                : code === "antigravity_swarm_unavailable" && source.status === "failed"
                  // The swarm route's own plain sentence; never the code.
                  ? meta?.error?.trim() || "Swarm did not start, and nothing was changed. Send /swarm again to try once more."
                : code === "native_provider_usage_limit" &&
                    source.status === "failed"
                  ? "The model provider has reached its current usage limit. Try again after the limit resets."
                  : code === "sandbox_disk_full" && source.status === "failed"
                  ? "The agent filled the disk of its computer, so the run stopped. Ask the agent to use less disk space, then retry."
                  : code === "provider_frame_too_large"
                    ? "Provider output exceeded the safe limit."
                    : source.status === "timed_out"
                      ? `The runner timed out${responseBoundary} (${code}).`
                      : `The runner stopped${responseBoundary} (${code}).`);
        const id = `${source.id}:failure`;
        const runAgent = meta?.agentId
          ? agentMap?.get(meta.agentId)
          : undefined;
        const finishedAt =
          meta?.finishedAt ?? meta?.startedAt ?? meta?.createdAt;
        const diskFullBesideInterruption = Boolean(props.interruption) && code === "sandbox_disk_full" && source.status === "failed";
        const duplicateHistoricalRefusal = historical && source.status === "failed" && !credentialAccess && !failure &&
          (code === "native_run_failed" || !meta?.errorCode) && providerRefusalByRun.has(source.id);
        // An attempt whose ending the recovery or the retry that followed owns draws no generated ending of its own.
        if (!duplicateHistoricalRefusal && source.status !== "cancelled" && !endingOwnedElsewhereIds.has(source.id) &&
          (!historical || keepFailure) && (!props.interruption || credentialAccess || diskFullBesideInterruption ||
            (keepFailure && !(props.interruption.state === "failed" && props.interruption.observedRunId === source.id)) ||
            (props.interruption.responsibility === "user" &&
              ["native_provider_model_rejected", "native_provider_approval_required"].includes(code)))) entriesWithFailures.push({
          ms: toMs(finishedAt),
          order: 3,
          id,
          item: {
            id,
            kind: "marker",
            variant: "interrupted",
            tone: source.status === "cancelled" ? "neutral" : "error",
            label,
            detail,
            retryable: !retryRefusedRunIds.has(source.id) && code !== "native_session_cleanup_quarantined" && !diskFullBesideInterruption &&
              !hasRetrySuccessor && !isConversationRecovery(props.interruption, source.status) &&
              !(code === "antigravity_swarm_unavailable" && swarmFailureNeedsAction(meta?.resultJson)),
            ...(credentialAccess ? { credentialAccess, retryable: false } : {}),
            collapsible: !failure,
            runId: source.id,
            createdAtIso: finishedAt
              ? new Date(finishedAt).toISOString()
              : undefined,
            runHref: runAgent
              ? `/agents/${encodeURIComponent(runAgent.urlKey)}/runs/${encodeURIComponent(source.id)}`
              : credentialAccess && meta?.agentId
                ? `/agents/${encodeURIComponent(meta.agentId)}/runs/${encodeURIComponent(source.id)}`
                : undefined,
          },
        });
      }
      // A failed run still needs its own retry target when it produced output
      // or a final comment. Otherwise the thread keeps retrying an older run.
      const sourceHasLegacyStop = !sourceIsPaperclipRunner && (
        source.status === "failed" || source.status === "timed_out" ||
        (source.status === "cancelled" && entries.length === 0)
      );
      if (sourceHasLegacyStop && !isUserStop(source.id) && !failureNoticeIds.has(source.id)) {
        settledRunIds.add(source.id);
        const code = meta?.errorCode ?? "native_runner_process_exited";
        const failure = retryRefusedRunIds.has(source.id) && props.interruption?.observedRunId === source.id ? props.interruption.failure : undefined;
        const retryDetail = meta?.scheduledRetryAt
          ? "Retry scheduled automatically."
          : canRetryFailedRun
            ? "You can retry this message now."
            : "Your message is preserved.";
        const restoreFailed = hasWorkspaceRestoreFailure(meta?.resultJson);
        const branchUnavailable = (meta?.resultJson?.configurationIncomplete as Record<string, unknown> | undefined)?.reason === "workspace_base_ref_unresolved";
        const savedPlan = Boolean(planDocument && (meta?.resultJson?.savedPlanRevisionId === planDocument.latestRevisionId || interactions?.some((interaction) =>
          interaction.sourceRunId === source.id && interactionTargetsPlanRevision(interaction, planDocument),
        )));
        const aiRequest = interactions?.find((interaction) => interaction.kind === "connection_intent" && interaction.payload.purpose === "ai" && interaction.sourceRunId === source.id);
        const detail = failure ? executionFailureDetail(failure, meta?.resultJson) : (branchUnavailable
          ? "Repair the starting branch below before retrying."
          : restoreFailed
          ? workspaceRestoreMarkerDetail({ result: meta?.resultJson, savedPlan, hasResponse: sourceHasPresentationComment || Boolean(acceptedSummary) })
          : aiRequest
          ? aiRequest.status === "pending"
            ? "Use the connection card below to continue."
            : "This run stopped because its AI account was unavailable."
          : source.status === "cancelled"
            ? code === "execution_reconciliation_required"
              ? "The previous execution must be checked before this task can continue. Your message is preserved. View the stopped run for details."
              : "Execution was stopped."
            : code === "provider_frame_too_large"
            ? `Provider output exceeded the safe limit. ${retryDetail}`
            : code.startsWith("workspace_git_scan_")
            ? `Workspace setup failed before the agent started. ${retryDetail}`
            : `The run failed (${code}). ${retryDetail}`);
        const id = `${source.id}:failure`;
        if (!historical && (!props.interruption || credentialAccess)) entriesWithFailures.push({
          ms: toMs(meta?.finishedAt ?? meta?.startedAt ?? meta?.createdAt),
          order: 3,
          id,
          item: {
            id,
            kind: "marker",
            variant: "interrupted",
            label: failure?.title ?? (branchUnavailable ? "Starting branch unavailable" : restoreFailed ? "Workspace restore failed" : aiRequest?.status === "pending" ? "AI connection needed" : isUserStop(source.id) ? "Stopped"
              : source.status === "cancelled" && !aiRequest && code !== "execution_reconciliation_required" ? "Run cancelled" : "Couldn't finish"),
            runId: source.status === "cancelled" ? undefined : source.id,
            retryable: source.status === "failed" || source.status === "timed_out",
            ...(branchUnavailable || aiRequest?.status === "pending" ? { retryable: false } : {}),
            ...(restoreFailed ? {
              retryable: meta?.resultJson?.workspaceRestoreFailure !== "restore_unsafe_archive"
                && meta?.resultJson?.workspaceRestoreFailure !== "restore_invalid_metadata",
              collapsible: true,
              runHref: meta?.agentId ? `/agents/${encodeURIComponent(agentMap?.get(meta.agentId)?.urlKey ?? meta.agentId)}/runs/${encodeURIComponent(source.id)}` : undefined,
              planHref: savedPlan ? "#document-plan" : undefined,
            } : {}),
            ...(credentialAccess ? {
              credentialAccess,
              retryable: false,
              runHref: `/agents/${encodeURIComponent(meta?.agentId ?? "")}/runs/${encodeURIComponent(source.id)}`,
            } : {}),
            ...(retryRefusedRunIds.has(source.id) ? { retryable: false } : {}),
            tone: source.status === "cancelled" || aiRequest?.status === "pending" ? "neutral" : "error",
            detail,
          },
        });
      }
      const handoffs = taskHandoffItems.filter(item => item.handoff.sourceRunId === source.id);
      // A compact open can show the saved answer before it reads this run's activity.
      const hasFinalTranscript = entries.some(entry => entry.kind === "assistant" &&
        entry.channel === "final" && !entry.delta && Boolean(entry.text.trim()));
      // A finished run that did work keeps that work openable after a reload, even when it failed
      // or has no answer: the compact read leaves its tool activity out.
      const finishedWithWork = isTerminalRunStatus(source.status) && (meta?.workPreview?.length ?? 0) > 0;
      // A run that yielded to a card (it asked the person) without writing to the person still did its
      // work; that work stays openable. A yielded run that wrote anything (an answer, or a sentence
      // between its steps) keeps its own drawing: its words are never folded away.
      const answerlessYield = sourceYielded && source.status === "succeeded" &&
        !sourceYieldedResponse && !sourceHasPresentationComment &&
        !entries.some(entry => entry.kind === "assistant" && entry.text.trim().length > 0);
      const inspectableHistory = sourceIsPaperclipRunner && (!sourceYielded || answerlessYield && finishedWithWork) &&
        (source.status === "succeeded" || hasFinalTranscript || finishedWithWork) &&
        (compactNativeRunIds.has(source.id) || inspectedRunIds.has(source.id));
      const historyReadFailed = !entries.length && nativeTranscriptErrorsByRun.has(source.id) &&
        (logErrorsByRun?.has(source.id) || hydratedLogRunIds?.has(source.id));
      const historyLoaded = inspectedRunIds.has(source.id) && (
        entries.length > 0 || hydratedLogRunIds?.has(source.id)
      );
      const workHistory = inspectableHistory ? {
        runId: source.id,
        inspect: inspectHistory,
        message: historyReadFailed ? "Couldn’t load activity." : historyLoaded ? undefined : "Loading activity…",
      } : undefined;
      const deferredAnswer = sourceHasPresentationComment && Boolean(workHistory) && entries.length === 0;
      // A cold Stop can retain setup logs until reload without ever producing a display item.
      const stoppedBeforeOutput = source.runtimeMode === "legacy" && source.status === "cancelled" &&
        emptyStoppedRunIds.has(source.id) && parsedSource.length === 0;
      if ((entries.length === 0 || stoppedBeforeOutput || coveredWork) && !deferredAnswer &&
        !(sourceIsPaperclipRunner && (openSegments || steeringAnchorsByRun.has(source.id) || handoffs.length))) {
        if (sourceIsPaperclipRunner && sourceYielded) {
          settledRunIds.add(source.id);
          continue;
        }
        if (sourceIsPaperclipRunner && !sourceAllowSummaryFallback && !sourcePresentationIsStopMarker) continue;
        // A message stopped before its run started leaves no trace once its text went back to a composer.
        // Input still shown (another person's message on a shared task) keeps one "Stopped · not sent" row.
        const stoppedBeforeStart = source.status === "cancelled" && isUserStop(source.id) && !meta?.startedAt && !sourceHasPresentationComment;
        // The whole wake batch counts: one person's Stop returns only that person's messages.
        const stoppedInputIds = stoppedBeforeStart ? [...(openingInputsByRun.get(source.id)?.questionIds ?? []),
          ...(meta?.wakeCommentIds ?? []), meta?.wakeCommentId, meta?.contextCommentId] : [];
        const notSent = stoppedInputIds.some((id) => {
          const input = id ? commentsById.get(id) : undefined;
          return input != null && input.authorType === "user" && !input.deletedAt && !returnedCommentIds.has(input.id);
        });
        if (stoppedBeforeStart && !notSent) {
          settledRunIds.add(source.id);
          continue;
        }
        // A run the person stopped keeps its one 'Stopped' row, native or not (an early Stop is legacy).
        if (
          (sourceIsPaperclipRunner || (source.status === "cancelled" && isUserStop(source.id))) &&
          (sourceAllowSummaryFallback || sourcePresentationIsStopMarker)
        ) {
          const personStopped = isUserStop(source.id) || sourcePresentationIsStopMarker;
          const savedReplyCanSeal = sourceIsPaperclipRunner && source.status === "succeeded" && !sourcePresentationIsStopMarker;
          const savedSealMs = savedReplyCanSeal && sourcePresentationCommentId
            ? savedReplyEndMs(source.id, source.status, commentsById.get(sourcePresentationCommentId)) : undefined;
          const useFinalRunClock = sourceIsPaperclipRunner && source.status === "succeeded" && !personStopped && !sourceWaitLabel;
          const finalRunClock = useFinalRunClock ? runClocksById.get(source.id) : undefined;
          const startedAtMs = toMs(sourceIsPaperclipRunner ? meta?.startedAt : meta?.startedAt ?? meta?.createdAt);
          const finishedAtMs = toMs(!sourcePresentationIsStopMarker && source.status === "succeeded" && sourcePresentationItem?.createdAtIso
            ? sourcePresentationItem.createdAtIso : meta?.finishedAt);
          // The saved reply's native completion once the run has recorded it; no number before then.
          const replyEndMs = savedReplyCanSeal && sourceHasPresentationComment
            ? sourcePresentationCommentId ? nativeAnswerEnds.byComment.get(sourcePresentationCommentId) : undefined : finishedAtMs;
          const failed = !sourcePendingWait && (source.status !== "succeeded" || personStopped);
          const cancelled = failed && source.status === "cancelled";
          // A saved reply seals its turn at once: the run's later finish
          // (post-answer saving) neither delays nor changes its "Worked for".
          const sealedByReply = useFinalRunClock && savedSealMs !== undefined;
          // A reply that did not succeed counts as it does once its transcript is read: from its send to the Stop or end.
          const unsuccessful = failed && sourceIsPaperclipRunner && startedAtMs > 0;
          const sinceMs = (unsuccessful ? answerClocksByRun.get(source.id)?.[0]?.startedAtMs : finalRunClock?.startedAtMs) ?? startedAtMs;
          const untilMs = (unsuccessful && personStopped && personStopPressedAtMs(meta)) || (!sealedByReply && finalRunClock?.finishedAtMs) || replyEndMs;
          // Before the end is saved, such a row has no number: 0 stops the summary guessing one from the setup log.
          const durationMs = replyEndMs !== undefined && replyEndMs > 0 && sinceMs > 0 ? Math.max(0, untilMs! - sinceMs) : failed ? 0 : undefined;
          const turnId = sourceIsPaperclipRunner ? runnerSegmentId(source.id, 0) : `${source.id}:turn`;
          // Keep the response shell and its MCP views even when activity is
          // unavailable. The run's own clocks, not the marker, end the footer.
          if (sourceIsPaperclipRunner && sourcePresentationIsStopMarker) runnerSegmentsById.set(turnId, {
            runId: source.id, turnId, items: [], finalResponse: sourcePresentationItem, savedFinalIsStopMarker: true,
            status: source.status, startedAtMs: sinceMs > 0 ? sinceMs : null, finishedAtMs: untilMs! > 0 ? untilMs : null,
          });
          turnMergeMetaById.set(turnId, {
            chainId: runChainIdsById.get(source.id)?.[0] ?? source.id,
            chainOrder: runChainIdsById.get(source.id)?.length,
            agentKey: meta?.agentId ?? "",
            agentName: meta?.agentName,
            anchorCommentId: null,
            parts: [{ entries, durationMs, failed, cancelled, personStopped }],
          });
          settledTurns.push({
            sourceRunId: source.id,
            turn: {
              id: turnId,
              kind: "turn",
              sourceRunId: source.id,
              settled: true,
              historical,
              agentName:
                meta?.agentName ??
                (meta?.agentId ? agentMap?.get(meta.agentId)?.name : undefined),
              agent: meta?.agentId ? agentMap?.get(meta.agentId) ?? { id: meta.agentId } : undefined,
              agentIcon: meta?.agentId
                ? agentMap?.get(meta.agentId)?.icon
                : undefined,
              standaloneHeader: true,
              finishedAtMs: finishedAtMs > 0 ? finishedAtMs : null,
              waitingLabel: sourceWaitLabel,
              animateFold: liveSeenRef.current.has(source.id),
              items: [],
              // A failed run has no answer to carry its work: the turn offers it on its own.
              workOnly: coveredWork || endingOwnedElsewhereIds.has(source.id) || undefined,
              workHistory: (failed || coveredWork) && workHistory ? {
                ...workHistory,
                label: compactWorkLabel(meta?.workPreview, -Infinity, Infinity),
                compact: compactReasoningByRun.get(source.id) &&
                  { ...compactReasoningByRun.get(source.id)!, startMs: -Infinity, endMs: Infinity },
              } : undefined,
              // A saved native reply without a proven end keeps its time and Copy, without "Worked for".
              finalResponse: sourceYielded ? sourceYieldedResponse : sourceHasPresentationComment
                ? sourcePresentationItem && savedReplyCanSeal && replyEndMs === undefined
                  ? { ...sourcePresentationItem, nativeEndPending: true } : sourcePresentationItem
                : paperclipRunnerFinalResponse([], {
                runId: source.id,
                agentName: meta?.agentName,
                fallbackSummary: acceptedSummary,
              }),
              summary: buildTurnSummary(entries, { durationMs, failed, cancelled, personStopped, notSent }),
            },
            anchorCommentId: null,
            startMs: Math.max(
              (sourceIsPaperclipRunner ? openingInputsByRun.get(source.id)?.placementMs : undefined) ||
                (startedAtMs > 0 ? startedAtMs : Number.POSITIVE_INFINITY),
              // Ordinary saved comments retain send order; only native reply
              // receipts can assign a different opening/question slot.
              sourceIsPaperclipRunner && sourcePresentationItem && !replyPlacementByCommentId.has(sourcePresentationItem.id)
                ? beforeNextRunInput(source.id, toMs(sourcePresentationItem.createdAtIso)) : 0,
            ),
          });
          settledRunIds.add(source.id);
          if (acceptedSummary && !sourceHasPresentationComment) settledReplyRunIds.add(source.id);
        } else if (!sourceHasNativeStop && !sourceHasLegacyStop && !lastCommentIdByRun.has(source.id)) {
          settledRunIds.add(source.id);
          const id = `${source.id}:terminal-notice`;
          if (!historical && (!props.interruption || credentialAccess)) entriesWithFailures.push({
            ms: toMs(meta?.finishedAt ?? meta?.startedAt ?? meta?.createdAt),
            order: 3,
            id,
            item: {
              id,
              kind: "marker",
              variant: "turn_boundary",
              label: source.status === "cancelled" ? (isUserStop(source.id) ? "Stopped" : "Couldn't finish") : "Run completed",
              detail: source.status === "cancelled" ? "This turn was cancelled before it returned a response." : "The runner returned no user-facing response.",
            },
          });
        }
        continue;
      }
      const started = meta?.startedAt
        ? new Date(meta.startedAt).getTime()
        : NaN;
      const finished = meta?.finishedAt
        ? new Date(meta.finishedAt).getTime()
        : NaN;
      const durationMs =
        Number.isFinite(started) && Number.isFinite(finished)
          ? Math.max(0, finished - started)
          : undefined;
      if (
        source.status === "succeeded" &&
        sourceAllowSummaryFallback &&
        !sourceHasPresentationComment &&
        resolvedWithoutUserFacingResponse(meta?.resultJson) &&
        !sourceHasNativeOutput
      ) {
        const id = `${source.id}:terminal-notice`;
        if (!historical && (!props.interruption || credentialAccess)) entriesWithFailures.push({
          ms: toMs(meta?.finishedAt ?? meta?.startedAt ?? meta?.createdAt),
          order: 3,
          id,
          item: {
            id,
            kind: "marker",
            variant: "turn_boundary",
            label: "Run completed",
            detail: "The runner returned no user-facing response.",
          },
        });
      }
      // Live runs are omitted from linkedRuns; their first segment still owns its run-start slot.
      const startSlotRaw = meta?.startedAt ??
        (source.id === liveRun?.id ? liveRun.startedAt : undefined) ??
        meta?.createdAt ?? source.createdAt;
      const startSlotMs = (sourceIsPaperclipRunner ? openingInputsByRun.get(source.id)?.atMs : undefined) ??
        (startSlotRaw ? toMs(startSlotRaw) : Number.POSITIVE_INFINITY);
      const timelineAnchors = sourceIsPaperclipRunner
        ? (steeringAnchorsByRun.get(source.id) ?? [])
        : (legacyTimelineAnchorsByRun.get(source.id) ?? []);
      const slotSegments = splitTranscriptAtAnchors(
        entries,
        startSlotMs,
        timelineAnchors,
        steeringSlotsByRun.get(source.id)?.map(slot => slot.afterEventSeq),
      );
      const { segments, slotOf, idSuffix } = sourceIsPaperclipRunner
        ? splitRunnerAtOwnNotes(slotSegments, ownNoteMs(source.id, entries))
        : { segments: slotSegments, slotOf: slotSegments.map((_, index) => index), idSuffix: slotSegments.map(() => "") };
      const firstOfSlot = (index: number) => index === 0 || slotOf[index - 1] !== slotOf[index];
      const activeSegmentIndex = Math.max(0, segments.findLastIndex((segment, index) =>
        segment.entries.some(entry => entry.kind !== "run_terminal") ||
        (index === segments.length - 1 || slotOf[index + 1] !== slotOf[index]) &&
          continuousReplyPlacements.get(source.id)?.bySegment.has(slotOf[index]!)));
      const runtimeRequests = runtimeRequestSegmentContext(entries, {
        runId: source.id, agentName: meta?.agentName, running: false,
      });
      const parsedSegments = withoutProseBeforeCard(embedTaskHandoffsAtCreateBoundaries(segments.map((segment, index) =>
        reconcileSegmentRuntimeRequests(transcriptToTaskChatItems(segment.entries, {
          runId: source.id,
          agentName: meta?.agentName,
          // A tool belongs to its call's segment, not the latest input. Only
          // its own result (or the run ending) settles that lifecycle.
          running: openSegments,
        }).map(item => index !== activeSegmentIndex && (item.kind === "thinking" || item.kind === "message")
          ? { ...item, streaming: false } : item), segment.entries, runtimeRequests, openSegments)),
        [...(nativeTaskCardsByRun.get(source.id) ?? []), ...handoffs], creationHistory.current.anchors), source.id);
      handoffs.forEach(item => embeddedHandoffIds.add(item.id));
      const handoffIssueIds = new Set(handoffs.map(item => item.handoff.issueId));
      for (const card of nativeTaskCardsByRun.get(source.id) ?? []) if (handoffIssueIds.has(card.task.id)) embeddedHandoffIds.add(card.id);
      const projectedSegments = segments.map((segment, index) => {
        const parsedTranscript = parsedSegments[index]!;
        for (const item of parsedTranscript) if (item.kind === "task_created") embeddedHandoffIds.add(item.id);
        const parsed =
          source.id === planDocumentSourceRunId && planTurnItem
            ? embedPlanDocumentAtWriteBoundary(parsedTranscript, planTurnItem)
            : parsedTranscript;
        const visibleActivity = historical ? withoutHistoricalRunStatus(parsed) : parsed;
        return {
          segment,
          parsed,
          // Historical turns drop provider notices, but a failed MCP start
          // still explains that run's answer, so take it before the filter.
          mcpStartupFailures: partitionRunHealthItems(parsed).failures,
          timelineItems: sourceIsPaperclipRunner
            // Every authored message was visible live, not just the last final.
            // Treat it as timeline prose; the run-wide response dedupe below
            // removes the final copy owned by the completion comment/response.
            ? paperclipRunnerTimelineItems(visibleActivity.map((item) =>
                item.kind === "message"
                  ? { ...item, channel: "progress" as const, interstitial: true }
                  : item,
              ))
            : visibleActivity,
        };
      });
      // Dedupe only within an owner below. A later answer must not erase an
      // earlier painted work group merely because the words happen to match.
      const timelineItemsBySegment = projectedSegments.map(({ timelineItems }) => timelineItems);
      let lastPopulatedSegmentIndex = -1;
      for (let index = projectedSegments.length - 1; index >= 0; index -= 1) {
        if ((projectedSegments[index]?.segment.entries.length ?? 0) > 0) {
          lastPopulatedSegmentIndex = index;
          break;
        }
      }
      const replySegmentIndex = deferredAnswer ? projectedSegments.length - 1 : lastPopulatedSegmentIndex;
      // A yielded turn's authored reply renders once, in the segment that
      // contains it: the last segment with an authored final, which is where
      // the whole-run scan found it. A steering anchor can split the turn, so
      // the last populated segment is not always the right one.
      const yieldedOptions = {
        runId: source.id,
        agentName: meta?.agentName,
        allowFallback: false,
        yielded: true,
        waitSummary: acceptedSummary,
      };
      const yieldedResponseSegmentIndex = sourceYieldedResponse
        ? projectedSegments.findLastIndex(({ parsed }) =>
            Boolean(paperclipRunnerFinalResponse(parsed, yieldedOptions)))
        : -1;
      const authoredFinals = projectedSegments.map(({ parsed }) =>
        paperclipRunnerFinalResponse(parsed, { ...yieldedOptions, yielded: sourceYielded }));
      const authoredFinalEntries = authoredFinals.map((final, index) =>
        final?.transcriptIndex == null ? undefined : segments[index]!.entries[final.transcriptIndex]);
      // A slot's last part holds its final and owns its saved replies.
      const ownsSlotReplies = (index: number) => idSuffix[index] === "";
      const slotReplies = (index: number) => ownsSlotReplies(index)
        ? continuousReplyPlacements.get(source.id)?.bySegment.get(slotOf[index]!) : undefined;
      const nativeStopMarkers = sourceIsPaperclipRunner ? authoredFinalEntries.map(entry => nativeStopMarker(entry, entries)) : [];
      // The compact run receipt needs the selected native completion. It is
      // not interchangeable with a layout match or a native reply key.
      const compactStopComment = typeof stoppedFinalReceipt?.commentId === "string"
        ? commentsById.get(stoppedFinalReceipt.commentId) : undefined;
      const compactStopMarker = nativeStopMarkers.find(marker => marker &&
        marker.contentVersion?.sourceEventId === stoppedFinalReceipt?.sourceEventId);
      if (sourceIsPaperclipRunner && meta?.resultJson?.personStop && compactStopComment && compactStopMarker &&
          isSavedStopMarkerCandidate(compactStopComment, source.id) &&
          (!compactStopComment.stoppedFinalReceipt || stopMarkerCommentIds.has(compactStopComment.id)) &&
          !hasConflictingStopMarkerOwner(compactStopComment, source.id, meta.resultJson,
            nativeReplyKeysByCommentId.get(compactStopComment.id)?.itemId, compactStopMarker.itemId)) {
        stopMarkerCommentIds.add(compactStopComment.id);
        stopMarkerRunIds.add(source.id);
      }
      // The one pairing of this run's saved comments with its finals: each comment carries at most
      // one final and each final at most one comment. A final no comment carries is drawn as prose.
      const segmentFinals = projectedSegments.map(({ parsed }, index) => {
        const finals = runFinalOccurrences(parsed, segments[index]!.entries);
        // An older transcript's answer can have no final channel; it is still this segment's answer.
        const authored = authoredFinals[index];
        if (authored?.text.trim() && !finals.some(final => final.key === authored.id)) {
          const entry = authored.transcriptIndex == null ? undefined : segments[index]!.entries[authored.transcriptIndex];
          finals.push({ key: authored.id, sourceEventId: entry?.kind === "assistant" ? entry.contentVersion?.sourceEventId ?? null : null,
            itemId: authored.nativeItemId ?? null, text: authored.text });
        }
        return finals;
      });
      const answerMatches = matchRunAnswers(segmentFinals.flat(),
        runSavedComments(source.id, answerCommentsByRun.get(source.id) ?? [], meta?.resultJson, nativeReplyKeysByCommentId),
        companyPrefix);
      const replyByItem = new Map<string, typeof projectedComments[number]>();
      const sourceReplies = replyCommentsByRun.get(source.id) ?? [];
      for (const comment of sourceReplies) {
        if (progressCommentIds.has(comment.id)) continue;
        const nativeKey = nativeReplyKeysByCommentId.get(comment.id);
        if (nativeKey) replyByItem.set(nativeKey.itemId, comment);
        else if (comment.clientRequestId?.startsWith(`native-final:${source.id}:`))
          replyByItem.set(comment.clientRequestId.slice(`native-final:${source.id}:`.length), comment);
      }
      const continuousReplies = meta?.resultJson?.continuousReplies as Record<string, { commentId?: string }> | undefined;
      // Saving can rewrite links or redact text. The native item receipt owns
      // that saved reply even while the final event or run metadata is lagging.
      const savedReplyForNativeItem = (itemId: string) => {
        const receiptId = continuousReplies?.[itemId]?.commentId;
        const keyedReply = replyByItem.get(itemId);
        return (receiptId && replyRunId(commentsById.get(receiptId)) === source.id
          ? messageItemsById.get(receiptId) : undefined) ??
          (keyedReply ? messageItemsById.get(keyedReply.id) : undefined);
      };
      let combinedBoardFinalId: string | undefined;
      let combinedBoardCommentAnchor: string | undefined;
      const keepsCommentAnchor = (id: string) => {
        const comment = commentsById.get(id);
        return Boolean(comment && messageItemsById.has(id) && (comment.clientId ?? comment.id) === comment.id);
      };
      const settledSegmentFinalResponse = (
        segmentIndex: number,
        parsed: readonly TaskChatItem[],
      ): TaskChatMessageItem | undefined => {
        if (!sourceIsPaperclipRunner) return undefined;
        const mappedReplyId = slotReplies(segmentIndex)?.at(-1);
        const mappedReply = mappedReplyId ? messageItemsById.get(mappedReplyId) : undefined;
        const final = authoredFinals[segmentIndex];
        const finalEntry = authoredFinalEntries[segmentIndex];
        const finalItemId = finalEntry?.kind === "assistant" ? finalEntry.itemId : undefined;
        const ownedItem = finalItemId ? savedReplyForNativeItem(finalItemId) : undefined;
        // Placement uses the question slot; the response clock still ends at
        // completion, never at that slot's opening timestamp.
        // A saved answer ends at its saved time in every view: a compact or cold read has no
        // transcript, so the native completion would give the same answer a second clock.
        if (ownedItem) return { ...ownedItem, nativeItemId: finalItemId,
          ...savedAnswerEnd(sourceIsPaperclipRunner, ownedItem.id),
          atMs: final?.atMs ?? toMs(ownedItem.createdAtIso) };
        // The server's reply map owns the saved answer even with empty/partial
        // history. A recovered transcript item uses that same question slot.
        if (mappedReply) {
          const nativeItemId = nativeReplyKeysByCommentId.get(mappedReply.id)?.itemId ?? finalItemId;
          return { ...mappedReply, nativeItemId, ...savedAnswerEnd(sourceIsPaperclipRunner, mappedReply.id),
            atMs: final?.atMs ?? toMs(mappedReply.createdAtIso) };
        }
        if (deferredAnswer && segmentIndex === projectedSegments.length - 1) return sourcePresentationItem &&
          { ...sourcePresentationItem, ...savedAnswerEnd(sourceIsPaperclipRunner, sourcePresentationItem.id) };
        if (openSegments && !final) return undefined;
        const lastSegment = segmentIndex === lastPopulatedSegmentIndex;
        // A Board response-wake can save the completed final and accepted summary
        // in one unkeyed comment. Match that exact body, not a prose prefix.
        if (!conversationMode && timelineAnchors.length === 0 && responseWakeForSavedReply &&
            final && finalEntry?.kind === "assistant" && finalEntry.channel === "final" && !finalEntry.delta && meta?.agentId) {
          const summary = responseWakeForSavedReply.summary.trim();
          // The writer does not append a summary already present in the final.
          if (!normalizedMessageText(final.text).includes(normalizedMessageText(summary))) {
            const body = `${final.text.trim()}\n\n${summary}`;
            const candidates = sourceReplies.filter(comment => comment.createdByRunId === source.id &&
              comment.authorAgentId === meta.agentId && !comment.presentation && !comment.clientRequestId &&
              !progressCommentIds.has(comment.id) &&
              !replyPlacementByCommentId.has(comment.id) &&
              (decidedCommentId === undefined || decidedCommentId === comment.id));
            let matches = candidates.filter(comment => comment.body === body);
            // Saving can turn made-up-host links into app routes. Keep the
            // original match first; otherwise require the exact rewritten body.
            if (matches.length === 0 && candidates.length > 0) {
              const rewritten = relativizeInventedHostLinks(body, { companyPrefix, ownOrigin: null });
              if (rewritten !== body) matches = candidates.filter(comment => comment.body === rewritten);
            }
            const comment = matches.length === 1 ? matches[0] : undefined;
            const saved = comment && messageItemsById.get(comment.id);
            if (comment && saved) {
              combinedBoardFinalId = final.id;
              // A standalone row retained under a different client key keeps its anchor.
              if ((comment.clientId ?? saved.id) === saved.id) combinedBoardCommentAnchor = saved.id;
              return { ...saved, nativeItemId: final.nativeItemId,
                ...savedAnswerEnd(sourceIsPaperclipRunner, saved.id),
                atMs: final.atMs ?? toMs(saved.createdAtIso) };
            }
          }
        }
        if (final || timelineAnchors.length > 0 || openSegments) {
          const segment = segments[segmentIndex]!;
          // Persistence may lag the next question: the answer matcher pairs this final with its saved
          // comment. With no final, a saved reply that carries none of the run's finals ends the segment.
          const carrier = final ? answerMatches.commentByFinal.get(final.id) : undefined;
          const reply = sourceReplies.filter(comment => !comment.deletedAt && comment.authorType === "agent" &&
            comment.presentation?.kind !== "system_notice" && replyRunId(comment) === source.id &&
            !progressCommentIds.has(comment.id) &&
            (!replyPlacementByCommentId.has(comment.id) || ownsSlotReplies(segmentIndex) &&
              replyPlacementByCommentId.get(comment.id)!.segmentIndex === slotOf[segmentIndex]) &&
            (final ? comment.id === carrier : !answerMatches.finalsByComment.has(comment.id) &&
              (replyPlacementByCommentId.has(comment.id) ||
                (toMs(comment.createdAt) >= segment.startMs && toMs(comment.createdAt) < segment.endMs))))
            .sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt))[0];
          const saved = reply ? messageItemsById.get(reply.id) : undefined;
          // A steering anchor puts an accepted response wake here too. With no saved reply and no
          // authored final in any slot, its whole-run answer below must still render (#26319).
          if (saved || final || !sourceAcceptedResponseWake || authoredFinals.some(authored => normalizedMessageText(authored?.text))) {
            const nativeItemId = final?.nativeItemId ?? nativeReplyKeysByCommentId.get(saved?.id ?? "")?.itemId;
            return saved ? { ...saved, nativeItemId, ...savedAnswerEnd(sourceIsPaperclipRunner, saved.id),
              atMs: final?.atMs ?? toMs(reply?.createdAt) } : final;
          }
        }
        if (sourceYielded) {
          if (!sourceYieldedResponse) return undefined;
          if (yieldedResponseSegmentIndex === -1) return lastSegment ? sourceYieldedResponse : undefined;
          return segmentIndex === yieldedResponseSegmentIndex
            ? paperclipRunnerFinalResponse(parsed, yieldedOptions)
            : undefined;
        }
        if (sourceHasPresentationComment) return lastSegment && sourcePresentationItem
          ? { ...sourcePresentationItem, ...savedAnswerEnd(sourceIsPaperclipRunner, sourcePresentationItem.id) } : undefined;
        // A steering anchor may split acceptance from its terminal. Keep the
        // whole-run proof and render its answer exactly once.
        if (sourceAcceptedResponseWake) {
          return lastSegment
            ? paperclipRunnerFinalResponse(parsedSource, { runId: source.id, agentName: meta?.agentName })
            : undefined;
        }
        return paperclipRunnerFinalResponse(parsed, {
          runId: source.id,
          agentName: meta?.agentName,
          fallbackSummary: lastSegment ? acceptedSummary : undefined,
          allowFallback: sourceAllowSummaryFallback,
        });
      };
      const segmentFinalResponses = projectedSegments.map(({ parsed }, index) => settledSegmentFinalResponse(index, parsed));
      const completedSegmentFinals = segments.map((segment, index) =>
        messageItemsById.has(segmentFinalResponses[index]?.id ?? "") ||
        segment.entries.some(entry => entry.kind === "assistant" && entry.channel === "final" && !entry.delta));
      const openingMs = openingInputsByRun.get(source.id)?.placementMs || toMs(meta?.createdAt ?? source.createdAt) || segments[0]!.startMs;
      for (const [segmentIndex, projected] of projectedSegments.entries()) {
        const { segment, parsed } = projected;
        const questionSlot = firstOfSlot(segmentIndex) ? steeringSlotsByRun.get(source.id)?.[slotOf[segmentIndex]! - 1] : undefined;
        const finalResponse = segmentFinalResponses[segmentIndex];
        const savedFinalIsStopMarker = Boolean(finalResponse && stopMarkerCommentIds.has(finalResponse.id));
        const personStopped = (isUserStop(source.id) || savedFinalIsStopMarker) && segmentIndex === activeSegmentIndex;
        const nativeStopMarkerId = personStopped && nativeStopMarkers[segmentIndex] ? authoredFinals[segmentIndex]?.id : undefined;
        const finalIsStopMarker = savedFinalIsStopMarker || (nativeStopMarkerId != null && finalResponse?.id === nativeStopMarkerId);
        // Keep the same ending when the live tail hands off before the run row
        // catches up. This is display-only and needs that run's terminal entry.
        const markerEnd = personStopped && (nativeStopMarkerId || savedFinalIsStopMarker)
          ? entries.findLast(entry => entry.kind === "run_terminal") : undefined;
        // "Stopped after N" is fixed at the press, not at the run's later end.
        const stoppedAtMs = personStopped ? stopPressedAtMs(source.id) : NaN;
        const failed = !sourcePendingWait && segmentIndex === activeSegmentIndex && ((!openSegments && source.status !== "succeeded") || personStopped);
        const cancelled = failed && source.status === "cancelled";
        const stableRunnerSegment = sourceIsPaperclipRunner;
        if (segment.entries.length === 0 && !stableRunnerSegment) continue;
        const finalEntry = segment.entries.findLast(entry => entry.kind === "assistant" && entry.channel === "final");
        // A committed reply is complete even if event history still has its partial stream.
        const savedFinal = finalResponse && messageItemsById.has(finalResponse.id);
        const finalStreaming = finalEntry?.kind === "assistant" && finalEntry.delta === true && !savedFinal;
        const runningTool = parsed.some(item => item.kind === "tool" &&
          (item.status === "in_progress" || item.status === "pending"));
        const segmentStreaming = openSegments && (runningTool || (segmentIndex === activeSegmentIndex &&
          (!finalResponse || finalStreaming)));
        const timelineItems = timelineItemsBySegment[segmentIndex] ?? [];
        const runHealth = {
          failures: projectedSegments[segmentIndex]?.mcpStartupFailures ?? [],
          // The combined reply owns one authored item, not other matching prose.
          rest: partitionRunHealthItems(combinedBoardFinalId
            ? timelineItems.filter(item => item.id !== combinedBoardFinalId)
            : omitProgressRepeatedByResponseAcrossSegments(
                [nativeStopMarkerId ? timelineItems.filter(item => item.id !== nativeStopMarkerId) : timelineItems],
                finalIsStopMarker ? undefined : finalResponse?.text,
              )[0] ?? []).rest,
        };
        const children = settledRunChildren(runHealth.rest);
        // Reserved/read input is not work. Empty slots draw no group.
        if (children.length === 0 && !finalResponse && runHealth.failures.length === 0 && !(sourceIsPaperclipRunner && isTerminalRunStatus(source.status))) {
          if (sourceIsPaperclipRunner || compactionMarkers.length > 0) settledRunIds.add(source.id);
          continue;
        }
        settledRunIds.add(source.id);
        if (finalResponse) settledReplyRunIds.add(source.id);
        const segmented = sourceIsPaperclipRunner || timelineAnchors.length > 0;
        // The part that owns the slot's replies keeps the slot's id; a part before one of the run's notes is its own.
        const turnId = sourceIsPaperclipRunner ? `${runnerSegmentId(source.id, slotOf[segmentIndex]!)}${idSuffix[segmentIndex]}`
          : segmented ? `${source.id}:turn:${segmentIndex}` : `${source.id}:turn`;
        const answerComplete = finalResponse && !finalStreaming;
        // A successful answer owns its end. A failed/stopped run ends only
        // after its remaining items, not at an earlier saved answer's clock.
        const segmentFinishedMs = Number.isFinite(stoppedAtMs) ? stoppedAtMs : sourceIsPaperclipRunner && !failed
          // Prefer the completed authored item. Only an ended run's own saved
          // reply can stand in when that receipt is unavailable.
          ? !answerComplete
            ? !finalResponse && isTerminalRunStatus(source.status) ? toMs(meta?.finishedAt) || NaN : NaN
            : finalEntry?.kind === "assistant" && !finalEntry.delta
            ? toMs(finalEntry.completedAt ?? finalEntry.ts)
            : savedReplyEndMs(source.id, source.status, projectedComments.find(comment => comment.id === finalResponse.id)) ?? NaN
          : (segmented && answerComplete && !failed
            ? (finalEntry?.kind === "assistant" && !finalEntry.delta ? toMs(finalEntry.completedAt ?? finalEntry.ts) : undefined)
              ?? (savedFinal && finalResponse.createdAtIso ? toMs(finalResponse.createdAtIso) : undefined)
              ?? finalResponse.atMs
            : undefined) ?? (Number.isFinite(segment.endMs) ? segment.endMs : Number.isFinite(finished) ? finished :
              markerEnd ? toMs(markerEnd.ts) : NaN);
        const answerStartMs = ownsSlotReplies(segmentIndex) ? answerClocksByRun.get(source.id)?.[slotOf[segmentIndex]!]?.startedAtMs ?? NaN : NaN;
        const segmentDurationMs =
          Number.isFinite(answerStartMs) && Number.isFinite(segmentFinishedMs)
            ? Math.max(0, segmentFinishedMs - answerStartMs)
            : durationMs;
        const savedReplySegment = sourceIsPaperclipRunner && sourceHasPresentationComment && segmentIndex === replySegmentIndex;
        const preview = compactReasoningByRun.get(source.id);
        const startMs = segmentIndex === 0 ? -Infinity : segment.startMs;
        const endMs = projectedSegments[segmentIndex + 1]?.segment.startMs ?? Infinity;
        // The run's compactions in this segment split its folded work, so a compact read draws each
        // divider where it happened, as the full read does.
        const segmentCompactions = (meta?.workPreview ?? []).flatMap(mark => mark.kind === "compaction" &&
          Date.parse(mark.at) >= startMs && Date.parse(mark.at) < endMs ? [mark] : []);
        const spanBounds = [startMs, ...segmentCompactions.map(mark => Date.parse(mark.at)), endMs];
        // A failed run, or one that yielded to a card without an answer, has no answer to carry its
        // work: its last segment offers the work on its own.
        const lastProjectedSegment = segmentIndex === projectedSegments.length - 1;
        // Steering splits the work, not the question. Only the last part owns its wait.
        const segmentWaitLabel = waitingOnQuestion && !lastProjectedSegment ? null : sourceWaitLabel;
        const failedWorkSegment = failed && !personStopped && lastProjectedSegment;
        const yieldedWorkSegment = answerlessYield && !finalResponse && !savedReplySegment && lastProjectedSegment;
        const segmentWorkHistory = (sourceYielded ? yieldedWorkSegment : savedReplySegment || finalResponse || failedWorkSegment) &&
          workHistory ? {
          ...workHistory,
          ...(yieldedWorkSegment ? { withoutAnswer: true } : {}),
          label: compactWorkLabel(meta?.workPreview, startMs, endMs),
          compact: preview && { ...preview, startMs, endMs },
          ...(segmentCompactions.length ? {
            spans: spanBounds.slice(0, -1).map((start, index) => ({
              label: compactWorkLabel(meta?.workPreview, start, spanBounds[index + 1]),
              divider: segmentCompactions[index] && compactionMarkerFromWorkMark(segmentCompactions[index]!,
                `${source.id}:compaction:preview:${segmentCompactions[index]!.eventSeq ?? index}`),
            })),
          } : {}),
        } : undefined;
        const continuedAfterSteering = sourceIsPaperclipRunner && segmentIndex > 0 && firstOfSlot(segmentIndex) &&
          !completedSegmentFinals[segmentIndex - 1] &&
          Boolean(questionSlot);
        if (stableRunnerSegment) runnerSegmentsById.set(turnId, {
          runId: source.id,
          turnId,
          workHistory: segmentWorkHistory,
          finalResponse: finalResponse ?? null,
          savedFinalIsStopMarker,
          nativeStopMarkerId,
          savedStopMarkerId: slotReplies(segmentIndex)?.find(id => stopMarkerCommentIds.has(id)),
          // A comment of unknown ownership (deleted, with no recorded source) may carry any final: keep them all hidden.
          unsavedNativeFinalIds: answerMatches.unknownCarrier ? [] :
            segmentFinals[segmentIndex]!.flatMap(final => answerMatches.commentByFinal.has(final.key) ? [] : [final.key]),
          // A saved reply drawn here leaves the standalone thread (responseIds
          // below), and with it its comment permalink; the turn keeps the
          // anchor unless a row under a different client key still has it.
          finalCommentAnchorId: combinedBoardCommentAnchor ??
            (savedFinal && keepsCommentAnchor(finalResponse.id) ? finalResponse.id : undefined),
          savedResponseAnchorIds: (slotReplies(segmentIndex) ?? [])
            .filter(keepsCommentAnchor),
          savedResponses: (slotReplies(segmentIndex) ?? []).flatMap(id => {
            const saved = messageItemsById.get(id);
            const atMs = replyPlacementByCommentId.get(id)?.atMs;
            const nativeItemId = nativeReplyKeysByCommentId.get(id)?.itemId;
            return saved ? [{ ...saved, nativeItemId, ...savedAnswerEnd(sourceIsPaperclipRunner, id),
              authoredAtMs: atMs }] : [];
          }),
          items: finalResponse && !paperclipRunnerFinalResponse(parsed, yieldedOptions)
            ? [...parsed, { ...finalResponse, channel: "final", interstitial: false }]
            : parsed,
          status: markerEnd && !isTerminalRunStatus(source.status) ? markerEnd.runState :
            segmentStreaming ? source.status : failed ? source.status : "succeeded",
          execution: meta?.execution,
          pendingWaitLabel: sourcePendingWait,
          startedAtMs: Number.isFinite(answerStartMs) ? answerStartMs : null,
          finishedAtMs: Number.isFinite(segmentFinishedMs) ? segmentFinishedMs : null,
          // Every answer of the run counts from the run's start: an answer must not change its
          // number when a later steer makes it an earlier answer.
          finalRunClock: !failed && !personStopped && !sourceWaitLabel
            ? runClocksById.get(source.id) : undefined,
          continuedAfterSteering,
          endingOwnedElsewhere: endingOwnedElsewhereIds.has(source.id) || undefined,
          allowSummaryFallback: sourceAllowSummaryFallback,
          awaitingContinuation: sourceYielded,
          continuationLabel: segmentWaitLabel,
          waitSummary: acceptedSummary,
        });
        const anchorCommentId = segmented ? null : (lastCommentIdByRun.get(source.id) ?? null);
        turnMergeMetaById.set(turnId, {
          chainId: sourceIsPaperclipRunner && segmented ? turnId : runChainIdsById.get(source.id)?.[0] ?? source.id,
          chainOrder: runChainIdsById.get(source.id)?.length,
          agentKey: meta?.agentId ?? "",
          agentName: meta?.agentName,
          anchorCommentId,
          parts: [
            { entries: segment.entries, durationMs: segmentDurationMs, failed, cancelled, personStopped },
          ],
        });
        settledTurns.push({
          sourceRunId: source.id,
          turn: {
            id: turnId,
            kind: "turn",
            sourceRunId: source.id,
            settled: true,
            historical,
            agentName:
              meta?.agentName ??
              (meta?.agentId ? agentMap?.get(meta.agentId)?.name : undefined),
            agent: meta?.agentId ? agentMap?.get(meta.agentId) ?? { id: meta.agentId } : undefined,
              agentIcon: meta?.agentId
              ? agentMap?.get(meta.agentId)?.icon
              : undefined,
            standaloneHeader: sourceIsPaperclipRunner,
            finishedAtMs: Number.isFinite(segmentFinishedMs) ? segmentFinishedMs : null,
            waitingLabel: segmentWaitLabel,
            continuedAfterSteering,
            hasSavedReply: savedReplySegment,
            workHistory: segmentWorkHistory,
            animateFold: liveSeenRef.current.has(source.id),
            items: children,
            ...(runHealth.failures.length > 0 ? { mcpStartupFailures: runHealth.failures } : {}),
            finalResponse,
            summary: buildTurnSummary(segment.entries, {
              durationMs: sourceIsPaperclipRunner ? segmentDurationMs : durationMs,
              failed,
              cancelled,
              personStopped,
            }),
          },
          // Keep durable chronology, not adjacency: opening placement is bounded
          // by its loaded request. Later slots cannot sort above that opening,
          // even when saved send clocks are ahead of retained session reads.
          anchorCommentId,
          // The work of a slot whose input was sent before the opening read follows that input at the opening.
          rank: sourceIsPaperclipRunner && questionSlot
            ? (steeringOpeningSlotByCommentId.get(questionSlot.id)?.rank ?? -1) + 1 : 0,
          // Provider startup must not move an admitted slot past newer input.
          // Later slots follow the question's send, independently of late ACKs.
          startMs: sourceIsPaperclipRunner
            ? Math.max(openingMs, segmentIndex === 0 ? openingMs : !firstOfSlot(segmentIndex) ? segment.startMs : questionSlot?.atMs ??
              (finalResponse ? replyPlacementByCommentId.get(finalResponse.id)?.atMs : undefined) ?? openingMs,
              // A tool-authored saved comment has its own send position. It is
              // not a native-final receipt and must not inherit the run's
              // opening time above earlier comments or the question it answers.
              // A completion reply is saved after its run ends, seconds after
              // its final was drawn: it never sorts below the message that opened the next run.
              // A Stop ends the turn where it already stands: its reply never moves the turn below later items.
              // The turn sorts by its saved reply whether or not its transcript is loaded, so a reload draws
              // the same order as the open page.
              savedFinal && !personStopped && !replyPlacementByCommentId.has(finalResponse.id)
                ? beforeNextRunInput(source.id, toMs(finalResponse.createdAtIso)) : 0)
            : segment.startMs,
        });
      }
    }

    // The single reply owner must stay after its human submission anchors,
    // even when coalescing folds its post-steer answer into the first segment.
    const chainAnchors = new Map<string, number>();
    for (const [runId, anchors] of steeringAnchorsByRun) {
      const chainId = runChainIdsById.get(runId)?.[0] ?? runId;
      chainAnchors.set(chainId, Math.max(chainAnchors.get(chainId) ?? 0, ...anchors.filter(Number.isFinite)));
    }
    for (const settled of settledTurns) {
      if (!settled.turn.standaloneHeader || (steeringAnchorsByRun.get(settled.sourceRunId)?.length ?? 0) > 0) continue;
      const chainId = runChainIdsById.get(settled.sourceRunId)?.[0] ?? settled.sourceRunId;
      settled.startMs = Math.max(settled.startMs, chainAnchors.get(chainId) ?? 0);
    }
    settledTurns.sort((a, b) =>
      a.startMs < b.startMs ? -1 : a.startMs > b.startMs ? 1 : 0,
    );

    const turnsByAnchor = new Map<string, TaskChatTurnItem[]>();
    const unanchored: { turn: TaskChatTurnItem; startMs: number; rank?: number }[] = [];
    for (const { turn, sourceRunId, anchorCommentId, startMs, rank } of settledTurns) {
      sourceRunByItemId.set(turn.id, sourceRunId);
      if (anchorCommentId) {
        const list = turnsByAnchor.get(anchorCommentId) ?? [];
        list.push(turn);
        turnsByAnchor.set(anchorCommentId, list);
      } else {
        unanchored.push({ turn, startMs, rank });
      }
    }

    // Anchored turns follow their run's reply comment; comment-less turns
    // (stopped runs, or a reply not yet fetched) interleave chronologically at
    // their run's start time instead of piling up under the newest message
    // (PAP-367).
    entriesWithFailures.sort(
      (a, b) => a.ms - b.ms || (a.rank ?? 0) - (b.rank ?? 0) || a.order - b.order || a.id.localeCompare(b.id),
    );
    const responseIds = new Set(settledTurns.flatMap(({ turn }) => turn.finalResponse ? [turn.finalResponse.id] : []));
    // A compaction divider is drawn once, in the turn where it happened: a run's turn that already
    // draws it as one of its rows owns it, and the thread does not draw it a second time.
    const turnDrawnCompactionIds = new Set([...runnerSegmentsById.values()].flatMap(segment =>
      segment.items.flatMap(item => item.kind === "marker" && item.variant === "context_compacted" ? [item.id] : [])));
    // Dedupe by the rendered reply, not by a live/settling run's comment
    // ownership: that run may also have authored earlier replies and progress.
    // A segment owns every saved native answer it still draws, not just its
    // current final. Saving a later answer must not return an earlier one to
    // the standalone backbone ahead of the segment's already-drawn work.
    for (const [runId, placement] of continuousReplyPlacements) {
      for (const [segmentIndex, replyIds] of placement.bySegment) {
        const segment = runnerSegmentsById.get(runnerSegmentId(runId, segmentIndex));
        if (!segment) continue;
        for (const replyId of replyIds) {
          if (segment.savedResponses?.some(reply => reply.id === replyId)) responseIds.add(replyId);
        }
      }
    }
    const out = assembleThreadItems(
      entriesWithFailures.filter((entry) => !responseIds.has(entry.id) && !turnDrawnCompactionIds.has(entry.id)),
      turnsByAnchor,
      unanchored,
    );

    // A sender retains its local send time through the saved-comment handoff.
    // Session notices can arrive later, backdated before that saved input.
    // Insert only those dividers using canonical time; never re-sort drawn work.
    const sessionMarkers = out.filter((item): item is TaskChatMarkerItem =>
      item.kind === "marker" && item.variant === "session_start" && commentsById.get(item.id)?.authorType === "system");
    if (sessionMarkers.length) {
      const markers = new Set<TaskChatItem>(sessionMarkers);
      const retained = out.filter(item => !markers.has(item));
      for (const marker of sessionMarkers.sort((a, b) => (taskChatAuthoredAt(a) ?? 0) - (taskChatAuthoredAt(b) ?? 0))) {
        const atMs = taskChatAuthoredAt(marker) ?? 0;
        const next = retained.findIndex(item => {
          const comment = commentsById.get(item.id);
          const time = comment?.authorType === "user"
            ? toMs(comment.serverCreatedAt ?? comment.createdAt) : taskChatAuthoredAt(item);
          return time !== undefined && time > atMs;
        });
        retained.splice(next < 0 ? retained.length : next, 0, marker);
      }
      out.splice(0, out.length, ...retained);
    }

    // Request anchors can put B before unanchored A, or before A's later failure receipt.
    // Retry lineage, not completion time, orders the whole attempt before its successor.
    const belongsToRun = (item: TaskChatItem, id: string) => sourceRunByItemId.get(item.id) === id ||
      item.id === failureNoticeIds.get(id) || item.id === `${id}:failure`;
    for (const chain of runChainIdsById.values()) for (let index = 1; index < chain.length; index++) {
      const previous = chain[index - 1]!;
      const following = out.slice(0, out.findLastIndex(item => belongsToRun(item, previous)) + 1)
        .filter(item => belongsToRun(item, chain[index]!));
      if (!following.length) continue;
      const moved = new Set(following);
      const retained = out.filter(item => !moved.has(item));
      const afterPrevious = retained.findLastIndex(item => belongsToRun(item, previous)) + 1;
      out.splice(0, out.length, ...retained.slice(0, afterPrevious), ...following, ...retained.slice(afterPrevious));
    }

    // Keep provenance on saved end-state receipts. The render layer moves the
    // surviving notice only AFTER adjacent-error compaction chooses its owner.
    for (const [runId, noticeId] of failureNoticeIds) {
      const notice = out.find(item => item.id === noticeId);
      if (notice?.kind === "message" && !retryRefusedRunIds.has(runId)) notice.endStateRunId = runId;
    }

    // Put the bounded-log note before the first drawn work owned by that run,
    // not at the top of the page or once per steering segment. Keep it outside
    // folded activity and insert before coalescing so run ownership stays clear.
    const cutLogNoteRunIds = new Set<string>();
    const drawnRunIds = new Set(settledTurns.map(turn => turn.sourceRunId));
    for (let index = 0; index < out.length; index++) {
      const runId = sourceRunByItemId.get(out[index]!.id);
      if (!runId || !drawnRunIds.has(runId) || !cutLogRunIds.has(runId) ||
        !transcriptByRun.get(runId)?.length || cutLogNoteRunIds.has(runId)) continue;
      out.splice(index++, 0, cutLogNote(runId));
      cutLogNoteRunIds.add(runId);
    }

    // PAP-362: two runs replying back-to-back (same agent, nothing but the
    // agent's own bubbles between) fold into ONE "Worked" row below the last
    // reply; a user message or interaction keeps them apart.
    // Round 9: a settled turn directly following its own agent's reply bubble
    // then attaches to that bubble — the "Worked · …" summary renders on the
    // bubble's always-visible timestamp line instead of as a standalone row.
    // PAP-375: the description-as-first-bubble placeholder prepends LAST, after
    // every assembly/merge pass, so nothing can ever sort above it.
    return {
      items: prependIssueBrief(
        attachSettledTurns(
          coalesceSettledTurns(
            coordinatorEnabled
              ? orderTaskCreationItems(out.filter(item => !embeddedHandoffIds.has(item.id)), sourceRunByItemId)
              : out.filter(item => !embeddedHandoffIds.has(item.id)),
            turnMergeMetaById,
          ),
          turnMergeMetaById,
        ),
        hasBrief,
      ),
      settledRunIds,
      settledReplyRunIds,
      emptyStoppedRunIds,
      runnerSegmentsById,
      // Each runner segment mounts its own run's plugin embeds (TaskChatRunnerTurn), so the
      // thread view must not give the same run a second embed owner.
      runnerSegmentRunIdByItemId: new Map(
        [...runnerSegmentsById].flatMap(([itemId, segment]) => segment.runId ? [[itemId, segment.runId] as const] : []),
      ),
      cutLogNoteRunIds,
      stopMarkerCommentIds,
      stopMarkerRunIds,
    };
  }, [
    orderedEntries,
    savedStopMarkerOwners,
    taskHandoffItems,
    nativeTaskCardsByRun,
    coveredAttemptIds,
    endingOwnedElsewhereIds,
    waitForRun,
    failureNoticeIds,
    isUserStop,
    stopPressedAtMs,
    compactNativeRunIds,
    compactReasoningByRun,
    visibleAgentCommentIdsByRun,
    providerRefusalByRun,
    inspectedRunIds,
    inspectHistory,
    props.compactHistory,
    nativeTranscriptErrorsByRun,
    logErrorsByRun,
    hydratedLogRunIds,
    coordinatorEnabled,
    conversationMode,
    companyPrefix,
    conversationWindowStart,
    decisionReceipts.receipts,
    pendingQuestions.questions,
    taskHandoffs.handoffs,
    liveHandoffIds,
    props.interruption,
    props.modelRetryControl?.runId,
    statusRelevance,
    canRetryFailedRun,
    retryRefusedRunIds,
    interactions,
    runs,
    runChainIdsById,
    requestCommentByRun,
    liveRun,
    settlingRun,
    transcriptByRun,
    cutLogRunIds,
    missingOutputRunIds,
    unavailableRunIds,
    terminalHydratedRunIds,
    linkedRunMetaById,
    lastCommentIdByRun,
    comments,
    commentItems,
    projectedComments,
    queuedCommentIds,
    steeringAnchorsByRun,
    steeringAnchorByCommentId,
    steeringSlotsByRun,
    answerClocksByRun,
    runClocksById,
    openingInputsByRun,
    runnerSegmentId,
    ownNoteMs,
    continuousReplyPlacements,
    replyPlacementByCommentId,
    nativeReplyKeysByCommentId,
    messageItemsById,
    replyCommentsByRun,
    commentsById,
    legacyTimelineAnchorsByRun,
    hasBrief,
    planDocument,
    planDocumentSourceRunId,
    planTurnItem,
    agentMap,
    currentUserId,
    userLabelMap,
    returnedCommentIds,
  ]);
  const settledRunIds = useSameEntries(builtSettledRunIds);
  const stopMarkerCommentIds = useSameEntries(builtStopMarkerCommentIds);

  // Hand off once the settled turn or its reply comment is in the thread; a
  // stopped run that yields neither is released by the backstop timeout so the
  // tail never lingers indefinitely.
  const settlingRunSource =
    settlingRun != null ? runs.find((run) => run.id === settlingRun.id) : undefined;
  const settlingIsPaperclipRunner =
    settlingRun != null && isNativePaperclipRunnerRun(settlingRunSource);
  // A stopped turn posts no reply, so its settled turn is already complete.
  const settlingRunStopped = settlingRunSource?.status === "cancelled" || isUserStop(settlingRun?.id ?? "");
  const settlingCanonicalCommentId = requireMatchingFinalText && settlingRun
    ? presentationDecisionCommentId(linkedRunMetaById.get(settlingRun.id)?.resultJson)
    : null;
  const settlingHasComment =
    settlingRun != null &&
    (Boolean(settlingCanonicalCommentId && visibleAgentCommentIdsByRun.get(settlingRun.id)?.includes(settlingCanonicalCommentId)) ||
      comments.some((comment) =>
        settlingIsPaperclipRunner
          ? isRunnerResponseComment({
              comment,
              runId: settlingRun.id,
              runStartedAtMs: tailOwnerStartedAtMs,
              finalText: heldPaperclipRunnerFinalText,
              requireMatchingFinalText,
            })
          : replyRunId(comment) === settlingRun.id && !comment.deletedAt,
      ));
  const settlingHasDurableInteraction =
    settlingRun != null &&
    (interactions ?? []).some(
      (interaction) =>
        interaction.sourceRunId === settlingRun.id &&
        !isSuppressedThreadInteraction(interaction) &&
        !shouldHideInteractionCard(interaction),
    );
  // A turn drawn solely from retained data cannot replace that same source.
  const settledRunRendered =
    settlingRun != null && !retainedSource && !replayEntries &&
    (settlingIsPaperclipRunner
      ? settledRunIds.has(settlingRun.id) &&
        // A saved comment is not proof that the yielded turn can draw its reply.
        // Keep the visible answer and its clock until both are ready to hand over.
        (!paperclipRunnerFinalResponse(
          transcriptToTaskChatItems(transcriptByRun.get(settlingRun.id) ?? [], { runId: settlingRun.id, running: false }),
          { runId: settlingRun.id, allowFallback: false,
            yielded: acceptedSemanticResultDisposition(linkedRunMetaById.get(settlingRun.id)?.resultJson) === "yielded" },
        ) || (settledReplyRunIds.has(settlingRun.id) &&
          linkedRunMetaById.get(settlingRun.id)?.finishedAt != null)) &&
        (settlingHasComment ||
          settlingHasDurableInteraction ||
          settlingRunStopped ||
          // A projected terminal answer can already own the response while
          // the canonical comment request is still in flight. Do not show a
          // second activity tail just because that fetch is slower.
          settledReplyRunIds.has(settlingRun.id))
      : settlingHasComment || settledRunIds.has(settlingRun.id));
  useLayoutEffect(() => {
    if (!settlingRun) return;
    if (settledRunRendered) {
      setLastLive(null);
      return;
    }
    const timer = window.setTimeout(
      () => setLastLive(null),
      SETTLING_TAIL_MAX_MS,
    );
    return () => window.clearTimeout(timer);
  }, [settlingRun, settledRunRendered]);

  // The tail streams the live run, or — through the settle gap — the last run's
  // now-static transcript until its settled form renders (PAP-462 B4).
  const showSettlingTail =
    !liveRun &&
    settlingRun != null &&
    !settledRunRendered &&
    tailHasTranscript;
  const tailRunId = liveRun
    ? liveRun.id
    : showSettlingTail
      ? settlingRun!.id
      : null;
  // Suggestions retain their stock tail; direct creations live inside turns.
  const [threadItems, tailSuggestionItems] = useMemo<[TaskChatItem[], TaskChatItem[]]>(() => {
    if (!tailRunId) return [items, []];
    const body: TaskChatItem[] = [];
    const tail: TaskChatItem[] = [];
    for (const item of items) {
      if (item.kind === "turn" && !runnerSegmentsById.has(item.id) && (runChainIdsById.get(tailRunId) ?? [tailRunId])
        .some((id) => item.id.startsWith(`${id}:turn`) && !(id === liveRun?.id && isNativePaperclipRunnerRun(liveRun) && item.id.startsWith(`${id}:turn:`)))) continue;
      if (item.kind === "task_handoff" && item.handoff.sourceRunId === tailRunId) continue;
      (coordinatorEnabled && taskCreationSourceRunId(item) === tailRunId ? tail : body).push(item);
    }
    return [body, tail];
  }, [items, coordinatorEnabled, tailRunId, runChainIdsById, liveRun, runnerSegmentsById]);
  const tailStreaming = Boolean(liveRun) && !stoppingReply;
  const tailRunSource = tailRunId
    ? runs.find((run) => run.id === tailRunId)
    : undefined;
  const paperclipRunnerTail = isNativePaperclipRunnerRun(tailRunSource);
  const paperclipRunnerTailAwaitingContinuation = Boolean(
    paperclipRunnerTail &&
    (acceptedSemanticResultDisposition(
      tailRunId ? linkedRunMetaById.get(tailRunId)?.resultJson : null,
    ) === "yielded" ||
      (interactions ?? []).some(
        (interaction) =>
          interaction.sourceRunId === tailRunId &&
          interaction.status === "pending",
      )),
  );
  const tailPendingWait = tailRunId ? waitForRun(tailRunId, tailRunSource?.status ?? "",
    linkedRunMetaById.get(tailRunId)?.execution ?? liveRun?.execution) : null;
  const tailContinuationLabel = tailRunId ? runWaitLabel(
    acceptedSemanticResult(linkedRunMetaById.get(tailRunId)?.resultJson),
    linkedRunMetaById.get(tailRunId)?.resultJson,
    (interactions ?? []).filter(item => !isSuppressedThreadInteraction(item)), tailRunId, currentUserId,
  ) : null;
  const tailChainIds = tailRunId ? (runChainIdsById.get(tailRunId) ?? [tailRunId]) : [];
  const tailAllEntries = tailChainIds.filter(id => !coveredAttemptIds.has(id)).flatMap((id) => transcriptByRun.get(id) ?? []);
  const tailActivityUnavailable = Boolean(
    tailRunId && tailAllEntries.length === 0 &&
    nativeTranscriptErrorsByRun.has(tailRunId) &&
    (logTranscriptByRun.get(tailRunId)?.length ?? 0) === 0 &&
    !logsAreInitiallyHydrating,
  );
  const tailHistoryPreview = tailRunId ? compactReasoningByRun.get(tailRunId) : undefined;
  const tailTimelineAnchors = tailRunId
    ? paperclipRunnerTail
      ? (steeringAnchorsByRun.get(tailRunId) ?? [])
      : (legacyTimelineAnchorsByRun.get(tailRunId) ?? [])
    : [];
  const tailSlotSegments = splitTranscriptAtAnchors(tailRunId ? (transcriptByRun.get(tailRunId) ?? []) : [],
    (paperclipRunnerTail ? openingInputsByRun.get(tailRunId ?? "")?.atMs : undefined) ??
      toMs(linkedRunMetaById.get(tailRunId ?? "")?.startedAt ?? tailRunSource?.createdAt), tailTimelineAnchors,
    steeringSlotsByRun.get(tailRunId ?? "")?.map(slot => slot.afterEventSeq));
  // The same parts as the settled turn: split at the run's own notes too (#26942).
  const { segments: tailSegments, slotOf: tailSlotOf, idSuffix: tailIdSuffix } = paperclipRunnerTail
    ? splitRunnerAtOwnNotes(tailSlotSegments, ownNoteMs(tailRunId ?? "", transcriptByRun.get(tailRunId ?? "") ?? []))
    : { segments: tailSlotSegments, slotOf: tailSlotSegments.map((_, index) => index), idSuffix: tailSlotSegments.map(() => "") };
  const tailPartId = (index: number) => `${runnerSegmentId(tailRunId ?? "", tailSlotOf[index] ?? index)}${tailIdSuffix[index] ?? ""}`;
  const tailSegmentIndex = Math.max(0, tailSegments.findLastIndex((segment, index) =>
    segment.entries.some(entry => entry.kind !== "run_terminal") ||
    tailIdSuffix[index] === "" && continuousReplyPlacements.get(tailRunId ?? "")?.bySegment.has(tailSlotOf[index]!)));
  const tailSegment = tailSegments[tailSegmentIndex]!;
  const tailSegmentSettled = (paperclipRunnerTail && threadItems.some(item =>
    item.kind === "turn" && item.id === tailPartId(tailSegmentIndex))) ||
    emptyStoppedRunIds.has(tailRunId ?? "");
  const tailEntries = paperclipRunnerTail ? tailSegment.entries : (tailRunId ? (transcriptByRun.get(tailRunId) ?? []) : []);
  const tailContinued = paperclipRunnerTail && tailSegmentIndex > 0 &&
    tailIdSuffix[tailSegmentIndex - 1] === "" &&
    !messageItemsById.has(runnerSegmentsById.get(tailPartId(tailSegmentIndex - 1))?.finalResponse?.id ?? "") &&
    !tailSegments[tailSegmentIndex - 1]?.entries.some(entry => entry.kind === "assistant" && entry.channel === "final" && !entry.delta);
  const tailSegmentKey = paperclipRunnerTail ? tailPartId(tailSegmentIndex) : tailRunId;
  // A reply that has ended (its terminal event is in) is finishing, not stoppable.
  // The interruption projection can still say "working" for a run whose end the page
  // already has (its status event or its terminal entry); that run is not starting again.
  const observedRunId = props.interruption?.observedRunId ?? "";
  // After a reload the live status event is gone; the polled run status still says it ended.
  const observedRunEnded = terminalStatuses.has(observedRunId) ||
    isTerminalRunStatus(linkedRunMetaById.get(observedRunId)?.status ?? "") ||
    (transcriptByRun.get(observedRunId) ?? []).some((entry) => entry.kind === "run_terminal");
  // The run list the page polls carries the freshest execution projection;
  // the live-run record can hold its first value for the whole run.
  const projectedExecution = (liveRun ? linkedRunMetaById.get(liveRun.id)?.execution : undefined) ?? liveRun?.execution ?? null;
  const liveExecution = liveRun?.status === "running" && (projectedExecution?.phase === "queued" ||
    (projectedExecution?.phase === "retry_scheduled" && projectedExecution.cause !== "resume_preparation_failed")) ? null : projectedExecution;
  const tailEnded = tailEntries.some((entry) => entry.kind === "run_terminal") || liveExecution?.phase === "finishing";
  // A slot reserved at send time for one of this run's own opening inputs is not a steer.
  // Fork: nor does a message that is only sent show that the turn began. The agent must have read it, in the turn that is on.
  const liveRunEvents = liveRun ? nativeEventsByRun?.get(liveRun.id) : undefined;
  const turn = useMemo(() => nativeTurn(liveRunEvents ?? [], liveExecution?.attemptStart), [liveRunEvents, liveExecution?.attemptStart]);
  const turnStart = liveExecution?.turnStart;
  const liveRunSeq = liveRunEvents?.at(-1)?.seq ?? 0;
  // The run list can hear of the start before the events do. A claim that names only its time can't be compared with it.
  const turnBegan = turn.began || Boolean(turnStart?.began && turnStart.seq > liveRunSeq && turnStart.seq > turn.overSeq &&
    (!liveExecution?.attemptStart || liveExecution.attemptStart.seq !== undefined));
  const fromTurnOver = (entry: TranscriptEntry) => "eventSeq" in entry && entry.eventSeq !== undefined
    ? entry.eventSeq <= turn.overSeq : toMs(entry.ts) <= turn.overAtMs;
  const liveActivityLabel = (runId: string) => runId === liveRun?.id ? turn.activityLabel : nativeActivityLabelByRun?.get(runId);
  const tailBeforeTurn = !!liveRun && !turnBegan && (!paperclipRunnerTail || !steeringSlotsByRun.get(tailRunId ?? "")?.some(slot =>
    Number.isFinite(slot.readMs) && slot.readMs > turn.overAtMs && !openingInputsByRun.get(tailRunId ?? "")?.questionIds.has(slot.id))) && !tailEnded && !isTerminalRunStatus(liveRun.status) &&
    (!liveExecution || ["working", "reconnecting"].includes(liveExecution.phase) || (liveExecution.phase === "queued" && !liveExecution.cause)) &&
    !tailEntries.some(entry => (["assistant", "thinking", "tool_call", "tool_result", "result"].includes(entry.kind) ||
      (!turn.known && entry.kind === "system" && entry.text === "Turn started")) && !fromTurnOver(entry));
  const tailResuming = Boolean(liveExecution?.predecessorRunId ||
    tailEntries.some(entry => entry.kind === "system" && entry.text.startsWith("Paperclip session resumed")));
  const tailResumeWaiting = useWaitingToStart(tailBeforeTurn && tailResuming, liveRun ? ((liveRun.startedAt ? toMs(liveRun.startedAt) : null) ?? toMs(liveRun.createdAt)) : null);
  const tailPreparationLabel = tailBeforeTurn
    ? tailResumeWaiting ? tailEntries.some(entry => entry.kind === "system" && entry.text.startsWith("Paperclip session resumed")) ? "Resuming your conversation…" : "Preparing your reply…" : "Starting…" : undefined;
  // The log can own the transcript without owning this wait. A newer live receipt beats a stale run list.
  const saveWords = RUN_STARTUP_STAGE_LABELS.saving_last_turn;
  const startIsNewest = Boolean(turnStart && turnStart.seq >= liveRunSeq);
  // Fork: a newest receipt that isn't the wait only ends the wait's words. Whether the agent works is for the turn to say.
  const turnProgress = !liveRun ? undefined : startIsNewest && turnStart?.saving ? saveWords
    : turn.activityLabel !== saveWords ? undefined : !startIsNewest ? saveWords : turnBegan ? "Working" : "Starting…";
  // A receipt beats the startup grace, but never a terminal state or a named hold.
  const tailProgressLabel = liveRun?.id === tailRunId && !tailEnded && !isTerminalRunStatus(liveRun?.status ?? "") &&
    (!liveExecution || (["working", "reconnecting", "queued"].includes(liveExecution.phase) && !liveExecution.cause))
    ? turnProgress ?? (selectedNativeRunIds.has(tailRunId ?? "") && !nativeTranscriptErrorsByRun.has(tailRunId ?? "") ? liveActivityLabel(tailRunId ?? "") : undefined) ?? (tailBeforeTurn ? liveRun?.status === "queued" ? "Queued" : "Preparing run…" : undefined)
    : undefined;
  const tailExecution = tailResuming && !tailBeforeTurn && liveExecution?.phase === "reconnecting"
    ? null : liveExecution;
  const tailPlanItem =
    tailRunId === planDocumentSourceRunId ? planTurnItem : null;
  // A fresh array is produced on every render. Track every presentation field
  // that can change without changing the entry count or text length so channel,
  // lifecycle, result status, and usage-only updates invalidate the projection.
  const tailEntryContentKey = tailAllEntries.reduce((key, entry) => {
    const textIdentity = "text" in entry ? entry.text : "";
    const contentIdentity = "content" in entry ? entry.content : "";
    const channelIdentity = "channel" in entry ? (entry.channel ?? "") : "";
    const lifecycleIdentity =
      "lifecycle" in entry ? (entry.lifecycle ?? "") : "";
    const statusIdentity =
      "isError" in entry ? (entry.isError ? "error" : "ok") : "";
    const usageIdentity =
      entry.kind === "result"
        ? `${entry.subtype}:${entry.inputTokens}:${entry.outputTokens}:${entry.cachedTokens}:${entry.costUsd}`
        : "";
    const requestIdentity = entry.kind === "runtime_request" ? JSON.stringify(entry) : "";
    return `${key}|${entry.kind}:${channelIdentity}:${lifecycleIdentity}:${statusIdentity}:${usageIdentity}:${textIdentity}:${contentIdentity}:${requestIdentity}`;
  }, String(tailAllEntries.length));
  const tailContentKey = tailEntryContentKey;
  const blockerContentKey = blockerLinks
    ? `${blockerLinks.directBlocker.id}:${blockerLinks.ultimateBlocker?.id ?? ""}`
    : liveWorkLinks
      ? `live:${liveWorkLinks.steps.map((step) => `${step.blocker.id}:${step.status}`).join(",")}:${liveWorkLinks.nowRunning.map((blocker) => blocker.id).join(",")}`
      : "";
  const tailPlanContentKey = tailPlanItem
    ? `${tailPlanItem.id}:${tailPlanItem.document.body.length}`
    : "";
  const threadContentKey = `${taskChatContentKey(items)}:${tailContentKey}:${tailPlanContentKey}:${blockerContentKey}`;
  const repeatBlockersAtBottom =
    !streamlinedUiEnabled || shouldRepeatTaskChatBlockers(items);
  const bottomBlockerLinks = repeatBlockersAtBottom ? (
    liveWorkLinks ? (
      <TaskChatLiveWorkLinks liveWork={liveWorkLinks} placement="bottom" companyId={companyId} />
    ) : blockerLinks ? (
      <TaskChatBlockerLinks
        directBlocker={blockerLinks.directBlocker}
        ultimateBlocker={blockerLinks.ultimateBlocker}
        placement="bottom"
      />
    ) : null
  ) : null;

  // Status-pill inputs for the tail (PAP-461, A1): the run's start, its finish
  // (once terminal), and the "called N tools" summary. Memoized on the
  // transcript content key so the O(n) tool count is not re-walked every render
  // while the pill's own second-tick keeps the elapsed readout moving. Through
  // the settle gap the run reads terminal, so the pill lands on its "Worked"
  // state instead of flipping back to a spinner.
  const settlingFinishedAt = settlingRun
    ? linkedRunMetaById.get(settlingRun.id)?.finishedAt
    : undefined;
  const tailRunStatus = terminalStatuses.get(tailRunId ?? "") ?? (stoppingReply ? "stopping" : liveRun
    ? liveRun.status
    : isTerminalIssueStatus(issueStatus) ? (issueStatus === "cancelled" ? "cancelled" : "succeeded")
    : (observedRuns.find((run) => run.id === settlingRun?.id)?.status ?? "succeeded"));
  // Answer clocks are per steering slot; a part after one of the run's own notes reads its slot's clock.
  const tailClock = tailRunId ? answerClocksByRun.get(tailRunId)?.[tailSlotOf[tailSegmentIndex] ?? tailSegmentIndex] : undefined;
  const tailStartedAtMs = tailClock?.startedAtMs ?? null;
  const tailRunFinishedAtMs = liveRun
    ? liveRun.finishedAt
      ? toMs(liveRun.finishedAt)
      : null
    : settlingFinishedAt
      ? toMs(settlingFinishedAt)
      : null;
  const tailToolSummary = useMemo(
    () => (tailRunId ? toolCountSummaryFromEntries(tailEntries) : null),
    // tailEntries is a fresh array each render; tailContentKey tracks its content.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [tailRunId, tailContentKey],
  );

  // The tail's clean rows (PAP-463 C1): the streaming transcript parsed through
  // the SAME transcriptToTaskChatItems converter the settled turns use, which
  // drops the debug plumbing (init/stdout/stderr/system) so RunTranscriptView's
  // noise can never reach the thread. Memoized on the content key (tailEntries
  // is a fresh array each render) so the O(n) parse is not re-walked while the
  // pill's own second-tick keeps the elapsed readout moving. `running` follows
  // tailStreaming: true while live, false through the settle gap — so the tail
  // renders identically either side of the run finishing.
  const {
    pending: runnerSubmissionPending,
    preparing: runnerPreparing,
    attemptId: submissionAttemptId,
    agentId: submissionAgentId,
    startedAtMs: submissionStartedAtMs,
    begin: beginSubmission,
    reject: rejectSubmission,
    cancel: cancelSubmission,
    blocked: startupBlocked,
  } = useRunnerSubmission({
    issueId: issueId ?? null,
    agentId: issueAssigneeAgentId,
    agent: agentMap?.get(issueAssigneeAgentId ?? ""),
    blocked: Boolean(composerPause),
    comments,
    issueStatus,
    runId: liveRun?.id ?? null,
    linkedRuns,
    interruption: props.interruption,
    discardedQueuedRequestIds: props.discardedQueuedRequestIds,
    onRefresh: props.onRefreshLatestComments,
  });
  const visibleTailOwner = tailRunId ? tailOwner : null;
  const tailAgentName =
    visibleTailOwner?.agentName ?? linkedRunMetaById.get(tailRunId ?? "")?.agentName;
  const runAgentId = visibleTailOwner?.agentId ?? linkedRunMetaById.get(tailRunId ?? "")?.agentId;
  const tailAgentId = runAgentId ?? submissionAgentId ?? issueAssigneeAgentId;
  const tailAgent = tailAgentId ? agentMap?.get(tailAgentId) : undefined;
  const visibleTailAgentName = tailAgentName ?? tailAgent?.name ?? null;
  const visibleTailAgentIcon = tailAgent?.icon ?? null;
  const streamedTailItems = useMemo(
    () => {
      if (!tailRunId) return [];
      const runtimeRequests = runtimeRequestSegmentContext(tailEntries, {
        runId: tailRunId, agentName: tailAgentName, running: tailStreaming,
      });
      const parsed = reconcileSegmentRuntimeRequests(transcriptToTaskChatItems(tailEntries, {
        runId: tailRunId,
        agentName: tailAgentName,
        running: tailStreaming,
      }), tailEntries, runtimeRequests, tailStreaming);
      const history = tailChainIds.slice(0, -1).filter(id => !coveredAttemptIds.has(id) && !runnerSegmentsById.has(`${id}:turn:0`)).flatMap((id) => paperclipRunnerTimelineItems(
        transcriptToTaskChatItems(transcriptByRun.get(id) ?? [], { runId: id, running: false })
          .map((item) => item.kind === "message" ? { ...item, channel: "progress" as const, interstitial: true } : item),
      ));
      const tailCardSource = runnerSegmentsById.has(tailSegmentKey ?? "") ? tailSegments.flatMap((_, index) =>
        runnerSegmentsById.get(tailPartId(index))?.items ?? []) : threadItems;
      const cardSegments = embedTaskHandoffsAtCreateBoundaries(
        tailSegments.map((segment, index) => index === tailSegmentIndex || !paperclipRunnerTail
          ? parsed : transcriptToTaskChatItems(segment.entries, { runId: tailRunId, running: false })),
        [...(paperclipRunnerTail ? tailCardSource.flatMap(item => item.kind === "task_created" && item.originRunId === tailRunId ? [item] : []) : []),
          ...taskHandoffItems.filter(item => item.handoff.sourceRunId === tailRunId)],
        creationHistory.current.anchors,
      );
      const withCards = cardSegments[paperclipRunnerTail ? tailSegmentIndex : 0] ?? parsed;
      return [...history, ...(tailPlanItem
        ? embedPlanDocumentAtWriteBoundary(withCards, tailPlanItem)
        : withCards)];
    },
    // tailEntries is a fresh array each render; tailContentKey tracks its content.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [
      tailRunId,
      tailSegmentKey,
      tailContentKey,
      coveredAttemptIds,
      runnerSegmentsById,
      tailStreaming,
      tailAgentName,
      tailPlanContentKey,
      taskHandoffItems,
      threadItems,
    ],
  );
  // A saved Stop reply can be drawn before the run's terminal receipt.
  const stoppingResponse = stoppingReply ? threadItems.findLast((item): item is TaskChatMessageItem =>
    item.kind === "message" && item.author === "agent" && item.sourceRunId === tailRunId &&
    toMs(item.createdAtIso) >= tailSegment.startMs && toMs(item.createdAtIso) < tailSegment.endMs) : undefined;
  const tailItems = withoutProseBeforeCard(omitProgressRepeatedByResponseAcrossSegments([streamedTailItems],
    stoppingResponse && !stopMarkerCommentIds.has(stoppingResponse.id) ? stoppingResponse.text : undefined), tailRunId)[0] ?? streamedTailItems;
  // Final-response presentation and its header/tail settle in the same render.
  const tailFinalResponse = paperclipRunnerTail ? paperclipRunnerFinalResponse(tailItems, {
    runId: tailRunId ?? undefined,
    allowFallback: Boolean(paperclipRunnerAcceptedResponseWake(tailItems, tailRunId ?? undefined)) ||
      (!paperclipRunnerTailAwaitingContinuation && isTerminalRunStatus(tailRunStatus) &&
        (terminalHydratedRunIds.has(tailRunId ?? "") || tailEntries.some((entry) => entry.kind === "run_terminal"))),
    yielded: paperclipRunnerTailAwaitingContinuation,
    waitSummary: acceptedSemanticResultSummary(tailRunId ? linkedRunMetaById.get(tailRunId)?.resultJson : null),
  }) : undefined;
  // A final channel names the answer, not its end: a final item still streaming
  // (Codex labels it final from its first delta) is not a finished reply yet.
  const tailFinalEntry = tailFinalResponse?.transcriptIndex == null
    ? undefined : tailEntries[tailFinalResponse.transcriptIndex];
  const tailFinalStreaming = tailFinalEntry?.kind === "assistant" && tailFinalEntry.delta === true;
  // The visible transcript answer uses its own saved comment's read cutoff, even while the run stays open.
  const tailReplyKey = tailFinalEntry?.kind === "assistant" && !tailFinalStreaming && tailFinalEntry.itemId
    ? `native-final:${tailRunId}:${tailFinalEntry.itemId}` : null;
  const tailReadReceipt = useMemo(() => {
    if (!tailReplyKey) return undefined;
    const reply = projectedComments.find(comment => !comment.deletedAt && comment.authorType === "agent" &&
      comment.presentation?.kind !== "system_notice" && replyRunId(comment) === tailRunId &&
      (comment.clientRequestId === tailReplyKey || comment.clientRequestId?.startsWith(`${tailReplyKey}:`)) &&
      normalizedMessageText(comment.body) === normalizedMessageText(tailFinalResponse?.text ?? ""));
    return commentItems.find((item): item is TaskChatMessageItem => item.kind === "message" && item.id === reply?.id);
  }, [tailReplyKey, tailRunId, tailFinalResponse?.text, projectedComments, commentItems]);
  // The settled turn's rule for the live and settling tail: a final that no saved comment of the run
  // carries stays as prose once the run ends.
  const tailUnsavedNativeFinalIds = useMemo(() => {
    if (!tailRunId || !paperclipRunnerTail) return undefined;
    const finals = runFinalOccurrences(tailItems, tailEntries);
    const { commentByFinal, unknownCarrier } = matchRunAnswers(finals, runSavedComments(tailRunId, answerCommentsByRun.get(tailRunId) ?? [],
      linkedRunMetaById.get(tailRunId)?.resultJson, nativeReplyKeysByCommentId), companyPrefix);
    return unknownCarrier ? [] : finals.flatMap(final => commentByFinal.has(final.key) ? [] : [final.key]);
  }, [tailRunId, paperclipRunnerTail, tailItems, tailEntries, answerCommentsByRun, linkedRunMetaById, nativeReplyKeysByCommentId, companyPrefix]);
  // Match the runner turn's replay latch, including its yielded-wait reset.
  const tailFinalRef = useRef<{ runId: string | null; item?: TaskChatMessageItem; isStopMarker?: boolean }>({ runId: null });
  if (tailFinalRef.current.runId !== tailSegmentKey || (
    !paperclipRunnerAcceptedResponseWake(tailItems, tailRunId ?? undefined) &&
    (paperclipRunnerTailAwaitingContinuation || tailItems.some((item) =>
      item.kind === "protocol" && item.surface === "run_result" && item.disposition === "yielded"))
  )) tailFinalRef.current = { runId: tailSegmentKey };
  if (tailFinalResponse && !tailFinalStreaming) tailFinalRef.current = {
    runId: tailSegmentKey, item: tailFinalResponse,
    isStopMarker: Boolean(nativeStopMarker(tailFinalEntry, transcriptByRun.get(tailRunId ?? "") ?? [])),
  };
  const tailIsStopMarker = !tailFinalStreaming && tailFinalRef.current.isStopMarker === true && isUserStop(tailRunId ?? "");
  const tailHasFinalResponse = Boolean(tailFinalRef.current.item) && !tailFinalStreaming;
  const tailTerminal = tailEntries.findLast((entry) => entry.kind === "run_terminal");
  const tailEndStatus = isTerminalRunStatus(tailRunStatus) ? tailRunStatus :
    tailTerminal?.runState ?? (tailHasFinalResponse ? "succeeded" : tailRunStatus);
  const tailStatus = tailEndStatus === "succeeded" && isUserStop(tailRunId ?? "") ? "cancelled" : tailEndStatus;
  const tailCompletedAnswer = tailEntries.findLast(entry => entry.kind === "assistant" && entry.channel === "final" && !entry.delta);
  // A stopped reply's clock ends at the press: the run's own end comes seconds later.
  const tailStoppedAtMs = isUserStop(tailRunId ?? "") ? stopPressedAtMs(tailRunId ?? "") : NaN;
  const tailFinishedAtMs = Number.isFinite(tailStoppedAtMs) && isTerminalRunStatus(tailStatus) ? tailStoppedAtMs : tailStatus === "succeeded"
    ? !tailHasFinalResponse
      ? !tailFinalResponse && !tailFinalRef.current.item && isTerminalRunStatus(tailRunStatus) ? tailRunFinishedAtMs : null
      : tailCompletedAnswer ? toMs(tailCompletedAnswer.completedAt ?? tailCompletedAnswer.ts)
      : savedReplyEndMs(tailRunId ?? "", tailRunStatus, projectedComments.find(comment =>
        comment.id === (tailReadReceipt?.id ?? tailFinalRef.current.item?.id))) ?? null
    : tailRunFinishedAtMs ?? (tailTerminal ? toMs(tailTerminal.ts) : null);
  const latestUserComment = useMemo(() => comments
    .filter(comment => !comment.deletedAt && comment.authorUserId && !comment.authorAgentId && !comment.createdByRunId)
    .reduce<(typeof comments)[number] | null>((latest, comment) =>
      !latest || toMs(comment.createdAt) >= toMs(latest.createdAt) ? comment : latest, null), [comments]);
  // Only the live reply's activity line skips the waiting answer. Other readers still need the latest user comment.
  const statusUserComment = useMemo(() => waitingAnswerCommentIds.size === 0 ? latestUserComment : comments
    .filter(comment => !comment.deletedAt && comment.authorUserId && !comment.authorAgentId && !comment.createdByRunId &&
      !waitingAnswerCommentIds.has(comment.id))
    .reduce<(typeof comments)[number] | null>((latest, comment) =>
      !latest || toMs(comment.createdAt) >= toMs(latest.createdAt) ? comment : latest, null), [comments, latestUserComment, waitingAnswerCommentIds]);
  // Submission may settle as soon as the comment is saved, while the preceding
  // run is still closing. Keep the send's identity independently of that run.
  const [statusSend, setStatusSend] = useState<{
    scope: typeof historyKey; clientRequestId: string; atMs: number; agentId: string | null;
    runIds: Set<string>;
    deferredRunId?: string;
  } | null>(null);
  // Status is readable even when this viewer cannot Stop. Execution authority
  // and the existing Stop/Send controls remain unchanged; an ended attempt or
  // an answered turn must never light the working line.
  // The session dock owns live feedback. An exact saved Stop marker retires
  // only its own run's stale line, without changing execution or tail routing.
  const waitingAfterStop = latestUserComment && latestUserComment.authorUserId === currentUserId &&
    !latestUserComment.consumedByRunId && !latestUserComment.steeredIntoRunId &&
    queuedMessageQueue?.afterStopCommentIds?.has(latestUserComment.id) &&
    (!liveRun || queuedMessageQueue.targetRunId === liveRun.id);
  const statusLineRun = liveRun && !waitingAfterStop && !stopMarkerRunIds.has(liveRun.id) && !tailEnded &&
    !failureNoticeIds.has(liveRun.id) &&
    ["queued", "running"].includes(terminalStatuses.get(liveRun.id) ?? linkedRunMetaById.get(liveRun.id)?.status ?? liveRun.status)
    ? liveRun : null;
  // Use placement's actual heard record, without creating a segment or treating
  // send time as a receipt. While that receipt is missing, newly authored output
  // can still describe live work; an earlier answer cannot own this send's line.
  // A remote run can arrive before its opening comment. An older send is not
  // a follow-up unless it explicitly belongs to this run.
  const statusLineFollowup = statusLineRun && statusUserComment &&
    !openingInputsByRun.get(statusLineRun.id)?.questionIds.has(statusUserComment.id) &&
    (statusUserComment.consumedByRunId === statusLineRun.id ||
      statusUserComment.steeredIntoRunId === statusLineRun.id ||
      toMs(statusUserComment.createdAt) >= toMs(statusLineRun.createdAt))
    ? statusUserComment : null;
  // Working time belongs to the run. When stopping its current reply, use
  // the same turn's start as the stopped footer, not a previous send's clock.
  const stoppingTurnClock = stoppingReply && statusLineRun?.id === tailRunId && tailClock?.startedAtMs != null
    ? tailClock : undefined;
  // Status may use a legacy ACK as delivery, but never as a placement read.
  // Input-aware streams must identify this question's own session input.
  const statusLineTranscript = statusLineRun ? transcriptByRun.get(statusLineRun.id) ?? [] : [];
  const statusLineDeferred = statusLineFollowup && (
    statusLineFollowup.queueState === "queued" || queuedMessageQueue?.entries.some(entry =>
      entry.comment.id === statusLineFollowup.id));
  // Legacy streams without delivery events retain their output-based clock,
  // but an explicitly deferred input cannot borrow the predecessor's output.
  const statusLineLegacyOutput = statusLineFollowup && !statusLineDeferred &&
    !statusLineTranscript.some(entry => entry.steeringEvent?.kind === "input" || entry.steeringEvent?.kind === "ack")
    ? statusLineTranscript.find(entry => ["assistant", "thinking", "tool_call", "tool_result"].includes(entry.kind) &&
      toMs("firstSeenAt" in entry ? entry.firstSeenAt ?? entry.ts : entry.ts) >= toMs(statusLineFollowup.createdAt))
    : undefined;
  const statusLineRead = statusLineFollowup
    ? deliveryPointsByRun.get(statusLineRun!.id)?.byQuestion.get(statusLineFollowup.id) : undefined;
  const statusLineHeard = statusLineFollowup
    ? statusLineRead ??
      (!deliveryPointsByRun.get(statusLineRun!.id)?.hasInputs
        ? (() => {
          const ack = statusLineTranscript.find(entry => entry.steeringEvent?.kind === "ack" &&
            entry.steeringEvent.commentId === statusLineFollowup.id);
          return ack ? { atMs: toMs(ack.ts), afterEventSeq: ack.eventSeq } : undefined;
        })() : undefined) ?? (statusLineLegacyOutput ? {
          atMs: toMs("firstSeenAt" in statusLineLegacyOutput ? statusLineLegacyOutput.firstSeenAt ?? statusLineLegacyOutput.ts : statusLineLegacyOutput.ts),
        } : undefined)
    : undefined;
  const statusLineInputAt = runnerSubmissionPending ? submissionStartedAtMs
    : statusLineFollowup ? statusLineHeard?.atMs ?? toMs(statusLineFollowup.createdAt)
    : null;
  const statusLineEntries = useMemo(() => statusLineRun
    ? (transcriptByRun.get(statusLineRun.id) ?? []).filter(entry => statusLineInputAt == null ||
      toMs("firstSeenAt" in entry ? entry.firstSeenAt ?? entry.ts : entry.ts) >= statusLineInputAt)
    : [], [statusLineRun, transcriptByRun, statusLineInputAt]);
  const statusLineItems = useMemo(() => statusLineRun
    ? transcriptToTaskChatItems(statusLineEntries, { runId: statusLineRun.id, running: true })
    : [], [statusLineRun, statusLineEntries]);
  // This is status ownership, not a heard receipt or a placement boundary.
  // An open run can answer several sends without emitting any turn events.
  // Its previous segment's final must not hide a later send or light up again
  // after that send's own answer has finished.
  const statusLineKey = `${statusLineRun?.id}:${runnerSubmissionPending
    ? `send:${submissionStartedAtMs}` : statusLineFollowup?.id ?? "opening"}`;
  const statusLineFinalRef = useRef<string | null>(null);
  const statusLineAnswerEnded = statusLineEntries.some(entry =>
    entry.kind === "assistant" && entry.channel === "final" && !entry.delta &&
    (statusLineFollowup || runnerSubmissionPending ? statusLineHeard != null &&
      toMs(entry.firstSeenAt ?? entry.ts) >= statusLineHeard.atMs : true)) ||
    (!runnerSubmissionPending && latestUserComment != null && comments.some(comment => {
      if (comment.deletedAt || comment.authorType !== "agent" || comment.presentation?.kind === "system_notice") return false;
      const key = nativeReplyKeysByCommentId.get(comment.id);
      return key != null && key.runId === statusLineRun?.id && key.questionIds.includes(latestUserComment.id);
    }));
  if (statusLineAnswerEnded) statusLineFinalRef.current = statusLineKey;
  const statusLineFinished = statusLineFollowup || runnerSubmissionPending
    ? statusLineFinalRef.current === statusLineKey
    : tailHasFinalResponse || statusLineFinalRef.current === statusLineKey;
  // Fork: an answer ends the line, unless the agent goes on in the same reply. Then it comes back, with the words of the new step.
  const statusLineGoesOn = useMemo(() => conversationMode && statusLineRun?.status === "running" && statusLineFinished
    ? workAfterAnswer(transcriptByRun.get(statusLineRun.id) ?? [], statusLineRun.id) : null,
  [conversationMode, statusLineRun, statusLineFinished, transcriptByRun]);
  const statusLineFreshTurn = Boolean(statusLineDeferred && !statusLineHeard) ||
    (!statusLineRead && (statusLineFollowup || runnerSubmissionPending) && statusLineItems.length === 0);
  const statusSocketConnected = useHasCompanyLiveConnection(companyId);
  const openedStatusSocket = useRef<string | null>(null);
  if (statusSocketConnected) openedStatusSocket.current = companyId ?? null;
  else if (openedStatusSocket.current !== companyId) openedStatusSocket.current = null;
  const statusLineReconnecting = Boolean(companyId && openedStatusSocket.current === companyId && !statusSocketConnected);
  const deliveryAgent = agentMap?.get(liveRun?.agentId ?? issueAssigneeAgentId ?? "");
  const assigneeChatDelivery = agentChatDeliveryDefault(deliveryAgent);
  const assigneeNeedsExplicitSteer = agentChatDeliveryNeedsExplicitSteer(deliveryAgent);
  // A plain Send the server steers into the live native reply reads "Sending into this reply" in the tray, under the
  // message and on the status line, until the reply takes it in ("Sent into this reply"). "Queued" stays where
  // steering is unsupported, the queue waits (a first-reply hold) or the message is held for a next run.
  // The server's own word on steering wins over the page's optimistic queue, which assumes it may become available.
  const queueJoinsLiveReply = Boolean(conversationMode && !queuedMessageAutoSteerDelayMs && liveRun?.status === "running" &&
    queuedMessageQueue?.targetRunId === liveRun.id && props.chatSteeringDisposition !== "unsupported");
  const queueAgentStarting = Boolean(tailBeforeTurn && queuedMessageQueue?.targetRunId === tailRunId);
  const steersIntoLiveReply = useCallback((commentId: string) => {
    if (!queuedMessageQueue || stopPending || stoppingReply || queueAgentStarting) return false;
    const entry = queuedMessageQueue.entries.find(({ comment }) => comment.id === commentId);
    return Boolean(entry && queuedMessageSteersIntoLiveReply({ queue: queuedMessageQueue, entry, joinsLiveReply: queueJoinsLiveReply }));
  }, [queuedMessageQueue, stopPending, stoppingReply, queueAgentStarting, queueJoinsLiveReply]);
  // A file or a Queue choice in the tray doesn't hold a later text. During startup
  // the server can predict that text's delivery before the session accepts steering.
  const textCanJoin = props.chatSteeringDisposition === "available" ||
    (props.chatSteeringDisposition === "temporarily_unavailable" && (queuedCommentIds.size === 0 || props.chatSendWouldSteer === true));
  const plainSendSteersIntoLiveReply = Boolean(conversationMode && onInterruptQueued && liveRun?.status === "running" &&
    !tailEnded && !stopPending && !stoppingReply && !queueAgentStarting && !queuedMessageAutoSteerDelayMs &&
    nativeRuns.some(run => run.id === liveRun.id) && textCanJoin);
  // A message the queue is known to hold is not going into this reply: a hold on a whole queue (executionWait), or the
  // message's own hold, in either collection (saved entries or entries still posting). It keeps the neutral words,
  // "Sending…" while it posts and "Queued" once held.
  const knownHeldMessage = useCallback((item: TaskChatMessageItem) => {
    const collections = [queuedMessageQueue, queuedMessageQueue?.pendingQueue].filter((queue): queue is IssueQueuedCommentQueue => Boolean(queue));
    if (collections.some(queue => queue.executionWait)) return true;
    const comment = commentsById.get(item.id);
    if (comment?.queueReason === "hold") return true;
    const requestId = comment?.clientRequestId;
    return collections.some(queue => queue.entries.some(entry => entry.automaticHold &&
      (entry.comment.id === item.id || (requestId != null && entry.comment.clientRequestId === requestId))));
  }, [queuedMessageQueue, commentsById]);
  // The words follow the delivery the send asked for: a Queue or Interrupt pick keeps its usual words.
  const queuedLabelFor = useCallback((item: TaskChatMessageItem) => {
    // Fork: saved, this message is an ordinary one in the log; until then it is only being sent.
    if (item.optimistic === "queued" && waitingInLogCommentIds.has(item.id)) return "Sending…";
    const requested = commentsById.get(item.id)?.chatDeliveryPreview;
    if (requested === "queue" || requested === "interrupt" || knownHeldMessage(item)) return undefined;
    return steersIntoLiveReply(item.id) || (item.optimistic === "pending" && plainSendSteersIntoLiveReply)
      ? "Sending into this reply" : undefined;
  }, [commentsById, knownHeldMessage, steersIntoLiveReply, plainSendSteersIntoLiveReply, waitingInLogCommentIds]);
  // Before the agent's turn starts, the line names the run's startup step (run-startup-stage.ts), the words the run's
  // tail shows where no line owns the status. A computer the startup receipt says was reused is never named as starting.
  // Any receipt past the startup ones (the turn started, or later work) ends the startup words.
  const statusLineNativeLabel = statusLineRun ? liveActivityLabel(statusLineRun.id) : undefined;
  const statusLineSteering = Boolean(statusLineRun && statusLineFreshTurn && statusLineRun.status === "running" &&
    statusLineInputAt != null && statusLineInputAt > toMs(statusLineRun.createdAt));
  const statusLineBeforeTurn = Boolean(statusLineRun && statusLineRun.id === tailRunId && tailBeforeTurn && !statusLineSteering &&
    (statusLineNativeLabel === undefined || NATIVE_PRE_TURN_ACTIVITY_LABELS.has(statusLineNativeLabel)));
  // A queued run names no stage, as the tail does (runnerStartupLabel): the server reports one only for a claimed run.
  const statusLineStage = statusLineBeforeTurn && statusLineRun?.status === "running" && "startupStage" in statusLineRun
    ? statusLineRun.startupStage ?? null : null;
  // The computer is named as starting only while no receipt says it was reused. A run this page reads in compact
  // form (it was already under way when the page opened) has no receipt unless one arrived live, so it names no
  // computer starting then unless a receipt said fresh. A held 'Waking up' never outlives the news of a reuse.
  const statusLineEnvironment = statusLineRun ? nativeEnvironmentStartupByRun?.get(statusLineRun.id) : undefined;
  const statusLineNamesComputerStart = statusLineEnvironment !== "reused" &&
    (!statusLineRun || !compactNativeRunIds.has(statusLineRun.id) || statusLineEnvironment === "fresh");
  const statusLineStageWords = statusLineStage === "starting_environment" && !statusLineNamesComputerStart
    ? null : runStartupStageLabel(statusLineStage, Boolean(statusLineRun && "startupSessionResumed" in statusLineRun && statusLineRun.startupSessionResumed === true));
  const statusLineHeldWords = useHeldLabel(statusLineStageWords);
  // A held 'Waking up' the reuse made untrue gives way to the line's usual words, not to the next step at once: that
  // step still waits its show delay.
  const statusLineStartupWords = statusLineHeldWords === RUN_STARTUP_STAGE_LABELS.starting_environment && !statusLineNamesComputerStart
    ? null : statusLineHeldWords;
  // The queued strip shows its own messages' delivery (each row's words and its Steer). While the message this line
  // follows is still one of those rows, the line says what the reply is doing, with the reply's clock, rather than
  // repeat the row: the line is the conversation's live state; the strip and the composer are where messages wait.
  const statusLineRepeatsQueuedRow = statusLineFreshTurn && Boolean(statusLineFollowup && showComposer && !composerPause &&
    (queuedCommentIds.has(statusLineFollowup.id) || waitingInLogCommentIds.has(statusLineFollowup.id)));
  const statusLineReplyItems = useMemo(() => statusLineRepeatsQueuedRow && statusLineRun
    ? transcriptToTaskChatItems(transcriptByRun.get(statusLineRun.id) ?? [], { runId: statusLineRun.id, running: true })
    : statusLineItems, [statusLineRepeatsQueuedRow, statusLineRun, transcriptByRun, statusLineItems]);
  // Fork: the steps of a turn that is over say nothing about what the agent does now.
  const statusLineWorkItems = statusLineRun && statusLineRun.id === liveRun?.id && (turn.overSeq > 0 || Number.isFinite(turn.overAtMs))
    ? transcriptToTaskChatItems((statusLineRepeatsQueuedRow ? transcriptByRun.get(statusLineRun.id) ?? [] : statusLineEntries)
      .filter(entry => !fromTurnOver(entry)), { runId: statusLineRun.id, running: true })
    : statusLineReplyItems;
  const statusLineAwaitsInput = statusLineFreshTurn && !statusLineRepeatsQueuedRow;
  // The dock owns the active run's status. Never offer the draft recipient's connection.
  const statusAgent = statusLineRun ? agentMap?.get(statusLineRun.agentId ?? linkedRunMetaById.get(statusLineRun.id)?.agentId ?? "") : undefined;
  const directGrok = statusAgent?.adapterType === "paperclip_runner" && statusAgent.adapterConfig?.provider === "grok_bot"
    && !aiConnectionRouterBindingSchema.safeParse(statusAgent.runtimeConfig?.aiConnection).success;
  const grokAwaitingPickup = directGrok && !stoppingReply && statusLineRun?.status === "running" && liveExecution?.phase === "waiting_for_provider";
  const grokQueued = directGrok && !stoppingReply && conversationMode && statusLineRun?.status === "queued" && !liveExecution?.cause &&
    !agentQueueWaitOf(liveExecution) && (!liveExecution || liveExecution.phase === "queued") &&
    !statusLineNativeLabel && !taskChatActivityLabel(statusLineWorkItems) && !tailResuming;
  const waitingSince = grokAwaitingPickup ? toMs(liveExecution.lastConfirmedActivityAt) || null
    : grokQueued ? toMs(statusLineRun.createdAt) || null : null;
  const showGrokConnection = useWaitingToStart(waitingSince !== null, waitingSince);
  // A confirmed pickup supersedes generic startup copy, not a specific step or live activity.
  const fallbackActivity = directGrok && statusLineRun?.status === "running" && liveExecution?.phase === "working"
    ? liveExecution.label : tailPreparationLabel;
  // Only a direct Grok offer uses its pickup time. Never substitute run age for an unknown offer time.
  const statusLineClock = grokAwaitingPickup ? { startedAtMs: waitingSince, finishedAtMs: null }
    : stoppingTurnClock ?? (statusLineRun ? runClocksById.get(statusLineRun.id) : undefined);
  // Fork: the agent has taken a message in and begun nothing on it. "Writing the answer" would still speak of the answer before.
  const statusLineNoWordsYet = Boolean(conversationMode && statusLineHeard && statusLineItems.length === 0 &&
    ["Writing an answer", "Responding"].includes(liveActivityLabel(statusLineRun?.id ?? "")?.replace(/[.…]+$/, "") ?? ""));
  // Between a turn that broke off and its next try nothing starts and nothing works: name the wait, without a clock.
  const statusLineNextTry = statusLineRun && statusLineRun.id === liveRun?.id && !stoppingReply && !liveExecution
    ? nextTryLabel(statusLineRun.status, projectedExecution) : null;
  const runStatusLine = statusLineRun && (statusLineGoesOn || !statusLineFinished) ? <TaskChatStatusLine
    agent={statusAgent}
    waitAction={showGrokConnection && statusAgent ? (
      <Link to={agentDetailHref(agentRouteRef(statusAgent), "runtime")} className="inline-flex h-8 min-w-0 items-center text-xs text-muted-foreground underline underline-offset-2 hover:text-foreground">
        <span className="truncate">{grokAwaitingPickup
          ? <>View <span className="max-sm:sr-only">Grok Bot </span>connection</>
          : "Check Grok Bot connection"}</span>
      </Link>
    ) : null}
    clockKey={`${statusLineRun.id}:${statusLineClock?.startedAtMs ?? ""}`}
    clockScope={grokAwaitingPickup ? "provider wait" : stoppingTurnClock ? "turn" : "run"}
    startedAtMs={statusLineNextTry || (conversationMode && statusLineDeferred && !statusLineHeard && !stoppingReply && !statusLineRepeatsQueuedRow)
      ? null : statusLineClock?.startedAtMs ?? null}
    finishedAtMs={statusLineClock?.finishedAtMs}
    wrap={Boolean(statusLineNextTry)}
    state={statusLineNextTry ? { label: statusLineNextTry, working: false } : taskChatLineState({
      status: statusLineAwaitsInput && !statusLineGoesOn ? "queued" : statusLineRun.status,
      execution: liveExecution,
      // A steered message is already in this reply; the agent reads it after its current step.
      activityLabel: statusLineGoesOn ? statusLineGoesOn.label
        : showGrokConnection && grokQueued ? WAITING_TO_START_LABEL
        : turnProgress ?? (statusLineAwaitsInput ? (statusLineRun.status === "running" && statusLineInputAt != null &&
        statusLineInputAt > toMs(statusLineRun.createdAt)
        ? statusLineFollowup?.steeredIntoRunId === statusLineRun.id ? "Sent into this reply"
          : statusLineFollowup?.deliveryPreview === "steer" || (statusUserComment && steersIntoLiveReply(statusUserComment.id))
            ? "Sending into this reply…" : "Message on its way"
        : undefined) : (selectedNativeRunIds.has(statusLineRun.id) && !nativeTranscriptErrorsByRun.has(statusLineRun.id)
        ? statusLineNoWordsYet ? undefined : liveActivityLabel(statusLineRun.id) : undefined) ?? taskChatActivityLabel(statusLineWorkItems) ?? fallbackActivity),
      items: statusLineGoesOn ? [] : statusLineWorkItems,
      stopping: stoppingReply,
      reconnecting: statusLineReconnecting,
      // A run sent back to the queue names no step, not even one still held for reading.
      startupLabel: !statusLineGoesOn && !turnProgress && statusLineBeforeTurn && statusLineRun.status === "running" ? statusLineStartupWords : null,
    })}
  /> : null;

  const tailTurnStatus = useMemo(
    () =>
      isTerminalRunStatus(tailStatus)
        ? null
        : taskChatTurnStatusModel(tailItems),
    [tailItems, tailStatus],
  );
  const pendingRuntimeRequest = latestPendingRuntimeRequest(tailItems);
  const useTailRunClock = !stoppingReply && pendingRuntimeRequest?.runId !== tailRunId;
  const handleRuntimeRequestDecision = useCallback(
    async (
      item: TaskChatRuntimeRequestItem,
      decision: TaskChatRuntimeRequestDecision,
    ) => {
      const projected = (interactions ?? []).find((interaction) =>
        interaction.kind === "ask_user_questions" && interaction.sourceRunId === item.runId &&
        interaction.payload.runtimeRequestId === item.requestId);
      if (projected?.kind === "ask_user_questions") {
        if (projected.status !== "pending") throw new Error("This question has already been answered or closed.");
        if (decision.action === "cancel") {
          if (!onCancelInteraction) throw new Error("Cancelling this question is unavailable.");
          await onCancelInteraction(projected);
          return;
        }
        if (decision.action !== "submit" || !("response" in decision) || !projected.payload.questionSet || !onSubmitInteractionAnswers) {
          throw new Error("Submit the answer through the saved question card.");
        }
        const response = decision.response;
        await onSubmitInteractionAnswers(projected, projected.payload.questionSet.questions.map(question => {
          const answer = response.answers[question.id];
          const otherText = question.answerMode === "text" ? answer?.text?.trim() : answer?.customText?.trim();
          return { questionId: question.id, optionIds: question.answerMode === "text" ? [] : (answer?.selectedOptionIds ?? []),
            ...(otherText ? { otherText } : {}) };
        }));
        return;
      }
      if (!item.turnId || !item.requestKind) {
        throw new Error(
          "This runtime request is missing the provider turn identity needed to resolve it.",
        );
      }
      let resolution: RuntimeRequestResolution;
      if (decision.action !== "submit") {
        resolution = decision;
      } else if ("response" in decision) {
        resolution = { action: "submit", response: decision.response };
      } else if (item.requestKind === "user_input") {
        resolution = {
          action: "submit",
          answers: Object.fromEntries(
            Object.entries(decision.values).map(([field, value]) => [
              field,
              { answers: [value] },
            ]),
          ),
        };
      } else if (item.requestKind === "elicitation") {
        resolution = { action: "submit", content: decision.values };
      } else {
        throw new Error(
          "This runtime permission does not accept submitted form data.",
        );
      }
      await heartbeatsApi.resolveRuntimeRequest({
        runId: item.runId,
        requestId: item.requestId,
        turnId: item.turnId,
        requestKind: item.requestKind,
        resolution,
      });
    },
    [interactions, onSubmitInteractionAnswers, onCancelInteraction],
  );
  const newestLinkedRunId = newestLinkedRun?.runId;
  const hasLiveRun = Boolean(liveRun);
  const renderStoppedRunPause = useCallback((item: TaskChatTurnItem) => {
    const runId = newestLinkedRunId;
    if (!runId || item.id.split(":turn")[0] !== runId || !item.summary.personStopped ||
      conversationMode || hasLiveRun || composerPause || isTerminalIssueStatus(issueStatus) ||
      props.stopRunVariant !== "pause" || !onStopRun || !props.stopRunLabel) return undefined;
    return <Button type="button" variant="outline" size="xs"
      disabled={stopPending || props.stoppingRunId === runId}
      onClick={() => { void Promise.resolve().then(() => onStopRun(runId)).catch(() => undefined); }}>
      {props.stoppingRunId === runId ? props.stoppingRunLabel : props.stopRunLabel}
    </Button>;
  }, [newestLinkedRunId, conversationMode, hasLiveRun, composerPause, issueStatus, props.stopRunVariant, onStopRun, props.stopRunLabel, stopPending,
    props.stoppingRunId, props.stoppingRunLabel]);
  const pendingComposerInputs = useMemo<PendingComposerInput[]>(() => {
    const result: PendingComposerInput[] = [];
    const runtimeKey = pendingRuntimeRequest
      ? `runtime:${pendingRuntimeRequest.runId}:${pendingRuntimeRequest.requestId}`
      : null;
    // A projected card owns the durable answer and forwards it to the live
    // provider. Bypassing it leaves a pending card that blocks completion.
    const projectedRuntime = pendingRuntimeRequest && (interactions ?? []).some(interaction =>
      interaction.kind === "ask_user_questions" && interaction.sourceRunId === pendingRuntimeRequest.runId &&
      interaction.payload.runtimeRequestId === pendingRuntimeRequest.requestId);
    if (pendingRuntimeRequest && runtimeKey && !projectedRuntime) {
      result.push({
        key: runtimeKey,
        kind: "runtime",
        item: pendingRuntimeRequest,
        label:
          pendingRuntimeRequest.questionSet?.title ??
          (pendingRuntimeRequest.requestType === "permission"
            ? "Runtime permission"
            : "Runtime input"),
      });
    }
    const durable = (interactions ?? [])
      .filter(
        (interaction) =>
          interaction.status === "pending" &&
          interaction.kind !== "connection_intent" &&
          interaction.kind !== "suggest_routine" &&
          // A proposed bar stays in the conversation; the agent does not wait on it.
          interaction.kind !== "propose_responsibility_bar" &&
          // Nor does a proposed automation.
          interaction.kind !== "propose_automation" &&
          // Nor do proposed dashboard changes.
          interaction.kind !== "propose_dashboard_changes" &&
          !(coordinatorEnabled && interaction.kind === "suggest_tasks") &&
          !seenHiddenIds.has(interaction.id) &&
          !shouldHideInteractionCard(interaction),
      )
      .sort((left, right) => toMs(right.createdAt) - toMs(left.createdAt));
    for (const interaction of durable) {
      const recoveredRuntimeKey =
        interaction.kind === "ask_user_questions" &&
        interaction.sourceRunId &&
        interaction.payload.runtimeRequestId
          ? `runtime:${interaction.sourceRunId}:${interaction.payload.runtimeRequestId}`
          : null;
      const key = recoveredRuntimeKey ?? `interaction:${interaction.id}`;

      result.push({
        key,
        kind: "durable",
        interaction,
        label: durableInputLabel(interaction),
      });
    }
    return result;
  }, [interactions, pendingRuntimeRequest, coordinatorEnabled, seenHiddenIds]);
  const { dismissedQuestionIds: dismissedInputIds, dismissQuestion: dismissInput } = useDismissedTaskQuestions(issueId, currentUserId);
  const isInputDismissed = useCallback((input: PendingComposerInput) =>
    input.kind === "durable"
      ? Boolean(input.interaction.dismissedAt) || dismissedInputIds.has(input.interaction.id) || dismissedInputIds.has(input.key)
      : dismissedInputIds.has(input.key), [dismissedInputIds]);
  const [dismissError, setDismissError] = useState<string | null>(null);
  const keepQuestionOpen = useCallback((input: PendingComposerInput) =>
    conversationMode && input.kind === "durable" && openRunQuestion(input.interaction), [conversationMode]);
  const currentPendingInputs = useMemo(() => pendingComposerInputs.filter(input =>
    !isInputDismissed(input) && !(input.kind === "durable" && !keepQuestionOpen(input)
      && latestUserComment && toMs(input.interaction.createdAt) < toMs(latestUserComment.createdAt))),
  [pendingComposerInputs, isInputDismissed, latestUserComment, keepQuestionOpen]);
  const pendingReminderInputs = useMemo(() => currentPendingInputs.filter(input =>
    !(input.kind === "durable" && input.interaction.kind === "ask_user_questions")),
  [currentPendingInputs]);
  const currentPendingKeys = useMemo(() => new Set(currentPendingInputs.map(input => input.key)), [currentPendingInputs]);
  const [takeoverMode, setTakeoverMode] = useState<"open" | "normal">("open");
  const [openRequests, setOpenRequests] = useState(0);
  const [selectedPendingKey, setSelectedPendingKey] = useState<string | null>(
    null,
  );
  const explicitlyOpenedInputRef = useRef<string | null>(null);
  const inputSelectionVersionRef = useRef(0);
  const knownPendingKeysRef = useRef<Set<string>>(new Set());
  const lastInputUserCommentRef = useRef(latestUserComment);
  useEffect(() => {
    const currentKeys = new Set(
      pendingComposerInputs.map((input) => input.key),
    );
    const hasNewInput = pendingComposerInputs.some(
      (input) => currentPendingKeys.has(input.key) && !knownPendingKeysRef.current.has(input.key),
    );
    const previousUserComment = lastInputUserCommentRef.current;
    const movedOn = latestUserComment && previousUserComment?.id !== latestUserComment.id
      && (!previousUserComment || toMs(latestUserComment.createdAt) >= toMs(previousUserComment.createdAt));
    lastInputUserCommentRef.current = latestUserComment;
    knownPendingKeysRef.current = currentKeys;
    setSelectedPendingKey((current) => {
      if (hasNewInput) return currentPendingInputs[0]?.key ?? null;
      const currentInput = pendingComposerInputs.find(input => input.key === current);
      const requestMovedOn = movedOn && currentInput?.kind === "durable"
        && !isInputDismissed(currentInput) && !currentPendingKeys.has(currentInput.key);
      return current && currentKeys.has(current)
        && (currentPendingKeys.has(current) || explicitlyOpenedInputRef.current === current)
        && !requestMovedOn
        ? current
        : (currentPendingInputs[0]?.key ?? null);
    });
    if (hasNewInput) {
      inputSelectionVersionRef.current += 1;
      setTakeoverMode("open");
    }
  }, [pendingComposerInputs, latestUserComment, currentPendingInputs, currentPendingKeys, isInputDismissed]);
  const selectedPendingInput =
    pendingComposerInputs.find((input) => input.key === selectedPendingKey) ??
    currentPendingInputs[0] ??
    null;
  const selectedPendingInputKeyRef = useRef<string | null>(null);
  useLayoutEffect(() => {
    selectedPendingInputKeyRef.current = selectedPendingInput?.key ?? null;
  }, [selectedPendingInput?.key]);
  const requestHistory = useMemo(() => ({ issueId: issueId ?? "unknown", companyId, userId: currentUserId }), [issueId, companyId, currentUserId]);
  const interactionDraftKey = selectedPendingInput
    ? `paperclip:task-input:${issueId ?? "unknown"}:${selectedPendingInput.key}`
    : undefined;
  const openPendingTakeover = useCallback(() => {
    inputSelectionVersionRef.current += 1;
    if (!pendingReminderInputs.some(input => input.key === selectedPendingInput?.key)) {
      setSelectedPendingKey(pendingReminderInputs[0]?.key ?? null);
    }
    setTakeoverMode("open");
    setOpenRequests(count => count + 1);
  }, [pendingReminderInputs, selectedPendingInput]);
  const selectedPendingReminderIndex = selectedPendingInput
    ? pendingReminderInputs.findIndex((input) => input.key === selectedPendingInput.key)
    : -1;
  const showPreviousPendingInput = useCallback(() => {
    if (pendingReminderInputs.length < 2) return;
    inputSelectionVersionRef.current += 1;
    const currentIndex = pendingReminderInputs.findIndex(
      (input) => input.key === selectedPendingInput?.key,
    );
    const prevIndex = currentIndex <= 0 ? pendingReminderInputs.length - 1 : currentIndex - 1;
    setSelectedPendingKey(pendingReminderInputs[prevIndex]?.key ?? null);
  }, [pendingReminderInputs, selectedPendingInput?.key]);
  const showNextPendingInput = useCallback(() => {
    if (pendingReminderInputs.length < 2) return;
    inputSelectionVersionRef.current += 1;
    const currentIndex = pendingReminderInputs.findIndex(
      (input) => input.key === selectedPendingInput?.key,
    );
    setSelectedPendingKey(
      pendingReminderInputs[(currentIndex + 1) % pendingReminderInputs.length]
        ?.key ?? null,
    );
  }, [pendingReminderInputs, selectedPendingInput?.key]);
  const selectPendingInput = useCallback((key: string) => {
    if (!pendingReminderInputs.some((input) => input.key === key)) return;
    inputSelectionVersionRef.current += 1;
    setSelectedPendingKey(key);
    setTakeoverMode("open");
  }, [pendingReminderInputs]);
  const advanceAfterPendingResolution = useCallback((resolvedInteractionId: string, selectionVersion: number) => {
    if (inputSelectionVersionRef.current !== selectionVersion) return;
    const resolvedKey = `interaction:${resolvedInteractionId}`;
    const currentIndex = pendingReminderInputs.findIndex((input) => input.key === resolvedKey);
    if (currentIndex === -1) return;
    const remaining = pendingReminderInputs.filter((input) => input.key !== resolvedKey);
    if (remaining.length === 0) return;
    const nextInput = remaining[Math.min(currentIndex, remaining.length - 1)]!;
    inputSelectionVersionRef.current += 1;
    setSelectedPendingKey(nextInput.key);
    setTakeoverMode("open");
  }, [pendingReminderInputs]);
  const handleTakeoverAcceptInteraction = useMemo(() => {
    if (!onAcceptInteraction) return undefined;
    return async (...args: Parameters<NonNullable<typeof onAcceptInteraction>>) => {
      const selectionVersion = inputSelectionVersionRef.current;
      await onAcceptInteraction(...args);
      advanceAfterPendingResolution(args[0].id, selectionVersion);
    };
  }, [onAcceptInteraction, advanceAfterPendingResolution]);
  const handleTakeoverRejectInteraction = useMemo(() => {
    if (!onRejectInteraction) return undefined;
    return async (...args: Parameters<NonNullable<typeof onRejectInteraction>>) => {
      const selectionVersion = inputSelectionVersionRef.current;
      await onRejectInteraction(...args);
      advanceAfterPendingResolution(args[0].id, selectionVersion);
    };
  }, [onRejectInteraction, advanceAfterPendingResolution]);
  const skipPendingInput = useCallback(
    async (input: PendingComposerInput) => {
      inputSelectionVersionRef.current += 1;
      if (input.kind === "runtime") {
        await handleRuntimeRequestDecision(input.item, { action: "cancel" });
      } else {
        if (!onSkipInteraction)
          throw new Error("Skipping this interaction is unavailable.");
        await onSkipInteraction(input.interaction);
      }
      setTakeoverMode("normal");
    },
    [handleRuntimeRequestDecision, onSkipInteraction],
  );
  const runtimeComposerDisabledReason = composerDisabledReason ?? undefined;
  const hasAgentAssignee = Boolean(submissionAgentId ?? issueAssigneeAgentId);
  const handleThreadAdd = useCallback(
    async (...args: Parameters<typeof onAdd>) => {
      args[4] ??= crypto.randomUUID();
      setStatusSend({ scope: historyKey, clientRequestId: args[4], atMs: Date.now(),
        agentId: args[2] ? args[2].assigneeAgentId : issueAssigneeAgentId, runIds: new Set(runs.map(run => run.id)) });
      const attempt = beginSubmission(args[4], args[2] ? {
        agentId: args[2].assigneeAgentId,
        agent: agentMap?.get(args[2].assigneeAgentId ?? ""),
      } : undefined, args[1]);
      const selectionVersion = ++inputSelectionVersionRef.current;
      if (!selectedPendingInput || !keepQuestionOpen(selectedPendingInput)) {
        explicitlyOpenedInputRef.current = null;
        setTakeoverMode("normal");
      }
      try {
        const comment = await onAdd(...args);
        const movedOn = pendingComposerInputs.filter(input => !keepQuestionOpen(input));
        if (movedOn.length) dismissInput(movedOn.map(input => input.kind === "durable" ? input.interaction.id : input.key));
        return comment;
      } catch (error) {
        if (inputSelectionVersionRef.current === selectionVersion) {
          explicitlyOpenedInputRef.current = selectedPendingInput?.key ?? null;
          setSelectedPendingKey(selectedPendingInput?.key ?? null);
          setTakeoverMode(takeoverMode);
        }
        rejectSubmission(attempt, error);
        throw error;
      }
    },
    [beginSubmission, rejectSubmission, onAdd, pendingComposerInputs, selectedPendingInput, dismissInput, keepQuestionOpen, agentMap, takeoverMode, historyKey, issueAssigneeAgentId, runs],
  );
  // A message an MCP Apps view proposed, sent only after the viewer clicked
  // Send, through the same path as a typed message.
  const sendMcpAppMessage = useCallback(
    async (body: string, clientRequestId: string) => {
      await handleThreadAdd(body, undefined, undefined, undefined, clientRequestId);
    },
    [handleThreadAdd],
  );
  const requestRun = [...runs].filter(run => latestUserComment && requestCommentByRun.get(run.id) === latestUserComment.id)
    .sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt)).at(-1);
  const requestChain = requestRun ? runChainIdsById.get(requestRun.id) ?? [requestRun.id] : [];
  const requestHasTurnSlot = requestChain.some(id => runnerSegmentsById.has(`${id}:turn:0`));
  const requestAnswered = latestUserComment && (commentItems.some(item => item.kind === "message" && item.author === "agent" && !item.interstitial && item.channel !== "progress" && (item.atMs ?? 0) > toMs(latestUserComment.createdAt)) ||
    requestChain.some(id => settledReplyRunIds.has(id)) || (tailHasFinalResponse && (tailFinalRef.current.item?.atMs ?? 0) > toMs(latestUserComment.createdAt)));
  const requestStatus = terminalStatuses.get(requestRun?.id ?? "") ?? requestRun?.status;
  // A message steered into (or queued behind) another live reply belongs to that reply's block;
  // a message with no run is pending only while it is being sent or the server says why it holds it.
  // A blocked task starts nothing by itself: its blocker notice speaks, not a pending
  // block, and no optimistic start block either (whatever the presentation claims).
  const requestPending = !!latestUserComment && !requestAnswered && issueStatus !== "blocked" &&
    !(liveRun && !requestChain.includes(liveRun.id)) &&
    (requestRun ? !isUserStop(requestRun.id) && (requestStatus === "queued" ||
      // Only a run the server cancelled to reconcile is followed by another for the same message.
      (requestStatus === "cancelled" && linkedRunMetaById.get(requestRun.id)?.errorCode === "execution_reconciliation_required"))
      : runnerSubmissionPending || ((queuedCommentIds.has(latestUserComment.id) || waitingInLogCommentIds.has(latestUserComment.id)) && !!queuedMessageQueue?.executionWait));
  const requestExecution = requestRun?.id === liveRun?.id ? liveExecution : linkedRunMetaById.get(requestRun?.id ?? "")?.execution;
  const executionRecoveryPending = Boolean(
    (props.recoveryAction && !["resolved", "cancelled"].includes(props.recoveryAction.status)) ||
    [...(linkedRuns ?? []).map(run => ({ ...run, id: run.runId })), ...(liveRuns ?? []), ...(activeRun ? [activeRun] : [])]
      .some(run => run.execution?.phase === "recovery_needed" && !statusRelevance.isHistoricalRun(run.id)));
  // Fork: the server's default words name a recovery also when a message only waits for the running reply to end. With no
  // recovery under way, a message that stands in the log is not held: it is next.
  const waitsForItsTurn = Boolean(latestUserComment && waitingInLogCommentIds.has(latestUserComment.id) &&
    queuedMessageQueue?.executionWait?.reason === "execution_recovery" && !executionRecoveryPending);
  const requestWait = latestUserComment && !waitsForItsTurn && (queuedCommentIds.has(latestUserComment.id) || waitingInLogCommentIds.has(latestUserComment.id)) ? queuedMessageQueue?.executionWait : null;
  // Submission tracks the interruption identity present at Send. An older
  // recovery cannot own the new reply; a matching new outcome ends submission.
  const recoveryOwnsStatus = !runnerSubmissionPending && (!tailRunId || tailChainIds.includes(observedRunId)) &&
    !isUserStop(observedRunId) && isConversationRecovery(props.interruption,
    terminalStatuses.get(observedRunId) ?? linkedRunMetaById.get(observedRunId)?.status);
  const requestLabel = recoveryOwnsStatus ? "Preparing your reply…"
    : requestWait?.message ?? (requestStatus === "queued"
      ? requestExecution?.cause ? modelWaitOf(requestExecution) ?? requestExecution.label : "Queued"
      : "Starting…");
  // While the task offers Retry nothing is on its way by itself: words, no working sign.
  const requestWorking = !(recoveryOwnsStatus && props.interruption?.state === "failed" && props.interruption.canRetry) &&
    (HELD_BY_RECOVERY_REASONS.has(requestWait?.reason ?? requestExecution?.cause ?? "") ||
    (!requestWait && !requestExecution?.cause && (!requestRun || requestStatus === "queued")));
  // A person's message the server holds behind a Stop's recovery is still on
  // its way: draw the working sign with the server's own words, not a blank.
  const heldRequestVisible = isRequestHeld(queuedMessageQueue, latestUserComment?.id) && !composerPause && !waitsForItsTurn;
  const interruptionStarting = !isTerminalIssueStatus(issueStatus) &&
    ((props.interruption?.state === "working" && (!observedRunEnded || Boolean(props.interruption.recoveryStep))) ||
      props.interruption?.state === "retry_scheduled");
  const pendingWorkMessage = (conversationMode || issueStatus !== "cancelled") &&
    commentItems.some(item => item.kind === "message" && item.author === "human" && item.optimistic === "pending");
  // Fork: after Stop the messages that waited go out when the person says so ("Send now" on the message): nothing is on its way.
  const waitsForSendNow = Boolean(!liveRun && latestUserComment && waitingInLogCommentIds.has(latestUserComment.id) &&
    queuedMessageQueue?.state === "deferred" && !queuedMessageQueue.targetRunId && isUserStop(newestLinkedRunId ?? ""));
  const optimisticRunnerStartup =
    !waitsForSendNow &&
    hasAgentAssignee &&
    !startupBlocked &&
    !tailRunId &&
    (props.retryPreparing || runnerPreparing || pendingWorkMessage);
  // A deferred receipt can name the earlier turn before the live-run read.
  // Discard ends the send, not that turn. Keep only its exact Stop target
  // until normal live controls take over or we learn that it ended.
  // A comment can arrive before the run metadata that marks it as progress.
  const deferredRunId = statusSend?.deferredRunId;
  const deferredRun = deferredRunId ? linkedRunMetaById.get(deferredRunId) : undefined;
  const retireDeferredStop = !!deferredRunId && (!!liveRun || liveSeenRef.current.has(deferredRunId) ||
    isTerminalIssueStatus(issueStatus) || isUserStop(deferredRunId) || stopMarkerRunIds.has(deferredRunId) ||
    isTerminalRunStatus(terminalStatuses.get(deferredRunId) ?? deferredRun?.status) ||
    (observedRunId === deferredRunId && (observedRunEnded || isTerminalRunStatus(props.interruption?.observedRunStatus))) ||
    deferredRun?.execution?.phase === "finishing");
  useLayoutEffect(() => {
    if (retireDeferredStop) setStatusSend(current => current && current === statusSend
      ? { ...current, deferredRunId: undefined } : current);
  }, [retireDeferredStop, statusSend]);
  const stopDeferredRun = props.onStopDeferredRun;
  const stopEarlierTurn = deferredRunId && !retireDeferredStop && !startupBlocked && stopDeferredRun &&
    statusSend.scope === historyKey && props.discardedQueuedRequestIds?.has(statusSend.clientRequestId)
    ? async () => {
        await stopDeferredRun(deferredRunId);
        setStatusSend(current => current === statusSend ? null : current);
      }
    : undefined;
  const runLineShown = conversationMode && runStatusLine != null;
  const handleCancelRun = useMemo(() => {
    // Fork: wherever the line says that the agent works, the person can stop it.
    if (!onCancelRun || (liveRun ? tailEnded || (tailHasFinalResponse && !runLineShown) : !optimisticRunnerStartup)) return undefined;
    return async () => {
      const runId = liveRun?.id;
      if (runId) {
        setStoppedRunIds(ids => new Set(ids).add(runId));
        setStoppingRunId(runId);
      }
      try {
        await onCancelRun();
        cancelSubmission(submissionAttemptId);
      } catch (error) {
        // Rejection does not end the run or clear a later send's startup.
        if (runId) {
          setStoppedRunIds(ids => { const next = new Set(ids); next.delete(runId); return next; });
          setStoppingRunId(current => current === runId ? null : current);
        }
        throw error;
      }
    };
  }, [cancelSubmission, liveRun, onCancelRun, optimisticRunnerStartup, submissionAttemptId, tailEnded, tailHasFinalResponse, runLineShown]);

  // Retry admission has no run yet, and can still carry the failed attempt's
  // recovery ownership. Use the observed startup transition only as its key.
  const retryStartup = props.retryPreparing || (!runnerSubmissionPending && optimisticRunnerStartup && interruptionStarting);
  const retryStartRef = useRef<{ issueId: typeof issueId; atMs: number } | null>(null);
  if (!retryStartup || liveRun) retryStartRef.current = null;
  else if (!retryStartRef.current || retryStartRef.current.issueId !== issueId)
    retryStartRef.current = { issueId, atMs: Date.now() };
  // Admission has no run owner yet. A send uses its captured recipient,
  // while Retry belongs to the task's agent, not the next draft.
  const runlessRequestPending = !liveRun && hasAgentAssignee && !composerPause && !heldRequestVisible &&
    (retryStartup || (!recoveryOwnsStatus && (runnerSubmissionPending ||
      (!requestRun && issueStatus !== "blocked" && !startupBlocked &&
        (requestPending || pendingWorkMessage)))));
  const requestAgentId = retryStartup ? issueAssigneeAgentId : submissionAgentId ?? issueAssigneeAgentId;
  const requestAgent = requestAgentId ? agentMap?.get(requestAgentId) : undefined;
  // Another device has no local submission. Only the server's admission for
  // this person's exact saved message can own the runless line. A comment by
  // itself is not a promise to start, and a named hold owns its notice instead.
  const admittedStatusPending = !waitsForSendNow && !statusLineRun && (!liveRun || waitingAfterStop) && latestUserComment != null &&
    currentUserId != null && latestUserComment.authorUserId === currentUserId &&
    hasAgentAssignee && !startupBlocked && (!requestAnswered || waitingAfterStop) &&
    !latestUserComment.consumedByRunId && !latestUserComment.steeredIntoRunId &&
    queuedMessageQueue != null && ["queued", "deferred", "first_turn_pending"].includes(queuedMessageQueue.state ?? "") &&
    !queuedMessageQueue.executionWait &&
    (queuedMessageQueue.entries.some(entry => entry.comment.id === latestUserComment.id) ||
      queuedMessageQueue.firstTurnCommentIds?.includes(latestUserComment.id)) &&
    !composerPause && issueStatus !== "blocked" && !isTerminalIssueStatus(issueStatus) &&
    !comments.some(comment => !comment.deletedAt &&
      nativeReplyKeysByCommentId.get(comment.id)?.questionIds.includes(latestUserComment.id));
  const visibleRunStatusLine = statusLineDeferred && queuedMessageQueue?.targetRunId === statusLineRun?.id &&
    (composerPause || issueStatus === "blocked" || heldRequestVisible) ? null : runStatusLine;
  // The newest unresolved input owns the gap, not the predecessor's live
  // record. Saving it, ending that predecessor, or admitting its successor is
  // not an answer receipt. Keep the existing run/answer end guard above.
  const localStatusSend = statusSend && statusSend.scope === historyKey &&
    !props.discardedQueuedRequestIds?.has(statusSend.clientRequestId) ? statusSend : null;
  const statusComment = localStatusSend && latestUserComment?.clientRequestId !== localStatusSend.clientRequestId &&
    toMs(latestUserComment?.createdAt) < localStatusSend.atMs ? null : latestUserComment;
  const statusInput = localStatusSend && (!statusComment || statusComment.clientRequestId === localStatusSend.clientRequestId)
    ? { ...localStatusSend, key: localStatusSend.clientRequestId }
    : statusComment ? { key: statusComment.clientRequestId ?? statusComment.id,
      atMs: toMs(statusComment.serverCreatedAt ?? statusComment.createdAt), agentId: issueAssigneeAgentId } : null;
  const statusInputRunId = (statusComment ? requestRun?.id ?? statusComment.consumedByRunId ??
    statusComment.steeredIntoRunId ?? inputRunIds.get(statusComment.id) : undefined) ??
    // A run that is newer than this send is still not its run when another message started it (for
    // example the earlier message's run that a Resume created after this send).
    (localStatusSend && statusInput?.key === localStatusSend.clientRequestId ? runs.findLast(run =>
      !localStatusSend.runIds.has(run.id) && linkedRunMetaById.get(run.id)?.agentId === localStatusSend.agentId &&
      (!requestCommentByRun.get(run.id) || requestCommentByRun.get(run.id) === statusComment?.id))?.id : undefined);
  const statusInputHeard = statusComment ? inputHeardPoints.get(statusComment.id) : undefined;
  const statusInputOpening = statusComment && statusInputRunId && openingInputsByRun.get(statusInputRunId)?.questionIds.has(statusComment.id);
  const statusInputAnswered = (statusLineRun && statusLineRun.id === statusInputRunId && statusLineFinished) ||
    (statusComment && (sealedHistoricalInputs.has(statusComment.id) ||
    comments.some(comment => !comment.deletedAt && comment.authorType === "agent" &&
      comment.presentation?.kind !== "system_notice" && nativeReplyKeysByCommentId.get(comment.id)?.questionIds.includes(statusComment.id)) ||
    (statusInputRunId && (transcriptByRun.get(statusInputRunId) ?? []).some(entry =>
      entry.kind === "assistant" && entry.channel === "final" && !entry.delta &&
      (statusInputOpening ? toMs(entry.firstSeenAt ?? entry.ts) >= toMs(statusComment.createdAt)
        : statusInputHeard && !authoredBeforeHeard(toMs(entry.firstSeenAt ?? entry.ts), transcriptAuthoredCursor(entry), statusInputHeard))))));
  // The seal names the run that answered, so an answer bound to one run never hides another run's status.
  const sealedStatusInput = useRef<{ scope: typeof historyKey; key: string; runId: string | undefined } | null>(null);
  if (statusInput && statusInputAnswered) sealedStatusInput.current = { scope: historyKey, key: statusInput.key, runId: statusInputRunId };
  const statusInputSealed = statusInput && sealedStatusInput.current?.scope === historyKey && sealedStatusInput.current.key === statusInput.key &&
    (!sealedStatusInput.current.runId || sealedStatusInput.current.runId === statusInputRunId);
  // An answered input can close its own run's strip, or a successor already
  // present at its answer while the next input catches up. A later automatic
  // run has no new person input, but must still show its working status.
  const statusInputSegmentIndex = statusInputOpening ? 0 : statusComment && statusInputRunId
    ? steeringSlotByQuestionId.get(`${statusInputRunId}:${statusComment.id}`) : undefined;
  const statusInputAnswerAt = statusInputRunId && statusInputSegmentIndex != null
    ? answerClocksByRun.get(statusInputRunId)?.[statusInputSegmentIndex]?.finishedAtMs : null;
  const answeredInputOwnsStatus = !statusLineGoesOn && statusInputSealed && !runnerSubmissionPending && statusLineRun &&
    (statusLineRun.id === statusInputRunId ||
      (statusInputAnswerAt != null && toMs(statusLineRun.createdAt) <= statusInputAnswerAt));
  const queuedBehindFinish = conversationMode && tailEnded && liveRun && !isUserStop(liveRun.id) &&
    queuedMessageQueue?.state === "deferred" && queuedMessageQueue.queueId && queuedMessageQueue.targetRunId === liveRun.id &&
    !queuedMessageQueue.executionWait && !composerPause && issueStatus !== "blocked" && hasAgentAssignee && !startupBlocked &&
    latestUserComment && currentUserId && latestUserComment.authorUserId === currentUserId &&
    !latestUserComment.consumedByRunId && !latestUserComment.steeredIntoRunId && !statusInputSealed &&
    toMs(latestUserComment.serverCreatedAt ?? latestUserComment.createdAt) > toMs(liveRun.createdAt) &&
    queuedMessageQueue.entries.some(entry => !entry.source && entry.comment.id === latestUserComment.id);
  // The cancelled run can disappear before the queue read arrives. Bridge
  // that race only for its own saved Interrupt. Once the handoff is visible,
  // the queue's reason survives even when its rows have moved into the log.
  const interrupt = latestUserComment?.chatDeliveryIntent;
  const interruptReceipt = newestLinkedRun?.status === "running" && interrupt?.mode === "interrupt" &&
    interrupt.runId === newestLinkedRun.runId && interrupt.state === "pending" && interrupt.submission?.status === "handled" &&
    !latestUserComment?.consumedByRunId && !latestUserComment?.steeredIntoRunId;
  const interruptWaiting = conversationMode && !liveRun && !composerPause && !isTerminalIssueStatus(issueStatus) &&
    !isUserStop(newestLinkedRunId ?? "") && !statusInputSealed &&
    (isQueuedInterruptHandoff(queuedMessageQueue) || (!queuedMessageQueue?.executionWait && interruptReceipt));
  // From the person's press: the run's own record of it, or the time of the message that was sent with it.
  const interruptAsked = (newestLinkedRun?.resultJson?.executionCancellation as { requestedAt?: unknown } | undefined)?.requestedAt;
  const interruptedAtMs = !interruptWaiting ? 0 : toMs(typeof interruptAsked === "string" ? interruptAsked
    : latestUserComment ? latestUserComment.serverCreatedAt ?? latestUserComment.createdAt : undefined);
  const continuationLabel = useMemo(() => {
    if (!continuationRun || !currentUserId) return CONTINUATION_WAIT_LABEL;
    // A saved queue row proves receipt, not that the agent has read it. A draft or an
    // earlier message inherited from the previous turn proves neither.
    const received = (answer: boolean) => `${answer ? "Your answer is in." : "Your message is in."} ${CONTINUATION_WAIT_LABEL}`;
    const own = queuedMessageQueue?.queueId && queuedMessageQueue.entries.find(({ comment }) =>
      comment.authorType === "user" && comment.authorUserId === currentUserId && !comment.deletedAt);
    if (own) return received(own.source?.interactionKind === "ask_user_questions");
    const previous = continuationRun.retryOfRunId ?? continuationRun.execution?.predecessorRunId;
    for (const id of openingInputsByRun.get(continuationRun.runId)?.questionIds ?? []) {
      const comment = commentsById.get(id);
      if (comment?.authorType !== "user" || comment.authorUserId !== currentUserId || comment.deletedAt ||
        (comment.consumedByRunId && comment.consumedByRunId !== continuationRun.runId) ||
        (previous && openingInputsByRun.get(previous)?.questionIds.has(id))) continue;
      return received(Boolean(comment.questionReceipt));
    }
    return CONTINUATION_WAIT_LABEL;
  }, [continuationRun, currentUserId, queuedMessageQueue, openingInputsByRun, commentsById]);
  // Nothing is planned any more after a Pause or a Stop, or once the run has ended: a late read of the list may still say so.
  // A blocked task or a paused agent doesn't go on by itself either.
  const continuationOver = Boolean(composerPause) || issueStatus === "blocked" || agentMap?.get(continuationRun?.agentId ?? "")?.status === "paused" || (!!continuationRun && props.interruption?.observedRunId === continuationRun.runId &&
    (props.interruption.observedRunPersonStopped || isTerminalRunStatus(props.interruption.observedRunStatus ?? "")));
  // Fork: the turn is over and its files are being saved. No answer, given or awaited, ends that; only the server says when.
  const savingLine = liveRun && liveExecution?.saving && !stoppingReply && !stopMarkerRunIds.has(liveRun.id) &&
    !isTerminalRunStatus(terminalStatuses.get(liveRun.id) ?? liveRun.status) ? <TaskChatStatusLine
      clockKey={`save:${liveRun.id}`}
      startedAtMs={null}
      agent={agentMap?.get(liveRun.agentId ?? linkedRunMetaById.get(liveRun.id)?.agentId ?? "")}
      state={{ label: statusLineReconnecting ? "Reconnecting" : "Saving", working: true }}
    /> : null;
  const statusLine = savingLine ? savingLine : continuationRun && !stoppingReply ? continuationOver ? null : <TaskChatStatusLine
    clockKey={continuationRun.runId} startedAtMs={null} agent={agentMap?.get(continuationRun.agentId)} agentName={continuationRun.agentName}
    state={{ label: continuationLabel, working: false }} wrap
  /> : (answeredInputOwnsStatus ? null : visibleRunStatusLine) ?? (interruptWaiting ? <TaskChatStatusLine
    clockKey={`interrupt:${queuedMessageQueue?.queueId}`}
    clockScope="wait" clockAfterMs={5_000}
    startedAtMs={interruptedAtMs > 0 ? interruptedAtMs : null}
    agent={requestAgent}
    state={{ label: "Waiting for the next reply", working: false }}
  /> : admittedStatusPending || queuedBehindFinish ? <TaskChatStatusLine
    clockKey={`send:${latestUserComment!.id}`}
    startedAtMs={null}
    agent={requestAgent ?? (requestAgentId ? { id: requestAgentId } : undefined)}
    state={{ label: waitingAfterStop && liveRun ? "Waiting for the previous run to stop"
      : queuedMessageQueue?.state === "deferred" ? "Message on its way" : "Starting", working: true }}
  /> : runlessRequestPending ? <TaskChatStatusLine
    clockKey={retryStartup ? `retry:${retryStartRef.current?.atMs ?? null}` : `send:${submissionStartedAtMs ?? latestUserComment?.id ?? "pending"}`}
    startedAtMs={null}
    agent={requestAgent ?? (requestAgentId ? { id: requestAgentId } : undefined)}
    agentName={requestAgent?.name}
    state={{ label: "Getting ready", working: true }}
  /> : null);
  // Fork: the line says what the chat waits for. The notice at the top of the page doesn't say it a second time.
  const { reportHeld } = useTaskChatStatus(), statusLineOwner = useId(), statusLineShown = Boolean(conversationMode && showComposer && statusLine);
  useLayoutEffect(() => {
    reportHeld(statusLineOwner, statusLineShown);
    return () => reportHeld(statusLineOwner, false);
  }, [reportHeld, statusLineOwner, statusLineShown]);
  const interruptedRuns = useMemo(() => new Set(conversationMode ? (linkedRuns ?? []).flatMap(run =>
    run.status === "cancelled" && isOperatorInterruptedRun(run.resultJson, run.errorCode) ? [run.runId] : []) : []), [conversationMode, linkedRuns]);
  const openAnswerRunId = statusLineGoesOn ? statusLineRun?.id : undefined, openAnswerAtMs = statusLineGoesOn?.answeredAtMs;
  const openAnswer = useMemo(() => openAnswerRunId && openAnswerAtMs != null ? { runId: openAnswerRunId, answeredAtMs: openAnswerAtMs } : null, [openAnswerRunId, openAnswerAtMs]);

  const latestRun = runs.reduce<(typeof runs)[number] | undefined>((latest, run) =>
    !latest || toMs(run.createdAt) > toMs(latest.createdAt) ? run : latest, undefined);
  const latestRunStatus = terminalStatuses.get(latestRun?.id ?? "") ?? latestRun?.status;
  // Saved replies have createdAt, not the streaming item's atMs. Progress is not an answer.
  const savedAnswer = latestUserComment && projectedComments.some(comment => {
    const runId = comment.createdByRunId ?? comment.runId ?? comment.derivedCreatedByRunId;
    return toMs(comment.createdAt) > toMs(latestUserComment.createdAt) && comment.authorType === "agent" && comment.presentation?.kind !== "system_notice" &&
      !comment.deletedAt && (runId ? hasVisibleRunAnswer([comment], runId, linkedRunMetaById.get(runId)?.resultJson)
        : Boolean(comment.body.trim()) && comment.body !== LEGACY_WITHHELD_RUN_COMMENT);
  });
  const requestStopped = latestRun && isUserStop(latestRun.id) && latestUserComment &&
    toMs(latestUserComment.createdAt) <= toMs(linkedRunMetaById.get(latestRun.id)?.finishedAt ?? latestRun.createdAt);
  // A resolved projection is silent, not evidence that this saved question was answered.
  const blockedChat = conversationMode && issueStatus === "blocked" && latestUserComment &&
    latestUserComment.body.trim() !== "/new" && !requestStopped && !requestAnswered && !savedAnswer &&
    !failureNoticeIds.has(requestRun?.id ?? "") && !failureNoticeIds.has(latestRun?.id ?? "") &&
    !liveRun && !runs.some(run => ["queued", "running", "scheduled_retry"].includes(terminalStatuses.get(run.id) ?? run.status)) &&
    !props.retryPreparing && !props.scheduledRetry && !composerPause &&
    !interactions?.some(interaction => interaction.status === "pending") &&
    (!props.interruption || props.interruption.state === "resolved");
  const blockedRetry = !retryAllowed ? undefined : blockedChat && canRetryFailedRun
    ? onTryAgainNoLiveExecutionPath ?? (latestRun && ["failed", "timed_out"].includes(latestRunStatus ?? "") &&
      linkedRunMetaById.get(latestRun.id)?.errorCode !== "native_session_cleanup_quarantined"
      ? () => retryFailedRunHandler!(latestRun.id) : undefined) : undefined;
  // Only the run named by the projection owns its words, measurement and Stop
  // evidence. Independently fetched run windows may already contain a newer run;
  // missing identity must never borrow that run's facts.
  const blockedNoticeRun = linkedRunMetaById.get(props.interruption?.observedRunId ?? "");
  // A person-stopped older run must not hide Retry for a later ordinary message.
  const blockedCapabilityIsCurrent = latestRun && props.interruption?.observedRunId === latestRun.id &&
    (!latestUserComment || toMs(latestUserComment.createdAt) <= toMs(blockedNoticeRun?.finishedAt ?? latestRun.createdAt));
  const blockedChatNotice = blockedChat ? <ExecutionBlockerNotice savedMessageBlocked conversationMode
    presentation={!retryAllowed || blockedCapabilityIsCurrent ? props.interruption : null}
    observedErrorCode={!retryAllowed ? blockedNoticeRun?.errorCode : undefined} observedResultJson={!retryAllowed ? blockedNoticeRun?.resultJson : undefined}
    issueId={issueId ?? undefined}
    canRetry={!!blockedRetry} onRetry={() => { void Promise.resolve().then(blockedRetry).catch(() => undefined); }}
    optimistic={tryAgainNoLiveExecutionPathPending || retryFailedRunId === latestRun?.id} /> : null;
  const blockedNoticeItem = blockedChatNotice ? threadItems.slice(
    threadItems.findIndex(item => item.id === latestUserComment?.id) + 1,
  ).findLast(item => (item.kind === "marker" && item.variant === "interrupted" && item.tone !== "neutral" && !item.credentialAccess) ||
    (item.kind === "message" && isNoLiveExecutionPathNotice(item))) : undefined;
  // A non-retryable receipt uses the same full-width explanation/action layout
  // as the page notice, not the compact summary's single-Retry action slot.
  const refusedReceiptNotice = noticeOwnedRunId && retryRefusedRunIds.has(noticeOwnedRunId) && props.interruption?.state === "failed" && props.interruption.failure
    ? { itemId: failureNoticeIds.get(noticeOwnedRunId), content: <ExecutionBlockerNotice
        presentation={props.interruption} observedResultJson={linkedRunMetaById.get(noticeOwnedRunId)?.resultJson}
        canRetry={false} onRetry={() => undefined} issueId={issueId ?? undefined}
        conversationMode={conversationMode} /> } : undefined;

  const failureNotice = refusedReceiptNotice ?? (blockedChatNotice ? { itemId: blockedNoticeItem?.id, content: blockedChatNotice } : undefined);
  const failureFooterRunId = refusedReceiptNotice ? noticeOwnedRunId : blockedNoticeItem?.kind === "marker" ? blockedNoticeItem.runId
    : props.interruption?.observedRunId ?? latestRun?.id;
  const failureHasAnswer = failureFooterRunId && threadItems.some(item => {
    const turn = item.kind === "turn" ? item : item.kind === "message" ? item.attachedTurn : undefined;
    return turn?.standaloneHeader && turn.settled && turn.summary.failed && !turn.summary.personStopped && turn.id.startsWith(`${failureFooterRunId}:turn`);
  });
  const answerNotice = failureNotice && failureFooterRunId && failureHasAnswer
    ? { runId: failureFooterRunId, content: cloneElement(failureNotice.content, { compact: true }) } : null;

  // Feedback votes keyed by the comment they target (targetType
  // "issue_comment"), mirroring IssueChatThread — the redesign attaches the
  // 👍/👎 state to each agent bubble by its comment id (PAP-413).
  const feedbackVoteByTargetId = useMemo(() => {
    const map = new Map<string, FeedbackVoteValue>();
    for (const feedbackVote of feedbackVotes ?? []) {
      if (feedbackVote.targetType !== "issue_comment") continue;
      map.set(feedbackVote.targetId, feedbackVote.vote);
    }
    return map;
  }, [feedbackVotes]);

  // copy · 👍 · 👎 cluster for an agent bubble's footer line (PAP-413). Human
  // and system bubbles get nothing; copy is always available, and the feedback
  // buttons render only when the host wired a vote handler.
  const renderMessageActions = useCallback(
    (item: TaskChatMessageItem) => {
      if (stopMarkerCommentIds.has(item.id)) return null;
      // Only the page's task Retry, beside the saved notice of the run it names (R-23124).
      const retryControl = props.taskRetryControl;
      if (retryControl && failureNoticeIds.get(retryControl.runId) === item.id && !retryRefusedRunIds.has(retryControl.runId))
        return <TaskRetryInlineControl control={retryControl} onPlacement={props.onRetryPlacementChange} />;
      if (item.author !== "agent" || item.optimistic || item.hasContinuation) return null;
      return (
        <TaskChatBubbleActions
          copyText={replyCopyText(item)}
          fastResponse={item.origin === "fast_response" || Boolean(item.fastReplyText)}
          feedback={
            onVote && item.origin !== "fast_response" && (!item.fastReplyText || commentsById.has(item.id))
              ? {
                  activeVote: feedbackVoteByTargetId.get(item.id) ?? null,
                  sharingPreference: feedbackDataSharingPreference,
                  termsUrl: feedbackTermsUrl,
                  onVote: (vote, options) => onVote(item.id, vote, options),
                }
              : null
          }
        />
      );
    },
    [
      stopMarkerCommentIds, failureNoticeIds, retryRefusedRunIds, props.taskRetryControl, props.onRetryPlacementChange, commentsById,
      onVote,
      feedbackVoteByTargetId,
      feedbackDataSharingPreference,
      feedbackTermsUrl,
    ],
  );

  // A settled turn's row reads only its own segment, which keeps its object while its data is the same;
  // the current turn also reads the live run's state, made again on each render.
  const runnerSegmentEntries = useSharedRows(useMemo(() => [...runnerSegmentsById], [runnerSegmentsById]), ([id]) => id);
  const sharedRunnerSegments = useMemo(() => new Map(runnerSegmentEntries), [runnerSegmentEntries]);
  type RunnerSegment = NonNullable<ReturnType<typeof sharedRunnerSegments.get>>;
  const liveRunnerTurnId = tailRunId ? tailPartId(tailSegmentIndex) : null;
  const presentLiveRunnerTurn = (item: TaskChatTurnItem, segment: RunnerSegment): RunnerSegment => ({
    ...segment,
    items: item.finalResponse && !tailFinalResponse ? segment.items : tailItems,
    status: isTerminalRunStatus(segment.status) ? segment.status : tailStatus,
    startedAtMs: tailStartedAtMs,
    finishedAtMs: isTerminalRunStatus(segment.status) ? segment.finishedAtMs : tailFinishedAtMs,
    execution: pendingRunWaitLabel(segment.status, segment.execution) ? segment.execution
      : !tailHasFinalResponse && !tailFinalStreaming && !tailTerminal ? tailExecution : null,
    preparationLabel: tailProgressLabel ?? tailPreparationLabel,
    activityUnavailable: tailActivityUnavailable,
    awaitingContinuation: paperclipRunnerTailAwaitingContinuation,
    continuationLabel: tailContinuationLabel,
    pendingWaitLabel: tailPendingWait ?? segment.pendingWaitLabel,
    finalRunClock: useTailRunClock ? segment.finalRunClock : undefined,
  });
  type RunnerTurnInput = RunnerSegment | { segment: RunnerSegment; present: typeof presentLiveRunnerTurn };
  const runnerTurnInput = (item: TaskChatTurnItem): RunnerTurnInput | undefined => {
    const segment = sharedRunnerSegments.get(item.id);
    return segment && segment.runId === tailRunId && item.id === liveRunnerTurnId ? { segment, present: presentLiveRunnerTurn } : segment;
  };
  const renderRunnerSegment = useCallback((item: TaskChatTurnItem, opening?: string, input?: unknown) => {
    const turn = input as RunnerTurnInput | undefined;
    if (!turn) return undefined;
    const current = "present" in turn;
    const segment = current ? turn.segment : turn;
    const presentation = current ? turn.present(item, segment) : segment;
    const fastReplyText = item.finalResponse?.fastReplyText ?? opening;
    const retryMarker = item.footerRetryMarker;
    const receiptRetry = item.footerNotice?.kind === "message" ? renderMessageActions(item.footerNotice) : null;
    const retryFooterNotice = retryMarker && retryMarker.retryable !== false ? onTryAgainNoLiveExecutionPath ??
      (retryMarker?.runId && retryFailedRunHandler ? () => retryFailedRunHandler(retryMarker.runId!) : undefined) : undefined;
    const footerRetry = receiptRetry ?? (retryFooterNotice ? <Button type="button" variant="outline" size="xs"
      data-testid="task-chat-run-failed-try-again" disabled={!canRetryFailedRun || hasLiveRun || !!retryFailedRunId || props.retryPreparing || tryAgainNoLiveExecutionPathPending}
      onClick={() => { void Promise.resolve().then(retryFooterNotice).catch(() => undefined); }}>
      {(retryMarker?.runId ? retryFailedRunId === retryMarker.runId : tryAgainNoLiveExecutionPathPending) ? "Trying again..." : "Try again"}</Button> : undefined);
    return <div data-testid={current ? "task-chat-live-transcript" : undefined}>
      <TaskChatRunnerSegment presentation={fastReplyText ? {
        ...presentation, fastReplyText, hasContinuation: item.finalResponse?.hasContinuation,
        renderFastReplyActions: renderMessageActions,
      } : presentation} agentName={item.agentName} agentIcon={item.agentIcon} agent={item.agent}
        personStopped={item.summary.personStopped === true} footerNotice={item.footerNotice} footerRetry={footerRetry ?? renderStoppedRunPause(item)}
        stopReturnNotice={item.summary.personStopped === true ? stopReturnNoticeByRun.get(segment.runId ?? "") : undefined}
        onRuntimeRequestDecision={handleRuntimeRequestDecision} />
    </div>;
  }, [renderMessageActions, onTryAgainNoLiveExecutionPath, retryFailedRunHandler, canRetryFailedRun, hasLiveRun, retryFailedRunId, props.retryPreparing,
    tryAgainNoLiveExecutionPathPending, renderStoppedRunPause, stopReturnNoticeByRun, handleRuntimeRequestDecision]);
  const queuedInterruptReasons = useSameEntries(useMemo(() => new Map(comments.flatMap(comment => {
    const reason = queuedInterruptUnavailableReason(comment.chatDeliveryIntent);
    return reason ? [[comment.id, reason] as const] : [];
  })), [comments]));
  const renderQueuedAction = useCallback(
    (item: TaskChatMessageItem) => {
      const runId = conversationMode ? queuedMessageQueue?.targetRunId : item.queueTargetRunId;
      if (steeringAnchorByCommentId.has(item.id) || stopPending || stoppingReply || composerPause || item.optimistic !== "queued" || !runId || !onInterruptQueued)
        return null;
      // Agent Chat: Interrupt while the agent starts cancels the start; the tray says it sends when the agent starts.
      if (conversationMode && queuedMessageQueue?.steeringDisposition === "temporarily_unavailable") return null;

      const queuedComment = queuedMessageQueue?.entries.find(({ comment }) => comment.id === item.id)?.comment;
      const witnessedQueue = conversationMode && queuedMessageQueue?.queueId && queuedComment ? queuedMessageQueue : null;
      if (conversationMode && !witnessedQueue) return null;
      const reason = queuedComment ? queuedInterruptUnavailableReason(queuedComment.chatDeliveryIntent) : queuedInterruptReasons.get(item.id) ?? null;
      if (reason) return <span className="text-xs text-muted-foreground">{reason}</span>;
      const isInterrupting = interruptingQueuedRunId === runId;
      return (
        <Button
          type="button"
          variant="link"
          className="h-auto p-0 text-(length:--text-micro)"
          disabled={isInterrupting}
          onClick={() => void (witnessedQueue
            ? onInterruptQueued(runId, queuedInterruptWitness(witnessedQueue, item.id))
            : onInterruptQueued(runId))}
        >
          {isInterrupting ? "Interrupting…" : "Interrupt"}
        </Button>
      );
    },
    [steeringAnchorByCommentId, stopPending, stoppingReply, composerPause, interruptingQueuedRunId, onInterruptQueued, conversationMode, queuedMessageQueue, queuedInterruptReasons],
  );

  const reopenToolReview = useCallback((interactionId: string) => {
    inputSelectionVersionRef.current += 1;
    const key = pendingComposerInputs.find(input => input.kind === "durable" && input.interaction.id === interactionId)?.key ?? `interaction:${interactionId}`;
    explicitlyOpenedInputRef.current = key;
    setSelectedPendingKey(key);
    setTakeoverMode("open");
    setOpenRequests(count => count + 1);
  }, [pendingComposerInputs]);

  const { isMobile } = useSidebar();
  const scrollTarget = taskChatHashAnchor(scrollNavigation.hash ?? "");
  // Keep a linked row inside the transcript so its scroller can reveal it,
  // including when a document link also targets the review conversation.
  const mobileComposerInteractionId = isMobile && showComposer && !composerPause
    && takeoverMode === "open" && selectedPendingInput?.kind === "durable"
    && scrollTarget !== `interaction-${selectedPendingInput.interaction.id}`
    ? selectedPendingInput.interaction.id
    : null;
  const [interactionCardLoaded, setInteractionCardLoaded] = useState(() =>
    Boolean(getResolvedTaskChatInteractionCard()),
  );
  const [protocolCardLoaded, setProtocolCardLoaded] = useState(() =>
    Boolean(getResolvedTaskChatProtocolCard()),
  );
  const [recordActivityCardLoaded, setRecordActivityCardLoaded] = useState(() =>
    Boolean(getResolvedTaskChatRecordActivityCard()),
  );
  const [routineEditCardLoaded, setRoutineEditCardLoaded] = useState(() =>
    Boolean(getResolvedTaskChatRoutineEditCard()),
  );
  const InteractionCardComponent = getResolvedTaskChatInteractionCard() ?? LazyTaskChatInteractionCard;
  const ProtocolCardComponent = getResolvedTaskChatProtocolCard() ?? LazyTaskChatProtocolCard;
  // Only a plan with a source run reads the runs; otherwise a run's start and end leave the cards as they are.
  const planPreviewRuns = useMemo(() => planDocument && planDocumentSourceRunId ? { settledRunIds, tailRunId } : { settledRunIds: EMPTY_RUN_IDS, tailRunId: null },
    [planDocument, planDocumentSourceRunId, settledRunIds, tailRunId]);
  const renderInteraction = useCallback(
    (item: TaskChatInteractionItem) => item.interaction.id === mobileComposerInteractionId || seenHiddenIds.has(item.interaction.id) ? null : (
      <Suspense fallback={null}>
        <InteractionCardComponent
          item={item}
          onReviewRequest={reopenToolReview}
          showUnansweredQuestion
          showPendingRequest
          planDocument={planDocument}
          showPlanPreview={
            !threadOwnsPlanPreview(
              item.interaction,
              planDocument,
              planDocumentSourceRunId,
              planPreviewRuns.settledRunIds,
              planPreviewRuns.tailRunId,
            )
          }
          agentMap={agentMap}
          currentUserId={currentUserId}
          userLabelMap={userLabelMap}
          onAcceptInteraction={onAcceptInteraction}
          onRejectInteraction={onRejectInteraction}
          onSubmitInteractionAnswers={onSubmitInteractionAnswers}
          onCancelInteraction={onCancelInteraction}
          onSubmitInteractionVerdicts={onSubmitInteractionVerdicts}
          onSubmitInteractionDecision={onSubmitInteractionDecision}
          onUploadImage={imageUploadHandler}
          mentions={mentions}
          externalReferences={externalReferences}
        />
      </Suspense>
    ),
    [
      InteractionCardComponent,
      agentMap,
      currentUserId,
      userLabelMap,
      onAcceptInteraction,
      onRejectInteraction,
      onSubmitInteractionAnswers,
      onCancelInteraction,
      onSubmitInteractionVerdicts,
      onSubmitInteractionDecision,
      imageUploadHandler,
      mentions,
      externalReferences,
      planDocument,
      planDocumentSourceRunId,
      planPreviewRuns,
      reopenToolReview,
      mobileComposerInteractionId,
      seenHiddenIds,
    ],
  );

  const hasTruncatedTranscriptRuns =
    logRuns.some((run) => truncatedRunIds?.has(run.id)) ||
    transcriptRuns.some((run) => cachedSettledTranscripts.get(run.id)?.truncated === true);
  const historyControl = props.historyControl ?? (
    props.compactHistory && props.onExpandHistory
    && (deferredTranscriptRunIds.size > 0 || hasTruncatedTranscriptRuns)
      ? <Button type="button" variant="ghost" size="sm" onClick={props.onExpandHistory}>More run output</Button>
      : null
  );
  const renderBrief = useCallback(
    () => issueBrief ? <><TaskChatDescriptionBubble brief={issueBrief} />{historyControl}</> : null,
    [issueBrief, historyControl],
  );

  const assignedAgentForNotice = useMemo(() => {
    if (!currentAssigneeValue?.startsWith("agent:")) return null;
    const assigneeAgentId = currentAssigneeValue.slice("agent:".length);
    return agentMap?.get(assigneeAgentId) ?? null;
  }, [agentMap, currentAssigneeValue]);

  // Keyed per pending input: the cards keep their selection, reason and page
  // in local state, which must not carry over to the next pending card.
  // The same element while its inputs hold, so a live event does not draw the open card again.
  const takeoverContent = useMemo(() => selectedPendingInput ? (
    selectedPendingInput.kind === "runtime" ? (
      <Suspense fallback={null}>
        <ProtocolCardComponent
          key={selectedPendingInput.key}
          item={selectedPendingInput.item}
          presentation="takeover"
          draftKey={interactionDraftKey}
          imageUploadHandler={imageUploadHandler}
          mentions={mentions}
          onRuntimeRequestDecision={handleRuntimeRequestDecision}
        />
      </Suspense>
    ) : (
      <Suspense fallback={null}>
        <InteractionCardComponent
          key={selectedPendingInput.key}
          item={{
            id: `interaction:${selectedPendingInput.interaction.id}`,
            kind: "interaction",
            interaction: selectedPendingInput.interaction,
          }}
          presentation="takeover"
          draftKey={interactionDraftKey}
          planDocument={planDocument}
          agentMap={agentMap}
          currentUserId={currentUserId}
          userLabelMap={userLabelMap}
          onAcceptInteraction={handleTakeoverAcceptInteraction}
          onRejectInteraction={handleTakeoverRejectInteraction}
          onSubmitInteractionAnswers={onSubmitInteractionAnswers}
          onSubmitInteractionVerdicts={onSubmitInteractionVerdicts}
          onSubmitInteractionDecision={onSubmitInteractionDecision}
          onUploadImage={imageUploadHandler}
          mentions={mentions}
          externalReferences={externalReferences}
        />
      </Suspense>
    )
  ) : null, [selectedPendingInput, ProtocolCardComponent, InteractionCardComponent, interactionDraftKey, imageUploadHandler, mentions, handleRuntimeRequestDecision,
    planDocument, agentMap, currentUserId, userLabelMap, onAcceptInteraction, onRejectInteraction, onSubmitInteractionAnswers, onSubmitInteractionVerdicts,
    onSubmitInteractionDecision, externalReferences]);
  const isQuestion = selectedPendingInput?.kind === "durable"
    ? selectedPendingInput.interaction.kind === "ask_user_questions"
    : selectedPendingInput?.item.requestType === "input" && Boolean(selectedPendingInput.item.questionSet);
  const composerTakeover =
    takeoverMode === "open" && selectedPendingInput && takeoverContent
      ? {
          id: selectedPendingInput.key,
          // Float: on a task too, so that Next and Submit stay in sight under a long question.
          fitQuestion: isMobile && (keepQuestionOpen(selectedPendingInput) || (isFloat() && isQuestion)),
          openRequests,
          anchoredInteractionId: mobileComposerInteractionId ?? undefined,
          label: selectedPendingInput.label,
          hideLabel:
            selectedPendingInput.kind === "durable" &&
            selectedPendingInput.interaction.kind === "request_confirmation" &&
            Boolean(selectedPendingInput.interaction.payload.toolAction),
          pendingCount: Math.max(1, pendingReminderInputs.length),
          pendingIndex: selectedPendingReminderIndex >= 0 ? selectedPendingReminderIndex : undefined,
          pendingItems:
            pendingReminderInputs.length > 1 && selectedPendingReminderIndex >= 0
              ? buildPendingQueueItems(pendingReminderInputs, selectedPendingInput.key)
              : undefined,
          content: takeoverContent,
          onDismiss: () => {
            inputSelectionVersionRef.current += 1;
            void (async () => {
              setDismissError(null);
              try {
                if (selectedPendingInput.kind === "durable") {
                  await props.onDismissInteraction?.(selectedPendingInput.interaction);
                  dismissInput(selectedPendingInput.interaction.id);
                } else {
                  dismissInput(selectedPendingInput.key);
                }
                if (selectedPendingInputKeyRef.current === selectedPendingInput.key) {
                  explicitlyOpenedInputRef.current = null;
                  setSelectedPendingKey(null);
                  setTakeoverMode("normal");
                }
              } catch (error) {
                setDismissError(error instanceof Error ? error.message : "Unable to dismiss this request. Try again.");
              }
            })();
          },
          onSkip: () => skipPendingInput(selectedPendingInput),
          onShowPrevious: showPreviousPendingInput,
          onShowNext: showNextPendingInput,
          onSelectPending: selectPendingInput,
          inlineSkip: isQuestion || (
            selectedPendingInput.kind === "durable" &&
            selectedPendingInput.interaction.kind === "request_item_verdicts"
          ),
          hideSkip:
            selectedPendingInput.kind === "durable"
              ? interactionReplacesComposerSkip(
                  selectedPendingInput.interaction,
                )
              : runtimeRequestReplacesComposerSkip(selectedPendingInput.item),
        }
      : null;
  const expansionState = useRef(new Map<string, boolean>());
  const autoFollowContentKey = `${threadContentKey}:${composerTakeover?.id ?? "composer"}`;

  // Mobile (PAP-360): the app shell scrolls the DOCUMENT (Layout's main is
  // overflow-visible with auto height), so the desktop bounded h-dvh chain
  // collapses the absolute-inset transcript viewport to 0px. Render the thread
  // in document flow instead (the same scroll={false} path the previews use)
  // and track auto-follow against window scroll. Both paths include takeover
  // state so opening or closing composer input preserves bottom pinning.
  const initialCommentWindow = useRef<{
    oldestAt: number;
    ids: Set<string>;
  } | null>(null);
  if (!initialCommentWindow.current && comments.length > 0) {
    initialCommentWindow.current = {
      oldestAt: Math.min(...comments.map((comment) => toMs(comment.createdAt))),
      ids: new Set(comments.map((comment) => comment.id)),
    };
  }
  const initialCommentRunIds = new Set(
    comments
      .filter((comment) => initialCommentWindow.current?.ids.has(comment.id))
      .flatMap((comment) => [
        comment.runId,
        comment.createdByRunId,
        comment.derivedCreatedByRunId,
      ]),
  );
  const initialRuns = transcriptRuns.filter((run) => {
    if (
      !initialCommentWindow.current ||
      !isTerminalRunStatus(run.status) ||
      initialCommentRunIds.has(run.id)
    )
      return true;
    const metadata = linkedRunMetaById.get(run.id);
    return (
      !metadata ||
      toMs(metadata.finishedAt ?? metadata.startedAt ?? metadata.createdAt) >=
        initialCommentWindow.current.oldestAt
    );
  });
  const pendingTranscriptRuns = initialRuns.filter((run) => {
    if (cachedSettledTranscripts.has(run.id)) return false;
    // A successful read can still trail the live stream's sequence watermark.
    // It is loading, even after initial hydration, unless the repair read failed.
    if (logCatchingUpRunIds?.has(run.id) && !logErrorsByRun?.has(run.id) && !selectedNativeRunIds.has(run.id)) return true;
    if (nativeCatchingUpRunIds?.has(run.id) && !nativeTranscriptErrorsByRun.has(run.id) && selectedNativeRunIds.has(run.id)) return true;
    if (unavailableRunIds.has(run.id)) return false;
    if (historyWaitExpired && isTerminalRunStatus(run.status) && rawTranscriptByRun.get(run.id)?.length &&
      !logsAreInitiallyHydrating && !(run.runtimeMode === "native" && nativeEventsAreInitiallyHydrating)) return false;
    // A complete native source does not wait forever for an absent alternate
    // log. Still wait for a real log read before choosing between fresh sources.
    if (run.runtimeMode === "native" && nativeHydrated(run.id) &&
      nativeTranscriptByRun.get(run.id)?.length && !logsAreInitiallyHydrating) return false;
    if (slowTranscriptRunIds.has(run.id) || isUserStop(run.id) || nativeTranscriptErrorsByRun.has(run.id) || logErrorsByRun?.has(run.id)) return false;
    // A scheduled retry has not started and has no log to hydrate yet.
    if (run.status === "scheduled_retry") return false;
    if (
      run.runtimeMode === "native" &&
      (hydratedNativeRunIds
        ? !hydratedNativeRunIds.has(run.id)
        : nativeEventsAreInitiallyHydrating)
    )
      return true;
    return run.status !== "queued" && hydratedLogRunIds
      ? !hydratedLogRunIds.has(run.id)
      : logsAreInitiallyHydrating;
  });
  const transcriptHistoryPending = pendingTranscriptRuns.length > 0;
  // Only these may stop holding the reveal after the budget. See
  // selectBudgetedTranscriptRuns for the live, steered and settled rules. A
  // settled run a steer went into also holds it: without its read points the
  // steer and answer would be drawn first, then moved when its work arrives.
  const budgetedTranscriptRuns = selectBudgetedTranscriptRuns(pendingTranscriptRuns.filter(run =>
    !isTerminalRunStatus(run.status) || !steeringAnchorsByRun.has(run.id)), {
    compactDeferral: compactTranscriptDeferral,
    hasTimelineAnchors: (run) => ((isNativePaperclipRunnerRun(run)
      ? steeringAnchorsByRun.get(run.id)
      : legacyTimelineAnchorsByRun.get(run.id))?.length ?? 0) > 0,
  });
  // The budget timer reads the runs that are still pending when it fires, so
  // a transcript that hydrates early does not restart the budget.
  const budgetedTranscriptRunsRef = useRef(budgetedTranscriptRuns);
  budgetedTranscriptRunsRef.current = budgetedTranscriptRuns;
  const hasBudgetedTranscriptRuns = budgetedTranscriptRuns.length > 0;
  // Project the same body for card readiness and the first-paint window as for the full thread.
  const tailTaskIds = paperclipRunnerTail && !tailSegmentSettled && !recoveryOwnsStatus ? new Set(tailItems.flatMap(item =>
    item.kind === "task_created" ? [item.task.id] : item.kind === "task_handoff" ? [item.handoff.issueId] : [])) : null;
  const visibleThreadItems = tailTaskIds?.size ? threadItems.filter(item =>
    item.kind !== "task_created" || item.originRunId !== tailRunId || !tailTaskIds.has(item.task.id)) : threadItems;
  const displayedItems = requestPending ? visibleThreadItems.filter(item =>
    runnerSegmentsById.has(item.id) || !requestChain.some(id => item.id.startsWith(`${id}:turn`) || item.id === `${id}:execution-wait`)) : visibleThreadItems;
  // Hydrating a run inserts activity around its saved reply and can move the
  // latest viewport substantially. Compact opens hydrate only their bounded
  // recent window, but its saved cards and latest turn must arrive together so
  // the first readable frame already has its final structure.
  // Coordinator projections (pending questions, decision receipts, task handoffs)
  // are fetched outside the early chat bootstrap and render incrementally when
  // they arrive, so they must not hold the initial conversation + composer
  // reveal behind the loading shell.
  const hasVisibleInteractionCards =
    selectedPendingInput?.kind === "durable" ||
    displayedItems.some((item) => item.kind === "interaction");
  const hasVisibleProtocolCards =
    selectedPendingInput?.kind === "runtime" ||
    displayedItems.some((item) => item.kind === "protocol");
  const hasVisibleRecordActivityCards = displayedItems.some(
    (item) => item.kind === "record_activity",
  );
  const hasVisibleRoutineEditCards = displayedItems.some(
    (item) => item.kind === "routine_edit",
  );
  useEffect(() => {
    if (!hasVisibleInteractionCards || interactionCardLoaded) return;
    let cancelled = false;
    void loadTaskChatInteractionCard()
      .then(() => {
        if (!cancelled) setInteractionCardLoaded(true);
      })
      .catch(() => {
        if (!cancelled) setInteractionCardLoaded(true);
      });
    return () => {
      cancelled = true;
    };
  }, [hasVisibleInteractionCards, interactionCardLoaded]);
  useEffect(() => {
    if (!hasVisibleProtocolCards || protocolCardLoaded) return;
    let cancelled = false;
    void loadTaskChatProtocolCard()
      .then(() => {
        if (!cancelled) setProtocolCardLoaded(true);
      })
      .catch(() => {
        if (!cancelled) setProtocolCardLoaded(true);
      });
    return () => {
      cancelled = true;
    };
  }, [hasVisibleProtocolCards, protocolCardLoaded]);
  useEffect(() => {
    if (!hasVisibleRecordActivityCards || recordActivityCardLoaded) return;
    let cancelled = false;
    void loadTaskChatRecordActivityCard()
      .then(() => {
        if (!cancelled) setRecordActivityCardLoaded(true);
      })
      .catch(() => {
        if (!cancelled) setRecordActivityCardLoaded(true);
      });
    return () => {
      cancelled = true;
    };
  }, [hasVisibleRecordActivityCards, recordActivityCardLoaded]);
  useEffect(() => {
    if (!hasVisibleRoutineEditCards || routineEditCardLoaded) return;
    let cancelled = false;
    void loadTaskChatRoutineEditCard()
      .then(() => {
        if (!cancelled) setRoutineEditCardLoaded(true);
      })
      .catch(() => {
        if (!cancelled) setRoutineEditCardLoaded(true);
      });
    return () => {
      cancelled = true;
    };
  }, [hasVisibleRoutineEditCards, routineEditCardLoaded]);
  const deferredCardChunkPending =
    (hasVisibleInteractionCards && !interactionCardLoaded) ||
    (hasVisibleProtocolCards && !protocolCardLoaded) ||
    (hasVisibleRecordActivityCards && !recordActivityCardLoaded) ||
    (hasVisibleRoutineEditCards && !routineEditCardLoaded);

  const coreHistoryPending =
    initialHistoryPending || planLoading || transcriptHistoryPending || deferredCardChunkPending;
  const savedHistoryPending = initialHistoryPending || planLoading || deferredCardChunkPending;
  const historyPending = savedHistoryPending || transcriptHistoryPending;
  useEffect(() => {
    recordIssueDetailReadiness({ plan: !planLoading, transcripts: !transcriptHistoryPending, history: !historyPending });
  }, [issueId, planLoading, transcriptHistoryPending, historyPending]);
  const failedHistorySources = [
    initialHistoryError && "saved conversation",
    planError && "plan",
    transcriptHistoryErrors.size > 0 && `run activity for ${transcriptHistoryErrors.size} ${transcriptHistoryErrors.size === 1 ? "turn" : "turns"}`,
    questionReads.some(read => read.isError) && "referenced questions",
  ].filter(Boolean);
  const historyError = failedHistorySources.length > 0;
  const scrollCommentId = scrollTarget?.startsWith("comment-") ? scrollTarget.slice("comment-".length) : null;
  const scrollWaitKey = scrollCommentId ? JSON.stringify([issueId, scrollNavigation.key, scrollNavigation.hash]) : "";
  const [expiredScrollWaitKey, setExpiredScrollWaitKey] = useState<string | null>(null);
  const scrollTargetPending = Boolean(scrollCommentId && initialHistoryPending &&
    !comments.some(comment => comment.id === scrollCommentId) && expiredScrollWaitKey !== scrollWaitKey);
  const readyForImmediateReveal = Boolean(
    preferImmediateReveal &&
    (conversationMode ? !savedHistoryPending : !coreHistoryPending) &&
    !scrollTargetPending &&
    !scrollNavigation.hash &&
    (conversationMode || document.fonts?.status !== "loading"),
  );
  const [revealedHistoryKey, setRevealedHistoryKey] = useState<string | null | undefined>(() =>
    readyForImmediateReveal ? historyKey : undefined,
  );
  const sessionUnverified = useUnverifiedSession(queryClient);
  const holdSavedPaint = useHoldUnverifiedSavedPaint(queryClient, issueId ?? draftKey);
  // Revealing the cached header also exposes the thread and stays latched
  // after reconnect. A failed health probe cannot verify the saved viewer.
  const revealCachedHeader = connectionStatus !== "online" && !sessionUnverified && Boolean(threadHeader || pinnedThreadHeader);
  const threadHeaderRest = <>{threadHeaderWithBlockers}{!issueBrief ? historyControl : null}<CoordinatorChatQuestionStatus query={pendingQuestions} /><CoordinatorChatReceiptStatus query={decisionReceipts} scroll={!!scrollingHistory} /><CoordinatorChatHandoffStatus query={taskHandoffs} scroll={!!scrollingHistory} /></>;
  // Restored history is not revealed while the saved session is unverified and the
  // server is reachable (the identity answer is pending). In a declared outage the
  // earlier reveal rules apply, including the cached header's own verified check.
  // A verified owner still reveals the saved chat immediately while other reads are held.
  const historyRevealed = !holdSavedPaint
    && (revealedHistoryKey === historyKey || revealCachedHeader || readyForImmediateReveal);
  // The composer strip is hidden with the thread. Its loading screen owns the same plan until reveal.
  useReportContinuation(continuation?.runId ?? null);
  // The still-loading notice reports a first load that outlived its reveal
  // budget. Once that load has finished, the short reads of a later turn (a
  // new run's first activity read, a finished run's refresh) are not a stall.
  // A failed first load has not finished: its retry is still that first load.
  const settledHistoryRef = useRef<{ historyKey: typeof historyKey } | null>(null);
  useEffect(() => {
    if (historyRevealed && !historyPending && !historyError) settledHistoryRef.current = { historyKey };
  }, [historyRevealed, historyPending, historyError, historyKey]);
  const historySettled = settledHistoryRef.current !== null && settledHistoryRef.current.historyKey === historyKey;
  const historyStalled = historyPending && historyWaitExpired && !historySettled;
  // Fetched histories may still be mounting placement portals. Restore/follow
  // once, in the reveal commit's layout effects, before that commit can paint.
  // Detached comment lists retain their immediate content-follow lifecycle.
  const scrollLayoutReady = historyRevealed || (!issueId && (!historyPending || historyWaitExpired));
  useLayoutEffect(() => {
    if (historyRevealed) {
      drawnByRunRef.current = transcriptByRun;
      drawnCutLogRunIdsRef.current = cutLogRunIds;
    }
  }, [historyRevealed, transcriptByRun, cutLogRunIds]);
  useEffect(() => {
    if (revealCachedHeader || readyForImmediateReveal) setRevealedHistoryKey(historyKey);
  }, [revealCachedHeader, readyForImmediateReveal, historyKey]);
  // The budget is one deadline per history key. It starts the first time
  // saved history is ready, and later changes to the pending runs keep it.
  const transcriptRevealDeadline = useRef<{ historyKey: typeof historyKey; at: number } | null>(null);
  useEffect(() => {
    if (historyRevealed || savedHistoryPending) return;
    if (transcriptRevealDeadline.current?.historyKey !== historyKey) {
      transcriptRevealDeadline.current = { historyKey, at: Date.now() + INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS };
    }
    if (!hasBudgetedTranscriptRuns) return;
    const timer = window.setTimeout(() => {
      const expired = budgetedTranscriptRunsRef.current;
      if (expired.length === 0) return;
      setSlowTranscripts((current) => {
        const previous = current && current.issueId === issueId ? current : null;
        return {
          issueId,
          ids: new Set([...(previous?.ids ?? []), ...expired.map((run) => run.runId)]),
          deferred: new Set([
            ...(previous?.deferred ?? []),
            ...expired.filter((run) => run.settled).map((run) => run.runId),
          ]),
        };
      });
    }, Math.max(0, transcriptRevealDeadline.current.at - Date.now()));
    return () => window.clearTimeout(timer);
  }, [historyRevealed, savedHistoryPending, hasBudgetedTranscriptRuns, historyKey, issueId]);
  const historyShellRef = useRef<HTMLDivElement>(null);
  const initialOverflowRef = useRef<{ key: typeof historyKey; overflow: boolean } | null>(null);
  useEffect(() => {
    if (!scrollTargetPending) return;
    return scheduleHistoryDeadline(queryClient, () => setExpiredScrollWaitKey(scrollWaitKey));
  }, [queryClient, scrollTargetPending, scrollWaitKey]);
  const prepareInitialContent = Boolean(scrollNavigation.hash) || !historyPending || historyRevealed || historyWaitExpired;
  // Supporting requests can stall without rejecting. Bound the first reveal
  // independently of their pending states so saved conversation and the
  // composer stay accessible, with an explicit incomplete-history notice.
  useEffect(() => {
    if (historyRevealed) return;
    return scheduleHistoryDeadline(queryClient, () => {
      setExpiredHistoryWait({ historyKey });
      setRevealedHistoryKey(historyKey);
    });
  }, [queryClient, historyRevealed, historyKey]);
  // Mount and measure the real thread while concealed. The properties pane
  // can still be opening when data becomes ready; revealing during its width
  // transition rewraps cards and races initial anchor/focus scrolling.
  // Readiness is latched per issue: refetches never hide existing conversation.
  useEffect(() => {
    if (historyRevealed || historyPending) return;
    const fontWaitStarted = performance.now();
    let previousGeometry: string | undefined;
    let stableFrames = 0;
    let frame: number;
    const revealWhenSettled = () => {
      const shell = historyShellRef.current;
      const bounds = shell?.getBoundingClientRect();
      const scroller = shell?.querySelector('[data-testid="task-chat-scroller"]');
      const composer = shell?.querySelector('[data-testid="task-chat-composer-dock"]');
      const viewportHeight = scroller?.clientHeight;
      const scrollHeight = scroller?.scrollHeight;
      initialOverflowRef.current = {
        key: historyKey,
        overflow: (viewportHeight ?? 0) > 0 && scroller?.scrollTop === 0 && (scrollHeight ?? 0) > (viewportHeight ?? 0),
      };
      const geometry = JSON.stringify([bounds?.x, bounds?.y, bounds?.width, bounds?.height,
        viewportHeight, scrollHeight, scroller?.scrollTop, composer?.getBoundingClientRect().height]);
      const fontsPending = document.fonts?.status === "loading" && performance.now() - fontWaitStarted < INITIAL_FONT_REVEAL_TIMEOUT_MS;
      stableFrames = geometry === previousGeometry && !fontsPending ? stableFrames + 1 : 0;
      previousGeometry = geometry;
      if (stableFrames >= 2) setRevealedHistoryKey(historyKey);
      else frame = requestAnimationFrame(revealWhenSettled);
    };
    frame = requestAnimationFrame(revealWhenSettled);
    return () => cancelAnimationFrame(frame);
  }, [historyPending, historyRevealed, historyKey]);
  useScheduleIssueDetailContentPaint(Boolean(historyRevealed && issueId));
  useEffect(() => {
    if (conversationMode && historyRevealed) {
      markAgentChatPainted();
    }
  }, [conversationMode, historyRevealed]);

  // On initial paint of a long conversation, render only the bottom viewport
  // tail synchronously so MarkdownBody parsing for dozens of offscreen older
  // messages never blocks frame 0; hydrate the older items after first paint
  // in a non-urgent transition while TaskMessageScroller remains pinned.
  const INITIAL_CONVERSATION_TAIL_ITEMS = 16;
  const [expandedTailHistoryKey, setExpandedTailHistoryKey] = useState<string | null | undefined>(undefined);
  // What the commit that revealed this history drew: the tail from this item on, or
  // everything (null). The scroller saves its position in that same commit, so on a
  // refresh or a new tab the saved position must not be read again after it: that
  // rendered every older message before the first paint. A thread that was revealed
  // whole stays whole, so a later message never removes a row that is on screen.
  const revealedTail = useRef<{ historyKey: typeof historyKey; firstItemId: string | null } | null>(null);
  const tailRevealed = revealedTail.current?.historyKey === historyKey ? revealedTail.current : null;
  const tailStart = !conversationMode || scrollNavigation.hash || expandedTailHistoryKey === historyKey ? 0
    : tailRevealed ? tailRevealed.firstItemId === null ? 0
      : Math.max(0, displayedItems.findIndex((item) => item.id === tailRevealed.firstItemId))
    : scrollNavigation.hasSavedPosition ? 0
    : Math.max(0, displayedItems.length - INITIAL_CONVERSATION_TAIL_ITEMS);
  const olderConversationItemsDeferred = tailStart > 0;
  const tailFirstItemId = olderConversationItemsDeferred ? displayedItems[tailStart]!.id : null;
  useLayoutEffect(() => {
    // Once everything is drawn, nothing is left out again.
    if (historyRevealed && (revealedTail.current?.historyKey !== historyKey || tailFirstItemId === null)) {
      revealedTail.current = { historyKey, firstItemId: tailFirstItemId };
    }
  }, [historyRevealed, historyKey, tailFirstItemId]);
  useEffect(() => {
    if (!olderConversationItemsDeferred || !historyRevealed) return;
    let cancelled = false;
    let frameId: number | null = null;
    let timerId: ReturnType<typeof setTimeout> | null = null;
    const expand = () => {
      if (cancelled) return;
      startTransition(() => {
        setExpandedTailHistoryKey(historyKey);
      });
    };
    if (typeof window !== "undefined" && typeof window.requestAnimationFrame === "function") {
      frameId = window.requestAnimationFrame(() => {
        frameId = null;
        expand();
      });
    } else {
      timerId = setTimeout(expand, 0);
    }
    return () => {
      cancelled = true;
      if (frameId !== null && typeof window !== "undefined" && typeof window.cancelAnimationFrame === "function") {
        window.cancelAnimationFrame(frameId);
      }
      if (timerId !== null) clearTimeout(timerId);
    };
  }, [olderConversationItemsDeferred, historyRevealed, historyKey]);
  const initialPaintItems = useMemo(
    () => (tailStart > 0 ? displayedItems.slice(tailStart) : displayedItems),
    [displayedItems, tailStart],
  );
  const retryHistory = () => {
    onRetryInitialHistory?.();
    retryLogs?.();
    retryNativeEvents?.();
    for (const read of questionReads) if (read.isError) void read.refetch();
    void retryPlan();
  };

  const fastReplies = useMemo(() => {
    if (!projectedComments.some(comment => comment.origin === "fast_response" && !comment.deletedAt)) return undefined;
    const initial = runs.reduce<RunTranscriptSource | undefined>((first, run) =>
      !first || toMs(run.createdAt) < toMs(first.createdAt) ? run : first, undefined);
    // Only the run's known agent proves ownership. A display fallback does not.
    return {
      comments: commentsById, initialRunId: initial?.id, tailAgentId: runAgentId,
      tailRunId: recoveryOwnsStatus || stoppingReply || isUserStop(tailRunId ?? "") ||
        tailStatus === "failed" || tailStatus === "cancelled" ? null : tailRunId,
      segmentId: tailSegmentKey,
    };
  }, [projectedComments, commentsById, runs, runAgentId, tailRunId, tailSegmentKey, recoveryOwnsStatus, stoppingReply, isUserStop, tailStatus]);
  const renderTailHeader = (opening?: string) => <TaskChatRunnerHeader
    hasContent={taskChatRunHasContent(paperclipRunnerTimelineItems(tailItems))}
    runId={tailRunId}
    agentName={opening ? null : visibleTailAgentName}
    agentIcon={visibleTailAgentIcon}
    agent={tailAgent ?? (tailAgentId ? { id: tailAgentId } : undefined)}
    status={optimisticRunnerStartup ? "queued" : tailStatus}
    personStopped={isUserStop(tailRunId ?? "")}
    working={optimisticRunnerStartup ? requestWorking : undefined}
    execution={!optimisticRunnerStartup && !tailHasFinalResponse && !tailFinalStreaming && !tailTerminal && liveRun?.id === tailRunId ? tailExecution : null}
    preparationLabel={tailProgressLabel ?? tailPreparationLabel ?? (optimisticRunnerStartup ? requestLabel : liveRun && tailHasFinalResponse && (liveExecution?.phase === "finishing" || tailEntries.some((entry) => entry.kind === "run_terminal" && entry.runState === "succeeded")) ? "Answer ready · Saving…" : undefined)}
    startedAtMs={tailStartedAtMs}
    finishedAtMs={tailFinishedAtMs}
    continuedAfterSteering={tailContinued}
    statusContent={tailRunSource?.adapterType !== "paperclip_runner" && !optimisticRunnerStartup && !tailProgressLabel && !tailPreparationLabel && !stoppingReply && !isTerminalRunStatus(tailStatus) ? (
      <TaskChatLiveRunPill runId={tailRunId} status={tailStatus} execution={!tailHasFinalResponse && !tailFinalStreaming && !tailTerminal && liveRun?.id === tailRunId ? tailExecution : null}
        startedAtMs={tailStartedAtMs} finishedAtMs={tailFinishedAtMs} toolSummary={tailToolSummary} />
    ) : undefined}
  />;

  const queuedMessagesScopeKey = issueId ?? "__default__";
  const [queuedMessagesActivatedKey, setQueuedMessagesActivatedKey] = useState<string | null>(null);
  useEffect(() => {
    if (hasBacklog && queuedMessagesActivatedKey !== queuedMessagesScopeKey) {
      setQueuedMessagesActivatedKey(queuedMessagesScopeKey);
    }
  }, [hasBacklog, queuedMessagesActivatedKey, queuedMessagesScopeKey]);
  const discardQueuedComment = async (commentId: string, revision: string) => {
    if (commentId.startsWith("optimistic-")) {
      if (!onCancelQueued)
        throw new Error("Discard is unavailable.");
      onCancelQueued(commentId);
      return;
    }
    if (!onDiscardQueuedComment)
      throw new Error("Discard is unavailable.");
    const target = queuedMessageQueue?.state === "deferred" && queuedMessageQueue.queueId
      ? queuedMessageQueue.targetRunId : null;
    const requestId = queuedMessageQueue?.entries.find(entry => entry.comment.id === commentId)?.comment.clientRequestId;
    if (target && requestId && !liveRun) {
      setStatusSend(current => current?.clientRequestId === requestId
        ? { ...current, deferredRunId: target } : current);
    }
    await onDiscardQueuedComment(commentId, revision);
    if (queuedEdit?.commentId === commentId)
      settleQueuedEdit();
  };
  // Fork: a message that waits in the log keeps its actions on the message itself, until the agent has it. The strip still
  // owns the queue: it says what may be done now, with its own guards, and does it (TaskChatQueuedMessages, onRowActions).
  // Null while nothing waits, so that a streaming reply redraws no message for this.
  const [queuedRowActions, setQueuedRowActions] = useState<QueuedRowActions | null>(null);
  const offersOwnMessageActions = Boolean(waitingInLogCommentIds.size) && !stopPending && !stoppingReply && !composerPause;
  const nextQueuedId = queuedMessageQueue?.entries[0]?.comment.id;
  const nextQueuedHasFiles = Boolean(nextQueuedId && attachments?.some(attachment => attachment.issueCommentId === nextQueuedId));
  const nextQueuedWithdrawn = queuedInterruptUnavailableReason(queuedMessageQueue?.entries[0]?.comment.chatDeliveryIntent);
  const replyingRunId = statusLineRun?.id; // the reply the page shows at work
  const ownMessageActions = useMemo(() => {
    if (!offersOwnMessageActions || !queuedMessageQueue?.queueId || !queuedRowActions) return null;
    const { entries, targetRunId } = queuedMessageQueue;
    const firstTurnIds = new Set(queuedMessageQueue.firstTurnCommentIds);
    const { busy, run } = queuedRowActions;
    return (item: TaskChatMessageItem) => {
      const entry = waitingInLogCommentIds.has(item.id) ? entries.find(({ comment }) => comment.id === item.id) : undefined;
      if (!entry || entry.comment.authorUserId !== currentUserId) return null;
      // Only the next message in line can be delivered by hand.
      const isNext = item.id === nextQueuedId;
      const offered = isNext ? queuedRowActions.delivery(item.id) : null;
      const delivery = offered === "steer" && nextQueuedHasFiles ? "interrupt" : offered;
      const countdown = queuedRowActions.countdown(item.id);
      return {
        always: countdown ? <TaskChatSendCountdown messageId={item.id} deadline={countdown.deadline} onCancel={countdown.cancel} />
          : delivery === "send" ? <TaskChatSendWaitingMessage messageId={item.id} busy={busy} atOnce={isUserStop(newestLinkedRunId ?? "")}
          onSend={() => run(item.id, "interrupt")} />
          // The server marks this message as held.
          : entry.automaticHold === "next_run" && !entry.steeringPending && !firstTurnIds.has(item.id) &&
            targetRunId && targetRunId === replyingRunId
            ? <span className="px-1 text-(length:--text-micro) text-muted-foreground">Waiting</span> : undefined,
        onHover: <TaskChatWaitingMessageActions messageId={item.id} busy={busy}
          onSteer={delivery === "steer" ? () => run(item.id, "steer") : undefined}
          onInterrupt={delivery === "interrupt" && targetRunId && !nextQueuedWithdrawn ? () => run(item.id, "interrupt") : undefined}
          onMoveUp={(onReorderQueuedComments && queuedRowActions.moveUp(item.id)) || undefined}
          onEdit={entry.canEdit && onEditQueuedComment ? () => beginQueuedEdit(item.id) : undefined}
          onDelete={entry.canDiscard && onDiscardQueuedComment ? () => run(item.id, "discard") : undefined} />,
      };
    };
  }, [offersOwnMessageActions, queuedMessageQueue, queuedRowActions, waitingInLogCommentIds, currentUserId, nextQueuedId, nextQueuedHasFiles,
    nextQueuedWithdrawn, onReorderQueuedComments, onEditQueuedComment, onDiscardQueuedComment, beginQueuedEdit, isUserStop, newestLinkedRunId, replyingRunId]);
  // Fork: a message that this person's Stop gave back and no input box took (it was stopped on another device or the agent's page) still
  // stands in the thread like a sent one. One line says that it wasn't read, until a later start or the person's Retry takes it up.
  const notReadBeforeStop = useSameEntries(useMemo(() => new Set((linkedRuns ?? []).flatMap(stopped => {
    const stop = stopped.resultJson?.personStop as { userId?: unknown } | undefined;
    if (!currentUserId || stop?.userId !== currentUserId) return [];
    // The server's own repeat of the stopped start isn't asked for by anybody.
    const later = (linkedRuns as (typeof stopped & { retriedBy?: { kind: string } | null })[]).filter(run =>
      toMs(run.createdAt) > toMs(stopped.createdAt) && (!run.retryOfRunId || run.retriedBy?.kind === "person"));
    return (stopReturnedByRun.get(stopped.runId) ?? []).filter(id => {
      const comment = commentsById.get(id);
      return comment && !comment.deletedAt && comment.authorUserId === currentUserId && !restoredHere.has(id) && !inputHeardPoints.has(id) &&
        toMs(comment.updatedAt) <= Math.max(toMs(comment.createdAt), personStopPressedAtMs(stopped)) &&
        !later.some(run => run.retriedBy?.kind === "person" || run.wakeCommentId === id || run.wakeCommentIds?.includes(id));
    });
  })), [linkedRuns, currentUserId, stopReturnedByRun, commentsById, restoredHere, inputHeardPoints]));
  const stoppedMessageActions = useMemo(() => !notReadBeforeStop.size ? ownMessageActions : (item: TaskChatMessageItem) => !notReadBeforeStop.has(item.id)
    ? ownMessageActions?.(item) ?? null : { always: <span data-testid="task-chat-not-read" className="px-1 text-(length:--text-micro) text-muted-foreground">
      Not read before you stopped. Send it again if you still want it.</span> }, [notReadBeforeStop, ownMessageActions]);
  // Fork: a message that has waited for more than a minute says why, beside whatever its writer can still do with it.
  const messageActions = useMemo(() => !waitingReasons?.size ? stoppedMessageActions : (item: TaskChatMessageItem) => {
    const own = stoppedMessageActions?.(item) ?? null, reason = notReadBeforeStop.has(item.id) ? undefined : waitingReasons.get(item.id);
    return !reason ? own : { ...own, always: <>{own?.always}<span data-testid="task-chat-waiting-reason" className="px-1 text-(length:--text-micro) text-muted-foreground">{reason}</span></> };
  }, [waitingReasons, stoppedMessageActions, notReadBeforeStop]);
  const mountQueuedMessages =
    showComposer &&
    !composerPause &&
    (hasBacklog || queuedMessagesActivatedKey === queuedMessagesScopeKey);

  const QueuedMessagesComponent = resolvedTaskChatQueuedMessages ?? LazyTaskChatQueuedMessages;

  const noticeInDock = uiRefresh && showComposer && !composerPause && !!composerTakeover;
  const assigneeNotice = assignedAgentForNotice && !isTerminalIssueStatus(issueStatus) &&
    (companyState === "stopped" || assignedAgentForNotice.status === "paused") ? (
    <div className={cn("mx-auto w-full max-w-(--tc-shell-max-w) px-4 pt-2",
      !noticeInDock && "md:mb-[calc(var(--task-composer-dock-height)+var(--task-chat-status-space))]", ANALYTICS_MASK_CLASS)}>
      <IssueAssigneePausedNotice
        agent={assignedAgentForNotice}
        companyState={companyState}
        issueStatus={issueStatus}
        onResume={onResumeAssignee}
        resuming={resumeAssigneePending}
        paused={assigneePaused}
      />
    </div>
  ) : null;

  const thread = (
    <TaskChatAnswerPlacementProvider answers={savedAnswerPlacements} boundaries={heardPoints} itemRuns={placementItemRuns} runIdentities={placementRunIdentities}>
    <TaskChatInterruptedRuns.Provider value={interruptedRuns}><TaskChatOpenAnswer.Provider value={openAnswer}>
    <TaskChatStatusContext.Provider value={statusLineRun?.id ?? null}>
    <TaskChatNewestMessage.Provider value={commentItems.findLast(item => item.kind === "message" && !item.optimistic)?.id}>
    <TaskChatQueuedLabel.Provider value={queuedLabelFor}><TaskChatOwnMessageActions.Provider value={messageActions}>
    <TaskChatRequestHistoryContext.Provider value={requestHistory}>
    <TaskChatQuestionInteractionsContext.Provider value={interactions ?? []}>
    <TaskChatSeenCardsContext.Provider value={seenCards}>
    <McpAppIssueProvider issueId={issueId} sendMessage={composerDisabledReason ? null : sendMcpAppMessage}>
    <ProviderToolIconsProvider companyId={companyId}>
    <ToolCallProgressProvider issueId={issueId}>
    <TaskChatExpansionState.Provider value={expansionState.current}>
      <TaskChatInitialOverflow.Provider value={Boolean(issueId) && historyRevealed && initialOverflowRef.current?.key === historyKey && initialOverflowRef.current?.overflow === true}>
      <TaskChatScrollReady.Provider value={scrollLayoutReady && !scrollTargetPending}>
        <TaskChatPresentationProvider
          mode={streamlinedUiEnabled ? "streamlined" : "production"}
        >
          <div
            className={cn(
              "relative flex min-h-0 flex-1 flex-col",
              // No replay mask here: every child below carries its own, so the
              // task description (work content) can show when allowed.
              isMobile && !historyRevealed && "task-chat-history-pending",
            )}
            data-testid="task-chat-thread" data-reserves-dock={assigneeNotice && !noticeInDock ? "" : undefined}
            data-mobile-chat-question={composerTakeover?.fitQuestion || undefined}
            data-status-active={Boolean(statusLine)}
            ref={historyShellRef}
          >
            {!historyRevealed ? (
              <div className={cn("absolute inset-0 z-10 overflow-hidden bg-background", ANALYTICS_MASK_CLASS)} data-testid="task-chat-history-loading">
                <TaskChatLoadingShell mobile={isMobile} streamlined={streamlinedUiEnabled}
                  status={showComposer && !holdSavedPaint && !sessionUnverified && continuationRun && !stoppingReply && !continuationOver
                    ? CONTINUATION_WAIT_LABEL : undefined} />
              </div>
            ) : null}
            <div
              className={cn(
                "relative flex min-h-0 flex-1 flex-col",
              )}
              aria-busy={!historyRevealed}
            >
              {connectionStatus === "online" && !historyRecoveryGrace && (historyError || historyStalled) ? (
                <div
                  role="status"
                  className={cn("absolute inset-x-0 top-0 z-20 mx-auto flex w-full max-w-(--tc-shell-max-w) items-center gap-2 border border-border bg-background px-4 py-2 text-sm text-muted-foreground", ANALYTICS_MASK_CLASS)}
                >
                  {historyError ? `Some task history could not be loaded. Missing: ${failedHistorySources.join(", ")}.` : "Some task history is still loading."}
                  {historyError ? (
                    <Button variant="ghost" size="sm" onClick={retryHistory}>
                      Retry
                    </Button>
                  ) : null}
                </div>
              ) : null}
              <div
                data-testid="task-chat-history-content"
                className={cn(
                  "flex min-h-0 flex-1 flex-col",
                  !historyRevealed && "invisible",
                )}
                inert={!historyRevealed}
              >
                <TaskChatSessionLogContext.Provider value={statusLineRun?.id ?? null}><TaskChatAnswerNoticeContext.Provider value={answerNotice}>
                {prepareInitialContent ? (
                  <>
                    {items.length === 0 && !tailRunId && !optimisticRunnerStartup && !(conversationMode && queuedMessageQueue) && !scrollingHistory?.hasMore ? (
                      <div
                        className={cn("min-h-0 flex-1 overflow-y-auto", ANALYTICS_MASK_CLASS)}
                      >
                        {pinnedThreadHeader || threadHeaderWithBlockers || pendingQuestions.isError || decisionReceipts.isError || decisionReceipts.hasNextPage || taskHandoffs.isError || taskHandoffs.hasNextPage ? (
                          <div
                            className={cn(
                              "mx-auto flex w-full max-w-(--tc-shell-max-w) flex-col gap-6 px-4",
                              isMobile ? "pt-4" : "pt-3",
                              streamlinedUiEnabled && "md:px-0",
                            )}
                            data-testid="task-chat-thread-header"
                          >
                            {pinnedThreadHeader}
                            {threadHeaderWithBlockers}
                            <CoordinatorChatQuestionStatus query={pendingQuestions} /><CoordinatorChatReceiptStatus query={decisionReceipts} scroll={!!scrollingHistory} />
                            <CoordinatorChatHandoffStatus query={taskHandoffs} scroll={!!scrollingHistory} />
                          </div>
                        ) : null}
                        {/* Only a first load says it is loading. Once this chat's
                            history has settled, a new task's reads (a fresh chat's first
                            send) keep the empty state until the message itself arrives. */}
                        <div role={historyPending && !historySettled ? "status" : undefined} className="px-3 py-10 text-center text-sm text-muted-foreground">
                          {historyPending && !historySettled ? "Loading task history…" : <TalkEmpty chat={Boolean(conversationMode)} otherwise={emptyMessage}
                            agent={currentAssigneeValue?.startsWith("agent:") ? agentMap?.get(currentAssigneeValue.slice(6)) : null} />}
                        </div>
                        {bottomBlockerLinks ? (
                          <div
                            className={cn(
                              "mx-auto w-full max-w-(--tc-shell-max-w) px-4 pb-4",
                              streamlinedUiEnabled && "md:px-0",
                            )}
                          >
                            {bottomBlockerLinks}
                          </div>
                        ) : null}
                      </div>
                    ) : (
                      <RunFileCardsContext.Provider value={runFileCards}>
                      <TaskChatThreadView
                        items={initialPaintItems}
                        historyVisible={historyRevealed}
                        onboardingWelcomeAnimation={props.onboardingWelcomeAnimation}
                        scrollingHistory={scrollingHistory}
                        pinnedInputIds={pinnedInputIds}
                        inputOrder={inputOrder}
                        inputHeardPoints={inputHeardPoints}
                        runOutputRuns={placementItemRuns}
                        transcriptKind={conversationMode ? "agent" : "task"}
                        entryFocusBlocked={Boolean(composerTakeover || composerPause || props.onboardingWelcomeAnimation)}
                        attachments={attachments}
                        header={pinnedThreadHeader ?? threadHeaderRest}
                        stickyHeader={Boolean(pinnedThreadHeader)}
                        headerDetails={pinnedThreadHeader ? threadHeaderRest : undefined}
                        renderInteraction={renderInteraction}
                        renderBrief={renderBrief}
                        replayMask
                        renderMessageActions={renderMessageActions}
                        renderQueuedAction={renderQueuedAction}
                        renderTurn={renderRunnerSegment}
                        turnInput={runnerTurnInput}
                        runnerSegmentRunIdByItemId={runnerSegmentRunIdByItemId}
                        renderStoppedRunPause={renderStoppedRunPause}
                        executionNotice={answerNotice && failureNotice ? { ...failureNotice, content: null } : failureNotice}
                        onTryAgainNoLiveExecutionPath={
                          retryAllowed && issueStatus === "blocked" &&
                          !requiresExecutionReconciliation(
                            props.recoveryAction?.cause,
                          ) &&
                          !linkedRuns?.some(
                            (run) => run.execution?.phase === "recovery_needed",
                          )
                            ? onTryAgainNoLiveExecutionPath
                            : undefined
                        }
                        tryAgainNoLiveExecutionPathPending={
                          tryAgainNoLiveExecutionPathPending
                        }
                        onRetryFailedRun={retryFailedRunHandler}
                        retryFailedRunId={retryFailedRunId}
                        onOpenSkill={onOpenSkill}
                        onOpenBrowser={onOpenBrowser}
                        companyId={companyId}
                        activeTailRunId={tailRunId}
                        fastReplies={fastReplies}
                        tail={(tailOpening) => {
                          const tailUsesRunner = tailRunSource?.adapterType === "paperclip_runner" || optimisticRunnerStartup || tailBeforeTurn ||
                            (tailOpening && tailItems.some(item => item.kind === "message" && item.channel === "final" && item.text.trim()));
                          const tailHeader = renderTailHeader(tailOpening);
                          return (tailRunId && !tailSegmentSettled && !recoveryOwnsStatus &&
                            (!tailUsesRunner || visibleThreadItems.length < threadItems.length || taskChatRunHasContent(paperclipRunnerTimelineItems(tailItems)) ||
                              tailPendingWait || tailActivityUnavailable && statusLineRun?.id !== tailRunId ||
                              isTerminalRunStatus(tailStatus) && tailStatus !== "succeeded")) ||
                          tailSuggestionItems.length > 0 || bottomBlockerLinks ? (
                            <>
                              {!tailSegmentSettled && !recoveryOwnsStatus && tailRunId ? (
                                <div className="group/runner" data-testid="task-chat-live-transcript">
                                  {tailEntries.length > 0 && cutLogRunIds.has(tailRunId) && !cutLogNoteRunIds.has(tailRunId)
                                    ? <TaskChatMarker item={cutLogNote(tailRunId)} /> : null}
                                  <TaskChatShimmerScope items={tailItems}>
                                  {!tailUsesRunner ? tailHeader : null}
                                  {tailUsesRunner ? (
                                    <TaskChatRunnerTurn
                                      key={tailSegmentKey}
                                      showHeader={false}
                                      header={tailHeader}
                                      fastReplyText={tailOpening}
                                      renderFastReplyActions={renderMessageActions}
                                      turnId={tailPartId(tailSegmentIndex)}
                                      preparationLabel={tailProgressLabel ?? tailPreparationLabel ?? (optimisticRunnerStartup ? requestLabel : undefined)}
                                      runId={tailRunId}
                                      execution={
                                        // While the answer itself streams the reply is Working, whatever the label poll says.
                                        // Once the run's own end is in, the server is saving it: its unleased 'Confirming execution' is not a reconnect.
                                        pendingRunWaitLabel(tailStatus, tailExecution) ||
                                        (!tailHasFinalResponse && !tailFinalStreaming && !tailTerminal && liveRun?.id === tailRunId)
                                          ? tailExecution
                                          : null
                                      }
                                      agentName={visibleTailAgentName}
                                      agentIcon={visibleTailAgentIcon}
                                      agent={tailAgent ?? (tailAgentId ? { id: tailAgentId } : undefined)}
                                      workHistory={tailRunId && compactNativeRunIds.has(tailRunId) ? {
                                        label: compactWorkLabel(linkedRunMetaById.get(tailRunId)?.workPreview, tailTimelineAnchors.at(-1)),
                                        runId: tailRunId,
                                        inspect: inspectRun,
                                        compact: tailHistoryPreview && {
                                          ...tailHistoryPreview, startMs: tailTimelineAnchors.at(-1) ?? -Infinity, endMs: Infinity,
                                        },
                                      } : undefined}
                                      items={tailItems}
                                      nativeStopMarkerId={tailIsStopMarker ? tailFinalRef.current.item?.id : undefined}
                                      unsavedNativeFinalIds={tailUnsavedNativeFinalIds}
                                      readReceipt={tailReadReceipt}
                                      startupStage={liveRun?.id === tailRunId && "startupStage" in liveRun ? liveRun.startupStage ?? null : null}
                                      startupSessionResumed={liveRun?.id === tailRunId && "startupSessionResumed" in liveRun && liveRun.startupSessionResumed === true}
                                      allowSummaryFallback={!paperclipRunnerTail ||
                                        terminalHydratedRunIds.has(tailRunId ?? "") ||
                                        tailEntries.some((entry) => entry.kind === "run_terminal")}
                                      personStopped={isUserStop(tailRunId ?? "")}
                                      stopReturnNotice={isUserStop(tailRunId ?? "") ? stopReturnNoticeByRun.get(tailRunId ?? "") : undefined}
                                      status={
                                        optimisticRunnerStartup
                                          ? "queued"
                                          : tailStatus
                                      }
                                      startedAtMs={tailStartedAtMs}
                                      finishedAtMs={tailFinishedAtMs}
                                      finalRunClock={(tailStatus === "succeeded" || !isTerminalRunStatus(tailStatus)) && useTailRunClock ? runClocksById.get(tailRunId) : undefined}
                                      activityUnavailable={tailActivityUnavailable}
                                      awaitingContinuation={
                                        paperclipRunnerTailAwaitingContinuation
                                      }
                                      pendingWaitLabel={tailPendingWait}
                                      continuationLabel={tailContinuationLabel}
                                      waitSummary={acceptedSemanticResultSummary(
                                        tailRunId ? linkedRunMetaById.get(tailRunId)?.resultJson : null,
                                      )}
                                      continuedAfterSteering={tailContinued}
                                      onRuntimeRequestDecision={
                                        handleRuntimeRequestDecision
                                      }
                                    />
                                  ) : (
                                    <TaskChatShimmerScope items={tailItems}>
                                      <McpAppTurnViews runId={tailRunId} refreshKey={mcpAppRunRefreshKey(tailItems, tailStatus)} />
                                      <TaskChatLiveTail
                                        items={tailItems}
                                        emptyMessage={
                                          tailStatus === "queued"
                                            ? undefined
                                            : (liveRun && liveRun.id === tailRunId
                                                ? liveRun.currentStatusMessage
                                                : null) ||
                                              (tailStatus === "failed"
                                                ? linkedRunMetaById.get(tailRunId ?? "")?.errorCode?.startsWith("workspace_git_scan_")
                                                  ? "Workspace setup failed before the agent started."
                                                  : "This run stopped before a response was available. Review the task’s connection or recovery action below."
                                                : "Waiting for transcript...")
                                        }
                                      />
                                      {isTerminalRunStatus(tailStatus) ? <TaskChatAnswerFooter runId={tailRunId} failed={tailStatus !== "succeeded" && !isUserStop(tailRunId ?? "")} cancelled={tailStatus === "cancelled"}
                                        duration={formatAnswerDuration(tailStartedAtMs == null || tailFinishedAtMs == null ? null : tailFinishedAtMs - tailStartedAtMs)}
                                        state={answerEndState({ duration: formatAnswerDuration(tailStartedAtMs == null || tailFinishedAtMs == null ? null : tailFinishedAtMs - tailStartedAtMs),
                                          failed: tailStatus !== "succeeded", cancelled: tailStatus === "cancelled", personStopped: isUserStop(tailRunId ?? "") })}
                                        at={tailFinishedAtMs} copyText={answerCopyText(tailItems)} /> : null}
                                      <Suspense fallback={null}>
                                        <LazyPluginChatTurnEmbeds runId={tailRunId} />
                                      </Suspense>
                                    </TaskChatShimmerScope>
                                  )}
                                  </TaskChatShimmerScope>
                                </div>
                              ) : null}
                              {requestRun && requestPending && !heldRequestVisible && !optimisticRunnerStartup && !recoveryOwnsStatus && !requestHasTurnSlot ? <div data-testid="task-chat-live-transcript">
                                <TaskChatShimmerScope items={[]}><TaskChatRunnerHeader status="queued" startedAtMs={null}
                                  agentName={tailAgent?.name} agent={tailAgent} working={requestWorking} preparationLabel={requestLabel} /></TaskChatShimmerScope>
                              </div> : null}
                              {tailSuggestionItems.map(item => (
                                <div key={item.id} data-thread-anchor={item.id} data-thread-item-kind={item.kind} className="mt-4">
                                  {item.kind === "interaction" ? renderInteraction(item) : null}
                                </div>
                              ))}
                              {bottomBlockerLinks}
                            </>
                          ) : null;
                        }}
                        contentKey={`${autoFollowContentKey}:${historyRevealed}:${Boolean(blockedChatNotice)}`}
                        // An explicit reopen, unlike a card switch, follows the bottom if the reader was near it.
                        followKey={composerTakeover?.openRequests || localStatusSend?.clientRequestId}
                        className={isMobile ? undefined : "pt-3"}
                      />
                      </RunFileCardsContext.Provider>
                    )}
                  </>
                ) : null}
                </TaskChatAnswerNoticeContext.Provider></TaskChatSessionLogContext.Provider>
              </div>
            </div>
            {!noticeInDock && assigneeNotice}
            {!showComposer ? <div className="mx-auto w-full max-w-(--tc-shell-max-w) px-4">{statusLine}{composerDisabledReason ? <p role="status" className="py-3 text-sm text-muted-foreground">{composerDisabledReason}</p> : null}</div> : null}
            {showComposer ? (
              <TaskChatComposerDock mobile={isMobile} streamlined={streamlinedUiEnabled} concealed={!historyRevealed} inactive={props.composerInactive}>
                {prepareInitialContent ? (
                  <>
                    {composerAccessory}
                    {dismissError ? <p role="alert" className="text-sm text-destructive">{dismissError}</p> : null}
                    {tailTurnStatus ? (
                      <TaskChatTurnStatusIsland
                        key={tailRunId ?? "turn-status"}
                        model={tailTurnStatus}
                        defaultCollapsed={isMobile}
                        compact={composerTakeover != null || pendingRuntimeRequest != null}
                      />
                    ) : null}
                    <RunnerGoalWidget control={runnerGoal} />
                    <div
                      className="relative isolate flex flex-col"
                      data-testid="task-chat-composer-stack"
                    >
                      {noticeInDock && assigneeNotice}
                      {/* The reply's live state leads the stack, so the queued strip stays fused to the composer below it. */}
                      {statusLine}
                      <Suspense fallback={null}>
                        {mountQueuedMessages ? <QueuedMessagesComponent
                          attachments={attachments}
                          agentStarting={tailBeforeTurn && queuedMessageQueue?.targetRunId === tailRunId}
                          joinsLiveReply={queueJoinsLiveReply}
                          stopPending={stopPending || stoppingReply}
                          conversationMode={conversationMode}
                          heldRequest={heldRequestVisible}
                          executionRecoveryPending={executionRecoveryPending}
                          key={issueId}
                          queue={visibleQueuedMessageQueue}
                          chatAnswerReader={conversationMode && !stopPending && !stoppingReply && !executionRecoveryPending ? answerReaderName : undefined}
                          chatReplyUnderway={runLineShown && statusLineRun?.status === "running" && !statusLineBeforeTurn}
                          hiddenCommentIds={hiddenQueuedCommentIds}
                          currentUserId={currentUserId}
                          agentMap={agentMap}
                          userLabelMap={userLabelMap}
                          userProfileMap={userProfileMap}
                          onEdit={beginQueuedEdit}
                          editingCommentId={queuedEdit?.commentId ?? null}
                          autoSteerDelayMs={stopPending || stoppingReply || props.composerInactive ? null : browserSteerDelayMs}
                          attemptedAutoSteerKeys={queuedMessageAutoSteerDelayMs ? autoSteerChoices.attempted : attemptedAutoSteer.current}
                          cancelledAutoSteerIds={autoSteerChoices.cancelled}
                          autoSteerCommentIds={locallySubmittedCommentIds}
                          onReorder={async (orderedCommentIds, revision) => {
                            if (!onReorderQueuedComments)
                              throw new Error("Queue reordering is unavailable.");
                            await onReorderQueuedComments(
                              orderedCommentIds,
                              revision,
                            );
                          }}
                          onSteer={async (commentId, revision, automatic) => {
                            if (!onSteerQueuedComment)
                              throw new Error("Steering is unavailable.");
                            return onSteerQueuedComment(commentId, revision, automatic);
                          }}
                          onInterrupt={
                            onInterruptQueued && queuedMessageQueue?.queueId
                              ? async (commentId) => {
                                  if (!conversationMode) return onInterruptQueued(queuedMessageQueue.targetRunId);
                                  const witness = queuedInterruptWitness(queuedMessageQueue, commentId);
                                  return onInterruptQueued(witness.target.targetRunId, witness);
                                }
                              : undefined
                          }
                          onDiscard={discardQueuedComment}
                          onRowActions={conversationMode ? setQueuedRowActions : undefined}
                        /> : null}
                      </Suspense>
                      <div className="relative z-10">
                        <TaskChatComposer
                          composerRef={composerRef}
                          currentIssueId={issueId}
                          onAdd={handleThreadAdd}
                          modelRetryControl={props.modelRetryControl}
                          deliveryRun={conversationMode && onInterruptQueued && liveRun?.status === "running" && !tailEnded && !stopPending && !stoppingReply
                            ? { id: liveRun.id, canSteer: props.chatSteeringDisposition === "available", waitsForReply: props.chatSteeringDisposition === "unsupported", hasBacklog,
                              steersByDefault: !queuedMessageAutoSteerDelayMs && textCanJoin,
                              offersSteer: textCanJoin && (props.chatSteeringDisposition === "available" ||
                                props.chatSendWouldSteer === true || !chatDeliveryHeld),
                              // The agent's own default for a plain Send while it works; Steer (or none saved) keeps today's choice.
                              defaultMode: assigneeChatDelivery === "steer" ? undefined : assigneeChatDelivery,
                              // A saved default the page holds back would still apply on the server: Steer is posted explicitly.
                              postSteer: assigneeNeedsExplicitSteer } : undefined}
                          onRetainedSubmissionChange={onRetainedSubmissionChange}
                          onRestoreReady={onRestoreReady}
                          resubmittedCommentIds={resubmittedCommentIds}
                          confirmedSubmissionIds={new Set(comments.filter((comment) =>
                            comment.authorUserId === currentUserId && comment.clientRequestId &&
                            !comment.id.startsWith("optimistic-")
                          ).map((comment) => comment.clientRequestId!))}
                          onStop={stopEarlierTurn ?? handleCancelRun}
                          confirmedStoppedRunIds={confirmedStoppedRunIds}
                          stopPending={stoppingReply}
                          stopScope={stopScope}
                          workMode={issueWorkMode}
                          onWorkModeChange={onWorkModeChange}
                          disabled={Boolean(runtimeComposerDisabledReason)}
                          disabledReason={runtimeComposerDisabledReason}
                          resendHeld={props.composerInactive}
                          onAttachImage={onAttachImage}
                          onImageUpload={imageUploadHandler}
                          mentions={mentions}
                          enableReassign={enableReassign}
                          conversationMode={conversationMode}
                          reassignOptions={reassignOptions}
                          agentMap={agentMap}
                          modelAgents={agentMap}
                          userProfileMap={userProfileMap}
                          currentAssigneeValue={currentAssigneeValue}
                          suggestedAssigneeValue={composerSuggestedAssignee}
                          companyId={companyId}
                          assigneeAdapterOverrides={assigneeAdapterOverrides}
                          onPendingAssigneeChange={setPendingComposerAssignee}
                          issueStatus={issueStatus}
                          mobile={isMobile}
                          draftKey={draftKey}
                          queuedEdit={queuedEdit}
                          onQueuedEditChange={changeQueuedEdit}
                          onSaveQueuedEdit={saveQueuedEdit}
                          onCancelQueuedEdit={settleQueuedEdit}
                          pause={composerPause}
                          takeover={composerTakeover}
                          onWelcomeChoicesRevealed={historyRevealed && selectedPendingInput?.kind === "durable"
                            && isOnboardingWelcomeChoice(selectedPendingInput.interaction)
                            && props.onboardingWelcomeAnimation?.phase === "choices"
                            ? props.onboardingWelcomeAnimation.onComplete : undefined}
                          runnerGoalCapability={runnerGoal.data?.capability ?? null}
                          onRunnerGoalCommand={runnerGoal.executeComposerCommand}
                          onRunnerGoalReassign={reassignForRunnerGoal}
                          pendingTakeover={
                            pendingReminderInputs.length > 0
                              ? {
                                  count: pendingReminderInputs.length,
                                  label: `${pendingReminderInputs.length} pending input${pendingReminderInputs.length === 1 ? "" : "s"}`,
                                  onOpen: openPendingTakeover,
                                }
                              : null
                          }
                        />
                      </div>
                    </div>
                    {footer}
                  </>
                ) : null}
              </TaskChatComposerDock>
            ) : null}
          </div>
        </TaskChatPresentationProvider>
      </TaskChatScrollReady.Provider>
      </TaskChatInitialOverflow.Provider>
    </TaskChatExpansionState.Provider>
    </ToolCallProgressProvider>
    </ProviderToolIconsProvider>
    </McpAppIssueProvider>
    </TaskChatSeenCardsContext.Provider>
    </TaskChatQuestionInteractionsContext.Provider>
    </TaskChatRequestHistoryContext.Provider>
    </TaskChatOwnMessageActions.Provider></TaskChatQueuedLabel.Provider>
    </TaskChatNewestMessage.Provider>
    </TaskChatStatusContext.Provider>
    </TaskChatOpenAnswer.Provider></TaskChatInterruptedRuns.Provider>
    </TaskChatAnswerPlacementProvider>
  );
  const scoped = <ReasoningDisplayAgentContext.Provider value={issueAssigneeAgentId}>
    <TaskRetryRevealContext.Provider value={historyRevealed}>{thread}</TaskRetryRevealContext.Provider></ReasoningDisplayAgentContext.Provider>;
  return toolDisplay ? <ToolDisplayContext.Provider value={toolDisplay}>{scoped}</ToolDisplayContext.Provider> : scoped;
}
