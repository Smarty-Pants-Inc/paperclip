import {
  hasVisibleRunAnswer,
  LEGACY_WITHHELD_RUN_COMMENT,
  presentationDecisionCommentId,
  semanticProgressCommentIds,
} from "@/lib/run-answer-visibility";
import { pendingRunWaitLabel, runWaitLabel } from "@/lib/run-wait-label";
import { TaskChatAnswerPlacementProvider, TaskChatCreditSealsContext, taskChatAuthoredAt, type SavedAnswerPlacement } from "./task-chat/TaskChatAnswerPlacement";
import { TaskChatAgentIdentity } from "./task-chat/TaskChatBubble";
import { imagePreparationReceiptIds } from "./task-chat/image-resources";
import type { ScrollingHistory } from "@/components/task-chat/TaskMessageScroller";
import { TaskChatShimmerScope } from "@/components/task-chat/TaskChatShimmer";
import { TaskChatStatusContext, TaskChatStatusLine, newestMessageStatus, type NewestChatInput, taskChatActivityLabel, taskChatTurnStart } from "@/components/task-chat/TaskChatStatusLine";
import { runStartupStageLabel } from "@/components/task-chat/run-startup-stage";
import { TaskChatSessionLogContext, taskChatRunHasContent } from "@/components/task-chat/TaskChatSessionLog";
import { useRunnerSubmission } from "@/hooks/useRunnerSubmission";
import { useCompanyLiveEvent, useHasCompanyLiveConnection } from "@/context/LiveUpdatesProvider";
import { TaskChatLoadingShell } from "@/components/task-chat/TaskChatLoadingShell";
import {
  ISSUE_DETAIL_CONTENT_PAINT_MARK,
  ISSUE_DETAIL_CONTENT_MEASURE,
  scheduleIssueDetailPaintMeasure,
  recordIssueDetailReadiness,
} from "@/lib/issue-detail-performance";
import { hasWorkspaceRestoreFailure } from "@paperclipai/shared";
import { workspaceRestoreMarkerDetail } from "@/lib/workspace-restore-marker";
import { credentialAccessNotice } from "@/lib/credential-access-notice";
import type { ActivityEvent, Issue, IssueQueuedCommentQueue, TaskBrowser } from "@paperclipai/shared";
import { useProjectCreatedItems } from "@/hooks/useProjectCreatedItems";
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
import { TaskChatExpansionState } from "@/components/task-chat/expansion-state";
import { TaskChatInitialOverflow, TaskChatScrollReady, taskChatHashAnchor, useTaskChatScrollNavigation } from "@/components/task-chat/scroll-navigation";
import {
  cloneElement,
  memo,
  useCallback,
  useContext,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type ComponentProps,
  type ReactNode,
} from "react";
import { createPortal } from "react-dom";
import {
  IssueAssigneePausedNotice,
  IssueChatThread,
} from "@/components/IssueChatThread";
import {
  useLiveRunTranscripts,
  type RunTranscriptSource,
} from "@/components/transcript/useLiveRunTranscripts";
import { useNativeRunTranscripts } from "@/components/transcript/useNativeRunTranscripts";
import { readTranscriptRequest } from "@/components/transcript/read-transcript-request";
import { TaskChatLiveTail } from "@/components/task-chat/TaskChatLiveTail";
import { TaskChatMarker } from "@/components/task-chat/TaskChatMarker";
import { McpAppIssueProvider } from "@/components/mcp-app/McpAppIssueContext";
import { ProviderToolIconsProvider } from "@/components/ProviderToolIcon";
import { McpAppTurnViews, mcpAppRunRefreshKey } from "@/components/mcp-app/McpAppTurnViews";
import { ToolCallProgressProvider } from "@/components/task-chat/tool-call-progress";
import { TaskChatAnswerFooter, TaskChatAnswerNoticeContext, answerEndState, answerCopyText, formatAnswerDuration } from "@/components/task-chat/TaskChatAnswerFooter";
import { TaskChatRunnerHeader, TaskChatRunnerTurn } from "@/components/task-chat/TaskChatRunnerTurn";
import { ExecutionBlockerNotice, nativeFailureNoticeRunId, isConversationRecovery, isPersonStoppedRun, isExecutionRetryRefused, executionFailureDetail, type ExecutionRefusalRemedyControls } from "./ExecutionBlockerNotice";
import type { TranscriptContentVersion, TranscriptEntry } from "@/adapters/types";
import { compactAdjacentErrors, isNoLiveExecutionPathNotice, isUnrecoveredFilesNotice } from "./task-chat/adjacent-errors";
import { partitionRunHealthItems } from "@/components/task-chat/TaskChatRunHealthBanner";
import {
  TaskChatTurnStatusIsland,
  taskChatTurnStatusModel,
} from "@/components/task-chat/TaskChatTurnStatusIsland";
import { commentsToTaskChatItems } from "@/components/task-chat/task-chat-adapter";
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
import { TaskChatInteractionCard } from "@/components/task-chat/TaskChatInteractionCard";
import { TaskChatProtocolCard, TaskChatQuestionInteractionsContext } from "@/components/task-chat/TaskChatProtocolCard";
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
import { TaskChatBubbleActions } from "@/components/task-chat/TaskChatBubbleActions";
import type {
  FeedbackVoteValue,
  IssueDocument,
  IssueThreadInteraction,
} from "@paperclipai/shared";
import {
  TaskChatThreadView,
  taskChatContentKey,
} from "@/components/task-chat/TaskChatThreadView";
import { TaskChatComposer } from "@/components/task-chat/TaskChatComposer";
import { TaskChatComposerDock } from "@/components/task-chat/TaskChatComposerDock";
import {
  RunnerGoalWidget,
  useRunnerGoalControl,
} from "@/components/task-chat/RunnerGoalWidget";
import { TaskChatQueuedMessages } from "@/components/task-chat/TaskChatQueuedMessages";
import { isRequestHeld, TaskChatStatusProvider, TaskStatusBoundary, TaskTerminalNoticeElection, TaskTerminalNoticePage, useTaskChatStatus } from "@/components/task-chat/TaskChatStatusContext";
import { useWaitingToStart } from "@/components/task-chat/useWaitingToStart";
import { QUEUED_MESSAGE_AUTO_STEER_DELAY_MS } from "@/components/task-chat/queued-message-auto-steer";
import { useSidebar } from "@/context/SidebarContext";
import { useStreamlinedUiEnabled } from "@/hooks/useStreamlinedUiEnabled";
import { useDismissedTaskQuestions } from "@/hooks/useDismissedTaskQuestions";
import { cn } from "@/lib/utils";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { Button } from "@/components/ui/button";
import { useIssuePlanDocument } from "@/hooks/useIssuePlanDocument";
import { isRedundantAiRecoveryNotice, latestSameRunHandoffTimestamp } from "@/lib/issue-chat-messages";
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
import { heartbeatsApi, type RuntimeRequestResolution } from "@/api/heartbeats";
import { issuesApi } from "@/api/issues";
import { activityApi } from "@/api/activity";
import { ApiError } from "@/api/client";
import { queryKeys } from "@/lib/queryKeys";
import { useQueries, useQueryClient } from "@tanstack/react-query";
import { useLocalCommentSendIds } from "@/hooks/useLocalCommentSendIds";
import { TaskChatPresentationProvider } from "@/components/task-chat/presentation-mode";
import { isRunStopConfirmed } from "@/lib/wait-for-stopped-runs";
import { taskStatusIconProps } from "@/lib/task-status-presentation";

const EMPTY_BROWSERS: TaskBrowser[] = [];
const COMPACT_RUN_LOG_READ_LIMIT_BYTES = 32_000;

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

function safeResourceHref(value: string | null | undefined): string | null {
  if (!value) return null;
  if (value.startsWith("/") || value.startsWith("#")) return value;
  try {
    const url = new URL(value);
    return url.protocol === "http:" || url.protocol === "https:" ? value : null;
  } catch {
    return null;
  }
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

function replyRunId(comment: TaskChatThreadProps["comments"][number] | undefined): string | null | undefined {
  return comment?.runId ?? comment?.createdByRunId ?? comment?.derivedCreatedByRunId;
}

// Without a completed-final receipt, only a terminal run's own saved reply
// can supply its end. A matching body or inferred run association is not proof.
function savedReplyEndMs(runId: string, status: string, comment: TaskChatThreadProps["comments"][number] | undefined): number | undefined {
  if (!isTerminalRunStatus(status) || !comment || comment.deletedAt || comment.authorType !== "agent" ||
      comment.presentation?.kind === "system_notice" ||
      !(comment.createdByRunId === runId || comment.clientRequestId?.startsWith(`native-final:${runId}:`))) return;
  const endMs = toMs(comment.createdAt);
  return endMs > 0 ? endMs : undefined;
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

function isRunnerResponseComment(params: {
  comment: TaskChatThreadProps["comments"][number];
  runId: string;
  runStartedAtMs: number | null;
  finalText: string | null;
}): boolean {
  const { comment, runId, runStartedAtMs, finalText } = params;
  if (comment.deletedAt || comment.authorType === "user") return false;
  const owner = replyRunId(comment);
  if (owner === runId) return true;
  if (owner || !finalText) return false;
  const commentAtMs = toMs(comment.createdAt);
  if (runStartedAtMs != null && commentAtMs < runStartedAtMs - 5_000)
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

export type TaskChatThreadProps = ComponentProps<typeof IssueChatThread> & {
  /** Existing host controls only; explicit server remedies still own visibility. */
  refusalRemedyControls?: ExecutionRefusalRemedyControls;
  onFailureNoticeChange?: (runId: string | null) => void;
  /** A person's Stop hands back the messages the agent hadn't taken (resultJson.personStop.returned). */
  onRestoreStoppedMessages?: (commentIds: readonly string[]) => Promise<boolean>;
  /** Placement belongs to the page; hidden queue entries still drive delivery. */
  sentCommentIds?: ReadonlySet<string>;
  hiddenThreadCommentIds?: ReadonlySet<string>;
  /** Per-message receipts accepted by the composer, scoped by task. */
  restoredStoppedCommentIds?: ReadonlySet<string>;
  hiddenQueuedCommentIds?: ReadonlySet<string>;
  onRetainedSubmissionChange?: (requestId: string | null) => void;
  onRestoreReady?: () => void;
  conversationMode?: boolean;
  creationActivity?: ActivityEvent[];
  createdTasks?: Issue[];
  compactHistory?: boolean;
  scrollingHistory?: ScrollingHistory;
  historyControl?: ReactNode;
  onExpandHistory?: () => void;
  initialHistoryPending?: boolean;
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

const TaskChatRunnerSegment = memo(function TaskChatRunnerSegment({ presentation, agentName, agentIcon, agent, personStopped, footerNotice, footerRetry, onRuntimeRequestDecision }: {
  presentation: Omit<ComponentProps<typeof TaskChatRunnerTurn>, "header" | "onRuntimeRequestDecision">;
  agentName: ComponentProps<typeof TaskChatRunnerTurn>["agentName"];
  agentIcon: ComponentProps<typeof TaskChatRunnerTurn>["agentIcon"];
  agent: ComponentProps<typeof TaskChatRunnerTurn>["agent"];
  personStopped: boolean;
  footerNotice?: ComponentProps<typeof TaskChatRunnerTurn>["footerNotice"];
  footerRetry?: ReactNode;
  onRuntimeRequestDecision: ComponentProps<typeof TaskChatRunnerTurn>["onRuntimeRequestDecision"];
}) {
  const hasContent = taskChatRunHasContent(paperclipRunnerTimelineItems(presentation.items)) || Boolean(presentation.finalResponse?.text.trim());
  return <TaskChatShimmerScope runId={presentation.runId} items={presentation.items}>
    {presentation.items.length > 0 || !presentation.preparationLabel
      ? <TaskChatRunnerTurn {...presentation} showHeader={false} agentName={agentName} agentIcon={agentIcon} agent={agent}
          header={<TaskChatRunnerHeader hasContent={hasContent} {...presentation} agentName={agentName} agentIcon={agentIcon} agent={agent} personStopped={personStopped} />}
          personStopped={personStopped} footerNotice={footerNotice} footerRetry={footerRetry}
          onRuntimeRequestDecision={onRuntimeRequestDecision} />
      : <TaskChatRunnerHeader hasContent={hasContent} {...presentation} agentName={agentName} agentIcon={agentIcon} agent={agent} personStopped={personStopped} />}
  </TaskChatShimmerScope>;
}, (previous, next) => previous.agentName === next.agentName && previous.agentIcon === next.agentIcon &&
  previous.personStopped === next.personStopped && previous.footerNotice === next.footerNotice && previous.footerRetry === next.footerRetry &&
  previous.onRuntimeRequestDecision === next.onRuntimeRequestDecision &&
  sameProjection(previous.agent, next.agent) && sameProjection(previous.presentation, next.presentation));

export function TaskChatThread(props: TaskChatThreadProps) {
  const { provided } = useTaskChatStatus();
  return provided ? <TaskChatThreadContent {...props} />
    : <TaskChatStatusProvider taskId={props.issueId ?? undefined} canRetry={props.interruption?.canRetry === true}>
        <TaskChatThreadContent {...props} />
      </TaskChatStatusProvider>;
}

function TaskChatThreadContent(props: TaskChatThreadProps) {
  const coordinatorEnabled = useCoordinatorPresentation();
  const { status: connectionStatus, recoveredAt } = useConnectivity();
  const historyRecoveryGrace = recoveredAt !== null && Date.now() - recoveredAt < 10_000;
  useSecondTick(connectionStatus === "online" && historyRecoveryGrace);
  const { enabled: streamlinedPreference } = useStreamlinedUiEnabled();
  const streamlinedUiEnabled = coordinatorEnabled || streamlinedPreference;
  const {
    initialHistoryPending = false,
    initialHistoryError = false,
    onRetryInitialHistory,
    comments: suppliedComments,
    interactions: storedInteractions,
    documents = [],
    workProducts = [],
    attachments = [],
    timelineEvents,
    issueId = null,
    agentMap,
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
    imageUploadHandler,
    mentions,
    enableReassign,
    conversationMode,
    reassignOptions,
    currentAssigneeValue,
    suggestedAssigneeValue,
    assigneeAdapterOverrides,
    issueStatus,
    issueAssigneeAgentId = null,
    onAcceptInteraction,
    onRejectInteraction,
    onSubmitInteractionAnswers,
    onCancelInteraction,
    onSkipInteraction,
    onSubmitInteractionVerdicts,
    externalReferences,
    threadHeader,
    browsers = EMPTY_BROWSERS,
    onOpenBrowser,
    hasOlderComments = false,
    issueBrief,
    feedbackVotes,
    feedbackDataSharingPreference = "prompt",
    feedbackTermsUrl = null,
    onVote,
    draftKey,
    onInterruptQueued,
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
    onRetainedSubmissionChange,
    onRestoreReady,
    onEditQueuedComment,
    onReorderQueuedComments,
    onSteerQueuedComment,
    queuedMessageAutoSteerDelayMs = QUEUED_MESSAGE_AUTO_STEER_DELAY_MS,
    onDiscardQueuedComment,
    blockedBy = [],
    blockerAttention,
    liveIssueIds,
    onResumeAssignee,
    resumeAssigneePending = false,
    onOpenSkill,
    onRestoreStoppedMessages,
  } = props;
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
    enabled: Boolean(issueId), staleTime: Infinity, retry: false,
  })) });
  const joinedQuestions = questionReads.map(read => read.data).filter((comment): comment is NonNullable<typeof comment> =>
    Boolean(comment && comment.issueId === issueId));
  const joinedQuestionKey = joinedQuestions.map(comment => `${comment.id}:${comment.updatedAt}`).join(",");
  const comments = useMemo<TaskChatThreadProps["comments"]>(() => [...suppliedComments, ...joinedQuestions]
    .sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt) || a.id.localeCompare(b.id)),
  // Query observers produce a fresh array; only changed server rows invalidate projection.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  [suppliedComments, joinedQuestionKey]);
  const commentsById = useMemo(() => new Map(comments.map(comment => [comment.id, comment])), [comments]);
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
  const retryRefusedRunIds = useMemo(() => {
    const ids = new Set((linkedRuns ?? []).filter(run => isExecutionRetryRefused(null, run.errorCode, run.resultJson)).map(run => run.runId));
    if (props.interruption?.observedRunId && isExecutionRetryRefused(props.interruption)) ids.add(props.interruption.observedRunId);
    return ids;
  }, [linkedRuns, props.interruption]);
  const newestLinkedRun = linkedRuns?.reduce<(typeof linkedRuns)[number] | undefined>((latest, run) =>
    !latest || toMs(run.createdAt) > toMs(latest.createdAt) ? run : latest, undefined);
  const retryAllowed = !isExecutionRetryRefused(props.interruption) &&
    !retryRefusedRunIds.has(props.interruption?.observedRunId ?? newestLinkedRun?.runId ?? "");
  const retryFailedRunHandler =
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
  const canRetryFailedRun = Boolean(retryFailedRunHandler);
  const queryClient = useQueryClient();
  const decisionReceipts = useCoordinatorChatDecisionReceipts(issueId, conversationMode);
  const pendingQuestions = useCoordinatorChatPendingQuestions(issueId, conversationMode);
  const taskHandoffs = useCoordinatorChatTaskHandoffs(issueId, conversationMode === true);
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
  const runnerGoal = useRunnerGoalControl(issueId, effectiveGoalAgentId);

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
  const queuedMessageQueue = queuedCommentQueue;
  const locallySubmittedCommentIds = useLocalCommentSendIds(companyId, issueId, queuedMessageQueue);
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
          .filter(entry => !sentCommentIds?.has(entry.comment.id))
          .map((entry) => entry.comment.id),
      ),
    [queuedMessageQueue, sentCommentIds],
  );
  const [queuedEdit, setQueuedEdit] = useState<{
    commentId: string;
    body: string;
    revision: string;
    stale?: boolean;
  } | null>(null);

  const beginQueuedEdit = useCallback(
    (commentId: string) => {
      const entry = queuedMessageQueue?.entries.find(
        (candidate) => candidate.comment.id === commentId,
      );
      if (!entry?.canEdit || !queuedMessageQueue) return;
      setQueuedEdit({
        commentId,
        body: entry.comment.body,
        revision: queuedMessageQueue.revision,
      });
    },
    [queuedMessageQueue],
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
        if (stale) {
          setQueuedEdit((current) =>
            current?.commentId === commentId
              ? { ...current, stale: true }
              : current,
          );
        }
        throw error;
      }
    },
    [onAdd, onEditQueuedComment, queuedEdit],
  );

  useEffect(() => {
    if (!queuedEdit || queuedEdit.stale) return;
    const targetStillQueued = queuedMessageQueue?.entries.some(
      (entry) => entry.comment.id === queuedEdit.commentId,
    );
    if (!targetStillQueued) {
      setQueuedEdit((current) =>
        current ? { ...current, stale: true } : current,
      );
    } else if (
      queuedMessageQueue &&
      queuedEdit.revision !== queuedMessageQueue.revision
    ) {
      // A concurrent reorder/edit refreshes the optimistic-lock token without
      // replacing the Markdown currently in the editor.
      setQueuedEdit((current) =>
        current
          ? { ...current, revision: queuedMessageQueue.revision }
          : current,
      );
    }
  }, [queuedEdit, queuedMessageQueue]);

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

  const linkedRunMetaById = useMemo(() => {
    const map = new Map<
      string,
      NonNullable<TaskChatThreadProps["linkedRuns"]>[number]
    >();
    for (const run of linkedRuns ?? []) map.set(run.runId, run);
    return map;
  }, [linkedRuns]);

  const statusRelevance = useMemo(
    () => taskChatStatusRelevance(issueStatus, [
      ...(linkedRuns ?? []).map((run) => ({ ...run, id: run.runId })),
      ...(liveRuns ?? []),
      ...(activeRun ? [activeRun] : []),
    ], props.recoveryAction),
    [issueStatus, linkedRuns, liveRuns, activeRun, props.recoveryAction],
  );

  const verificationCaveatsByRunId = useMemo(() => {
    const map = new Map<
      string,
      ReturnType<typeof acceptedSemanticResultVerificationCaveats>
    >();
    for (const run of linkedRuns ?? []) {
      const caveats = acceptedSemanticResultVerificationCaveats(run.resultJson);
      if (caveats.length > 0) map.set(run.runId, caveats);
    }
    return map;
  }, [linkedRuns]);

  // Historical placeholder comments remain untouched in storage. Projection
  // prefers the accepted semantic result so runs such as DOT-20 recover their
  // real upstream response without a data migration.
  const imageReceipts = useMemo(
    () => imagePreparationReceiptIds(comments, attachments, workProducts),
    [comments, attachments, workProducts],
  );
  const projectedComments = useMemo(
    () => {
      return comments.flatMap((comment) => {
        if (hiddenThreadCommentIds?.has(comment.id) || imageReceipts.has(comment.id)) return [];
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
    [comments, hiddenThreadCommentIds, interactions, linkedRunMetaById, statusRelevance, imageReceipts, props.interruption, retryRefusedRunIds],
  );

  const failureNoticeIds = useMemo(() => new Map(projectedComments.flatMap(comment => {
    const runId = nativeFailureNoticeRunId(comment);
    return runId && linkedRunMetaById.has(runId) ? [[runId, comment.id] as const] : [];
  })), [projectedComments, linkedRunMetaById]);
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

  const commentItems = useMemo(
    () =>
      commentsToTaskChatItems(projectedComments.map(comment =>
        comment.authorType === "user" && comment.conversationSessionGeneration != null
          ? { ...comment, conversationSessionGeneration: null } : comment), {
        agentMap,
        userLabelMap,
        userProfileMap,
        currentUserId,
        issueAssigneeAgentId,
        verificationCaveatsByRunId,
      }),
    [
      projectedComments,
      agentMap,
      userLabelMap,
      userProfileMap,
      currentUserId,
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
  // Every run we might need a transcript for (history + live), deduped by id.
  const runs = useMemo<RunTranscriptSource[]>(() => {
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
    if (activeRun) {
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

  const requestCommentByRun = useMemo(() => {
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
    const missing = runs.flatMap(run => {
      const commentId = requestCommentByRun.get(run.id);
      return commentId && !commentsById.has(commentId) && !isTerminalRunStatus(run.status) ? [commentId] : [];
    });
    const key = `${issueId}:${[...new Set(missing)].sort().join(",")}`;
    if (requestedMissingComments.current === key) return;
    requestedMissingComments.current = key;
    if (missing.length) void queryClient.invalidateQueries({ queryKey: queryKeys.issues.comments(issueId) }, { cancelRefetch: false });
  }, [issueId, runs, requestCommentByRun, commentsById, queryClient]);
  const [stoppedRunIds, setStoppedRunIds] = useState(() => new Set<string>());
  const [stoppingRunId, setStoppingRunId] = useState<string | null>(null);
  useEffect(() => {
    if (stoppingRunId && isTerminalRunStatus(terminalStatuses.get(stoppingRunId) ?? linkedRunMetaById.get(stoppingRunId)?.status ?? "")) {
      setStoppingRunId(null);
    }
  }, [stoppingRunId, terminalStatuses, linkedRunMetaById]);
  const isUserStop = useCallback((id: string) => {
    return stoppedRunIds.has(id) || isPersonStoppedRun(linkedRunMetaById.get(id));
  }, [linkedRunMetaById, stoppedRunIds]);
  // Retries of one request join runs; session continuity across new messages does not.
  const runChainIdsById = useMemo(() => {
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
      const request = requestCommentByRun.get(runId);
      const previousRequest = predecessorId && requestCommentByRun.get(predecessorId);
      const explicitRetry = !!predecessorId && explicitRetries.get(runId) === predecessorId;
      if (!explicitRetry && !(request && request === previousRequest)) {
        predecessors.delete(runId);
      }
    }
    const previousByComment = new Map<string, string>();
    const humanCommentIds = new Set(comments.filter(comment => comment.authorUserId && !comment.authorAgentId).map(comment => comment.id));
    for (const run of [...runs].sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt))) {
      const commentId = requestCommentByRun.get(run.id);
      if (!commentId || !humanCommentIds.has(commentId)) continue;
      if (previousByComment.has(commentId) && !explicitRetries.has(run.id)) predecessors.set(run.id, previousByComment.get(commentId));
      previousByComment.set(commentId, run.id);
    }
    // A failed continuous run may have taken this request by Steer, not at admission.
    const failedSteeringRuns = linkedRuns?.filter(candidate =>
      ["failed", "timed_out", "interrupted"].includes(candidate.status) && candidate.resultJson?.queuedSteeringAcknowledgements);
    for (const run of runs) {
      const request = requestCommentByRun.get(run.id);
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
    const replyOwners = new Set(runs.filter(run => hasVisibleRunAnswer(
      replyCommentsByRun.get(run.id) ?? [], run.id, linkedRunMetaById.get(run.id)?.resultJson,
    )).map(run => run.id));
    const chains = new Map<string, string[]>();
    for (const run of runs) {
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
  }, [runs, linkedRuns, liveRuns, activeRun, requestCommentByRun, linkedRunMetaById, comments, replyCommentsByRun, isUserStop]);

  // Pi's Stop (Esc): the messages it hadn't taken go back into the stopping person's input box, once.
  // Keyed on state (his returned messages still exist), so a reload or another of his devices restores too.
  const restoredStopCommentIds = useRef(new Set<string>());
  useLayoutEffect(() => {
    const availableIds = new Set(comments.filter(comment => !comment.deletedAt && comment.authorUserId === currentUserId).map(comment => comment.id));
    for (const meta of linkedRunMetaById.values()) {
      const stop = meta.resultJson?.personStop as { userId?: unknown; returned?: unknown } | undefined;
      if (!onRestoreStoppedMessages || !currentUserId || stop?.userId !== currentUserId) continue;
      const returned = Array.isArray(stop?.returned) ? stop.returned.filter((id): id is string =>
        typeof id === "string" && availableIds.has(id) && !restoredStopCommentIds.current.has(`${issueId}:${id}`)) : [];
      if (!returned.length) continue;
      // Track IDs, not runs: [a] arriving first must not complete receipt [a,b].
      const keys = returned.map(id => `${issueId}:${id}`);
      keys.forEach(key => restoredStopCommentIds.current.add(key));
      void onRestoreStoppedMessages(returned).then(done => {
        if (!done) keys.forEach(key => restoredStopCommentIds.current.delete(key));
      }, () => { keys.forEach(key => restoredStopCommentIds.current.delete(key)); });
    }
  }, [issueId, linkedRunMetaById, comments, currentUserId, onRestoreStoppedMessages]);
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
  const compactTranscriptDeferral = Boolean(props.compactHistory && !conversationMode && props.onExpandHistory && !scrollNavigation.hash);
  const deferredTranscriptRunIds = useMemo(() => {
    const deferred = new Set<string>();
    if (!compactTranscriptDeferral) return deferred;
    // The newest finished reply is what the person just saw: a reload keeps its words (moment 10),
    // even when its transcript misses the reveal budget (it stops holding the reveal and draws when it lands).
    const newestSucceededRunId = runs.filter(run => run.status === "succeeded" && run.createdAt)
      .sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt)).at(-1)?.id;
    for (const run of runs) if (slowSettledTranscriptRunIds.has(run.id) && run.id !== newestSucceededRunId) deferred.add(run.id);
    for (const run of runs) {
      // Native compact history now retains visible tools; a saved body alone
      // cannot stand in for the turn's activity after reload.
      if (run.runtimeMode === "native" || run.id === newestSucceededRunId) continue;
      if (requestedTranscripts.current.ids.has(run.id) || run.status !== "succeeded" ||
        !run.createdAt || toMs(run.createdAt) > openedAt) continue;
      const meta = linkedRunMetaById.get(run.id);
      if (acceptedSemanticResultDisposition(meta?.resultJson) === "yielded" ||
        interactions?.some(interaction => interaction.sourceRunId === run.id && interaction.status === "pending")) continue;
      if (hasVisibleRunAnswer(projectedComments, run.id, meta?.resultJson)) deferred.add(run.id);
    }
    return deferred;
  }, [issueId, runs, projectedComments, linkedRunMetaById, interactions, compactTranscriptDeferral, slowSettledTranscriptRunIds, openedAt]);
  const transcriptRuns = useMemo(() => runs.filter(run =>
    !deferredTranscriptRunIds.has(run.id) &&
    !(props.compactHistory && !conversationMode && props.onExpandHistory && !scrollNavigation.hash &&
      initialHistoryPending && isTerminalRunStatus(run.status) && !requestedTranscripts.current.ids.has(run.id)),
  ), [issueId, runs, deferredTranscriptRunIds, props.compactHistory, conversationMode, props.onExpandHistory, scrollNavigation.hash, initialHistoryPending]);
  useLayoutEffect(() => {
    for (const run of transcriptRuns) requestedTranscripts.current.ids.add(run.id);
  }, [transcriptRuns]);
  const nativeRuns = useMemo(
    () => transcriptRuns.filter((run) => run.runtimeMode === "native").map((run) => ({
      ...run,
      conversationOnly: Boolean(props.compactHistory && (!run.createdAt || new Date(run.createdAt).getTime() <= openedAt)),
    })),
    [transcriptRuns, props.compactHistory, openedAt],
  );
  const {
    transcriptByRun: nativeTranscriptByRun,
    activityLabelByRun: nativeActivityLabelByRun,
    errorsByRun: nativeTranscriptErrorsByRun,
    catchingUpRunIds: nativeCatchingUpRunIds,
    isInitialHydrating: nativeEventsAreInitiallyHydrating,
    hydratedRunIds: hydratedNativeRunIds,
    terminalHydratedRunIds,
    retry: retryNativeEvents,
  } = useNativeRunTranscripts(nativeRuns, { companyId });
  // Read both durable sources, including settled/compact reloads. Native history
  // existing is not evidence that its content is as recent as the saved log.
  const logRuns = transcriptRuns;
  // Native availability restrains repeat reads, never which hydrated logs the
  // freshness selector can see. A cold load still compares both durable sources.
  const settledNativeRunIds = new Set(nativeRuns.filter(run =>
    isTerminalRunStatus(run.status) && terminalHydratedRunIds.has(run.id) &&
    !nativeTranscriptErrorsByRun.has(run.id) && !nativeCatchingUpRunIds?.has(run.id) &&
    (nativeTranscriptByRun.get(run.id)?.length ?? 0) > 0,
  ).map(run => run.id));
  const {
    transcriptByRun: logTranscriptByRun,
    isInitialHydrating: logsAreInitiallyHydrating,
    hydratedRunIds: hydratedLogRunIds,
    truncatedRunIds,
    catchingUpRunIds: logCatchingUpRunIds,
    incompleteRunIds: incompleteLogRunIds,
    errorsByRun: logErrorsByRun,
    retry: retryLogs,
  } = useLiveRunTranscripts({ runs: logRuns, companyId, settledNativeRunIds, ...(props.compactHistory ? { logReadLimitBytes: COMPACT_RUN_LOG_READ_LIMIT_BYTES } : {}) });
  const historyKey = conversationMode && draftKey ? draftKey : issueId;
  const [expiredHistoryWait, setExpiredHistoryWait] = useState<{ historyKey: typeof historyKey } | null>(null);
  const historyWaitExpired = expiredHistoryWait !== null && expiredHistoryWait.historyKey === historyKey;
  const drawnByRunRef = useRef(new Map<string, TranscriptEntry[]>());
  const selectedTranscriptByRun = useMemo(() => {
    const next = new Map(logTranscriptByRun);
    for (const run of nativeRuns) {
      // A reload must not briefly draw the older source just because its HTTP
      // read won the race. Existing paint still bridges later refresh gaps.
      if ((!hydratedNativeRunIds.has(run.id) &&
        !(historyWaitExpired && isTerminalRunStatus(run.status) && !nativeEventsAreInitiallyHydrating)) ||
        (!["queued", "scheduled_retry"].includes(run.status) && !hydratedLogRunIds.has(run.id) && logsAreInitiallyHydrating)) {
        next.delete(run.id);
        continue;
      }
      const nativeTranscript = nativeTranscriptByRun.get(run.id) ?? [];
      const logTranscript = logTranscriptByRun.get(run.id) ?? [];
      const freshness = compareContentVersion(latestTranscriptContent(nativeTranscript), latestTranscriptContent(logTranscript));
      // Read cursors and output share native sequence numbers. A newer log
      // watermark must not replace that layout, including on settled reloads.
      // A failed native read still permits the durable log fallback below.
      const nativeDelivery = steeringDeliveryPoints(nativeTranscript);
      const hasReadLayout = nativeDelivery.byQuestion.size > 0 ||
        (freshness === 0 && nativeDelivery.hasInputs && containsPickerContent(nativeTranscript, logTranscript));
      // Derived only from this memo's output after commit (or that output's
      // retained paint through a read gap); this is the previous drawn source.
      const drawn = drawnByRunRef.current.get(run.id);
      // Recovery may trail agent prose or tool results already shown by the
      // fallback. Tool-result identity matters here, not parser formatting.
      const canReturnToNative = !hasReadLayout || !drawn?.length ||
        steeringDeliveryPoints(drawn).byQuestion.size > 0 || containsPickerContent(nativeTranscript, drawn);
      const ownsReadLayout = hasReadLayout && !nativeTranscriptErrorsByRun.has(run.id);
      if (canReturnToNative && nativeTranscript.length > 0 && (ownsReadLayout || !logTranscript.length || freshness > 0 ||
        (freshness === 0 && (containsTranscriptWords(nativeTranscript, logTranscript) ||
          // A bounded log can serialize the same tool result differently. At
          // the same content watermark, complete native history keeps its
          // chronology instead of replacing it with an already-covered tail.
          (truncatedRunIds.has(run.id) && hydratedNativeRunIds.has(run.id) &&
            // A held run can be fully paged without being terminal.
            (!isTerminalRunStatus(run.status) || terminalHydratedRunIds.has(run.id)) &&
            !nativeTranscriptErrorsByRun.has(run.id) && containsPickerContent(nativeTranscript, logTranscript))) &&
          (!nativeTranscriptErrorsByRun.has(run.id) || !containsTranscriptWords(logTranscript, nativeTranscript))))) {
        next.set(run.id, nativeTranscript);
      }
    }
    return next;
  }, [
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
        ? hydratedNativeRunIds.has(run.id) && !nativeTranscriptErrorsByRun.has(run.id)
        : hydratedLogRunIds.has(run.id) && !logErrorsByRun.has(run.id);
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
    (!hydratedLogRunIds.has(run.id) || (run.runtimeMode === "native" && !hydratedNativeRunIds.has(run.id))) &&
    !(hydratedNativeRunIds.has(run.id) && nativeTranscriptByRun.get(run.id)?.length) &&
    !rawTranscriptByRun.get(run.id)?.length &&
    !nativeTranscriptErrorsByRun.has(run.id) && !logErrorsByRun.has(run.id),
  ).map(run => run.id)), [transcriptRuns, historyWaitExpired, logsAreInitiallyHydrating,
    nativeEventsAreInitiallyHydrating, hydratedLogRunIds, hydratedNativeRunIds,
    nativeTranscriptByRun, rawTranscriptByRun, nativeTranscriptErrorsByRun, logErrorsByRun]);
  const heardProtocols = useRef<{ issueId: typeof issueId; nativeRead: Set<string>; inputAware: Set<string> }>({ issueId, nativeRead: new Set(), inputAware: new Set() });
  const deliveryPointsByRun = useMemo(() => new Map(runs.map(run => {
    const reads = [activeRun?.id === run.id ? activeRun : undefined,
      liveRuns?.find(live => live.id === run.id), linkedRunMetaById.get(run.id)];
    const start = reads.find(read => read?.startedAt)?.startedAt ?? reads.find(read => read?.createdAt)?.createdAt;
    const delivery = steeringDeliveryPoints(rawTranscriptByRun.get(run.id) ?? [], start ? toMs(start) : undefined);
    const saved = heardProtocols.current.issueId === issueId ? heardProtocols.current : undefined;
    // Hearing belongs to the run, not the selected source or read health.
    const hasInputs = delivery.hasInputs || steeringDeliveryPoints(nativeTranscriptByRun.get(run.id) ?? []).hasInputs ||
      steeringDeliveryPoints(logTranscriptByRun.get(run.id) ?? []).hasInputs || saved?.inputAware.has(run.id) === true;
    const nativeRead = saved?.nativeRead.has(run.id) ||
      (hydratedNativeRunIds.has(run.id) && !nativeTranscriptErrorsByRun.has(run.id));
    const pending = run.runtimeMode === "native" && !nativeRead;
    return [run.id, { ...delivery, hasInputs, protocol: hasInputs ? "INPUT_AWARE" : pending ? "PENDING" : delivery.protocol }];
  })), [issueId, runs, rawTranscriptByRun, activeRun, liveRuns, linkedRunMetaById,
    nativeTranscriptByRun, logTranscriptByRun, hydratedNativeRunIds, nativeTranscriptErrorsByRun]);
  useLayoutEffect(() => {
    const saved = heardProtocols.current.issueId === issueId ? heardProtocols.current : undefined;
    heardProtocols.current = { issueId,
      nativeRead: new Set([...(saved?.nativeRead ?? []), ...[...hydratedNativeRunIds].filter(id => !nativeTranscriptErrorsByRun.has(id))]),
      inputAware: new Set([...(saved?.inputAware ?? []), ...[...deliveryPointsByRun].filter(([, delivery]) => delivery.hasInputs).map(([id]) => id)]) };
  }, [issueId, deliveryPointsByRun, hydratedNativeRunIds, nativeTranscriptErrorsByRun]);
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

  // Saved credit also supplies the answer's stable drawing slot. For an
  // UNKNOWN run with an unread pinned input, wait for that same read before
  // exposing provisional answer words or sealing the status from a final.
  // Input-aware runs, opening inputs and runs without a pending input stream.
  const { transcriptByRun, creditedUnknownRunIds, creditHeldItems } = useMemo(() => {
    const transcriptByRun = new Map(rawTranscriptByRun);
    const creditedUnknownRunIds = new Set<string>();
    const creditHeldItems = new Set<string>();
    const savedKeys = comments.filter(comment => !comment.deletedAt && comment.authorType === "agent" &&
      comment.presentation?.kind !== "system_notice").flatMap(comment => {
      const key = nativeReplyKeysByCommentId.get(comment.id);
      return key ? [{ ...key, atMs: toMs(comment.createdAt) }] : [];
    });
    const liveOwners = runs.filter(run => !isTerminalRunStatus(run.status) &&
      (!issueAssigneeAgentId || linkedRunMetaById.get(run.id)?.agentId === issueAssigneeAgentId))
      .sort((a, b) => toMs(b.createdAt) - toMs(a.createdAt));
    const queuedTargets = new Map([...(queuedMessageQueue?.entries ?? []), ...(queuedMessageQueue?.pendingQueue?.entries ?? [])]
      .map(entry => [entry.comment.id, queuedMessageQueue?.targetRunId]));
    for (const run of liveOwners) {
      if (deliveryPointsByRun.get(run.id)?.protocol !== "UNKNOWN") continue;
      const entries = rawTranscriptByRun.get(run.id) ?? [];
      const pending = comments.filter(comment => {
        if (comment.deletedAt || comment.authorType !== "user" || returnedCommentIds.has(comment.id) ||
            toMs(comment.createdAt) <= toMs(run.createdAt) || requestCommentByRun.get(run.id) === comment.id ||
            linkedRunMetaById.get(run.id)?.firstTurnCommentIds?.includes(comment.id) ||
            (comment.consumedByRunId === run.id && !comment.steeredIntoRunId)) return false;
        const ackOwner = entries.some(entry => entry.steeringEvent?.kind === "ack" && entry.steeringEvent.commentId === comment.id) ? run.id : undefined;
        const owner = comment.steeredIntoRunId ?? comment.consumedByRunId ?? comment.queueTargetRunId ??
          queuedTargets.get(comment.id) ?? ackOwner ?? liveOwners.find(candidate => toMs(candidate.createdAt) < toMs(comment.createdAt))?.id;
        return owner === run.id;
      });
      if (!pending.length) continue;
      const saved = savedKeys.filter(key => key.runId === run.id);
      transcriptByRun.set(run.id, entries.filter(entry => {
        // A completed progress item is now known not to be this answer.
        if (entry.kind !== "assistant" || (entry.channel !== "final" && (!entry.delta || entry.completedAt))) return true;
        const authoredAt = toMs(entry.firstSeenAt ?? entry.ts);
        // Previously credited inputs no longer pin subsequent prose. Nor may
        // a new send retract words authored before that send.
        if (!pending.some(comment => toMs(comment.createdAt) <= authoredAt && !saved.some(key =>
          key.atMs < authoredAt && key.itemId !== entry.itemId && key.questionIds.includes(comment.id)))) return true;
        if (entry.itemId) creditHeldItems.add(`${run.id}:${entry.itemId}`);
        const ready = saved.some(key => key.itemId === entry.itemId);
        if (ready && entry.channel === "final" && !entry.delta) creditedUnknownRunIds.add(run.id);
        // If the saved read wins, its whole canonical comment draws instead
        // of releasing an incomplete progress/final delta into the old slot.
        return ready && entry.channel === "final" && !entry.delta;
      }));
    }
    return { transcriptByRun, creditedUnknownRunIds, creditHeldItems };
  }, [rawTranscriptByRun, deliveryPointsByRun, comments, nativeReplyKeysByCommentId, runs, linkedRunMetaById,
    issueAssigneeAgentId, queuedMessageQueue, returnedCommentIds, requestCommentByRun]);

  useCompanyLiveEvent((event) => {
    const { runId, status } = event.payload;
    if (event.companyId === companyId && event.type === "heartbeat.run.status" &&
      typeof runId === "string" && typeof status === "string" && isTerminalRunStatus(status) && runs.some((run) => run.id === runId))
      setTerminalStatuses((current) => new Map(current).set(runId, status));
  });
  // The single in-flight run whose turn we stream live (non-terminal).
  const liveRun = useMemo(() => {
    if (isTerminalIssueStatus(issueStatus)) return null;
    const isCurrentLive = (r: { id: string; status: string }) => isLiveIssueRun(r, issueStatus) &&
      !isTerminalRunStatus(terminalStatuses.get(r.id) ?? linkedRunMetaById.get(r.id)?.status ?? "");
    if (activeRun && isCurrentLive(activeRun)) return activeRun;
    const live = (liveRuns ?? []).find(isCurrentLive);
    if (live) return live;
    const recovering = linkedRuns?.find((r) => !["succeeded", "cancelled"].includes(terminalStatuses.get(r.runId) ?? "") && !statusRelevance.isHistoricalRun(r.runId) && ["reconnecting", "retry_scheduled"].includes(r.execution?.phase ?? "") &&
      ![...runChainIdsById.values()].some((ids) => ids.at(-1) !== r.runId && ids.includes(r.runId)));
    return recovering ? { ...recovering, id: recovering.runId, agentName: recovering.agentName ?? "", adapterType: recovering.adapterType ?? "", currentStatusMessage: null } : null;
  }, [activeRun, issueStatus, liveRuns, linkedRuns, linkedRunMetaById, runChainIdsById, statusRelevance, terminalStatuses]);
  // Recovery owns status, never a predecessor's saved activity or reply.
  const coveredAttemptIds = useMemo(() => {
    const covered = new Set([...runChainIdsById.values()].flatMap(ids => ids.slice(0, -1)));
    if (props.interruption?.responsibility === "system" &&
      ["working", "retry_scheduled", "failed"].includes(props.interruption.state)) {
      for (const id of props.interruption.sourceRunIds) covered.add(id);
    }
    return new Set(runs.filter(run => covered.has(run.id) && !isUserStop(run.id) &&
      !transcriptToTaskChatItems(transcriptByRun.get(run.id) ?? [], { runId: run.id, running: false }).length &&
      ["failed", "cancelled", "timed_out", "interrupted"].includes(terminalStatuses.get(run.id) ?? run.status)).map(run => run.id));
  }, [runChainIdsById, props.interruption, runs, isUserStop, terminalStatuses, transcriptByRun]);
  const stoppingReply = !!liveRun && !isTerminalRunStatus(linkedRunMetaById.get(liveRun.id)?.status ?? liveRun.status) &&
    (stoppingRunId === liveRun.id || (stopPending && stoppedRunIds.has(liveRun.id)) || Boolean(linkedRunMetaById.get(liveRun.id)?.resultJson?.personStop));

  // The live runner turn remains the sole owner of its response until the
  // canonical comment and settled activity are both ready. This state is
  // established in a layout effect so the live lane never disappears for a
  // paint between `liveRun` ending and the persistence handoff beginning.
  const [settlingRun, setSettlingRun] = useState<{
    id: string;
    startedAtMs: number | null;
  } | null>(null);
  const prevLiveRunRef = useRef<typeof liveRun>(null);
  useLayoutEffect(() => {
    if (liveRun) {
      prevLiveRunRef.current = liveRun;
      setSettlingRun((current) =>
        current && current.id !== liveRun.id ? null : current,
      );
      return;
    }
    const prev = prevLiveRunRef.current;
    prevLiveRunRef.current = null;
    if (!prev) return;
    setSettlingRun({
      id: prev.id,
      startedAtMs:
        prev.startedAt ? toMs(prev.startedAt) : null,
    });
  }, [liveRun]);

  const heldPaperclipRunnerRunId =
    liveRun && isNativePaperclipRunnerRun(liveRun)
      ? liveRun.id
      : settlingRun &&
          isNativePaperclipRunnerRun(
            runs.find((run) => run.id === settlingRun.id),
          )
        ? settlingRun.id
        : null;
  const heldPaperclipRunnerFinalText = useMemo(() => {
    if (!heldPaperclipRunnerRunId) return null;
    const entries = transcriptByRun.get(heldPaperclipRunnerRunId) ?? [];
    for (let index = entries.length - 1; index >= 0; index -= 1) {
      const entry = entries[index];
      if (
        entry.kind === "assistant" &&
        entry.channel === "final" &&
        entry.text.trim()
      ) {
        return entry.text;
      }
    }
    return null;
  }, [heldPaperclipRunnerRunId, transcriptByRun]);

  // Runs observed non-terminal while mounted: their turns ANIMATE the fold when
  // they settle. Runs already terminal at mount collapse instantly.
  const liveSeenRef = useRef<Set<string>>(new Set());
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

  // A finished UNKNOWN run has no read boundary to recover. Its saved answer
  // credit chooses drawing order only; it must not invent a heard point.
  const finishedUnknownRunIds = useMemo(() => new Set(runs.filter(run =>
    isTerminalRunStatus(run.status) && activeRun?.id !== run.id &&
    !liveRuns?.some(live => live.id === run.id) &&
    deliveryPointsByRun.get(run.id)?.protocol === "UNKNOWN",
  ).map(run => run.id)), [runs, activeRun, liveRuns, deliveryPointsByRun]);

  // A saved reply naming an UNKNOWN input answers it immediately, even live.
  // Credit chooses drawing order, never an invented heard/segment boundary.
  const sealedHistoricalInputs = useMemo(() => {
    const ids = new Set<string>();
    for (const key of nativeReplyKeysByCommentId.values()) {
      const run = linkedRunMetaById.get(key.runId);
      if (deliveryPointsByRun.get(key.runId)?.protocol === "UNKNOWN") {
        for (const id of key.questionIds) ids.add(id);
      } else if (run && isTerminalRunStatus(run.status) && activeRun?.id !== key.runId &&
          !liveRuns?.some(live => live.id === key.runId) && (linkedRuns ?? []).some(later => later.agentId === run.agentId && toMs(later.createdAt) > toMs(run.createdAt)))
        for (const id of key.questionIds) if (toMs(commentsById.get(id)?.createdAt) <= toMs(run.finishedAt)) ids.add(id);
    }
    return ids;
  }, [nativeReplyKeysByCommentId, linkedRunMetaById, activeRun, liveRuns, linkedRuns, commentsById, deliveryPointsByRun]);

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
      const nativeAnswer = rawTranscriptByRun.get(key.runId)?.find(entry => entry.kind === "assistant" && entry.itemId === key.itemId &&
        (entry.channel !== "progress" || creditHeldItems.has(`${key.runId}:${key.itemId}`)));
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
      answers.push({ answerId: comment.id, questionId: question.id, chronological, waitForSlot: creditHeldItems.has(`${key.runId}:${key.itemId}`), runId: key.runId, transcriptPrefix: `${key.runId}:msg:${key.itemId}:`, atMs: toMs(comment.createdAt),
        authoredAtMs: Number.isFinite(authoredAtMs) ? authoredAtMs : undefined });
    }
    return answers.sort((a, b) => toMs(commentsById.get(a.answerId)?.createdAt) - toMs(commentsById.get(b.answerId)?.createdAt) || a.answerId.localeCompare(b.answerId));
  }, [comments, commentsById, nativeReplyKeysByCommentId, rawTranscriptByRun, heardPoints, inputHeardPoints, requestCommentByRun, linkedRunMetaById, sealedHistoricalInputs, creditHeldItems]);

  const openingInputsByRun = useMemo(() => {
    const inputs = new Map<string, { questionIds: Set<string>; atMs: number; placementMs: number }>();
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
        questionIds: new Set([requestCommentByRun.get(run.id), ...(meta?.wakeCommentIds ?? []), ...(meta?.firstTurnCommentIds ?? [])]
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
    for (const input of inputs.values()) for (const id of input.questionIds) {
      const comment = commentsById.get(id);
      if (comment && !comment.deletedAt) input.placementMs = Math.max(input.placementMs, toMs(comment.createdAt));
    }
    return inputs;
  }, [runs, linkedRunMetaById, deliveryPointsByRun, requestCommentByRun, comments, commentsById]);

  // A send is not a receipt. Keep unread mid-run input below the complete
  // rendered run (including its live tail and terminal notice). Recompute from
  // durable provenance on reload; never latch a browser-local delivery guess.
  const { pinnedInputIds, unheardInputIds } = useMemo(() => {
    const acknowledged = new Set(inputHeardPoints.keys());
    const answered = new Set([...nativeReplyKeysByCommentId.values()].flatMap(reply => reply.questionIds));
    const liveOwners = runs.filter(run => !isTerminalRunStatus(run.status) &&
      (!issueAssigneeAgentId || (linkedRunMetaById.get(run.id)?.agentId ??
        (activeRun?.id === run.id ? activeRun.agentId : liveRuns?.find(live => live.id === run.id)?.agentId)) === issueAssigneeAgentId))
      .sort((a, b) => toMs(b.createdAt) - toMs(a.createdAt));
    // A carried message belongs to the run naming it, even if sent before admission.
    const wakeOwners = new Map<string, string>();
    for (const run of [...liveOwners, ...runs.filter(run => isTerminalRunStatus(run.status))]) {
      const meta = linkedRunMetaById.get(run.id);
      if (issueAssigneeAgentId && meta?.agentId && meta.agentId !== issueAssigneeAgentId) continue;
      for (const id of [requestCommentByRun.get(run.id), ...(meta?.wakeCommentIds ?? []), meta?.contextCommentId, meta?.wakeCommentId])
        if (id && !wakeOwners.has(id)) wakeOwners.set(id, run.id);
    }
    const queuedTargets = new Map([
      ...(queuedMessageQueue?.entries ?? []), ...(queuedMessageQueue?.pendingQueue?.entries ?? []),
    ].map(entry => [entry.comment.id, queuedMessageQueue?.targetRunId]));
    const runsById = new Map(runs.map(run => [run.id, run]));
    const pinned = new Set<string>();
    const unheard = new Set<string>();
    let olderUnheard = false;
    for (const comment of [...comments].sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt) || a.id.localeCompare(b.id))) {
      if (comment.deletedAt || comment.authorType !== "user" || returnedCommentIds.has(comment.id) || acknowledged.has(comment.id) || answered.has(comment.id) || sealedHistoricalInputs.has(comment.id)) continue;
      const runId = comment.steeredIntoRunId ?? comment.consumedByRunId ?? comment.queueTargetRunId ?? wakeOwners.get(comment.id) ?? queuedTargets.get(comment.id) ?? inputRunIds.get(comment.id) ??
        liveOwners.find(run => toMs(run.createdAt) < toMs(comment.createdAt))?.id;
      // A closing queue target never heard the carried input. Hold its fade
      // through admission until a run's own record names it (including failure).
      if (queuedTargets.has(comment.id) && !wakeOwners.has(comment.id)) {
        pinned.add(comment.id);
        unheard.add(comment.id);
        olderUnheard = true;
        continue;
      }
      // Without answer credit, a finished UNKNOWN run keeps ordinary time order.
      // Only a live UNKNOWN run can leave its unread input faded at the tail.
      if (runId && finishedUnknownRunIds.has(runId)) continue;
      const openingRunId = comment.consumedByRunId;
      const heardOpening = openingRunId && deliveryPointsByRun.get(openingRunId)?.opening &&
        openingInputsByRun.get(openingRunId)?.questionIds.has(comment.id);
      if (heardOpening) continue;
      const run = runId ? runsById.get(runId) : undefined;
      const opening = run && openingInputsByRun.get(run.id)?.questionIds.has(comment.id);
      // A terminal input-aware run proves this mid-run send was never heard.
      // Keep it after that run's output until a later run supplies its read.
      if (run && !opening && isTerminalRunStatus(run.status) &&
          deliveryPointsByRun.get(run.id)?.protocol === "INPUT_AWARE" && toMs(comment.createdAt) > toMs(run.createdAt)) {
        pinned.add(comment.id);
        unheard.add(comment.id);
        olderUnheard = true;
        continue;
      }
      const sentWhileLive = runs.some(previous => {
        const meta = linkedRunMetaById.get(previous.id);
        return previous.id !== runId &&
          (!issueAssigneeAgentId || meta?.agentId === issueAssigneeAgentId) &&
          toMs(previous.createdAt) < toMs(comment.createdAt) &&
          (meta?.finishedAt ? toMs(meta.finishedAt) >= toMs(comment.createdAt) : !isTerminalRunStatus(previous.status));
      });
      // A fresh idle send stays solid during startup. Only input sent into a
      // live run, or carried from its closing queue, waits faded for hearing.
      if (opening && !isTerminalRunStatus(run.status) &&
          (toMs(comment.createdAt) > toMs(run.createdAt) || sentWhileLive || queuedTargets.has(comment.id)) &&
          !deliveryPointsByRun.get(run.id)?.opening &&
          !(rawTranscriptByRun.get(run.id) ?? []).some(entry =>
            ["assistant", "thinking", "tool_call"].includes(entry.kind) && toMs(entry.firstSeenAt ?? entry.ts) >= toMs(comment.createdAt)))
        unheard.add(comment.id);
      const midRun = run && !opening && !isTerminalRunStatus(run.status) &&
        toMs(comment.createdAt) > toMs(run.createdAt);
      // An admission (or a newer send with no run yet) is not its own receipt.
      // Until heard, later inputs join the same send-ordered pending tail.
      if (midRun || olderUnheard) {
        pinned.add(comment.id);
        unheard.add(comment.id);
        olderUnheard = true;
      }
    }
    return { pinnedInputIds: pinned, unheardInputIds: unheard };
  }, [comments, runs, inputHeardPoints, inputRunIds, deliveryPointsByRun, openingInputsByRun, queuedMessageQueue, returnedCommentIds, sealedHistoricalInputs, finishedUnknownRunIds, rawTranscriptByRun, nativeReplyKeysByCommentId, issueAssigneeAgentId, linkedRunMetaById, requestCommentByRun, activeRun, liveRuns]);

  const { steeringAnchorsByRun, steeringAnchorByCommentId, steeringSlotsByRun, steeringSlotByQuestionId } = useMemo(() => {
    type Slot = { id: string; atMs: number | undefined; readMs: number; afterEventSeq?: number };
    const steeringSlotsByRun = new Map<string, Slot[]>();
    const steeringAnchorByCommentId = new Map<string, number>();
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
      const read = point?.runId === runId ? point : undefined;
      // Unknown reserves a slot but cannot split output or release the pin.
      const readMs = read?.atMs ?? Infinity;
      const interaction = interactionsById.get(commentId);
      const atMs = toMs(commentsById.get(commentId)?.createdAt ?? interaction?.resolvedAt ?? interaction?.createdAt) || read?.atMs;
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
    return { steeringAnchorsByRun, steeringAnchorByCommentId, steeringSlotsByRun, steeringSlotByQuestionId };
  }, [comments, commentsById, runs, linkedRuns, linkedRunMetaById, openingInputsByRun, nativeReplyKeysByCommentId, deliveryPointsByRun, inputHeardPoints, inputRunIds, replyQuestions, interactions]);
  const runnerSegmentId = useCallback((runId: string, index: number) => {
    const slot = steeringSlotsByRun.get(runId)?.[index - 1];
    return `${runId}:turn:${slot ? `question:${slot.id}` : index}`;
  }, [steeringSlotsByRun]);

  const visibleQueuedMessageQueue = queuedMessageQueue ?? emptyQueuedCommentQueue;

  // Reply ownership comes from the server's question map (also encoded in the
  // saved native key). Neither browser storage nor the order in which history,
  // comments and ACKs arrived may choose a different slot on another device.
  const { continuousReplyPlacements, replyPlacementByCommentId } = useMemo(() => {
    const replyPlacementByCommentId = new Map<string, { segmentIndex: number; atMs: number }>();
    const placements = new Map<string, { byItem: Map<string, number>; bySegment: Map<number, string[]> }>();
    const authoredByKey = new Map<string, Extract<TranscriptEntry, { kind: "assistant" }>>();
    const authoredSlotsByRun = new Map<string, Map<string, number>>();
    for (const [runId, entries] of transcriptByRun) {
      const authoredSlots = new Map<string, number>();
      const slots = steeringSlotsByRun.get(runId) ?? [];
      splitTranscriptAtAnchors(entries, 0, slots.map(slot => slot.readMs), undefined,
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
        placement = { byItem: new Map(), bySegment: new Map() };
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
      if (itemId) placement.byItem.set(itemId, segmentIndex);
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
      id: string;
      item: TaskChatItem;
    }[] = [];
    // commentsToTaskChatItems skips deleted comments — mirror its filter so the
    // two lists stay index-aligned.
    const visibleComments = projectedComments.filter(
      (comment) => !comment.deletedAt,
    );
    visibleComments.forEach((comment, index) => {
      // Run membership does not mean a turn draws this reply: a resumed run's
      // transcript may contain only its newest turn. Dedupe after assembling
      // the turns, by the saved replies actually selected as their finals.
      const item = commentItems[index];
      if (!item || (queuedCommentIds.has(comment.id) && (returnedCommentIds.has(comment.id) || !steeringAnchorByCommentId.has(comment.id)))) return;
      const isInput = comment.authorType === "user" || steeringAnchorByCommentId.has(comment.id);
      entries.push({
        // Steering input keeps send order. Session reads split output only.
        ms: item.kind === "message" && isUnrecoveredFilesNotice(item)
          ? toMs(comment.createdAt)
          : !isInput && replyPlacementByCommentId.has(comment.id)
          ? replyPlacementByCommentId.get(comment.id)!.atMs
          : !isInput && comment.conversationAnchorAt
            ? toMs(comment.conversationAnchorAt)
            : toMs(comment.createdAt),
        // A standalone opening reply can share its request's exact send time.
        // Input wins that tie even when the saved reply has no sequence yet.
        order:
          1 + Math.min(isInput ? 0 : Math.max(comment.conversationAnchorSequence ?? 0,
            replyPlacementByCommentId.get(comment.id)?.segmentIndex === 0 ? 1 : 0), 999) / 1000,
        id: comment.clientId ?? item.id,
        item,
      });
      // /new remains the person's message. Its receipt adds a divider below;
      // it must not replace an already-drawn bubble with a different row kind.
      if (comment.authorType === "user" && comment.conversationSessionGeneration != null) {
        const marker = commentsToTaskChatItems([comment])[0];
        if (marker) entries.push({ ms: toMs(comment.createdAt), order: 1.5,
          id: `${comment.id}:session-start`, item: { ...marker, id: `${comment.id}:session-start` } });
      }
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
      const createdAtMs = toMs(interaction.createdAt);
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
          href: safeResourceHref(href),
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
          href: safeResourceHref(attachment.openPath ?? attachment.contentPath),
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
      (a, b) => a.ms - b.ms || a.order - b.order || a.id.localeCompare(b.id),
    );
  }, [
    createdProjectItems,
    createdSkillItems,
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
    replyPlacementByCommentId,
    returnedCommentIds,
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
      retry: false,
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
  const { items, settledRunIds, settledReplyRunIds, emptyStoppedRunIds, runnerSegmentsById, cutLogNoteRunIds, sourceRunByItemId } = useMemo(() => {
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
    for (const { item } of orderedEntries) {
      if (item.kind !== "message" || item.author !== "agent") continue;
      const comment = commentsById.get(item.id);
      const runId = replyRunId(comment);
      if (runId) sourceRunByItemId.set(item.id, runId);
    }
    const entriesWithFailures = [...orderedEntries];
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
    }[] = [];
    // Raw summary inputs per turn id, so back-to-back same-agent runs can
    // coalesce into one "Worked" row in the final pass (PAP-362).
    const turnMergeMetaById = new Map<string, SettledTurnMergeMeta>();
    let previousExecutionWaitKey: string | null = null;
    for (const source of runs) {
      if (coveredAttemptIds.has(source.id)) {
        settledRunIds.add(source.id);
        continue;
      }
      // Keep the same segment owner while activeRun disappears ahead of the
      // terminal summary; otherwise a second settling tail bypasses dedupe.
      const openSegments = isNativePaperclipRunnerRun(source) && (source.status === "queued" || source.id === liveRun?.id ||
        (!liveRun && (source.id === settlingRun?.id || liveSeenRef.current.has(source.id)) && !isTerminalRunStatus(source.status)));
      if (!isTerminalRunStatus(source.status) && !openSegments) continue;
      if (liveRun && runChainIdsById.get(liveRun.id)?.includes(source.id) && !openSegments && !isNativePaperclipRunnerRun(source)) continue;
      const entries = transcriptByRun.get(source.id) ?? [];
      const meta: NonNullable<TaskChatThreadProps["linkedRuns"]>[number] | undefined = linkedRunMetaById.get(source.id) ??
        (openSegments && liveRun ? { ...liveRun, runId: source.id } : undefined);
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
        // The empty answer still owns a terminal footer. Keep assembling it.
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
      // the task. Keep that cancellation in the run log, not the conversation.
      // Apply this before native stop markers are assembled as well.
      if (
        source.status === "cancelled" &&
        entries.length === 0 &&
        (meta?.errorCode === "issue_not_in_progress" ||
          (meta?.errorCode === "issue_terminal_status" && !meta.startedAt))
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
      const sourceAcceptedResponseWake =
        source.status === "succeeded" &&
        !sourceHasAttentionCard &&
        paperclipRunnerAcceptedResponseWake(parsedSource, source.id);
      const sourceYielded =
        (acceptedSemanticResultDisposition(meta?.resultJson) === "yielded" ||
          entries.some(
            (entry) =>
              entry.kind === "run_result" && entry.disposition === "yielded",
          )) &&
        !sourceAcceptedResponseWake;
      const sourcePendingWait = pendingRunWaitLabel(source.status, meta?.execution,
        props.interruption?.observedRunId === source.id ? props.interruption : null);
      const sourceWaitLabel = sourcePendingWait ?? (source.status === "succeeded" && sourceYielded ? runWaitLabel(
        acceptedSemanticResult(meta?.resultJson), meta?.resultJson,
        (interactions ?? []).filter(item => !isSuppressedThreadInteraction(item)), source.id, currentUserId,
      ) : null);
      const sourceIsPaperclipRunner = isNativePaperclipRunnerRun(source);
      const sourceAllowSummaryFallback = !sourceIsPaperclipRunner ||
        (source.status === "cancelled" && isUserStop(source.id)) || terminalHydratedRunIds.has(source.id) ||
        entries.some((entry) => entry.kind === "run_terminal");
      const decidedCommentId = presentationDecisionCommentId(meta?.resultJson);
      const progressCommentIds = semanticProgressCommentIds(meta?.resultJson);
      const sourcePresentationCommentId =
        decidedCommentId === undefined
          ? ([...projectedComments]
              .reverse()
              .find(
                (comment) =>
                  !comment.deletedAt && comment.authorType === "agent" &&
                  comment.presentation?.kind !== "system_notice" &&
                  replyRunId(comment) === source.id &&
                  !progressCommentIds.has(comment.id),
              )?.id ?? null)
          : decidedCommentId !== null &&
              projectedComments.some(
                (comment) =>
                  !comment.deletedAt && comment.authorType === "agent" &&
                  comment.presentation?.kind !== "system_notice" &&
                  replyRunId(comment) === source.id &&
                  comment.id === decidedCommentId,
              )
            ? decidedCommentId
            : null;
      const sourceHasPresentationComment = sourcePresentationCommentId !== null;
      const sourcePresentationItem = commentItems.find((item): item is TaskChatMessageItem => item.kind === "message" && item.id === sourcePresentationCommentId);
      const sourcePresentationText = sourcePresentationCommentId
        ? (projectedComments.find(
            (comment) => comment.id === sourcePresentationCommentId,
          )?.body ?? null)
        : null;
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
        const keepFailure = parsedSource.length > 0 && (!historical || hasRetrySuccessor);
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
                    : meta?.error || "The provider rejected the selected model."} Choose a supported model or clear the task's model override, then retry.`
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
        if (source.status !== "cancelled" && (!historical || keepFailure) && (!props.interruption || credentialAccess || diskFullBesideInterruption ||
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
              !hasRetrySuccessor && !isConversationRecovery(props.interruption, source.status),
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
            label: failure?.title ?? (branchUnavailable ? "Starting branch unavailable" : restoreFailed ? "Workspace restore failed" : aiRequest?.status === "pending" ? "AI connection needed" : isUserStop(source.id) ? "Stopped" : "Couldn't finish"),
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
      if (entries.length === 0 && !(sourceIsPaperclipRunner && (openSegments || steeringAnchorsByRun.has(source.id)))) {
        if (sourceIsPaperclipRunner && !sourceAllowSummaryFallback) continue;
        // A run the person stopped keeps its one 'Stopped' row, native or not (an early Stop is legacy).
        if (
          (isNativePaperclipRunnerRun(source) || (source.status === "cancelled" && isUserStop(source.id))) &&
          sourceAllowSummaryFallback
        ) {
          const startedAtMs = toMs(sourceIsPaperclipRunner ? meta?.startedAt : meta?.startedAt ?? meta?.createdAt);
          const finishedAtMs = toMs(source.status === "succeeded" && sourcePresentationItem?.createdAtIso
            ? sourcePresentationItem.createdAtIso : meta?.finishedAt);
          const replyEndMs = sourceIsPaperclipRunner && source.status === "succeeded"
            ? sourceHasPresentationComment
              ? savedReplyEndMs(source.id, source.status, projectedComments.find(comment => comment.id === sourcePresentationCommentId))
              : isTerminalRunStatus(source.status) ? finishedAtMs : undefined
            : finishedAtMs;
          const durationMs =
            startedAtMs > 0 && replyEndMs !== undefined && replyEndMs > 0
              ? Math.max(0, replyEndMs - startedAtMs)
              : undefined;
          const failed = !sourcePendingWait && (source.status !== "succeeded" || isUserStop(source.id));
          const turnId = isNativePaperclipRunnerRun(source) ? `${source.id}:turn:0` : `${source.id}:turn`;
          turnMergeMetaById.set(turnId, {
            chainId: runChainIdsById.get(source.id)?.[0] ?? source.id,
            chainOrder: runChainIdsById.get(source.id)?.length,
            agentKey: meta?.agentId ?? "",
            agentName: meta?.agentName,
            parts: [{ entries, durationMs, failed, personStopped: isUserStop(source.id) }],
          });
          settledTurns.push({
            sourceRunId: source.id,
            turn: {
              id: turnId,
              kind: "turn",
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
              finalResponse: sourceYielded ? sourceYieldedResponse : sourceHasPresentationComment ? sourcePresentationItem : paperclipRunnerFinalResponse([], {
                runId: source.id,
                agentName: meta?.agentName,
                fallbackSummary: acceptedSummary,
              }),
              summary: buildTurnSummary(entries, { durationMs, failed, personStopped: isUserStop(source.id) }),
            },
            anchorCommentId: null,
            startMs: Math.max(
              (sourceIsPaperclipRunner ? openingInputsByRun.get(source.id)?.placementMs : undefined) ||
                (startedAtMs > 0 ? startedAtMs : Number.POSITIVE_INFINITY),
              // Ordinary saved comments retain send order; only native reply
              // receipts can assign a different opening/question slot.
              sourceIsPaperclipRunner && sourcePresentationItem && !replyPlacementByCommentId.has(sourcePresentationItem.id)
                ? toMs(sourcePresentationItem.createdAtIso) : 0,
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
      const segments = splitTranscriptAtAnchors(
        entries,
        startSlotMs,
        timelineAnchors,
        continuousReplyPlacements.get(source.id)?.byItem,
        steeringSlotsByRun.get(source.id)?.map(slot => slot.afterEventSeq),
      );
      const activeSegmentIndex = Math.max(0, segments.findLastIndex((segment, index) =>
        segment.entries.some(entry => entry.kind !== "run_terminal") || continuousReplyPlacements.get(source.id)?.bySegment.has(index)));
      const runtimeRequests = runtimeRequestSegmentContext(entries, {
        runId: source.id, agentName: meta?.agentName, running: false,
      });
      const handoffs = taskHandoffItems.filter(item => item.handoff.sourceRunId === source.id);
      const parsedSegments = embedTaskHandoffsAtCreateBoundaries(segments.map((segment, index) =>
        reconcileSegmentRuntimeRequests(transcriptToTaskChatItems(segment.entries, {
          runId: source.id,
          agentName: meta?.agentName,
          // A tool belongs to its call's segment, not the latest input. Only
          // its own result (or the run ending) settles that lifecycle.
          running: openSegments,
        }).map(item => index !== activeSegmentIndex && (item.kind === "thinking" || item.kind === "message")
          ? { ...item, streaming: false } : item), segment.entries, runtimeRequests, openSegments)), handoffs, creationHistory.current.anchors);
      handoffs.forEach(item => embeddedHandoffIds.add(item.id));
      const projectedSegments = segments.map((segment, index) => {
        const parsedTranscript = parsedSegments[index]!;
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
      const authoredFinalTexts = new Set(authoredFinals.map(final => normalizedMessageText(final?.text ?? "")).filter(Boolean));
      const occurrences = new Map<string, number>();
      const finalOccurrences = authoredFinals.map(final => {
        const text = normalizedMessageText(final?.text ?? "");
        const occurrence = occurrences.get(text) ?? 0;
        occurrences.set(text, occurrence + 1);
        return occurrence;
      });
      const repliesByText = new Map<string, typeof projectedComments>();
      const replyByItem = new Map<string, typeof projectedComments[number]>();
      const sourceReplies = replyCommentsByRun.get(source.id) ?? [];
      for (const comment of sourceReplies) {
        if (progressCommentIds.has(comment.id)) continue;
        const text = normalizedMessageText(comment.body);
        const matching = repliesByText.get(text) ?? [];
        matching.push(comment);
        repliesByText.set(text, matching);
        const nativeKey = nativeReplyKeysByCommentId.get(comment.id);
        if (nativeKey) replyByItem.set(nativeKey.itemId, comment);
        else if (comment.clientRequestId?.startsWith(`native-final:${source.id}:`))
          replyByItem.set(comment.clientRequestId.slice(`native-final:${source.id}:`.length), comment);
      }
      for (const replies of repliesByText.values()) replies.sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt));
      const settledSegmentFinalResponse = (
        segmentIndex: number,
        parsed: readonly TaskChatItem[],
      ): TaskChatMessageItem | undefined => {
        if (!sourceIsPaperclipRunner) return undefined;
        const mappedReplyId = continuousReplyPlacements.get(source.id)?.bySegment.get(segmentIndex)?.at(-1);
        const mappedReply = mappedReplyId ? messageItemsById.get(mappedReplyId) : undefined;
        const final = authoredFinals[segmentIndex];
        const finalEntry = final?.transcriptIndex == null ? undefined : segments[segmentIndex]!.entries[final.transcriptIndex];
        const finalItemId = finalEntry?.kind === "assistant" ? finalEntry.itemId : undefined;
        const receipt = finalItemId ? (meta?.resultJson?.continuousReplies as Record<string, { commentId?: string }> | undefined)?.[finalItemId] : undefined;
        // Saving can rewrite links or redact text. The native item receipt owns
        // that saved reply even while the final event or run metadata is lagging.
        const ownedReply = finalItemId ? replyByItem.get(finalItemId) : undefined;
        const ownedItem = (receipt?.commentId && replyRunId(commentsById.get(receipt.commentId)) === source.id
          ? messageItemsById.get(receipt.commentId) : undefined) ??
          (ownedReply ? messageItemsById.get(ownedReply.id) : undefined);
        // Placement uses the question slot; the response clock still ends at
        // completion, never at that slot's opening timestamp.
        if (ownedItem) return { ...ownedItem, completedAtMs: final?.completedAtMs, atMs: final?.atMs ?? toMs(ownedItem.createdAtIso) };
        // The server's reply map owns the saved answer even with empty/partial
        // history. A recovered transcript item uses that same question slot.
        if (mappedReply) {
          return { ...mappedReply, completedAtMs: final?.completedAtMs, atMs: final?.atMs ?? toMs(mappedReply.createdAtIso) };
        }
        if (openSegments && !final) return undefined;
        const lastSegment = segmentIndex === lastPopulatedSegmentIndex;
        if (final || timelineAnchors.length > 0 || openSegments) {
          const segment = segments[segmentIndex]!;
          // Persistence may lag the next question; match repeated answers in transcript order.
          const sameText = (text: string) => normalizedMessageText(text) === normalizedMessageText(final?.text ?? "");
          const occurrence = final ? finalOccurrences[segmentIndex]! : 0;
          const reply = (final ? repliesByText.get(normalizedMessageText(final.text)) ?? [] : sourceReplies).filter(comment => !comment.deletedAt && comment.authorType === "agent" &&
            comment.presentation?.kind !== "system_notice" && replyRunId(comment) === source.id &&
            !progressCommentIds.has(comment.id) &&
            (!replyPlacementByCommentId.has(comment.id) || replyPlacementByCommentId.get(comment.id)!.segmentIndex === segmentIndex) &&
            (final ? sameText(comment.body) : !authoredFinalTexts.has(normalizedMessageText(comment.body)) &&
              (replyPlacementByCommentId.has(comment.id) ||
                (toMs(comment.createdAt) >= segment.startMs && toMs(comment.createdAt) < segment.endMs))))
            .sort((a, b) => toMs(a.createdAt) - toMs(b.createdAt))[occurrence];
          const saved = reply ? messageItemsById.get(reply.id) : undefined;
          return saved ? { ...saved, completedAtMs: final?.completedAtMs, atMs: final?.atMs ?? toMs(reply?.createdAt) } : final;
        }
        if (sourceYielded) {
          if (!sourceYieldedResponse) return undefined;
          if (yieldedResponseSegmentIndex === -1) return lastSegment ? sourceYieldedResponse : undefined;
          return segmentIndex === yieldedResponseSegmentIndex
            ? paperclipRunnerFinalResponse(parsed, yieldedOptions)
            : undefined;
        }
        if (sourceHasPresentationComment) return lastSegment ? sourcePresentationItem : undefined;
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
      // Question/read boundaries place answers; they never start the run clock.
      // Admission is not execution. Without startedAt there is no duration yet.
      const runStartedAtMs = meta?.startedAt ? toMs(meta.startedAt)
        : source.id === liveRun?.id && liveRun.startedAt ? toMs(liveRun.startedAt) : NaN;
      const openingMs = openingInputsByRun.get(source.id)?.placementMs || toMs(meta?.createdAt ?? source.createdAt) || segments[0]!.startMs;
      for (const [segmentIndex, projected] of projectedSegments.entries()) {
        const { segment, parsed } = projected;
        const questionSlot = steeringSlotsByRun.get(source.id)?.[segmentIndex - 1];
        const personStopped = isUserStop(source.id) && segmentIndex === activeSegmentIndex;
        const failed = !sourcePendingWait && segmentIndex === activeSegmentIndex && ((!openSegments && source.status !== "succeeded") || personStopped);
        const stableRunnerSegment = sourceIsPaperclipRunner;
        if (segment.entries.length === 0 && !stableRunnerSegment) continue;
        const finalResponse = segmentFinalResponses[segmentIndex];
        const finalEntry = segment.entries.findLast(entry => entry.kind === "assistant" && entry.channel === "final");
        // A committed reply is complete even if event history still has its partial stream.
        const savedFinal = finalResponse && messageItemsById.has(finalResponse.id);
        const finalStreaming = finalEntry?.kind === "assistant" && finalEntry.delta === true && !savedFinal;
        const runningTool = parsed.some(item => item.kind === "tool" &&
          (item.status === "in_progress" || item.status === "pending"));
        const segmentStreaming = openSegments && (runningTool || (segmentIndex === activeSegmentIndex &&
          (!finalResponse || finalStreaming)));
        const runHealth = {
          failures: projectedSegments[segmentIndex]?.mcpStartupFailures ?? [],
          rest: partitionRunHealthItems(omitProgressRepeatedByResponseAcrossSegments(
            [timelineItemsBySegment[segmentIndex] ?? []], finalResponse?.text,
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
        const turnId = sourceIsPaperclipRunner ? runnerSegmentId(source.id, segmentIndex)
          : segmented ? `${source.id}:turn:${segmentIndex}` : `${source.id}:turn`;
        const answerComplete = finalResponse && !finalStreaming;
        // A successful answer owns its end. A failed/stopped run ends only
        // after its remaining items, not at an earlier saved answer's clock.
        const segmentFinishedMs = sourceIsPaperclipRunner && !failed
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
            : undefined) ?? (Number.isFinite(segment.endMs) ? segment.endMs : finished);
        const answerStartMs = sourceIsPaperclipRunner ? runStartedAtMs : segment.startMs;
        const segmentDurationMs =
          Number.isFinite(answerStartMs) && Number.isFinite(segmentFinishedMs)
            ? Math.max(0, segmentFinishedMs - answerStartMs)
            : durationMs;
        const continuedAfterSteering = sourceIsPaperclipRunner && segmentIndex > 0 &&
          !completedSegmentFinals[segmentIndex - 1] &&
          Boolean(questionSlot);
        if (stableRunnerSegment) runnerSegmentsById.set(turnId, {
          runId: source.id,
          finalResponse: finalResponse ?? null,
          savedResponses: (continuousReplyPlacements.get(source.id)?.bySegment.get(segmentIndex) ?? []).flatMap(id => {
            const saved = messageItemsById.get(id);
            const atMs = replyPlacementByCommentId.get(id)?.atMs;
            const itemId = nativeReplyKeysByCommentId.get(id)?.itemId;
            const sealed = itemId ? entries.findLast(entry => entry.kind === "assistant" &&
              entry.itemId === itemId && !entry.delta) : undefined;
            const completedAtMs = sealed?.kind === "assistant" ? toMs(sealed.completedAt ?? sealed.ts) : undefined;
            return saved ? [{ ...saved, completedAtMs, authoredAtMs: atMs }] : [];
          }),
          items: finalResponse && !paperclipRunnerFinalResponse(parsed, yieldedOptions)
            ? [...parsed, { ...finalResponse, channel: "final", interstitial: false }]
            : parsed,
          status: segmentStreaming ? source.status : failed ? source.status : "succeeded",
          execution: meta?.execution,
          pendingWaitLabel: sourcePendingWait,
          startedAtMs: Number.isFinite(answerStartMs) ? answerStartMs : null,
          finishedAtMs: Number.isFinite(segmentFinishedMs) ? segmentFinishedMs : null,
          continuedAfterSteering,
          allowSummaryFallback: sourceAllowSummaryFallback,
          awaitingContinuation: sourceYielded,
          continuationLabel: sourceWaitLabel,
          waitSummary: acceptedSummary,
        });
        turnMergeMetaById.set(turnId, {
          chainId: sourceIsPaperclipRunner && segmented ? turnId : runChainIdsById.get(source.id)?.[0] ?? source.id,
          chainOrder: runChainIdsById.get(source.id)?.length,
          agentKey: meta?.agentId ?? "",
          agentName: meta?.agentName,
          parts: [
            { entries: segment.entries, durationMs: segmentDurationMs, failed, personStopped },
          ],
        });
        settledTurns.push({
          sourceRunId: source.id,
          turn: {
            id: turnId,
            kind: "turn",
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
            waitingLabel: sourceWaitLabel,
            continuedAfterSteering,
            animateFold: liveSeenRef.current.has(source.id),
            items: children,
            ...(runHealth.failures.length > 0 ? { mcpStartupFailures: runHealth.failures } : {}),
            finalResponse,
            summary: buildTurnSummary(segment.entries, {
              durationMs: sourceIsPaperclipRunner ? segmentDurationMs : durationMs,
              failed,
              personStopped,
            }),
          },
          // Keep durable chronology, not adjacency: opening placement is bounded
          // by its loaded request. Later slots cannot sort above that opening,
          // even when saved send clocks are ahead of retained session reads.
          anchorCommentId: segmented ? null : (lastCommentIdByRun.get(source.id) ?? null),
          // Provider startup must not move an admitted slot past newer input.
          // Later slots follow the question's send, independently of late ACKs.
          startMs: sourceIsPaperclipRunner
            ? Math.max(openingMs, segmentIndex === 0 ? openingMs : questionSlot?.atMs ??
              (finalResponse ? replyPlacementByCommentId.get(finalResponse.id)?.atMs : undefined) ?? openingMs,
              // A tool-authored saved comment has its own send position. It is
              // not a native-final receipt and must not inherit the run's
              // opening time above earlier comments or the question it answers.
              savedFinal && !replyPlacementByCommentId.has(finalResponse.id)
                ? toMs(finalResponse.createdAtIso) : 0)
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
    const unanchored: { turn: TaskChatTurnItem; startMs: number }[] = [];
    for (const { turn, sourceRunId, anchorCommentId, startMs } of settledTurns) {
      sourceRunByItemId.set(turn.id, sourceRunId);
      if (anchorCommentId) {
        const list = turnsByAnchor.get(anchorCommentId) ?? [];
        list.push(turn);
        turnsByAnchor.set(anchorCommentId, list);
      } else {
        unanchored.push({ turn, startMs });
      }
    }

    // Anchored turns follow their run's reply comment; comment-less turns
    // (stopped runs, or a reply not yet fetched) interleave chronologically at
    // their run's start time instead of piling up under the newest message
    // (PAP-367).
    entriesWithFailures.sort(
      (a, b) => a.ms - b.ms || a.order - b.order || a.id.localeCompare(b.id),
    );
    const responseIds = new Set(settledTurns.flatMap(({ turn }) => turn.finalResponse ? [turn.finalResponse.id] : []));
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
      entriesWithFailures.filter((entry) => !responseIds.has(entry.id)),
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
      cutLogNoteRunIds,
      sourceRunByItemId,
    };
  }, [
    orderedEntries,
    taskHandoffItems,
    coveredAttemptIds,
    failureNoticeIds,
    isUserStop,
    coordinatorEnabled,
    conversationWindowStart,
    decisionReceipts.receipts,
    pendingQuestions.questions,
    taskHandoffs.handoffs,
    liveHandoffIds,
    props.interruption,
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
    openingInputsByRun,
    runnerSegmentId,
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
  ]);

  const runOutputRuns = useMemo(() => {
    const result = new Map(placementItemRuns);
    // A carried input's send clock precedes its next run. Include that run's
    // authored turns when choosing the floor below its pre-read output.
    const carriedReadRuns = new Set(heardPoints.filter(point => {
      const comment = commentsById.get(point.questionId);
      const run = runs.find(candidate => candidate.id === point.runId);
      return comment && run && toMs(comment.createdAt) < toMs(run.createdAt) &&
        deliveryPointsByRun.get(run.id)?.protocol === "INPUT_AWARE";
    }).map(point => point.runId));
    for (const [id, runId] of sourceRunByItemId)
      if (carriedReadRuns.has(runId)) result.set(id, runId);
    return result;
  }, [placementItemRuns, sourceRunByItemId, heardPoints, commentsById, runs, deliveryPointsByRun]);

  // Hand off once the settled turn or its reply comment is in the thread; a
  // stopped run that yields neither is released by the backstop timeout so the
  // tail never lingers indefinitely.
  const settlingRunSource =
    settlingRun != null ? runs.find((run) => run.id === settlingRun.id) : undefined;
  const settlingIsPaperclipRunner =
    settlingRun != null && isNativePaperclipRunnerRun(settlingRunSource);
  // A stopped turn posts no reply, so its settled turn is already complete.
  const settlingRunStopped = settlingRunSource?.status === "cancelled" || isUserStop(settlingRun?.id ?? "");
  const settlingHasComment =
    settlingRun != null &&
    comments.some((comment) =>
      settlingIsPaperclipRunner
        ? isRunnerResponseComment({
            comment,
            runId: settlingRun.id,
            runStartedAtMs: settlingRun.startedAtMs,
            finalText: heldPaperclipRunnerFinalText,
          })
        : replyRunId(comment) === settlingRun.id && !comment.deletedAt,
    );
  const settlingHasDurableInteraction =
    settlingRun != null &&
    (interactions ?? []).some(
      (interaction) =>
        interaction.sourceRunId === settlingRun.id &&
        !isSuppressedThreadInteraction(interaction) &&
        !shouldHideInteractionCard(interaction),
    );
  const settledRunRendered =
    settlingRun != null &&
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
  useEffect(() => {
    if (!settlingRun) return;
    if (settledRunRendered) {
      setSettlingRun(null);
      return;
    }
    const timer = window.setTimeout(
      () => setSettlingRun(null),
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
    (transcriptByRun.get(settlingRun.id)?.length ?? 0) > 0;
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
  const tailPendingWait = pendingRunWaitLabel(tailRunSource?.status ?? "", tailRunId ? linkedRunMetaById.get(tailRunId)?.execution : null,
    props.interruption?.observedRunId === tailRunId ? props.interruption : null);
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
  const tailTimelineAnchors = tailRunId
    ? paperclipRunnerTail
      ? (steeringAnchorsByRun.get(tailRunId) ?? [])
      : (legacyTimelineAnchorsByRun.get(tailRunId) ?? [])
    : [];
  const tailSegments = splitTranscriptAtAnchors(tailRunId ? (transcriptByRun.get(tailRunId) ?? []) : [],
    (paperclipRunnerTail ? openingInputsByRun.get(tailRunId ?? "")?.atMs : undefined) ??
      toMs(linkedRunMetaById.get(tailRunId ?? "")?.startedAt ?? tailRunSource?.createdAt), tailTimelineAnchors,
    continuousReplyPlacements.get(tailRunId ?? "")?.byItem,
    steeringSlotsByRun.get(tailRunId ?? "")?.map(slot => slot.afterEventSeq));
  const tailSegmentIndex = Math.max(0, tailSegments.findLastIndex((segment, index) =>
    segment.entries.some(entry => entry.kind !== "run_terminal") || continuousReplyPlacements.get(tailRunId ?? "")?.bySegment.has(index)));
  const tailSegment = tailSegments[tailSegmentIndex]!;
  const tailSegmentSettled = (paperclipRunnerTail && threadItems.some(item =>
    item.kind === "turn" && item.id === runnerSegmentId(tailRunId ?? "", tailSegmentIndex))) ||
    emptyStoppedRunIds.has(tailRunId ?? "");
  const tailEntries = paperclipRunnerTail ? tailSegment.entries : (tailRunId ? (transcriptByRun.get(tailRunId) ?? []) : []);
  const tailContinued = paperclipRunnerTail && tailSegmentIndex > 0 &&
    !messageItemsById.has(runnerSegmentsById.get(runnerSegmentId(tailRunId ?? "", tailSegmentIndex - 1))?.finalResponse?.id ?? "") &&
    !tailSegments[tailSegmentIndex - 1]?.entries.some(entry => entry.kind === "assistant" && entry.channel === "final" && !entry.delta);
  const tailSegmentKey = paperclipRunnerTail ? runnerSegmentId(tailRunId ?? "", tailSegmentIndex) : tailRunId;
  // A reply that has ended (its terminal event is in) is finishing, not stoppable.
  // The interruption projection can still say "working" for a run whose end the page
  // already has (its status event or its terminal entry); that run is not starting again.
  const observedRunId = props.interruption?.observedRunId ?? "";
  const observedRunStatus = terminalStatuses.get(observedRunId) ?? linkedRunMetaById.get(observedRunId)?.status;
  const confirmedRecoveryFailure = props.interruption?.state === "failed" && isConversationRecovery(props.interruption, observedRunStatus);
  // After a reload the live status event is gone; the polled run status still says it ended.
  const observedRunEnded = terminalStatuses.has(observedRunId) ||
    isTerminalRunStatus(linkedRunMetaById.get(observedRunId)?.status ?? "") ||
    (transcriptByRun.get(observedRunId) ?? []).some((entry) => entry.kind === "run_terminal");
  // The run list the page polls carries the freshest execution projection;
  // the live-run record can hold its first value for the whole run.
  const liveExecution = (liveRun ? linkedRunMetaById.get(liveRun.id)?.execution : undefined) ?? liveRun?.execution ?? null;
  const tailEnded = tailEntries.some((entry) => entry.kind === "run_terminal") || liveExecution?.phase === "finishing";
  const tailBeforeTurn = !!liveRun && (!paperclipRunnerTail || tailTimelineAnchors.length === 0) && !tailEnded && !isTerminalRunStatus(liveRun.status) &&
    (!liveExecution || ["working", "reconnecting"].includes(liveExecution.phase) || (liveExecution.phase === "queued" && !liveExecution.cause)) &&
    !tailEntries.some(entry => ["assistant", "thinking", "tool_call", "tool_result", "result"].includes(entry.kind) ||
      (entry.kind === "system" && entry.text === "Turn started"));
  const tailResuming = Boolean(liveExecution?.predecessorRunId ||
    tailEntries.some(entry => entry.kind === "system" && entry.text.startsWith("Paperclip session resumed")));
  const tailResumeWaiting = useWaitingToStart(tailBeforeTurn && tailResuming, liveRun ? ((liveRun.startedAt ? toMs(liveRun.startedAt) : null) ?? toMs(liveRun.createdAt)) : null);
  const tailPreparationLabel = tailBeforeTurn
    ? tailResumeWaiting ? tailEntries.some(entry => entry.kind === "system" && entry.text.startsWith("Paperclip session resumed")) ? "Resuming your conversation…" : "Preparing your reply…" : "Starting…" : undefined;
  // A receipt beats the startup grace, but never a terminal state or a named hold.
  const tailProgressLabel = liveRun?.id === tailRunId && !tailEnded && !isTerminalRunStatus(liveRun?.status ?? "") &&
    (!liveExecution || (["working", "reconnecting", "queued"].includes(liveExecution.phase) && !liveExecution.cause))
    ? (selectedNativeRunIds.has(tailRunId ?? "") && !nativeTranscriptErrorsByRun.has(tailRunId ?? "") ? nativeActivityLabelByRun.get(tailRunId ?? "") : undefined) ?? (tailBeforeTurn ? liveRun?.status === "queued" ? "Queued" : "Preparing run…" : undefined)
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
    : (runs.find((run) => run.id === settlingRun?.id)?.status ?? "succeeded"));
  // Admission is not execution, and a pending send must not inherit the last run's clock.
  const tailStartedAtMs = !tailRunId ? null :
    (liveRun
      ? (liveRun.startedAt ? toMs(liveRun.startedAt) : null)
      : (settlingRun?.startedAtMs ?? null));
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
    agentId: submissionAgentId,
    startedAtMs: submissionStartedAtMs,
    begin: beginSubmission,
    reject: rejectSubmission,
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
    onRefresh: props.onRefreshLatestComments,
  });
  const tailAgentName =
    liveRun?.agentName ?? linkedRunMetaById.get(tailRunId ?? "")?.agentName;
  const tailAgentId =
    liveRun?.agentId ??
    linkedRunMetaById.get(tailRunId ?? "")?.agentId ??
    submissionAgentId ?? issueAssigneeAgentId;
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
      const cardSegments = embedTaskHandoffsAtCreateBoundaries(
        tailSegments.map((segment, index) => index === tailSegmentIndex || !paperclipRunnerTail
          ? parsed : transcriptToTaskChatItems(segment.entries, { runId: tailRunId, running: false })),
        taskHandoffItems.filter(item => item.handoff.sourceRunId === tailRunId),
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
    ],
  );
  // A saved Stop reply can be drawn before the run's terminal receipt.
  const stoppingResponse = stoppingReply ? threadItems.findLast((item): item is TaskChatMessageItem =>
    item.kind === "message" && item.author === "agent" && item.sourceRunId === tailRunId &&
    toMs(item.createdAtIso) >= tailSegment.startMs && toMs(item.createdAtIso) < tailSegment.endMs) : undefined;
  const tailItems = omitProgressRepeatedByResponseAcrossSegments([streamedTailItems], stoppingResponse?.text)[0] ?? streamedTailItems;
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
  // Match the runner turn's replay latch, including its yielded-wait reset.
  const tailFinalRef = useRef<{ runId: string | null; item?: TaskChatMessageItem }>({ runId: null });
  if (tailFinalRef.current.runId !== tailSegmentKey || (
    !paperclipRunnerAcceptedResponseWake(tailItems, tailRunId ?? undefined) &&
    (paperclipRunnerTailAwaitingContinuation || tailItems.some((item) =>
      item.kind === "protocol" && item.surface === "run_result" && item.disposition === "yielded"))
  )) tailFinalRef.current = { runId: tailSegmentKey };
  if (tailFinalResponse && !tailFinalStreaming) tailFinalRef.current.item = tailFinalResponse;
  const tailHasFinalResponse = Boolean(tailFinalRef.current.item) && !tailFinalStreaming;
  const tailTerminal = tailEntries.findLast((entry) => entry.kind === "run_terminal");
  const tailEndStatus = isTerminalRunStatus(tailRunStatus) ? tailRunStatus :
    tailTerminal?.runState ?? (tailHasFinalResponse ? "succeeded" : tailRunStatus);
  const tailStatus = tailEndStatus === "succeeded" && isUserStop(tailRunId ?? "") ? "cancelled" : tailEndStatus;
  const tailCompletedAnswer = tailEntries.findLast(entry => entry.kind === "assistant" && entry.channel === "final" && !entry.delta);
  const tailFinishedAtMs = tailStatus === "succeeded"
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
  const latestStatusComment = comments.reduce<(typeof comments)[number] | null>((latest, comment) =>
    comment.authorType === "user" && !comment.createdByRunId && (!latest || toMs(comment.createdAt) >= toMs(latest.createdAt)) ? comment : latest, null);
  const [knownStatusInput, setKnownStatusInput] = useState<(NewestChatInput & { scope: typeof historyKey }) | null>(null);
  const retainedStatusInput = useRef<typeof knownStatusInput>(null);
  const statusSocketConnected = useHasCompanyLiveConnection(companyId);
  const openedStatusSocket = useRef<string | null>(null);
  if (statusSocketConnected) openedStatusSocket.current = companyId ?? null;
  else if (openedStatusSocket.current !== companyId) openedStatusSocket.current = null;
  const messageIntoLiveRun = (atMs: number, agentId: string | null) => runs.some(run => {
    const meta = linkedRunMetaById.get(run.id);
    return (meta?.agentId ?? (liveRun?.id === run.id ? liveRun.agentId : null)) === agentId &&
      toMs(run.createdAt) < atMs && (!meta?.finishedAt || toMs(meta.finishedAt) >= atMs) &&
      (!isTerminalRunStatus(meta?.status ?? run.status) || Boolean(meta?.finishedAt));
  });
  // The saved-message frame knows its identity before any comment/queue/run read.
  useCompanyLiveEvent(event => {
    const p = event.payload;
    const details = (p.details ?? p.notificationDetails) as { commentId?: string } | undefined;
    if (event.companyId !== companyId || p.entityId !== issueId || p.actorType !== "user" ||
        !["activity.logged", "issue.comment_added"].includes(event.type) ||
        (event.type === "activity.logged" && p.action !== "issue.comment_added") || !details?.commentId) return;
    const atMs = toMs(event.createdAt);
    setKnownStatusInput(current => current?.scope === historyKey && (current.atMs > atMs ||
      (current.clientRequestId && !current.commentId && p.actorId === currentUserId)) ? current : {
      scope: historyKey, key: details.commentId!, commentId: details.commentId,
      atMs, agentId: issueAssigneeAgentId, sentWhileLive: messageIntoLiveRun(atMs, issueAssigneeAgentId),
    });
  });
  const previousStatusInput = retainedStatusInput.current?.scope === historyKey ? retainedStatusInput.current : null;
  let newestInput = knownStatusInput?.scope === historyKey && (!previousStatusInput || knownStatusInput.atMs >= previousStatusInput.atMs)
    ? previousStatusInput?.key === knownStatusInput.key ? { ...previousStatusInput, ...knownStatusInput } : knownStatusInput : previousStatusInput;
  const savedStatusInput = [...comments, ...(queuedMessageQueue?.entries.map(entry => entry.comment) ?? [])].find(comment => comment.id === newestInput?.commentId ||
    (newestInput?.clientRequestId && comment.clientRequestId === newestInput.clientRequestId));
  if (savedStatusInput && newestInput) newestInput = { ...newestInput, commentId: savedStatusInput.id };
  if (latestStatusComment && (!newestInput || (latestStatusComment.id !== newestInput.commentId &&
      !(newestInput.clientRequestId && latestStatusComment.clientRequestId === newestInput.clientRequestId) && toMs(latestStatusComment.createdAt) > newestInput.atMs))) {
    const atMs = toMs(latestStatusComment.createdAt);
    const agentId = linkedRunMetaById.get(latestStatusComment.steeredIntoRunId ?? latestStatusComment.consumedByRunId ?? "")?.agentId ?? issueAssigneeAgentId;
    newestInput = { scope: historyKey, key: latestStatusComment.id, commentId: latestStatusComment.id,
      clientRequestId: latestStatusComment.clientRequestId, atMs, agentId,
      sentWhileLive: messageIntoLiveRun(atMs, agentId) };
  }
  useLayoutEffect(() => { retainedStatusInput.current = newestInput; });
  const statusComment = commentsById.get(newestInput?.commentId ?? "");
  const statusRunId = (newestInput?.commentId ? runs.findLast(run =>
    requestCommentByRun.get(run.id) === newestInput?.commentId)?.id : undefined) ??
    inputHeardPoints.get(newestInput?.commentId ?? "")?.runId ?? statusComment?.consumedByRunId ??
    statusComment?.steeredIntoRunId ?? inputRunIds.get(newestInput?.commentId ?? "") ?? newestInput?.runId;
  const statusLineRun = statusRunId ? runs.find(run => run.id === statusRunId) : null;
  const statusRunMeta = linkedRunMetaById.get(statusRunId ?? "");
  const statusOpening = openingInputsByRun.get(statusRunId ?? "")?.questionIds.has(newestInput?.commentId ?? "");
  // An old driver has no input items. Only the message that started its run
  // may use that run's first agent item as evidence that it was heard.
  const statusInputAtMs = newestInput?.atMs;
  const statusOpeningAgentItem = statusOpening && statusInputAtMs != null && !deliveryPointsByRun.get(statusRunId ?? "")?.hasInputs
    ? (transcriptByRun.get(statusRunId ?? "") ?? []).find(entry =>
      ["assistant", "thinking", "tool_call", "tool_result"].includes(entry.kind) &&
      toMs("firstSeenAt" in entry ? entry.firstSeenAt ?? entry.ts : entry.ts) >= statusInputAtMs)
    : undefined;
  const statusHeard = inputHeardPoints.get(newestInput?.commentId ?? "") ??
    (statusOpening ? deliveryPointsByRun.get(statusRunId ?? "")?.opening : undefined) ??
    (statusOpeningAgentItem ? {
      atMs: toMs("firstSeenAt" in statusOpeningAgentItem ? statusOpeningAgentItem.firstSeenAt ?? statusOpeningAgentItem.ts : statusOpeningAgentItem.ts),
      afterEventSeq: transcriptAuthoredCursor(statusOpeningAgentItem),
    } : undefined) ??
    (deliveryPointsByRun.get(statusRunId ?? "")?.hasInputs && newestInput?.heardPoint?.identity?.startsWith("ack:")
      ? undefined : newestInput?.heardPoint);
  if (newestInput) newestInput = { ...newestInput, runId: statusRunId, heardPoint: statusHeard,
    runStatus: terminalStatuses.get(statusRunId ?? "") ?? statusRunMeta?.status ?? statusLineRun?.status ??
      (newestInput.runId === statusRunId ? newestInput.runStatus : undefined),
    withdrawn: statusComment ? Boolean(statusComment.deletedAt) : newestInput.withdrawn,
    returnedToComposer: newestInput.returnedToComposer || returnedCommentIds.has(newestInput.commentId ?? "") ||
      props.restoredStoppedCommentIds?.has(`${issueId}:${newestInput.commentId}`) };
  // Provider settlement is not the person's stopping state.
  if (newestInput?.runStatus === "succeeded" && statusRunId && isUserStop(statusRunId))
    newestInput = { ...newestInput, runStatus: "cancelled" };
  const statusEntries = (transcriptByRun.get(statusRunId ?? "") ?? []).filter(entry => {
    const authoredAt = toMs("firstSeenAt" in entry ? entry.firstSeenAt ?? entry.ts : entry.ts);
    return statusHeard ? !authoredBeforeHeard(authoredAt, transcriptAuthoredCursor(entry), statusHeard)
      : Boolean(statusOpening && newestInput && authoredAt >= newestInput.atMs);
  });
  const statusItems = transcriptToTaskChatItems(statusEntries, { runId: statusRunId ?? "", running: true });
  const statusAnswerSealed = (newestInput?.runStatus === "succeeded" && Boolean(statusRunId &&
    (inputHeardPoints.get(newestInput.commentId ?? "")?.runId === statusRunId ||
      (statusOpening && (deliveryPointsByRun.get(statusRunId)?.opening || statusOpeningAgentItem))))) || (transcriptByRun.get(statusRunId ?? "") ?? []).some(entry => entry.kind === "assistant" && entry.channel === "final" &&
    !entry.delta && Boolean(entry.text.trim()) && entry.answers?.includes(newestInput?.commentId ?? "")) || statusEntries.some(entry => entry.kind === "assistant" && entry.channel === "final" &&
    !entry.delta && Boolean(entry.text.trim())) || comments.some(comment => {
      const key = nativeReplyKeysByCommentId.get(comment.id);
      if (comment.deletedAt || !key?.questionIds.includes(newestInput?.commentId ?? "")) return false;
      const answer = rawTranscriptByRun.get(key.runId)?.find(entry => entry.kind === "assistant" && entry.itemId === key.itemId);
      return sealedHistoricalInputs.has(newestInput?.commentId ?? "") || Boolean(key.runId === statusRunId &&
        (statusOpening || statusHeard) && (!answer || statusEntries.some(entry => entry.kind === "assistant" && entry.itemId === key.itemId)));

    });
  if (statusAnswerSealed && newestInput) newestInput = { ...newestInput, sealed: true };


  const tailTurnStatus = useMemo(
    () =>
      isTerminalRunStatus(tailStatus)
        ? null
        : taskChatTurnStatusModel(tailItems),
    [tailItems, tailStatus],
  );
  const pendingRuntimeRequest = latestPendingRuntimeRequest(tailItems);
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
  const renderRunnerSegment = (item: TaskChatTurnItem) => {
    const segment = runnerSegmentsById.get(item.id);
    if (!segment) return undefined;
    const current = segment.runId === tailRunId && item.id === runnerSegmentId(tailRunId ?? "", tailSegmentIndex);
    const presentation = current ? {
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
    } : segment;
    const retryMarker = item.footerRetryMarker;
    const receiptRetry = item.footerNotice?.kind === "message" ? renderMessageActions(item.footerNotice) : null;
    const retryFooterNotice = retryMarker && retryMarker.retryable !== false ? onTryAgainNoLiveExecutionPath ??
      (retryMarker?.runId && retryFailedRunHandler ? () => retryFailedRunHandler(retryMarker.runId!) : undefined) : undefined;
    const footerRetry = receiptRetry ?? (retryFooterNotice ? <Button type="button" variant="outline" size="xs"
      data-testid="task-chat-run-failed-try-again" disabled={!canRetryFailedRun || !!liveRun || !!retryFailedRunId || props.retryPreparing || tryAgainNoLiveExecutionPathPending}
      onClick={() => { void Promise.resolve().then(retryFooterNotice).catch(() => undefined); }}>
      {(retryMarker?.runId ? retryFailedRunId === retryMarker.runId : tryAgainNoLiveExecutionPathPending) ? "Trying again..." : "Try again"}</Button> : undefined);
    return <div data-testid={current ? "task-chat-live-transcript" : undefined}>
      <TaskChatRunnerSegment presentation={presentation} agentName={item.agentName} agentIcon={item.agentIcon} agent={item.agent}
        personStopped={item.summary.personStopped === true} footerNotice={item.footerNotice} footerRetry={footerRetry}
        onRuntimeRequestDecision={handleRuntimeRequestDecision} />
    </div>;
  };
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
  }, [interactions, pendingRuntimeRequest, coordinatorEnabled]);
  const { dismissedQuestionIds: dismissedInputIds, dismissQuestion: dismissInput } = useDismissedTaskQuestions(issueId, currentUserId);
  const isInputDismissed = useCallback((input: PendingComposerInput) =>
    input.kind === "durable"
      ? Boolean(input.interaction.dismissedAt) || dismissedInputIds.has(input.interaction.id) || dismissedInputIds.has(input.key)
      : dismissedInputIds.has(input.key), [dismissedInputIds]);
  const [dismissError, setDismissError] = useState<string | null>(null);
  const currentPendingInputs = useMemo(() => pendingComposerInputs.filter(input =>
    !isInputDismissed(input) && !(input.kind === "durable"
      && latestUserComment && toMs(input.interaction.createdAt) < toMs(latestUserComment.createdAt))),
  [pendingComposerInputs, isInputDismissed, latestUserComment]);
  const pendingReminderInputs = useMemo(() => currentPendingInputs.filter(input =>
    !(input.kind === "durable" && input.interaction.kind === "ask_user_questions")),
  [currentPendingInputs]);
  const currentPendingKeys = useMemo(() => new Set(currentPendingInputs.map(input => input.key)), [currentPendingInputs]);
  const [takeoverMode, setTakeoverMode] = useState<"open" | "normal">("open");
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
  const interactionDraftKey = selectedPendingInput
    ? `paperclip:task-input:${issueId ?? "unknown"}:${selectedPendingInput.key}`
    : undefined;
  const openPendingTakeover = useCallback(() => {
    inputSelectionVersionRef.current += 1;
    if (!pendingReminderInputs.some(input => input.key === selectedPendingInput?.key)) {
      setSelectedPendingKey(pendingReminderInputs[0]?.key ?? null);
    }
    setTakeoverMode("open");
  }, [pendingReminderInputs, selectedPendingInput]);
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
      const atMs = Date.now(), agentId = args[2] ? args[2].assigneeAgentId : issueAssigneeAgentId;
      setKnownStatusInput({ scope: historyKey, key: args[4], clientRequestId: args[4], atMs,
        agentId, localSend: true, sentWhileLive: messageIntoLiveRun(atMs, agentId) });
      const attempt = beginSubmission(args[4], args[2] ? {
        agentId: args[2].assigneeAgentId,
        agent: agentMap?.get(args[2].assigneeAgentId ?? ""),
      } : undefined, args[1]);
      const selectionVersion = ++inputSelectionVersionRef.current;
      explicitlyOpenedInputRef.current = null;
      setTakeoverMode("normal");
      try {
        await onAdd(...args);
        dismissInput(pendingComposerInputs.map(input => input.kind === "durable" ? input.interaction.id : input.key));
      } catch (error) {
        setKnownStatusInput(current => current && current.key === args[4] ? { ...current, sendFailed: true } : current);
        if (inputSelectionVersionRef.current === selectionVersion) {
          explicitlyOpenedInputRef.current = selectedPendingInput?.key ?? null;
          setSelectedPendingKey(selectedPendingInput?.key ?? null);
          setTakeoverMode(takeoverMode);
        }
        rejectSubmission(attempt, error);
        throw error;
      }
    },
    [beginSubmission, rejectSubmission, onAdd, pendingComposerInputs, selectedPendingInput, dismissInput, agentMap, takeoverMode, issueId, historyKey, issueAssigneeAgentId, runs, linkedRunMetaById, liveRun],
  );
  // A message an MCP Apps view proposed, sent only after the viewer clicked
  // Send, through the same path as a typed message.
  const sendMcpAppMessage = useCallback(
    (body: string, clientRequestId: string) => handleThreadAdd(body, undefined, undefined, undefined, clientRequestId),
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
      : runnerSubmissionPending || (queuedCommentIds.has(latestUserComment.id) && !!queuedMessageQueue?.executionWait));
  const requestExecution = requestRun?.id === liveRun?.id ? liveExecution : linkedRunMetaById.get(requestRun?.id ?? "")?.execution;
  const requestWait = latestUserComment && queuedCommentIds.has(latestUserComment.id) ? queuedMessageQueue?.executionWait : null;
  // Submission tracks the interruption identity present at Send. An older
  // recovery cannot own the new reply; a matching new outcome ends submission.
  const recoveryOwnsStatus = !runnerSubmissionPending && (!tailRunId || tailChainIds.includes(observedRunId)) &&
    !isUserStop(observedRunId) && isConversationRecovery(props.interruption,
    terminalStatuses.get(observedRunId) ?? linkedRunMetaById.get(observedRunId)?.status);
  const requestLabel = recoveryOwnsStatus ? "Preparing your reply…"
    : requestWait?.message ?? (requestStatus === "queued" ? requestExecution?.cause ? requestExecution.label : "Queued" : undefined) ?? "Starting…";
  // While the task offers Retry nothing is on its way by itself: words, no working sign.
  const requestWorking = !(recoveryOwnsStatus && props.interruption?.state === "failed" && props.interruption.canRetry) &&
    (HELD_BY_RECOVERY_REASONS.has(requestWait?.reason ?? requestExecution?.cause ?? "") ||
    (!requestWait && !requestExecution?.cause && (!requestRun || requestStatus === "queued")));
  // A person's message the server holds behind a Stop's recovery is still on
  // its way: draw the working sign with the server's own words, not a blank.
  const heldRequestVisible = isRequestHeld(queuedMessageQueue, latestUserComment?.id) && !composerPause;
  const interruptionStarting = !isTerminalIssueStatus(issueStatus) &&
    ((props.interruption?.state === "working" && !observedRunEnded) || props.interruption?.state === "retry_scheduled");
  const optimisticRunnerStartup =
    !heldRequestVisible && hasAgentAssignee && (issueStatus !== "blocked" || runnerSubmissionPending) &&
    (!startupBlocked || requestPending) && !isUserStop(requestRun?.id ?? "") &&
    (!tailRunId || (requestPending && requestChain.includes(tailRunId))) &&
    (props.retryPreparing || interruptionStarting || requestPending || runnerSubmissionPending ||
      commentItems.some(
        (item) =>
          item.kind === "message" &&
          item.author === "human" &&
          item.optimistic === "pending",
      ));

  // Retry admission has no run yet, and can still carry the failed attempt's
  // recovery ownership. Keep its clock from the press through acknowledgement;
  // projections have no saved start time, so observe their startup transition.
  const retryStartup = props.retryPreparing || (!runnerSubmissionPending && optimisticRunnerStartup && interruptionStarting);
  const retryStartRef = useRef<{ issueId: typeof issueId; atMs: number } | null>(null);
  if (!retryStartup || liveRun) retryStartRef.current = null;
  else if (!retryStartRef.current || retryStartRef.current.issueId !== issueId)
    retryStartRef.current = { issueId, atMs: Date.now() };
  // Admission has no run owner yet. A send uses its captured recipient and
  // send time, while Retry belongs to the task's agent, not the next draft.
  const requestAgentId = retryStartup ? issueAssigneeAgentId : submissionAgentId ?? issueAssigneeAgentId;
  const requestAgent = requestAgentId ? agentMap?.get(requestAgentId) : undefined;
  const requestStartedAtMs = retryStartup ? retryStartRef.current?.atMs ?? null
    : submissionStartedAtMs ?? (latestUserComment ? toMs(latestUserComment.createdAt) : null);
  // A sealed answer keeps its own run quiet. A different live wake/routine
  // has no human send to wait for, and owns its clock from the run's start.
  const selfStartedRun = (!newestInput || ((newestInput.sealed || newestInput.returnedToComposer) && statusRunId !== liveRun?.id)) &&
    liveRun && (terminalStatuses.get(liveRun.id) ?? linkedRunMetaById.get(liveRun.id)?.status ?? liveRun.status) === "running" &&
    !(transcriptByRun.get(liveRun.id) ?? []).some(entry => entry.kind === "run_terminal") ? liveRun : null;
  const selfStartedItems = selfStartedRun
    ? transcriptToTaskChatItems(transcriptByRun.get(selfStartedRun.id) ?? [], { runId: selfStartedRun.id, running: true }) : [];
  const statusOwnerRunId = selfStartedRun?.id ?? statusRunId;
  const statusClock = selfStartedRun ? toMs(linkedRunMetaById.get(selfStartedRun.id)?.startedAt ?? selfStartedRun.startedAt ?? selfStartedRun.createdAt)
    : statusLineRun ? taskChatTurnStart({ ...statusLineRun, createdAt: statusLineRun.createdAt ?? "" }, comments,
    requestCommentByRun.get(statusLineRun.id), transcriptByRun.get(statusLineRun.id) ?? []).startedAtMs
    : retryStartup ? requestStartedAtMs : newestInput?.runStartedAtMs ?? newestInput?.atMs ?? null;
  if (newestInput) newestInput = { ...newestInput, runStartedAtMs: statusClock };
  // Use the same surviving rows as the thread renderer, not the run's status
  // or the mere presence of an interruption projection. Footer notices keep
  // their run ownership when the renderer moves them beside an answer.
  const { noticeRunIds } = useTaskChatStatus();
  const pageNotice = useContext(TaskTerminalNoticePage);
  const electedPageNotice = pageNotice.target ? pageNotice.candidate : null;
  const terminalNoticeElection = new Map<string, "page" | "notice">();
  if (electedPageNotice) terminalNoticeElection.set(electedPageNotice.runId, "page");
  const terminalNoticeRunIds = new Set(noticeRunIds);
  if (electedPageNotice) terminalNoticeRunIds.add(electedPageNotice.runId);
  const drawn = compactAdjacentErrors(threadItems);
  // Rows select a presenter, but only mounted text reports a terminal receipt.
  // In particular an empty settled turn is not a notice.
  const hasThreadNotice = drawn.items.some(item => {
    const marker = item.kind === "marker" ? item : drawn.retryMarkers.get(item.id);
    const runId = marker?.runId ?? (marker && /:(failure|terminal-notice)$/.test(marker.id)
      ? marker.id.replace(/:(failure|terminal-notice)$/, "") : undefined);
    return runId === statusOwnerRunId && Boolean(marker?.label.trim()) || item.kind === "message" &&
      Boolean(item.text.trim()) && (item.endStateRunId ?? [...failureNoticeIds].find(([, id]) => id === item.id)?.[0]) === statusOwnerRunId;
  });
  const statusFacts = {
    terminalNoticeRunIds,
    sealed: Boolean(newestInput?.sealed) && !retryStartup,
    selfStarted: Boolean(selfStartedRun), agentId: selfStartedRun?.agentId,
    heard: Boolean(selfStartedRun || statusHeard), runId: statusOwnerRunId, status: selfStartedRun ? "running" : retryStartup ? undefined : newestInput?.runStatus ??
      (!retryStartup && newestInput?.commentId && confirmedRecoveryFailure && props.interruption?.unansweredCommentId === newestInput.commentId ? "failed" : undefined),
    execution: statusOwnerRunId === liveRun?.id ? liveExecution : statusRunMeta?.execution,
    // One run-phase input. The server's startupStage can replace this local feed.
    runPhaseLabel: runStartupStageLabel(!selfStartedRun && statusLineRun?.status === "queued" ? "getting_ready" : null),
    activityLabel: taskChatActivityLabel(selfStartedRun ? selfStartedItems : statusItems) ??
      (selfStartedRun ? nativeActivityLabelByRun.get(selfStartedRun.id) : undefined), items: selfStartedRun ? selfStartedItems : statusItems,
    notice: !selfStartedRun && queuedMessageQueue?.entries.some(entry => entry.comment.id === newestInput?.commentId)
      ? queuedMessageQueue.executionWait?.message : null,
    stopping: stoppingReply && statusOwnerRunId === liveRun?.id,
    socketLost: Boolean(companyId && openedStatusSocket.current === companyId && !statusSocketConnected),
    withdrawn: !selfStartedRun && newestInput?.withdrawn,
    clockKey: statusOwnerRunId ? `${statusOwnerRunId}:${statusClock ?? ""}` : `send:${newestInput?.key ?? ""}`, startedAtMs: statusClock,
  };
  // Keep header/log suppression on the existing live-content contract, not a
  // saved input's terminal run. This context does not elect the dock status.
  const statusHeaderRunId = liveRun && !tailEnded && !failureNoticeIds.has(liveRun.id) &&
    ["queued", "running"].includes(terminalStatuses.get(liveRun.id) ?? linkedRunMetaById.get(liveRun.id)?.status ?? liveRun.status)
    ? liveRun.id : null;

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
  // The backend's saved-input receipt beats inferred transcript answers and
  // resource-only recovery. It names the exact current-session person message.
  const latestSavedUserCommentId = latestUserComment?.clientRequestId
    ? comments.find(comment => comment.clientRequestId === latestUserComment.clientRequestId && !comment.id.startsWith("optimistic-"))?.id ?? latestUserComment.id
    : latestUserComment?.id;
  const owedMessage = (confirmedRecoveryFailure || issueStatus === "blocked" && observedRunStatus !== "succeeded" &&
    (!props.interruption?.observedRunId || props.interruption.failure)) && props.interruption?.state === "failed" && props.interruption.canRetry &&
    props.interruption.unansweredCommentId === latestSavedUserCommentId;
  const blockedChat = conversationMode && !heldRequestVisible && (issueStatus === "blocked" || (owedMessage && !isTerminalIssueStatus(issueStatus))) && latestUserComment &&
    latestUserComment.body.trim() !== "/new" && !requestStopped && (owedMessage || (!requestAnswered && !savedAnswer)) &&
    (owedMessage || (!failureNoticeIds.has(requestRun?.id ?? "") && !failureNoticeIds.has(latestRun?.id ?? ""))) &&
    !liveRun && !runs.some(run => ["queued", "running", "scheduled_retry"].includes(terminalStatuses.get(run.id) ?? run.status)) &&
    !props.retryPreparing && !props.scheduledRetry && !composerPause &&
    !interactions?.some(interaction => interaction.status === "pending") &&
    (owedMessage || !props.interruption || props.interruption.state === "resolved");
  const blockedRetry = !retryAllowed ? undefined : blockedChat && owedMessage ? onTryAgainNoLiveExecutionPath
    : blockedChat && canRetryFailedRun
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

  const projectedFailureNotice = refusedReceiptNotice ?? (blockedChatNotice ? { itemId: blockedNoticeItem?.id, content: blockedChatNotice } : undefined);
  const failureFooterRunId = refusedReceiptNotice ? noticeOwnedRunId : blockedNoticeItem?.kind === "marker" ? blockedNoticeItem.runId
    : props.interruption?.observedRunId ?? latestRun?.id;
  const failureNotice = failureFooterRunId && terminalNoticeElection.has(failureFooterRunId) ? undefined : projectedFailureNotice;
  const failureHasAnswer = failureFooterRunId && threadItems.some(item => {
    const turn = item.kind === "turn" ? item : item.kind === "message" ? item.attachedTurn : undefined;
    return turn?.standaloneHeader && turn.settled && turn.summary.failed && !turn.summary.personStopped && turn.id.startsWith(`${failureFooterRunId}:turn`);
  });
  const answerNotice = failureNotice && failureFooterRunId && failureHasAnswer
    ? { runId: failureFooterRunId, content: cloneElement(failureNotice.content, { compact: true }) } : null;
  if (failureNotice && failureFooterRunId) terminalNoticeRunIds.add(failureFooterRunId);
  // A terminal status cannot precede its explanation. Elect a text presenter
  // now, then replace it atomically when the richer page receipt arrives.
  const terminalFallback = statusOwnerRunId && !hasThreadNotice && !terminalNoticeRunIds.has(statusOwnerRunId) &&
    ["failed", "timed_out", "cancelled", "interrupted"].includes(statusFacts.status ?? "") && !statusFacts.stopping && !isUserStop(statusOwnerRunId)
    ? { runId: statusOwnerRunId, content: <div role="status" data-testid="task-chat-terminal-notice">{
      ["cancelled", "interrupted"].includes(statusFacts.status!) ? "This attempt was cancelled." : "Couldn't finish this attempt."}</div> } : null;
  if (terminalFallback) {
    terminalNoticeElection.set(terminalFallback.runId, "notice");
    terminalNoticeRunIds.add(terminalFallback.runId);
  }
  const electedFailureNotice = terminalFallback ? { content: terminalFallback.content } : failureNotice;
  const noticeElection = useMemo(() => new Map<string, "page" | "notice">([
    ...(electedPageNotice ? [[electedPageNotice.runId, "page"] as const] : []),
    ...(terminalFallback ? [[terminalFallback.runId, "notice"] as const] : []),
  ]), [electedPageNotice?.runId, terminalFallback?.runId]);
  const status = newestMessageStatus(newestInput, statusFacts);
  const statusAgent = agentMap?.get(status.agentId ?? "") ?? requestAgent;
  // Runless admission failures belong to the saved-message notice, not a run ending.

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
      const failedRunId = [...failureNoticeIds].find(([, id]) => id === item.id)?.[0];
      const retryAnswered = failedRunId && [...runChainIdsById].some(([id, chain]) => id !== failedRunId && chain.includes(failedRunId) &&
        linkedRunMetaById.get(id)?.status === "succeeded" && settledReplyRunIds.has(id));
      if (failedRunId && !retryRefusedRunIds.has(failedRunId) && onRetryFailedRun && !retryAnswered) return <Button type="button" variant="outline" size="xs"
        disabled={!canRetryFailedRun || !!liveRun || !!retryFailedRunId || props.retryPreparing}
        onClick={() => { void Promise.resolve().then(() => retryFailedRunHandler?.(failedRunId)).catch(() => undefined); }}>
        {retryFailedRunId === failedRunId ? "Retrying…" : "Retry"}</Button>;
      if (item.author !== "agent" || item.optimistic) return null;
      return (
        <TaskChatBubbleActions
          copyText={item.text}
          fastResponse={item.origin === "fast_response"}
          feedback={
            onVote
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
      failureNoticeIds, retryRefusedRunIds, onRetryFailedRun, canRetryFailedRun, liveRun, retryFailedRunId, props.retryPreparing, retryFailedRunHandler,
      runChainIdsById, linkedRunMetaById, settledReplyRunIds,
      onVote,
      feedbackVoteByTargetId,
      feedbackDataSharingPreference,
      feedbackTermsUrl,
    ],
  );

  const renderQueuedAction = useCallback(
    (item: TaskChatMessageItem) => {
      const runId = item.queueTargetRunId;
      if (steeringAnchorByCommentId.has(item.id) || stopPending || stoppingReply || composerPause || item.optimistic !== "queued" || !runId || !onInterruptQueued)
        return null;
      // Agent Chat: Interrupt while the agent starts cancels the start; the tray says it sends when the agent starts.
      if (conversationMode && queuedMessageQueue?.steeringDisposition === "temporarily_unavailable") return null;

      const isInterrupting = interruptingQueuedRunId === runId;
      return (
        <Button
          type="button"
          variant="link"
          className="h-auto p-0 text-(length:--text-micro)"
          disabled={isInterrupting}
          onClick={() => void onInterruptQueued(runId)}
        >
          {isInterrupting ? "Interrupting…" : "Interrupt"}
        </Button>
      );
    },
    [steeringAnchorByCommentId, stopPending, stoppingReply, composerPause, interruptingQueuedRunId, onInterruptQueued, conversationMode, queuedMessageQueue?.steeringDisposition],
  );

  const reopenToolReview = useCallback((interactionId: string) => {
    inputSelectionVersionRef.current += 1;
    const key = pendingComposerInputs.find(input => input.kind === "durable" && input.interaction.id === interactionId)?.key ?? `interaction:${interactionId}`;
    explicitlyOpenedInputRef.current = key;
    setSelectedPendingKey(key);
    setTakeoverMode("open");
  }, [pendingComposerInputs]);

  const renderInteraction = useCallback(
    (item: TaskChatInteractionItem) => (
      <TaskChatInteractionCard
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
            settledRunIds,
            tailRunId,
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
        onUploadImage={imageUploadHandler}
        mentions={mentions}
        externalReferences={externalReferences}
      />
    ),
    [
      agentMap,
      currentUserId,
      userLabelMap,
      onAcceptInteraction,
      onRejectInteraction,
      onSubmitInteractionAnswers,
      onCancelInteraction,
      onSubmitInteractionVerdicts,
      imageUploadHandler,
      mentions,
      externalReferences,
      planDocument,
      planDocumentSourceRunId,
      settledRunIds,
      tailRunId,
      reopenToolReview,
    ],
  );

  const historyControl = props.historyControl ?? (
    props.compactHistory && props.onExpandHistory
    && (deferredTranscriptRunIds.size > 0 || logRuns.some((run) => truncatedRunIds?.has(run.id)))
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

  const takeoverContent = selectedPendingInput ? (
    selectedPendingInput.kind === "runtime" ? (
      <TaskChatProtocolCard
        item={selectedPendingInput.item}
        presentation="takeover"
        draftKey={interactionDraftKey}
        imageUploadHandler={imageUploadHandler}
        mentions={mentions}
        onRuntimeRequestDecision={handleRuntimeRequestDecision}
      />
    ) : (
      <TaskChatInteractionCard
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
        onAcceptInteraction={onAcceptInteraction}
        onRejectInteraction={onRejectInteraction}
        onSubmitInteractionAnswers={onSubmitInteractionAnswers}
        onSubmitInteractionVerdicts={onSubmitInteractionVerdicts}
        onUploadImage={imageUploadHandler}
        mentions={mentions}
        externalReferences={externalReferences}
      />
    )
  ) : null;
  const composerTakeover =
    takeoverMode === "open" && selectedPendingInput && takeoverContent
      ? {
          id: selectedPendingInput.key,
          label: selectedPendingInput.label,
          hideLabel:
            selectedPendingInput.kind === "durable" &&
            selectedPendingInput.interaction.kind === "request_confirmation" &&
            Boolean(selectedPendingInput.interaction.payload.toolAction),
          pendingCount: Math.max(1, pendingReminderInputs.length),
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
          onShowNext: showNextPendingInput,
          inlineSkip:
            selectedPendingInput.kind === "durable"
              ? selectedPendingInput.interaction.kind ===
                  "ask_user_questions" ||
                selectedPendingInput.interaction.kind ===
                  "request_item_verdicts"
              : selectedPendingInput.item.requestType === "input" &&
                Boolean(selectedPendingInput.item.questionSet),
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
  const { isMobile } = useSidebar();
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
    // A successful read can still trail the live stream's sequence watermark.
    // It is loading, even after initial hydration, unless the repair read failed.
    if (logCatchingUpRunIds?.has(run.id) && !logErrorsByRun.has(run.id) && !selectedNativeRunIds.has(run.id)) return true;
    if (nativeCatchingUpRunIds?.has(run.id) && !nativeTranscriptErrorsByRun.has(run.id) && selectedNativeRunIds.has(run.id)) return true;
    if (unavailableRunIds.has(run.id)) return false;
    if (historyWaitExpired && isTerminalRunStatus(run.status) && rawTranscriptByRun.get(run.id)?.length &&
      !logsAreInitiallyHydrating && !(run.runtimeMode === "native" && nativeEventsAreInitiallyHydrating)) return false;
    // A complete native source does not wait forever for an absent alternate
    // log. Still wait for a real log read before choosing between fresh sources.
    if (run.runtimeMode === "native" && hydratedNativeRunIds.has(run.id) &&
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
  // selectBudgetedTranscriptRuns for the live, steered and settled rules.
  // Finished native turns are visible history, not deferrable diagnostics.
  // Wait for their own records; a newer success must never evict their activity.
  const budgetedTranscriptRuns = selectBudgetedTranscriptRuns(pendingTranscriptRuns.filter(run =>
    run.runtimeMode !== "native" || !isTerminalRunStatus(run.status)), {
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
  // Hydrating a run inserts activity around its saved reply and can move the
  // latest viewport substantially. Compact opens hydrate only their bounded
  // recent window, but its saved cards and latest turn must arrive together so
  // the first readable frame already has its final structure.
  const chatMetadataPending = Boolean(issueId && conversationMode && (
    (pendingQuestions.enabled && pendingQuestions.isPending) ||
    (decisionReceipts.enabled && decisionReceipts.isPending) ||
    (taskHandoffs.enabled && taskHandoffs.isPending)
  ));
  const savedHistoryPending = initialHistoryPending || planLoading || chatMetadataPending;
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
  const [revealedHistoryKey, setRevealedHistoryKey] = useState<string | null | undefined>(undefined);
  const revealCachedHeader = connectionStatus !== "online" && Boolean(threadHeader);
  const historyRevealed = revealedHistoryKey === historyKey || revealCachedHeader;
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
    if (revealCachedHeader) setRevealedHistoryKey(historyKey);
  }, [revealCachedHeader, historyKey]);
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
  const scrollTarget = taskChatHashAnchor(scrollNavigation.hash ?? "");
  const scrollCommentId = scrollTarget?.startsWith("comment-") ? scrollTarget.slice("comment-".length) : null;
  const scrollWaitKey = scrollCommentId ? JSON.stringify([issueId, scrollNavigation.key, scrollNavigation.hash]) : "";
  const [expiredScrollWaitKey, setExpiredScrollWaitKey] = useState<string | null>(null);
  const scrollTargetPending = Boolean(scrollCommentId && initialHistoryPending &&
    !comments.some(comment => comment.id === scrollCommentId) && expiredScrollWaitKey !== scrollWaitKey);
  useEffect(() => {
    if (!scrollTargetPending) return;
    const timer = window.setTimeout(() => setExpiredScrollWaitKey(scrollWaitKey), INITIAL_HISTORY_REVEAL_TIMEOUT_MS);
    return () => window.clearTimeout(timer);
  }, [scrollTargetPending, scrollWaitKey]);
  const prepareInitialContent = Boolean(scrollNavigation.hash) || !historyPending || historyRevealed || historyWaitExpired;
  // Supporting requests can stall without rejecting. Bound the first reveal
  // independently of their pending states so saved conversation and the
  // composer stay accessible, with an explicit incomplete-history notice.
  useEffect(() => {
    if (historyRevealed) return;
    const timer = window.setTimeout(() => {
      setExpiredHistoryWait({ historyKey });
      setRevealedHistoryKey(historyKey);
    }, INITIAL_HISTORY_REVEAL_TIMEOUT_MS);
    return () => window.clearTimeout(timer);
  }, [historyRevealed, historyKey]);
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
  useEffect(() => {
    if (!historyRevealed || !issueId) return;
    scheduleIssueDetailPaintMeasure(ISSUE_DETAIL_CONTENT_PAINT_MARK, ISSUE_DETAIL_CONTENT_MEASURE);
  }, [historyRevealed, issueId]);
  const retryHistory = () => {
    onRetryInitialHistory?.();
    retryLogs?.();
    retryNativeEvents?.();
    for (const read of questionReads) if (read.isError) void read.refetch();
    void retryPlan();
  };

  // The sender already drew its optimistic message at Send. Other seats must
  // wait for the hydrated human row, not announce it from a bodyless frame.
  const drawnStatusInput = useRef<{ scope: string | null; key: string } | null>(null);
  if (newestInput && historyRevealed && threadItems.some(item =>
    item.kind === "message" && item.author === "human" && item.id === newestInput.commentId)) {
    drawnStatusInput.current = { scope: historyKey, key: newestInput.key };
  }
  const statusMessageDrawn = newestInput?.localSend || drawnStatusInput.current?.scope === historyKey
    && drawnStatusInput.current.key === newestInput?.key;
  const statusLine = status.visible && (selfStartedRun || retryStartup || statusMessageDrawn) &&
    (statusOwnerRunId || !failureNotice || retryStartup)
    ? <TaskChatStatusLine key={selfStartedRun?.id ?? newestInput!.key} state={status.state}
      clockKey={status.clockKey} startedAtMs={status.startedAtMs}
      agent={statusAgent ?? (status.agentId ? { id: status.agentId } : undefined)} /> : null;

  const tailUsesRunner = tailRunSource?.adapterType === "paperclip_runner" || optimisticRunnerStartup || tailBeforeTurn;
  const tailHeader = <TaskChatRunnerHeader
    hasContent={taskChatRunHasContent(paperclipRunnerTimelineItems(tailItems))}
    runId={tailRunId}
    agentName={visibleTailAgentName}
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

  return (
    <TaskTerminalNoticeElection.Provider value={noticeElection}>
    {electedPageNotice && pageNotice.target ? createPortal(electedPageNotice.content, pageNotice.target) : null}
    <TaskChatAnswerPlacementProvider answers={savedAnswerPlacements} boundaries={heardPoints} itemRuns={placementItemRuns} runIdentities={placementRunIdentities}>
    <TaskChatStatusContext.Provider value={statusHeaderRunId}>
    <TaskChatRequestHistoryContext.Provider value={issueId ?? "unknown"}>
    <TaskChatQuestionInteractionsContext.Provider value={interactions ?? []}>
    <McpAppIssueProvider issueId={issueId} sendMessage={composerDisabledReason ? null : sendMcpAppMessage}>
    <ProviderToolIconsProvider companyId={companyId}>
    <ToolCallProgressProvider issueId={issueId}>
    <TaskChatCreditSealsContext.Provider value={creditedUnknownRunIds}>
    <TaskChatExpansionState.Provider value={expansionState.current}>
      <TaskChatInitialOverflow.Provider value={Boolean(issueId) && historyRevealed && initialOverflowRef.current?.key === historyKey && initialOverflowRef.current?.overflow === true}>
      <TaskChatScrollReady.Provider value={scrollLayoutReady && !scrollTargetPending}>
        <TaskChatPresentationProvider
          mode={streamlinedUiEnabled ? "streamlined" : "production"}
        >
          <div
            className={cn(
              "relative flex min-h-0 flex-1 flex-col",
              // Customer content: masked in session replay, skipped by autocapture.
              ANALYTICS_MASK_CLASS,
              isMobile && !historyRevealed && "task-chat-history-pending",
            )}
            data-testid="task-chat-thread"
            ref={historyShellRef}
          >
            {!historyRevealed ? (
              <div className="absolute inset-0 z-10 overflow-hidden bg-background" data-testid="task-chat-history-loading">
                <TaskChatLoadingShell mobile={isMobile} streamlined={streamlinedUiEnabled} coordinator={coordinatorEnabled} />
              </div>
            ) : null}
            <div
              className={cn(
                "relative flex min-h-0 flex-1 flex-col",
              )}
              aria-busy={!historyRevealed}
            >
              {connectionStatus === "online" && !historyRecoveryGrace && (historyError || (historyPending && historyWaitExpired)) ? (
                <div
                  role="status"
                  className="absolute inset-x-0 top-0 z-20 mx-auto flex w-full max-w-(--tc-shell-max-w) items-center gap-2 border border-border bg-background px-4 py-2 text-sm text-muted-foreground"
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
                <TaskChatSessionLogContext.Provider value={statusHeaderRunId}><TaskChatAnswerNoticeContext.Provider value={answerNotice}>
                {prepareInitialContent ? (
                  <>
                    {items.length === 0 && !tailRunId && !optimisticRunnerStartup && !scrollingHistory?.hasMore ? (
                      <div
                        className="min-h-0 flex-1 overflow-y-auto"
                      >
                        {threadHeaderWithBlockers || pendingQuestions.isError || decisionReceipts.isError || decisionReceipts.hasNextPage || taskHandoffs.isError || taskHandoffs.hasNextPage ? (
                          <div
                            className={cn(
                              "mx-auto flex w-full max-w-(--tc-shell-max-w) flex-col gap-6 px-4",
                              isMobile ? "pt-4" : "pt-3",
                              streamlinedUiEnabled && "md:px-0",
                            )}
                            data-testid="task-chat-thread-header"
                          >
                            {threadHeaderWithBlockers}
                            <CoordinatorChatQuestionStatus query={pendingQuestions} /><CoordinatorChatReceiptStatus query={decisionReceipts} scroll={!!scrollingHistory} />
                            <CoordinatorChatHandoffStatus query={taskHandoffs} scroll={!!scrollingHistory} />
                          </div>
                        ) : null}
                        <div role={historyPending ? "status" : undefined} className="px-3 py-10 text-center text-sm text-muted-foreground">
                          {historyPending ? "Loading task history…" : emptyMessage}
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
                      <TaskChatThreadView
                        items={requestPending ? threadItems.filter(item => runnerSegmentsById.has(item.id) || !requestChain.some(id => item.id.startsWith(`${id}:turn`) || item.id === `${id}:execution-wait`)) : threadItems}
                        scrollingHistory={scrollingHistory}
                        pinnedInputIds={pinnedInputIds}
                        unheardInputIds={unheardInputIds}
                        inputHeardPoints={inputHeardPoints}
                        runOutputRuns={runOutputRuns}
                        attachments={attachments}
                        header={<>{threadHeaderWithBlockers}{!issueBrief ? historyControl : null}<CoordinatorChatQuestionStatus query={pendingQuestions} /><CoordinatorChatReceiptStatus query={decisionReceipts} scroll={!!scrollingHistory} /><CoordinatorChatHandoffStatus query={taskHandoffs} scroll={!!scrollingHistory} /></>}
                        renderInteraction={renderInteraction}
                        renderBrief={renderBrief}
                        renderMessageActions={renderMessageActions}
                        renderQueuedAction={renderQueuedAction}
                        renderTurn={renderRunnerSegment}
                        executionNotice={answerNotice && failureNotice ? { ...failureNotice, content: null } : electedFailureNotice}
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
                        tail={
                          tailRunId ||
                          optimisticRunnerStartup || requestPending ||
                          bottomBlockerLinks ? (
                            <>
                              {!tailSegmentSettled && !recoveryOwnsStatus && tailRunId ? (
                                <div data-testid="task-chat-live-transcript">
                                  {tailRunId && tailEntries.length > 0 && cutLogRunIds.has(tailRunId) && !cutLogNoteRunIds.has(tailRunId)
                                    ? <TaskChatMarker item={cutLogNote(tailRunId)} /> : null}
                                  <TaskChatShimmerScope items={tailItems}>
                                  {!tailUsesRunner ? tailHeader : null}
                                  {tailUsesRunner ? (
                                    <TaskChatRunnerTurn
                                      key={tailSegmentKey}
                                      showHeader={false}
                                      header={tailHeader}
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
                                      items={tailItems}
                                      readReceipt={tailReadReceipt}
                                      allowSummaryFallback={!paperclipRunnerTail ||
                                        terminalHydratedRunIds.has(tailRunId ?? "") ||
                                        tailEntries.some((entry) => entry.kind === "run_terminal")}
                                      personStopped={isUserStop(tailRunId ?? "")}
                                      status={
                                        optimisticRunnerStartup
                                          ? "queued"
                                          : tailStatus
                                      }
                                      startedAtMs={tailStartedAtMs}
                                      finishedAtMs={tailFinishedAtMs}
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
                                      {isTerminalRunStatus(tailStatus) ? <TaskChatAnswerFooter runId={tailRunId} failed={tailStatus !== "succeeded" && !isUserStop(tailRunId ?? "")}
                                        duration={formatAnswerDuration(tailStartedAtMs == null || tailFinishedAtMs == null ? null : tailFinishedAtMs - tailStartedAtMs)}
                                        state={answerEndState({ duration: formatAnswerDuration(tailStartedAtMs == null || tailFinishedAtMs == null ? null : tailFinishedAtMs - tailStartedAtMs),
                                          failed: tailStatus !== "succeeded", personStopped: isUserStop(tailRunId ?? "") })}
                                        at={tailFinishedAtMs} copyText={answerCopyText(tailItems)} /> : null}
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
                          ) : null
                        }
                        contentKey={`${autoFollowContentKey}:${historyRevealed}:${Boolean(blockedChatNotice)}`}
                        className={isMobile ? undefined : "pt-3"}
                      />
                    )}
                  </>
                ) : null}
                </TaskChatAnswerNoticeContext.Provider></TaskChatSessionLogContext.Provider>
              </div>
            </div>
            {assignedAgentForNotice?.status === "paused" && !isTerminalIssueStatus(issueStatus) ? (
              <div className="mx-auto w-full max-w-(--tc-shell-max-w) px-4 pt-2">
                <IssueAssigneePausedNotice
                  agent={assignedAgentForNotice}
                  issueStatus={issueStatus}
                  onResume={onResumeAssignee}
                  resuming={resumeAssigneePending}
                />
              </div>
            ) : null}
            {!showComposer ? <div className="mx-auto w-full max-w-(--tc-shell-max-w) px-4">{statusLine}</div> : null}
            {showComposer ? (
              <TaskChatComposerDock mobile={isMobile} streamlined={streamlinedUiEnabled} concealed={!historyRevealed}>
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
                      {!composerPause ? (
                        <TaskChatQueuedMessages
                          agentStarting={tailBeforeTurn && queuedMessageQueue?.targetRunId === tailRunId}
                          stopPending={stopPending || stoppingReply}
                          conversationMode={conversationMode}
                          heldRequest={heldRequestVisible}
                          executionRecoveryPending={Boolean(
                            (props.recoveryAction && !["resolved", "cancelled"].includes(props.recoveryAction.status)) ||
                            [...(linkedRuns ?? []).map(run => ({ ...run, id: run.runId })), ...(liveRuns ?? []), ...(activeRun ? [activeRun] : [])]
                              .some(run => run.execution?.phase === "recovery_needed" && !statusRelevance.isHistoricalRun(run.id))
                          )}
                          key={issueId}
                          queue={visibleQueuedMessageQueue}
                          hiddenCommentIds={hiddenQueuedCommentIds}
                          onEdit={beginQueuedEdit}
                          editingCommentId={queuedEdit?.commentId ?? null}
                          autoSteerDelayMs={stopPending || stoppingReply ? null : queuedMessageAutoSteerDelayMs}
                          attemptedAutoSteerKeys={attemptedAutoSteer.current}
                          autoSteerCommentIds={locallySubmittedCommentIds}
                          onReorder={async (orderedCommentIds, revision) => {
                            if (!onReorderQueuedComments)
                              throw new Error("Queue reordering is unavailable.");
                            await onReorderQueuedComments(
                              orderedCommentIds,
                              revision,
                            );
                          }}
                          onSteer={async (commentId, revision) => {
                            if (!onSteerQueuedComment)
                              throw new Error("Steering is unavailable.");
                            await onSteerQueuedComment(commentId, revision);
                          }}
                          onInterrupt={
                            onInterruptQueued && queuedMessageQueue?.queueId
                              ? async () => {
                                  return onInterruptQueued(
                                    queuedMessageQueue.targetRunId,
                                  );
                                }
                              : undefined
                          }
                          onDiscard={async (commentId, revision) => {
                            if (commentId.startsWith("optimistic-")) {
                              if (!onCancelQueued)
                                throw new Error("Discard is unavailable.");
                              onCancelQueued(commentId);
                              return;
                            }
                            if (!onDiscardQueuedComment)
                              throw new Error("Discard is unavailable.");
                            await onDiscardQueuedComment(commentId, revision);
                            if (queuedEdit?.commentId === commentId)
                              setQueuedEdit(null);
                          }}
                        />
                      ) : null}
                      <div className="relative z-10">
                        {statusLine}
                        <TaskChatComposer
                          composerRef={composerRef}
                          onAdd={handleThreadAdd}
                          onRetainedSubmissionChange={onRetainedSubmissionChange}
                          onRestoreReady={onRestoreReady}
                          confirmedSubmissionIds={new Set(comments.filter((comment) =>
                            comment.authorUserId === currentUserId && comment.clientRequestId &&
                            !comment.id.startsWith("optimistic-")
                          ).map((comment) => comment.clientRequestId!))}
                          onStop={liveRun && !tailEnded && (!tailHasFinalResponse || comments.some(comment =>
                            unheardInputIds.has(comment.id) && (comment.steeredIntoRunId ?? comment.consumedByRunId ??
                              comment.queueTargetRunId ?? inputRunIds.get(comment.id) ??
                              (toMs(comment.createdAt) > toMs(liveRun.createdAt) ? liveRun.id : undefined)) === liveRun.id)) && onCancelRun ? () => {
                            const id = liveRun.id;
                            setStoppedRunIds(ids => new Set(ids).add(id));
                            setStoppingRunId(id);
                            return Promise.resolve().then(() => onCancelRun()).catch(error => {
                              // A rejected Stop is not an ended run. Keep the clock and current activity live.
                              setStoppedRunIds(ids => { const next = new Set(ids); next.delete(id); return next; });
                              setStoppingRunId(null);
                              throw error;
                            });
                          } : undefined}
                          confirmedStoppedRunIds={confirmedStoppedRunIds}
                          stopPending={stoppingReply}
                          stopScope={stopScope}
                          workMode={issueWorkMode}
                          onWorkModeChange={onWorkModeChange}
                          disabled={Boolean(runtimeComposerDisabledReason)}
                          disabledReason={runtimeComposerDisabledReason}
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
                          onSaveQueuedEdit={saveQueuedEdit}
                          onCancelQueuedEdit={() => setQueuedEdit(null)}
                          pause={composerPause}
                          takeover={composerTakeover}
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
    </TaskChatCreditSealsContext.Provider>
    </ToolCallProgressProvider>
    </ProviderToolIconsProvider>
    </McpAppIssueProvider>
    </TaskChatQuestionInteractionsContext.Provider>
    </TaskChatRequestHistoryContext.Provider>
    </TaskChatStatusContext.Provider>
    </TaskChatAnswerPlacementProvider>
    </TaskTerminalNoticeElection.Provider>
  );
}
