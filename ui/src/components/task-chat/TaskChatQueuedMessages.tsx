import { useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from "react";
import {
  DndContext,
  KeyboardSensor,
  PointerSensor,
  closestCenter,
  useSensor,
  useSensors,
  type DragEndEvent,
} from "@dnd-kit/core";
import {
  SortableContext,
  arrayMove,
  sortableKeyboardCoordinates,
  useSortable,
  verticalListSortingStrategy,
} from "@dnd-kit/sortable";
import { CSS } from "@dnd-kit/utilities";
import {
  CornerDownRight,
  GripVertical,
  Loader2,
  MoreHorizontal,
  Pencil,
  Trash2,
} from "lucide-react";
import type {
  IssueQueuedCommentEntry,
  IssueQueuedCommentQueue,
  IssueAttachment,
} from "@paperclipai/shared";
import { cn } from "@/lib/utils";
import { ApiError } from "@/api/client";
import type { CompanyUserProfile } from "@/lib/company-members";
import {
  paperclipHumanAvatarUrl,
  resolveIssueChatHumanAuthor,
} from "@/lib/issue-chat-human-author";
import { AgentAvatar, type AvatarAgent } from "@/components/AgentAvatar";
import {
  initialsForProfile,
  resolveActorProfileAttribution,
} from "@/components/CommentStructuredMeta";
import { deriveInitials } from "@/components/Identity";
import { MarkdownBody } from "@/components/MarkdownBody";
import { withArtifactThumbnailSize } from "@/components/artifacts/thumbnail-url";
import { PlainMessageBody } from "@/components/PlainMessageBody";
import { Avatar, AvatarFallback, AvatarImage } from "@/components/ui/avatar";
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from "@/components/ui/tooltip";
import { extractImageRefs } from "./task-chat-attachments";
import { TaskChatComposerBar } from "./TaskChatComposerBar";
import { TaskChatBubble } from "./TaskChatBubble";
import { commentsToTaskChatItems } from "./task-chat-adapter";
import type { TaskChatMessageItem } from "./task-chat-model";
import {
  queuedMessageAutoSteerDeadline,
  queuedMessageAutoSteerEligible,
  queuedMessageAutoSteerKey,
} from "./queued-message-auto-steer";
import { queuedMessageSteersIntoLiveReply } from "./queued-message-steering";
import { isQueuedInterruptHandoff, queuedInterruptUnavailableReason, type DisplayIssueQueuedCommentQueue } from "@/lib/issue-queued-comment-queue";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

import { HELD_BY_RECOVERY_REASONS, isRequestHeld, retryInstructionText, statusSentences, unshownStatusText, useTaskChatStatus } from "./TaskChatStatusContext";
import type { TaskChatQueueControls, TaskChatQueuedMessageState } from "./queued-message-state";

type QueueAction = "steer" | "interrupt" | "discard" | null;

export function reorderQueuedMessageEntries(
  entries: IssueQueuedCommentEntry[],
  activeId: string,
  overId: string,
) {
  if (entries.some((entry) => entry.source?.kind === "interaction")) return null;
  const from = entries.findIndex((entry) => entry.comment.id === activeId);
  const to = entries.findIndex((entry) => entry.comment.id === overId);
  if (from < 0 || to < 0 || from === to) return null;
  return arrayMove(entries, from, to).map((entry, position) => ({
    ...entry,
    position,
  }));
}

/**
 * People see one readable line. A saved card response also carries a typed
 * JSON receipt for the agent; it never reaches a label or a hover.
 */
export function queuedMessageLabel(entry: IssueQueuedCommentEntry): string {
  if (entry.source?.kind !== "interaction") return entry.comment.body;
  const summary = entry.source.summary?.trim();
  return summary || entry.comment.body.split("\n")[0] || "Saved response";
}

type VisibleQueueError = {
  message: string;
  commentIds: ReadonlySet<string>;
  seenInQueue: boolean;
  orderMismatch?: boolean;
};

function queueActionErrorCode(error: unknown): string | null {
  if (typeof error !== "object" || error === null) return null;
  const body = (error as { body?: unknown }).body;
  if (typeof body !== "object" || body === null) return null;
  const directCode = (body as { code?: unknown }).code;
  if (typeof directCode === "string") return directCode;
  const details = (body as { details?: unknown }).details;
  if (typeof details !== "object" || details === null) return null;
  const detailCode = (details as { code?: unknown }).code;
  return typeof detailCode === "string" ? detailCode : null;
}

function queueRowActionErrorMessage(
  action: Exclude<QueueAction, null>,
  code: string | null,
  hasTargetRun: boolean,
): string | null {
  if (code === "queued_comment_not_pending") return null;
  if (action === "discard") {
    if (code === "queued_comment_already_dispatching") {
      return "Too late to discard: this message is already being sent.";
    }
    if (code === "queued_comment_revision_conflict") {
      return "The queue changed in another session. Review it and try again.";
    }
    return "Couldn’t discard. Message is still queued.";
  }
  if (code === "queued_comment_already_dispatching") return null;
  if (action === "steer") return "Couldn’t steer. Message is still queued.";
  return hasTargetRun
    ? "Couldn’t interrupt. Message is still queued."
    : "Couldn’t send. Message is still queued.";
}

export type QueuedMessageSender =
  | {
      kind: "agent";
      name: string;
      agent: AvatarAgent;
    }
  | {
      kind: "human";
      name: string;
      avatarUrl: string | null;
      initials: string;
    };

/**
 * Resolves the sender badge for a queued message when it came from someone
 * other than the current viewer (an agent, another teammate, or an actor
 * profile). The viewer's own messages omit an avatar.
 */
export function resolveQueuedMessageSender(params: {
  entry: IssueQueuedCommentEntry;
  currentUserId?: string | null;
  agentMap?: ReadonlyMap<string, AvatarAgent>;
  userLabelMap?: ReadonlyMap<string, string> | null;
  userProfileMap?: ReadonlyMap<string, CompanyUserProfile> | null;
}): QueuedMessageSender | null {
  const { entry, currentUserId, agentMap, userLabelMap, userProfileMap } = params;
  const { comment } = entry;
  if (
    comment.presentation?.kind === "system_notice" ||
    comment.authorType === "system"
  ) {
    return null;
  }

  const agentId = comment.authorAgentId ?? comment.derivedAuthorAgentId ?? null;
  if (agentId) {
    const agent = agentMap?.get(agentId);
    const name = agent?.name?.trim() || "Agent";
    return {
      kind: "agent",
      name,
      agent: agent ?? { id: agentId, name },
    };
  }
  if (comment.authorType === "agent" && entry.source?.kind !== "interaction") {
    return {
      kind: "agent",
      name: "Agent",
      agent: { name: "Agent" },
    };
  }

  const actorProfile = comment.actorProfile?.trim() || null;
  if (actorProfile) {
    const attribution = resolveActorProfileAttribution({
      actorProfile,
      authorUserId: comment.authorUserId,
      userLabelMap,
      userProfileMap,
    });
    const name = attribution?.viaUserLabel
      ? `${attribution.profile} via ${attribution.viaUserLabel}`
      : actorProfile;
    return {
      kind: "human",
      name,
      avatarUrl: null,
      initials: initialsForProfile(actorProfile),
    };
  }

  if (
    comment.id.startsWith("optimistic-") ||
    !comment.authorUserId ||
    !currentUserId ||
    comment.authorUserId === currentUserId
  ) {
    return null;
  }

  const human = resolveIssueChatHumanAuthor({
    authorUserId: comment.authorUserId,
    authorName: userLabelMap?.get(comment.authorUserId) ?? null,
    currentUserId,
    userProfileMap,
  });
  if (human.isCurrentUser) return null;

  return {
    kind: "human",
    name: human.authorName,
    avatarUrl: paperclipHumanAvatarUrl(human.avatarUrl),
    initials: deriveInitials(human.authorName),
  };
}

export { queuedMessageSteersIntoLiveReply };

export interface TaskChatQueuedMessagesProps {
  stopPending?: boolean;
  conversationMode?: boolean;
  /** In a chat, what the session's own message shows for an entry it draws instead of this strip. */
  onMessageStates?: (states: ReadonlyMap<string, TaskChatQueuedMessageState>) => void;
  /** In a chat, the queue's actions for those messages; null when the strip leaves the page. */
  onControls?: (controls: TaskChatQueueControls | null) => void;
  /** A generic deferred-wake reason alone does not establish recovery. */
  executionRecoveryPending?: boolean;
  /** The thread binds the hold to its latest request, not an older queued input. */
  heldRequest?: boolean;
  queue: DisplayIssueQueuedCommentQueue;
  /** Page-projected thread messages; transport stays eligible for auto-steer. */
  hiddenCommentIds?: ReadonlySet<string>;
  currentUserId?: string | null;
  agentMap?: ReadonlyMap<string, AvatarAgent>;
  userLabelMap?: ReadonlyMap<string, string> | null;
  userProfileMap?: ReadonlyMap<string, CompanyUserProfile> | null;
  onEdit: (commentId: string) => void;
  onReorder: (orderedCommentIds: string[], revision: string) => Promise<void>;
  onSteer: (commentId: string, revision: string, automatic?: boolean) => Promise<void | "pending">;
  onInterrupt?: (commentId: string) => Promise<IssueQueuedCommentQueue | void>;
  onDiscard: (commentId: string, revision: string) => Promise<void>;
  /** The queued message open in the editor; its automatic send waits for the save. */
  editingCommentId?: string | null;
  /** Steer eligible queued messages automatically after this delay; null keeps every message queued. */
  autoSteerDelayMs?: number | null;
  attemptedAutoSteerKeys?: Set<string>;
  cancelledAutoSteerIds?: Set<string>;
  /** The thread's browser-local send receipts; never restricts manual controls. */
  autoSteerCommentIds?: ReadonlySet<string>;
  presentation?: "composer" | "conversation";
  attachments?: IssueAttachment[];
}

function queuedThumbnails(images: { url: string; name: string }[]) {
  if (!images.length) return null;
  return (
    <div className="flex min-w-0 max-w-full flex-wrap items-center gap-1" role="group" aria-label="Queued images">
      {images.slice(0, 3).map(image => <img
        key={image.url}
        src={withArtifactThumbnailSize(image.url, 64) ?? image.url}
        alt={image.name}
        loading="lazy"
        decoding="async"
        className="size-8 shrink-0 rounded-md border border-border object-cover"
      />)}
      {images.length > 3 ? <span className="text-xs text-muted-foreground">+{images.length - 3}</span> : null}
    </div>
  );
}

function SortableQueuedMessage({
  stopPending, waitingForRun,
  entry,
  queue,
  sender,
  busy,
  queueMutationDisabled,
  hasReorderPeer,
  action,
  autoSteerSecondsLeft,
  messageItem,
  attachments,
  onEdit,
  onSteer,
  onInterrupt,
  onDiscard,
  onCancelAutoSteer,
}: {
  stopPending?: boolean; waitingForRun: boolean;
  entry: IssueQueuedCommentEntry;
  queue: IssueQueuedCommentQueue;
  sender: QueuedMessageSender | null;
  busy: boolean;
  queueMutationDisabled: boolean;
  hasReorderPeer: boolean;
  action: QueueAction;
  /** Seconds until this message is steered automatically, or null when it waits in the queue. */
  autoSteerSecondsLeft: number | null;
  messageItem?: TaskChatMessageItem;
  attachments?: IssueAttachment[];
  onEdit: () => void;
  onSteer: () => void;
  onInterrupt?: () => void;
  onDiscard: () => void;
  onCancelAutoSteer: () => void;
}) {
  const immutableResponse = entry.source?.kind === "interaction";
  const questionAnswer = immutableResponse && entry.source?.interactionKind === "ask_user_questions";
  const showDeliveryAction = queue.targetRunId || queue.state === "deferred";
  const showHandoff = !queue.targetRunId || queue.protocol === "legacy" || entry.source?.requiresFreshSession ||
    (queue.steeringDisposition !== "available" && onInterrupt);
  const interruptUnavailableReason = queue.targetRunId && showHandoff
    ? queuedInterruptUnavailableReason(entry.comment.chatDeliveryIntent)
    : null;
  const body = queuedMessageLabel(entry);
  // A plain message is previewed from its stored text untouched (clamped, not rewritten).
  const plain = entry.comment.metadata?.bodyFormat === "plain" && entry.source?.kind !== "interaction";
  const images = plain ? [] : extractImageRefs(body).filter(image =>
    /^\/api\/(?:attachments|assets)\/[^/?#\\]+\/content(?:\?[^#\\]*)?$/.test(image.url));
  // A standalone image line leaves the text only when a thumbnail below shows
  // it; any other image keeps its source text, so the preview is never blank.
  const thumbnails = new Set(images.map(image => image.url));
  const preview = plain ? body : body.split("\n")
    .filter((line) => { const refs = extractImageRefs(line); return refs.length === 0 || !refs.every(ref => thumbnails.has(ref.url)); })
    .join("\n").replace(/\s+/g, " ").trim();
  const label = plain ? preview : preview.length > 100 ? `${preview.slice(0, 100)}…` : preview;
  // Control names and the tooltip stay one short line.
  const oneLine = plain ? preview.replace(/\s+/g, " ").trim() : label;
  const name = oneLine.length > 100 ? `${oneLine.slice(0, 100)}…` : oneLine;
  const reorderDisabled = queueMutationDisabled || immutableResponse || !hasReorderPeer;
  const sortable = useSortable({ id: entry.comment.id, disabled: reorderDisabled });
  const style = {
    transform: CSS.Transform.toString(sortable.transform),
    transition: sortable.transition,
  };
  const steerDisabled =
    queueMutationDisabled || queue.steeringDisposition !== "available";
  const steerTitle =
    queue.steeringDisposition === "unsupported"
      ? "This runner does not support steering"
      : queue.steeringDisposition === "temporarily_unavailable"
        ? "Steering is temporarily unavailable"
        : "Steer this message into the active turn";

  const deliveryAction = showDeliveryAction ? (interruptUnavailableReason ? (
        <span className="px-1 text-xs text-muted-foreground">{interruptUnavailableReason}</span>
      ) : showHandoff ? (
        <button
          type="button"
          onClick={onInterrupt}
          aria-label={!queue.targetRunId ? "Send queued messages" : undefined}
          disabled={busy || !queue.queueId || !onInterrupt}
          title={queue.targetRunId ? "Interrupt the active turn and send queued messages" : "Send queued messages now"}
          className="flex h-7 shrink-0 items-center gap-1.5 rounded-md px-2 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground disabled:opacity-40"
          data-testid={`task-chat-queued-interrupt-${entry.comment.id}`}
        >
          {action === "interrupt" ? (
            <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden />
          ) : (
            <CornerDownRight className="h-3.5 w-3.5" aria-hidden />
          )}
          {queue.targetRunId ? "Interrupt" : "Send"}
        </button>
      ) : (
        <button
          type="button"
          onClick={onSteer}
          disabled={steerDisabled}
          title={steerTitle}
          className="flex h-7 shrink-0 items-center gap-1.5 rounded-md px-2 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground disabled:opacity-40"
          data-testid={`task-chat-queued-steer-${entry.comment.id}`}
        >
          {action === "steer" ? (
            <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden />
          ) : (
            <CornerDownRight className="h-3.5 w-3.5" aria-hidden />
          )}
          Steer
        </button>
      )
  ) : null;

  return (
    <div
      ref={sortable.setNodeRef}
      style={style}
      className={cn(
        messageItem
          ? "group flex min-w-0 flex-col gap-1"
          : "group flex min-h-11 min-w-0 flex-wrap items-center gap-1 border-b border-border/55 bg-card/95 px-2.5 py-1 text-sm last:border-b-0",
        sortable.isDragging &&
          "relative z-20 rounded-lg border border-border shadow-lg",
      )}
      data-testid={`task-chat-queued-message-${entry.comment.id}`}
    >
      {messageItem ? (
        <TaskChatBubble
          item={messageItem}
          attachments={attachments}
          animateEntry={false}
          queuedLabel={entry.comment.id.startsWith("optimistic-") ? "Sending…" : "Waiting for agent…"}
        />
      ) : null}
      <div className={messageItem ? cn("flex flex-wrap items-center gap-1", messageItem.isCurrentUser && "justify-end") : "contents"}>
      <button
        type="button"
        ref={sortable.setActivatorNodeRef}
        {...sortable.attributes}
        {...sortable.listeners}
        disabled={reorderDisabled}
        aria-label={`Reorder queued message: ${name || "Images"}`}
        className="flex h-7 w-7 shrink-0 cursor-grab items-center justify-center rounded-md text-muted-foreground/70 transition-colors hover:bg-accent hover:text-foreground active:cursor-grabbing disabled:cursor-default disabled:opacity-40"
      >
        <GripVertical className="h-3.5 w-3.5" aria-hidden />
      </button>

      {!messageItem ? <>
      {/* A saved answer to a question card is not a sent message: no message arrow, and a small muted label. */}
      {questionAnswer ? null : <CornerDownRight
        className="h-3.5 w-3.5 shrink-0 text-muted-foreground"
        aria-hidden
      />}
      <div className={cn("flex min-w-24 max-w-full flex-1 flex-col items-start gap-1 overflow-hidden px-1",
        !plain && "sm:flex-row sm:items-center sm:gap-2")} title={name || undefined}>
        {label && plain ? <PlainMessageBody
          className="w-full min-w-0 line-clamp-2 sm:line-clamp-1"
          renderThumbnails={queuedThumbnails}
        >{label}</PlainMessageBody> : label ? <MarkdownBody
          replayContent="work"
          className={cn("w-full min-w-0 line-clamp-2 sm:w-auto sm:flex-1 sm:line-clamp-1 [&_p]:m-0!", questionAnswer && "text-xs! text-muted-foreground! [&_p]:text-xs! [&_p]:text-muted-foreground!")}
          linkIssueReferences={false}
          invisibleConstructs={false}
          mediaMode="omit"
        >{label}</MarkdownBody> : null}
        {!plain && queuedThumbnails(images)}
      </div></> : null}

      {sender ? (
        <Tooltip>
          <TooltipTrigger asChild>
            <span
              tabIndex={0}
              role="img"
              aria-label={`Queued by ${sender.name}`}
              data-testid={`task-chat-queued-sender-${entry.comment.id}`}
              data-queued-sender-kind={sender.kind}
              className="inline-flex h-7 w-7 shrink-0 items-center justify-center rounded-md outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              {sender.kind === "agent" ? (
                <AgentAvatar agent={sender.agent} name={sender.name} size={20} />
              ) : (
                <Avatar size="xs" aria-hidden="true">
                  {sender.avatarUrl ? <AvatarImage src={sender.avatarUrl} alt="" /> : null}
                  <AvatarFallback>{sender.initials}</AvatarFallback>
                </Avatar>
              )}
            </span>
          </TooltipTrigger>
          <TooltipContent side="top">{sender.name}</TooltipContent>
        </Tooltip>
      ) : null}

      {/* A starting run's first turn takes these messages: they join this turn, they are not queued behind it. */}
      {!stopPending && queue.executionWait?.reason === "first_turn_pending" ? <span className="px-1 text-xs text-muted-foreground">Joins this turn when the agent starts</span> : stopPending || waitingForRun ? <span className="px-1 text-xs text-muted-foreground">Queued</span> : queue.executionWait ? <span className="px-1 text-xs text-muted-foreground">Held</span> : entry.steeringPending ? (
        <span className="px-1 text-xs text-muted-foreground">Steer pending</span>
      ) : entry.automaticHold ? (
        // Not sent into the live reply: it waits for its own next run. The person can still Steer the held message
        // in; one queued behind it is not the queue's head, so no delivery action is offered for it.
        <span className="flex shrink-0 items-center gap-1" data-testid={`task-chat-queued-held-${entry.comment.id}`}>
          <span className="px-1 text-xs text-muted-foreground">Queued for next run</span>
          {entry.automaticHold === "next_run" ? deliveryAction : null}
        </span>
      ) : autoSteerSecondsLeft !== null ? (
        <span className="flex shrink-0 items-center gap-1" data-testid={`task-chat-queued-auto-steer-${entry.comment.id}`}>
          <span className="px-1 text-xs text-muted-foreground tabular-nums">
            Sending in {autoSteerSecondsLeft}s
          </span>
          <button
            type="button"
            onClick={onEdit}
            disabled={!entry.canEdit}
            title="Edit before it is sent"
            className="flex h-7 shrink-0 items-center rounded-md px-2 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground disabled:opacity-40"
            data-testid={`task-chat-queued-auto-steer-edit-${entry.comment.id}`}
          >
            Edit
          </button>
          <button
            type="button"
            onClick={onCancelAutoSteer}
            title="Keep this message in the queue"
            className="flex h-7 shrink-0 items-center rounded-md px-2 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground"
            data-testid={`task-chat-queued-auto-steer-cancel-${entry.comment.id}`}
          >
            Cancel
          </button>
        </span>
      ) : deliveryAction}

      <button
        type="button"
        onClick={onDiscard}
        disabled={busy || !entry.canDiscard}
        title="Discard queued message"
        aria-label={`Discard queued message: ${name}`}
        className="flex h-7 w-7 shrink-0 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-destructive/10 hover:text-destructive disabled:opacity-40"
        data-testid={`task-chat-queued-discard-${entry.comment.id}`}
      >
        {action === "discard" ? (
          <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden />
        ) : (
          <Trash2 className="h-3.5 w-3.5" aria-hidden />
        )}
      </button>

      {autoSteerSecondsLeft === null ? <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <button
            type="button"
            disabled={queueMutationDisabled || immutableResponse}
            title="Queued message actions"
            aria-label={`Queued message actions: ${name}`}
            className="flex h-7 w-7 shrink-0 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground disabled:opacity-40"
          >
            <MoreHorizontal className="h-4 w-4" aria-hidden />
          </button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end" className="w-44">
          <DropdownMenuItem disabled={!entry.canEdit} onSelect={onEdit}>
            <Pencil className="h-4 w-4" aria-hidden />
            Edit message
          </DropdownMenuItem>
        </DropdownMenuContent>
      </DropdownMenu> : null}
      </div>
    </div>
  );
}

/** Compact production queue shown immediately above the default task composer. */
export function TaskChatQueuedMessages(props: TaskChatQueuedMessagesProps) {
  return <>
    <TaskChatQueuedMessageQueue {...props} />
    {props.queue.pendingQueue?.entries.length ? <TaskChatQueuedMessageQueue
      {...props}
      key="pending"
      queue={props.queue.pendingQueue}
      onMessageStates={undefined}
      onControls={undefined}
      onInterrupt={undefined}
      autoSteerDelayMs={null}
    /> : null}
  </>;
}

function TaskChatQueuedMessageQueue({
  stopPending,
  conversationMode,
  onMessageStates,
  onControls,
  executionRecoveryPending = true,
  heldRequest = true,
  queue,
  hiddenCommentIds,
  currentUserId = null,
  agentMap,
  userLabelMap,
  userProfileMap,
  onEdit,
  onReorder,
  onSteer,
  onInterrupt,
  onDiscard,
  editingCommentId = null,
  autoSteerDelayMs = null,
  attemptedAutoSteerKeys,
  cancelledAutoSteerIds,
  autoSteerCommentIds,
  presentation = "composer",
  attachments,
}: TaskChatQueuedMessagesProps) {
  const { text, reportHeld } = useTaskChatStatus();
  const holdOwner = useId();
  const [entries, setEntries] = useState(() => queue.entries.filter(entry => !hiddenCommentIds?.has(entry.comment.id)));
  // Keep the server wait for admission/actions; only its presentation changes.
  const waitingForRun = queue.executionWait?.reason === "first_turn_pending" ||
    (queue.state === "deferred" && queue.executionWait?.reason === "execution_recovery" && !executionRecoveryPending);
  const conversationMessages = useMemo(() => {
    if (presentation !== "conversation") return new Map<string, TaskChatMessageItem>();
    const items = commentsToTaskChatItems(entries.filter(entry => !entry.source).map(entry => ({
      ...entry.comment, queueState: "queued" as const,
    })), { currentUserId, agentMap, userLabelMap, userProfileMap });
    return new Map(items.flatMap(item => item.kind === "message" ? [[item.id, item] as const] : []));
  }, [entries, presentation, currentUserId, agentMap, userLabelMap, userProfileMap]);
  // Automatic steering: Cancel keeps a message queued for this view; each
  // message revision gets at most one automatic attempt, so a failure falls
  // back to the ordinary queue instead of retrying in a loop.
  const localCancelledAutoSteer = useRef(new Set<string>());
  const localAttemptedAutoSteer = useRef(new Set<string>());
  const cancelledAutoSteer = cancelledAutoSteerIds ?? localCancelledAutoSteer.current;
  const attemptedAutoSteer = attemptedAutoSteerKeys ?? localAttemptedAutoSteer.current;
  const [autoSteerChoiceVersion, setAutoSteerChoiceVersion] = useState(0);
  // First time this view offered each message revision for automatic steering.
  const firstEligibleAt = useRef(new Map<string, number>());
  const [now, setNow] = useState(() => Date.now());
  const latestQueue = useRef(queue);
  latestQueue.current = queue;
  const latestHiddenIds = useRef(hiddenCommentIds);
  latestHiddenIds.current = hiddenCommentIds;
  const optimisticDeliveryIds = useRef(new Set<string>());
  const [pending, setPending] = useState<{
    commentId: string;
    action: Exclude<QueueAction, null>;
  } | null>(null);
  const [reordering, setReordering] = useState(false);
  // Set at once, so no second change starts before the first one is on the page.
  const changing = useRef(false);
  const [announcement, setAnnouncement] = useState("");
  const [visibleError, setVisibleError] = useState<VisibleQueueError | null>(null);
  // One failed attempt per message revision, never a single last-error slot.
  // Succeeding B cannot clear A; editing A cannot retry its superseded body.
  const [deliveryFailures, setDeliveryFailures] = useState<ReadonlyMap<string, string>>(() => new Map());
  const drawnInSession = conversationMode ? hiddenCommentIds : undefined;
  const failedEntries = queue.entries.filter(entry => deliveryFailures.has(queuedMessageAutoSteerKey(entry)));
  const stripFailures = failedEntries.filter(entry => !drawnInSession?.has(entry.comment.id));
  const [deferredStatus, setDeferredStatus] = useState<{ queueId: string | null; message: string } | null>(null);
  const sensors = useSensors(
    useSensor(PointerSensor, { activationConstraint: { distance: 4 } }),
    useSensor(KeyboardSensor, {
      coordinateGetter: sortableKeyboardCoordinates,
    }),
  );

  useLayoutEffect(() => {
    // Remove delivered rows before paint, when the thread draws their bubbles.
    // Polling can return the old queue while delivery is still in flight.
    setEntries(queue.entries.filter(
      (entry) => !optimisticDeliveryIds.current.has(entry.comment.id) && !hiddenCommentIds?.has(entry.comment.id),
    ));
  }, [queue.entries, queue.revision, hiddenCommentIds]);

  useEffect(() => {
    setDeferredStatus(current => {
      if (!current) return null;
      if (queue.state !== "deferred" || queue.queueId !== current.queueId || !queue.entries.length) return null;
      const message = queue.executionWait?.message ?? "Messages are still queued. They will send when the task is ready.";
      return current.message === message ? current : { ...current, message };
    });
  }, [queue.state, queue.queueId, queue.entries.length, queue.executionWait?.message]);

  useEffect(() => {
    const currentKeys = new Set(queue.entries.map(queuedMessageAutoSteerKey));
    setDeliveryFailures(current => {
      const next = new Map([...current].filter(([key]) => currentKeys.has(key)));
      return next.size === current.size ? current : next;
    });
    setVisibleError((current) => {
      if (!current) return null;
      const stillInQueue = queue.entries.some((entry) =>
        current.commentIds.has(entry.comment.id),
      );
      if (stillInQueue) {
        return current.seenInQueue ? current : { ...current, seenInQueue: true };
      }
      if (current.seenInQueue || queue.entries.length > 0) return null;
      return current;
    });
  }, [queue.entries, queue.revision]);

  const ids = useMemo(
    () => entries.map((entry) => entry.comment.id),
    [entries],
  );

  // Send decisions read the current queue snapshot, not the local copy that a
  // sync effect updates one render later: a saved edit must get its new
  // revision's full window, not the old revision's deadline.
  const autoSteerEntries = useMemo(
    () => queue.entries.filter((entry) => !optimisticDeliveryIds.current.has(entry.comment.id)),
    [queue.entries],
  );
  const autoSteerDeadlines = useMemo(() => {
    const deadlines = new Map<string, number>();
    if (autoSteerDelayMs === null || queue.executionWait) return deadlines;
    for (const entry of autoSteerEntries) {
      if (queuedMessageAutoSteerEligible({ queue, entry,
        holdsSend: autoSteerCommentIds?.has(entry.comment.id) ?? false,
        cancelledIds: cancelledAutoSteer, attemptedKeys: attemptedAutoSteer, editingCommentId })) {
        const key = queuedMessageAutoSteerKey(entry);
        if (!firstEligibleAt.current.has(key)) firstEligibleAt.current.set(key, Date.now());
        deadlines.set(entry.comment.id, queuedMessageAutoSteerDeadline(entry, firstEligibleAt.current.get(key)!, autoSteerDelayMs));
      }
    }
    return deadlines;
  }, [autoSteerEntries, queue, cancelledAutoSteer, attemptedAutoSteer, editingCommentId, autoSteerDelayMs, autoSteerChoiceVersion, autoSteerCommentIds]);

  // Announce a new countdown once; the ticking text itself is not a live region.
  const announcedCountdowns = useRef(new Set<string>());
  useEffect(() => {
    const fresh = [...autoSteerDeadlines.keys()].filter(id => !announcedCountdowns.current.has(id));
    for (const id of fresh) announcedCountdowns.current.add(id);
    if (fresh.length) setAnnouncement("Queued message will be sent into the active turn in a few seconds. Edit or Cancel to keep it.");
  }, [autoSteerDeadlines]);

  // Tick only while a countdown is visible.
  useEffect(() => {
    if (autoSteerDeadlines.size === 0) return;
    // A countdown that restarts after an edit must not read a clock that stopped while it paused.
    setNow(Date.now());
    const timer = setInterval(() => setNow(Date.now()), 250);
    return () => clearInterval(timer);
  }, [autoSteerDeadlines.size]);

  useEffect(() => {
    if (pending || reordering) return;
    const due = autoSteerEntries.find(entry => {
      const deadline = autoSteerDeadlines.get(entry.comment.id);
      return deadline !== undefined && (autoSteerDelayMs === 0 || deadline <= now)
        && (autoSteerCommentIds?.has(entry.comment.id) ?? false)
        && !cancelledAutoSteer.has(entry.comment.id)
        && !attemptedAutoSteer.has(queuedMessageAutoSteerKey(entry))
        && !optimisticDeliveryIds.current.has(entry.comment.id);
    });
    if (!due) return;
    attemptedAutoSteer.add(queuedMessageAutoSteerKey(due));
    setAutoSteerChoiceVersion((version) => version + 1);
    void runRowAction(due.comment.id, "steer", true);
  });

  async function handleDragEnd(event: DragEndEvent) {
    const { active, over } = event;
    if (
      !queue.queueId ||
      !over ||
      active.id === over.id ||
      reordering ||
      pending
    )
      return;
    const next = reorderQueuedMessageEntries(
      entries,
      String(active.id),
      String(over.id),
    );
    if (!next) return;
    const orderedIds = next.map((entry) => entry.comment.id);
    const activeCommentId = String(active.id);
    const to = next.findIndex((entry) => entry.comment.id === activeCommentId);
    setEntries(next);
    setReordering(true);
    setVisibleError(null);
    setAnnouncement(
      `Moved queued message to position ${to + 1} of ${next.length}.`,
    );
    try {
      const visibleIds = new Set(orderedIds);
      let position = 0;
      await onReorder(queue.entries.map(entry => visibleIds.has(entry.comment.id)
        ? orderedIds[position++]! : entry.comment.id), queue.revision);
    } catch (error) {
      setEntries(
        latestQueue.current.entries.filter(
          (entry) => !optimisticDeliveryIds.current.has(entry.comment.id) && !latestHiddenIds.current?.has(entry.comment.id),
        ),
      );
      setAnnouncement("");
      const code = queueActionErrorCode(error);
      const orderedIdSet = new Set(orderedIds);
      const stillInQueue = latestQueue.current.entries.some((entry) =>
        orderedIdSet.has(entry.comment.id),
      );
      if (
        !stillInQueue ||
        code === "queued_comment_not_pending" ||
        code === "queued_comment_already_dispatching"
      ) {
        setVisibleError(null);
      } else {
        setVisibleError({
          commentIds: orderedIdSet,
          seenInQueue: true,
          message:
            code === "queued_comment_revision_conflict"
              ? "The queue changed in another session. Its latest order has been restored."
              : "Couldn’t reorder. Previous order restored.",
        });
      }
    } finally {
      setReordering(false);
    }
  }

  async function runRowAction(
    commentId: string,
    action: Exclude<QueueAction, null>,
    automatic = false,
    expectedKey?: string,
    // Asked on a message the session draws: the caller says there why it failed.
    fromSession = false,
  ) {
    let actionQueue = latestQueue.current;
    // A message still waiting for the server's receipt can only be discarded, from the queue that holds it.
    if (action === "discard" && actionQueue.pendingQueue?.entries.some(entry => entry.comment.id === commentId))
      actionQueue = actionQueue.pendingQueue;
    const actionEntry = actionQueue.entries.find(entry => entry.comment.id === commentId);
    const attemptKey = actionEntry ? queuedMessageAutoSteerKey(actionEntry) : null;
    if (
      changing.current ||
      pending ||
      reordering ||
      stopPending ||
      (expectedKey !== undefined && expectedKey !== attemptKey) ||
      (actionQueue.executionWait && action !== "discard") ||
      (!actionQueue.queueId && action !== "interrupt" && action !== "discard")
    ) {
      return;
    }
    const deliveredIds = action === "interrupt" && !fromSession
      ? entries.map((entry) => entry.comment.id)
      : [];
    // Pending is not delivered. Keep deliberate waits until the response.
    changing.current = true;
    setPending({ commentId, action });
    setVisibleError(null); setDeferredStatus(null);
    setAnnouncement(
      action === "steer"
        ? "Steering queued message."
        : action === "interrupt"
          ? "Sending queued messages."
          : "Discarding queued message.",
    );
    try {
      if (action === "steer") {
        const result = automatic
          ? await onSteer(commentId, actionQueue.revision, true)
          : await onSteer(commentId, actionQueue.revision);
        if (result === "pending") {
          setAnnouncement("Steer recorded. The message is still queued.");
          return;
        }
      } else if (action === "interrupt") {
        const updatedQueue = await onInterrupt?.(commentId);
        if ((updatedQueue?.state === "queued" || updatedQueue?.state === "deferred") && !isQueuedInterruptHandoff(updatedQueue)) {
          for (const entry of updatedQueue.entries) optimisticDeliveryIds.current.delete(entry.comment.id);
          setEntries(updatedQueue.entries.filter(entry => !optimisticDeliveryIds.current.has(entry.comment.id) && !hiddenCommentIds?.has(entry.comment.id)));
          setDeferredStatus({ queueId: updatedQueue.queueId, message: updatedQueue.executionWait?.message ?? "Messages are still queued. They will send when the task is ready." });
          setAnnouncement("Messages are still queued.");
          return;
        }
        for (const id of deliveredIds) optimisticDeliveryIds.current.add(id);
        setEntries(current => current.filter(entry => !optimisticDeliveryIds.current.has(entry.comment.id)));
      }
      else await onDiscard(commentId, actionQueue.revision);
      if (attemptKey) setDeliveryFailures(current => {
        if (!current.has(attemptKey)) return current;
        const next = new Map(current);
        next.delete(attemptKey);
        return next;
      });
      if (action === "discard") {
        setEntries((current) =>
          current.filter((entry) => entry.comment.id !== commentId),
        );
      }
      setAnnouncement(
        action === "steer"
          ? "Message steered into the active turn."
          : action === "interrupt"
            ? queue.targetRunId
              ? "Queued messages will be sent when the previous run has stopped."
              : "Queued messages submitted. Waiting for the agent."
            : "Queued message discarded.",
      );
    } catch (error) {
      for (const id of deliveredIds) optimisticDeliveryIds.current.delete(id);
      if (deliveredIds.length) {
        setEntries(latestQueue.current.entries.filter(
          (entry) => !optimisticDeliveryIds.current.has(entry.comment.id) && !latestHiddenIds.current?.has(entry.comment.id),
        ));
      }
      setAnnouncement("");
      if (fromSession) throw error;
      const code = queueActionErrorCode(error);
      if (action === "steer" && code === "queued_comment_order_mismatch") {
        // The thread may own this bubble, but the queue still explains its ordering hold.
        setVisibleError({
          message: "An earlier message is waiting. Send or discard it first. Your message is still queued.",
          commentIds: new Set([commentId]), seenInQueue: true, orderMismatch: true,
        });
        return;
      }
      if (latestHiddenIds.current?.has(commentId) && attemptKey) {
        // Keep the bubble and this revision's explicit retry. A late rejection
        // must not attach itself to a newer revision or resurrect a delivered row.
        if (latestQueue.current.entries.some(entry => queuedMessageAutoSteerKey(entry) === attemptKey)) {
          setDeliveryFailures(current => new Map(current).set(attemptKey, commentId));
        }
        return;
      }
      if (automatic && error instanceof ApiError && error.status === 409) return;
      const message = queueRowActionErrorMessage(
        action,
        code,
        Boolean(queue.targetRunId),
      );
      if (!message) {
        setVisibleError(null);
      } else {
        const errorCommentIds = new Set(deliveredIds.length ? deliveredIds : [commentId]);
        setVisibleError({
          message,
          commentIds: errorCommentIds,
          seenInQueue: latestQueue.current.entries.some((entry) =>
            errorCommentIds.has(entry.comment.id),
          ),
        });
      }
    } finally {
      changing.current = false;
      setPending(null);
    }
  }

  async function moveFromSession(orderedCommentIds: string[]) {
    const actionQueue = latestQueue.current;
    if (changing.current || pending || reordering || stopPending || !actionQueue.queueId) return;
    changing.current = true;
    setReordering(true);
    setVisibleError(null);
    const moved = new Set(orderedCommentIds);
    let place = 0;
    try {
      await onReorder(actionQueue.entries.map(entry => moved.has(entry.comment.id)
        ? orderedCommentIds[place++]! : entry.comment.id), actionQueue.revision);
    } finally {
      changing.current = false;
      setReordering(false);
    }
  }

  const sessionActions = useRef({ runRowAction, moveFromSession, edit: (_commentId: string) => {} });
  sessionActions.current = { runRowAction, moveFromSession,
    edit: commentId => { if (!changing.current && !stopPending) onEdit(commentId); } };
  const blocked = Boolean(pending || reordering || stopPending);
  useLayoutEffect(() => {
    const run = (commentId: string, action: Exclude<QueueAction, null>) =>
      sessionActions.current.runRowAction(commentId, action, false, undefined, true);
    onControls?.({
      blocked,
      steer: commentId => run(commentId, "steer"),
      interrupt: commentId => run(commentId, "interrupt"),
      discard: commentId => run(commentId, "discard"),
      move: order => sessionActions.current.moveFromSession(order),
      edit: commentId => sessionActions.current.edit(commentId),
    });
  }, [blocked, onControls]);
  useLayoutEffect(() => () => onControls?.(null), [onControls]);

  // Explain a server hold once for the whole strip, including receipt-backed waits.
  const held = isRequestHeld(queue);
  const heldSource = useMemo(() => [...new Set(statusSentences(queue.executionWait?.message ?? ""))].join(" "), [queue.executionWait?.message]);
  const unshownHeldText = useMemo(() => unshownStatusText(retryInstructionText(heldSource, false), `${text.top} ${text.footer}`), [heldSource, text.top, text.footer]);
  // A failed-delivery row already owns the hold; don't echo it in the strip. A chat's messages drawn in the session say
  // there that they wait: a hold that clears by itself adds no sentence; one that needs the person keeps its words.
  const selfClearing = Boolean(drawnInSession) && entries.length === 0 && HELD_BY_RECOVERY_REASONS.has(queue.executionWait?.reason ?? "");
  const statusMessage = stripFailures.length || selfClearing ? null : held ? unshownHeldText
    : entries.length && !waitingForRun ? queue.executionWait?.message ?? deferredStatus?.message ?? null : null;
  const heldStatusVisible = heldRequest && held && Boolean(heldSource);
  useLayoutEffect(() => {
    reportHeld(holdOwner, heldStatusVisible);
  }, [reportHeld, holdOwner, heldStatusVisible]);
  useLayoutEffect(() => () => reportHeld(holdOwner, false), [reportHeld, holdOwner]);

  const displayedError = useMemo(() => {
    if (!visibleError) return null;
    const rows = visibleError.orderMismatch ? queue.entries.filter(entry => !drawnInSession?.has(entry.comment.id)) : entries;
    return rows.some((entry) => visibleError.commentIds.has(entry.comment.id)
      && !deliveryFailures.has(queuedMessageAutoSteerKey(entry)))
      ? visibleError.message
      : null;
  }, [entries, queue.entries, visibleError, deliveryFailures, drawnInSession]);

  // A chat's session draws these messages: give each its countdown or failed send.
  const runRowActionRef = useRef(runRowAction);
  runRowActionRef.current = runRowAction;
  const messageStates = new Map<string, TaskChatQueuedMessageState>();
  for (const [commentId, deadline] of autoSteerDeadlines) if (drawnInSession?.has(commentId)) messageStates.set(commentId, {
    sendingInSeconds: Math.max(0, Math.ceil((deadline - now) / 1000)),
    cancel: () => {
      cancelledAutoSteer.add(commentId);
      setAutoSteerChoiceVersion((version) => version + 1);
    },
  });
  for (const entry of queue.entries) {
    const commentId = entry.comment.id;
    if (!drawnInSession?.has(commentId)) continue;
    const key = queuedMessageAutoSteerKey(entry);
    if (visibleError?.orderMismatch && visibleError.commentIds.has(commentId)) messageStates.set(commentId, { failure: visibleError.message });
    else if (deliveryFailures.has(key)) messageStates.set(commentId, { failure: "Delivery not confirmed",
      retry: queue.executionWait ? undefined : () => void runRowActionRef.current(commentId, "steer", false, key) });
  }
  const messageStatesKey = JSON.stringify([...messageStates].map(([id, state]) => [id, state.sendingInSeconds, state.failure, Boolean(state.retry)]));
  // The key holds every value the page draws from the map.
  useLayoutEffect(() => { onMessageStates?.(messageStates); }, [messageStatesKey, onMessageStates]);
  useLayoutEffect(() => () => onMessageStates?.(new Map()), [onMessageStates]);

  if (entries.length === 0 && stripFailures.length === 0 && !displayedError && !statusMessage) return null;

  const Container = presentation === "conversation" ? "div" : TaskChatComposerBar;
  return (
    <Container
      data-testid="task-chat-queued-messages"
      aria-label={entries.length ? "Queued messages" : "Delivery problems"}
      className={presentation === "conversation" ? "flex flex-col gap-4" : undefined}
    >
      <DndContext
        sensors={sensors}
        collisionDetection={closestCenter}
        onDragEnd={(event) => void handleDragEnd(event)}
      >
        <SortableContext items={ids} strategy={verticalListSortingStrategy}>
          {/* Bounded so a long queue scrolls here instead of covering the conversation. */}
          <div
            className={presentation === "conversation" ? "flex flex-col gap-6" : "max-h-(--tc-queued-list-max-h) overflow-y-auto overscroll-contain"}
            data-testid="task-chat-queued-messages-list"
          >
          {entries.map((entry) => {
            const action =
              pending?.commentId === entry.comment.id ? pending.action : null;
            const busy = Boolean(pending || reordering);
            const queueMutationDisabled = Boolean(
              !queue.queueId || pending || reordering,
            );
            const sender = resolveQueuedMessageSender({
              entry,
              currentUserId,
              agentMap,
              userLabelMap,
              userProfileMap,
            });
            return (
              <SortableQueuedMessage
                stopPending={stopPending} waitingForRun={waitingForRun}
                key={entry.comment.id}
                entry={entry}
                queue={queue}
                sender={sender}
                busy={busy}
                queueMutationDisabled={queueMutationDisabled}
                hasReorderPeer={ids.length > 1}
                action={action}
                messageItem={conversationMessages.get(entry.comment.id)}
                attachments={attachments}
                autoSteerSecondsLeft={(() => {
                  const deadline = autoSteerDeadlines.get(entry.comment.id);
                  return deadline === undefined ? null : Math.max(0, Math.ceil((deadline - now) / 1000));
                })()}
                onCancelAutoSteer={() => {
                  cancelledAutoSteer.add(entry.comment.id);
                  setAutoSteerChoiceVersion((version) => version + 1);
                }}
                onEdit={() => onEdit(entry.comment.id)}
                onSteer={() => void runRowAction(entry.comment.id, "steer")}
                onInterrupt={
                  onInterrupt
                    ? () => void runRowAction(entry.comment.id, "interrupt")
                    : undefined
                }
                onDiscard={() => void runRowAction(entry.comment.id, "discard")}
              />
            );
          })}
          </div>
        </SortableContext>
      </DndContext>
      {statusMessage ? <p role="status" className="border-t border-border px-3 py-1.5 text-xs text-muted-foreground">{statusMessage}</p> : null}
      {displayedError ? (
        <div
          role="status"
          aria-live="polite"
          className="border-t border-destructive/20 bg-destructive/5 px-3 py-1.5 text-xs text-destructive"
        >
          {displayedError}
        </div>
      ) : null}
      {stripFailures.length ? <div className="max-h-(--tc-queued-list-max-h) overflow-y-auto" aria-label="Unconfirmed deliveries">
        {stripFailures.map((entry, index) => {
          const key = queuedMessageAutoSteerKey(entry);
          const label = queuedMessageLabel(entry).replace(/\s+/g, " ").trim();
          const retrying = pending?.commentId === entry.comment.id;
          return <div key={key} role="status" data-testid={`task-chat-delivery-failure-${entry.comment.id}`}
            className={cn("flex min-w-0 flex-wrap items-center gap-2 px-3 py-2 text-xs",
              queue.executionWait && /waiting|recovering|automatically|still starting|saved until/i.test(queue.executionWait.message)
                && !/failed|refused|denied|paused|couldn[’']t|can[’']t/i.test(queue.executionWait.message)
                ? "text-muted-foreground" : "bg-destructive/5")}>
            <span className="min-w-0 flex-1">
              <span className="block text-muted-foreground">
                {visibleError?.orderMismatch && visibleError.commentIds.has(entry.comment.id)
                  ? visibleError.message : "Delivery not confirmed"}
              </span>
              <span className="block truncate" title={label}>{label || "Message"}</span>
            </span>
            <button type="button" className="min-h-11 shrink-0 rounded-md px-2 underline hover:bg-accent focus-visible:outline focus-visible:outline-ring disabled:opacity-50"
              aria-label={`${queue.executionWait ? "Waiting to retry delivery" : "Retry delivery"}: ${label || "Message"}`}
              disabled={Boolean(pending || reordering || stopPending || queue.executionWait || !queue.queueId)}
              onClick={() => void runRowAction(entry.comment.id, "steer", false, key)}>
              {retrying ? "Retrying…" : queue.executionWait ? "Waiting to retry delivery" : "Retry delivery"}
            </button>
            {queue.executionWait && index === 0 && unshownHeldText ? <span className="w-full text-muted-foreground">{unshownHeldText}</span> : null}
          </div>;
        })}
      </div> : null}
      <div className="sr-only" aria-live="polite" aria-atomic="true">
        {announcement}
      </div>
    </Container>
  );
}
