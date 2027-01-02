import { TaskChatPlacedAnswer, TaskChatRetainedContent, useTaskChatAnswerIdentity, useTaskChatAnswerTarget } from "./TaskChatAnswerPlacement";
import { uiStyle } from "@/lib/ui-refresh";
import { QuestionResponseSummary } from "./QuestionAnswerValue";
import { questionSetForInteraction, questionResponseForInteraction } from "@/lib/question-card";
import { CoordinatorRelativeTime } from "@/components/coordinator/CoordinatorRelativeTime";
import { useAgentChatRead } from "@/hooks/useAgentChatRead";
import { Link } from "@/lib/router";
import { useCoordinatorPresentation } from "@/components/coordinator/CoordinatorPresentation";
import { TextAttachmentContext } from "@/context/TextAttachmentContext";
import { useArtifactsV1Enabled } from "@/hooks/useArtifactsV1Enabled";
import { ArtifactRow, ArtifactRowGroup, ROW_ACTION_CLASS, inlineRowStyle, subjectFromAttachmentRef } from "@/components/artifacts/v1";
import { isTextAttachment } from "@/lib/issue-attachments";
import { ArtifactPreview } from "@/components/artifacts/ArtifactCard";
import { withArtifactThumbnailSize } from "@/components/artifacts/thumbnail-url";
import { isVideoLikeOutput } from "@/lib/issue-output";
import { AgentAvatar, type AvatarAgent } from "../AgentAvatar";
import { Identity } from "../Identity";
import { paperclipHumanAvatarUrl } from "@/lib/issue-chat-human-author";
import { createContext, useCallback, useContext, useMemo, useState, type ReactNode } from "react";
import { useEmailComment } from "@/components/EmailMessageCard";
import { isUuidLike, type Agent, type IssueAttachment } from "@paperclipai/shared";
import { IssueGalleryContext } from "@/context/IssueGalleryContext";
import { PersonDeleteContext } from "@/context/PersonDeleteContext";
import { DeleteFileButton } from "@/components/person-delete/DeleteFileButton";
import { DeleteMessageButton } from "@/components/person-delete/DeleteMessageButton";
import { agentRouteRef, cn } from "@/lib/utils";
import { agentDetailHref } from "@/pages/agent-detail-navigation";
import { useStreamlinedTaskChatPresentation } from "./presentation-mode";
import { useTaskChatSessionRun } from "./TaskChatSessionLog";
import { MarkdownBody } from "@/components/MarkdownBody";
import { PlainMessageBody } from "@/components/PlainMessageBody";
import { chatReplayContent } from "@/lib/analytics/privacy";
import {
  ImageGalleryModal,
  type GalleryMediaItem,
} from "@/components/ImageGalleryModal";
import {
  Attachment,
  AttachmentContent,
  AttachmentDescription,
  AttachmentGroup,
  AttachmentMedia,
  AttachmentTitle,
  AttachmentTrigger,
} from "@/components/ui/attachment";
import {
  attachmentIdFromUrl,
  extractAttachmentRefs,
  extractImageRefs,
  fileKindForAttachment,
  formatFileSize,
  hydrateAttachmentRefs,
  isImageAttachment,
  splitPlainMessage,
  stripStandaloneImageEmbeds,
  type AttachmentRef,
} from "./task-chat-attachments";
import { TaskChatBubbleActions } from "./TaskChatBubbleActions";
import { TaskChatSystemNotice } from "./TaskChatSystemNotice";
import { RunFileCardsContext } from "./RunFileCardsContext";
import { ActorProfileIdentity, CommentKvLabelsBar } from "../CommentStructuredMeta";
import { StandaloneSchemaBlockList } from "../SchemaBlockCard";
import type { TaskChatMessageItem } from "./task-chat-model";
import { safeNavigableUrl } from "@/lib/safe-url";
import { TaskChatSeenCard } from "./TaskChatSeenCard";

interface TaskChatBubbleProps {
  item: TaskChatMessageItem;
  /** The text on screen is not whole yet (it is still typing), so replays mask it. */
  replayPartial?: boolean;
  /** Requeues a blocked task after a no-live-execution-path recovery notice. */
  onTryAgainNoLiveExecutionPath?: () => Promise<void> | void;
  tryAgainNoLiveExecutionPathPending?: boolean;
  /** Disable the entrance animation when replacing an already-visible live response. */
  animateEntry?: boolean;
  /** Action shown beside the queued state for an interruptible message. */
  queuedAction?: ReactNode;
  queuedLabel?: string;
  /**
   * The settled run turn rendered on this bubble's footer line (round 9):
   * replaces the plain timestamp with "2:34 PM · ✓ Worked · 38s · 3 tools"
   * (the timestamp leads the summary), expandable to the nested tool history.
   * Supplied by TaskChatThreadView when `item.attachedTurn` is set.
   */
  attachedTurn?: ReactNode;
  /** New-runner Worked header, rendered above the durable final response. */
  beforeTurn?: ReactNode;
  afterBody?: ReactNode;
  /** The durable runner turn already owns the shared agent identity row. */
  hideAgentIdentity?: boolean;
  /**
   * copy · 👍 · 👎 controls for an agent bubble's footer line (PAP-413).
   * Rendered here only for a runless reply (leading the bare timestamp); when
   * an attached turn is present it owns these via its `leading` slot instead,
   * so this bubble skips them. Human/system bubbles pass nothing.
   */
  actions?: ReactNode;
  /** A run owns its entire footer, placed with its prose; null hides live timestamps. */
  footer?: ReactNode;
  attachments?: IssueAttachment[];
  /** Saved mid-run input without a delivery receipt. Does not change custody. */
  unheard?: boolean;
}

export const TaskTranscriptAgents = createContext<ReadonlyMap<string, Agent> | null>(null);
// A saved answer can be portalled above a later input. DOM order is not message order.
export const TaskChatNewestMessage = createContext<string | undefined>(undefined);
/** The words under a person's queued or sending message, when the thread knows more (e.g. it goes into the live reply). */
export const TaskChatQueuedLabel = createContext<((item: TaskChatMessageItem) => string | undefined) | null>(null);
/** Fork: what the person can still do with their own message while it waits for delivery: `always` is on screen without
 * pointing at the message (it waits for the person), `onHover` stands beside Copy. */
export const TaskChatOwnMessageActions = createContext<((item: TaskChatMessageItem) =>
  { always?: ReactNode; onHover?: ReactNode } | null) | null>(null);
/** Live, saved and relocated answers use the same header box. */
export function TaskChatAnswerIdentity({ children }: { children: ReactNode }) {
  return <div className="flex min-h-8 min-w-0 items-center gap-2 pb-1 pt-2" data-testid="task-chat-runner-identity-row">{children}</div>;
}

export function TaskChatAgentIdentity({
  agentName,
  agentIcon,
  agent,
}: {
  agentName: string;
  agentIcon?: string | null;
  agent?: AvatarAgent;
}) {
  const taskAgents = useContext(TaskTranscriptAgents);
  const identity = (
    <>
      <span data-testid="task-chat-agent-avatar"><AgentAvatar agent={agent} name={agentName} size={24} /></span>
      <span className={uiStyle("text-sm font-semibold text-foreground", "text-label font-label text-foreground")}>{agentName}</span>
    </>
  );
  const className = "flex items-center gap-2 px-1";
  if (!agent?.id) {
    return <span className={className} data-testid="task-chat-agent-identity">{identity}</span>;
  }
  const member = taskAgents?.get(agent.id);
  const agentRef = member && member.status !== "terminated" ? agentRouteRef(member) : agent.id;
  return (
    <Link
      to={taskAgents ? `/chats/${encodeURIComponent(agentRef)}` : agentDetailHref(agent.id)}
      className={cn(className, "no-underline hover:no-underline")}
      data-testid="task-chat-agent-identity"
    >
      {identity}
    </Link>
  );
}

const isOwnSide = (item: TaskChatMessageItem) => item.ownSide ?? item.isCurrentUser === true;

/**
 * Message row — the primary legibility signal. Own messages (in a chat, its
 * owner's) sit right in a solid accent bubble; agents and other humans sit on the left
 * directly on the page surface with their own avatar and name;
 * system notices are centered and recede.
 */
function galleryItemForMedia(
  src: string,
  name?: string,
  attachment?: ReturnType<typeof hydrateAttachmentRefs>[number],
): GalleryMediaItem {
  return {
    id: attachment?.id ?? src,
    contentPath: attachment?.openPath ?? src,
    openPath: attachment?.openPath,
    downloadPath: attachment?.downloadPath,
    contentType: attachment?.contentType ?? "",
    originalFilename: name?.trim() ? name : "image",
  };
}

function uniqueAttachmentRefs(refs: AttachmentRef[]): AttachmentRef[] {
  return refs.filter(
    (ref, index) =>
      refs.findIndex(
        (candidate) =>
          (ref.id && candidate.id === ref.id) || candidate.url === ref.url,
      ) === index,
  );
}

export function TaskChatMessageBody({ item, text = item.text, testId, onImageClick, replayPartial = false, children, unheard = false }: {
  item: TaskChatMessageItem;
  text?: string;
  replayPartial?: boolean;
  testId?: string;
  unheard?: boolean;
  onImageClick?: (src: string) => void;
  children?: ReactNode;
}) {
  const newest = useContext(TaskChatNewestMessage);
  const receipt = item.questionReceipt;
  const questions = useMemo(() => receipt && questionSetForInteraction(receipt), [receipt]);
  const response = useMemo(() => receipt && questions && questionResponseForInteraction(receipt, questions), [receipt, questions]);
  const human = item.author === "human";
  const ownMessage = human && isOwnSide(item);
  const progress = human || item.channel === "progress" || (item.interstitial && item.channel !== "final");
  return (
    <div
      data-newest={newest === item.id || undefined}
      data-conversation-text={ownMessage ? "human" : progress ? "progress" : "final"}
      data-reply-run={item.author === "agent" && !item.optimistic && item.origin !== "fast_response"
        && (item.origin === "comment" || item.channel === "final") ? item.sourceRunId : undefined}
      data-testid={testId ?? (human ? "task-chat-human-bubble" : item.channel === "progress" && item.streaming ? "task-chat-phase-interstitial" : "task-chat-agent-bubble")}
      data-delivery-state={ownMessage && unheard ? "unheard" : undefined}
      aria-description={ownMessage && unheard ? "Recorded; not yet heard by the agent." : undefined}
      className={cn(
        uiStyle("min-w-0 max-w-full break-words py-2 text-sm", "min-w-0 max-w-full break-words py-2 text-copy"),
        ownMessage
          ? cn(`max-w-(--pct-85) rounded-2xl ${uiStyle("rounded-br-sm", "rounded-br-tail")} px-3.5`,
            unheard ? "bg-card/95 text-foreground ring-1 ring-inset ring-border/55" : "bg-(--liveness-blue) text-white")
          : "w-full bg-transparent px-1 text-foreground",
      )}
    >
      {questions && response ? <div data-testid="question-answer-receipt" className="grid gap-2">
        <p>Answered questions</p>
        <QuestionResponseSummary onAccent={ownMessage && !unheard} questionSet={questions} response={response} />
      </div> : item.bodyFormat === "plain" ? (
        <PlainMessageBody className={ownMessage && !unheard ? "paperclip-markdown-on-accent" : undefined} onImageClick={onImageClick}>
          {text}
        </PlainMessageBody>
      ) : <MarkdownBody className={ownMessage && !unheard ? "paperclip-markdown-on-accent" : undefined}
        softBreaks invisibleConstructs={!human} linkIssueReferences onImageClick={onImageClick}
        replayContent={chatReplayContent({ sourceChannel: item.sourceChannel, partial: replayPartial || item.streaming })}>
        {text}
      </MarkdownBody>}
      {children}
    </div>
  );
}

export function TaskChatBubble(props: TaskChatBubbleProps) {
  const email = useEmailComment(props.item.id);
  return email ?? <TaskChatBubbleContent {...props} />;
}
function TaskChatBubbleAnswerIdentity({ item }: { item: TaskChatMessageItem }) {
  const target = useTaskChatAnswerTarget(item.id);
  const visible = useTaskChatAnswerIdentity(item.id);
  return !target && visible && item.authorName ? <TaskChatAnswerIdentity><TaskChatAgentIdentity
    agentName={item.authorName} agentIcon={item.agentIcon} agent={item.agent} /></TaskChatAnswerIdentity> : null;
}

function TaskChatBubbleContent({
  item,
  animateEntry = true,
  queuedAction,
  queuedLabel = "Queued",
  attachedTurn,
  beforeTurn,
  afterBody,
  hideAgentIdentity = false,
  actions,
  footer,
  attachments = [],
  unheard = false,
  onTryAgainNoLiveExecutionPath,
  tryAgainNoLiveExecutionPathPending,
  replayPartial = false,
}: TaskChatBubbleProps) {
  const readRef = useAgentChatRead(item.id, item.createdAtIso, item.author === "agent" && !item.optimistic);
  const streamlined = useStreamlinedTaskChatPresentation();
  const currentRunId = useTaskChatSessionRun();
  const answerTarget = useTaskChatAnswerTarget(item.id, item.author === "agent" && footer !== undefined);
  const coordinator = useCoordinatorPresentation();
  const recordedTimestamp = item.createdAtIso ?? (typeof item.atMs === "number" && Number.isFinite(item.atMs) ? new Date(item.atMs) : null);
  const timestamp = coordinator && recordedTimestamp && !item.optimistic
    ? <CoordinatorRelativeTime value={recordedTimestamp} /> : item.timestamp;
  const { enabled: artifactsV1 } = useArtifactsV1Enabled();
  const openText = useContext(TextAttachmentContext);
  const queuedLabelFor = useContext(TaskChatQueuedLabel);
  const ownMessageActions = useContext(TaskChatOwnMessageActions)?.(item);
  const personDelete = useContext(PersonDeleteContext);
  const runFileCards = useContext(RunFileCardsContext);
  // Task attachments share the page gallery; standalone images retain the bubble viewer.
  const openIssueGallery = useContext(IssueGalleryContext);
  const [lightboxSrc, setLightboxSrc] = useState<string | null>(null);
  // Keep MarkdownBody's memo boundary intact when only the live tail changes.
  // A fresh callback here reparses every historical response on every update.
  const openImage = useCallback((src: string) => {
    if (!openIssueGallery?.(src)) setLightboxSrc(src);
  }, [openIssueGallery]);
  if (item.interstitial) {
    // Interstitial updates are ephemeral (PAP-361): while streaming the text
    // lives on the live parent row's line (TaskChatStatusItem.selfTalk), and
    // once finished it renders nowhere — the run log / classic transcript
    // remain the archive. Never rendered as a bubble.
    return null;
  }

  if (item.author === "system") {
    // Collapsed humanized one-liner, expandable to the full detail (PAP-443).
    return (
      <TaskChatSystemNotice
        item={item}
        actions={actions}
        onTryAgainNoLiveExecutionPath={onTryAgainNoLiveExecutionPath}
        tryAgainNoLiveExecutionPathPending={tryAgainNoLiveExecutionPathPending}
      />
    );
  }

  const isHuman = item.author === "human";
  // Ours: the message's Seen card, if the chat tied one to it, hangs above its footer line.
  const seenCard = isHuman ? null : <TaskChatSeenCard messageId={item.id} />;
  const isOwnMessage = isHuman && isOwnSide(item);
  const sentFromIMessage = isHuman && item.sourceChannel === "imessage-photon";
  // Short notes before the timestamp: the message ran as a swarm, or came from iMessage.
  const footerNotes = [
    isHuman && item.nativeCommand === "swarm" ? "Swarm" : null,
    sentFromIMessage ? "Sent from iMessage" : null,
  ].filter((note): note is string => note !== null);
  const footerLine = (
    <>
      {footerNotes.map((note, index) => (
        <span key={note} data-testid={note === "Swarm" ? "task-chat-swarm-marker" : undefined}>
          {index > 0 ? " · " : null}{note}
        </span>
      ))}
      {footerNotes.length > 0 && timestamp ? " · " : null}
      {timestamp}
    </>
  );
  // Non-image file references ("[name](/api/attachments/…/content)") render as
  // attachment chips under the bubble; link-only lines leave the body text.
  // A plain message is drawn from its stored text untouched; its trailing file
  // block and any references woven into its prose both show as files/chips.
  const plainParts = item.bodyFormat === "plain" ? splitPlainMessage(item.text) : null;
  const plainInlineRefs = plainParts ? extractAttachmentRefs(plainParts.text).refs : [];
  const { refs: linkedRefs, text: bodyWithoutAttachmentLinks } = plainParts
    ? { refs: [...plainParts.files, ...plainInlineRefs], text: plainParts.text }
    : item.questionReceipt ? { refs: [], text: item.text } : extractAttachmentRefs(item.text);
  const embeddedImageRefs = plainParts ? plainParts.images : item.questionReceipt ? [] : extractImageRefs(bodyWithoutAttachmentLinks);
  const bodyText = plainParts ? plainParts.text : stripStandaloneImageEmbeds(bodyWithoutAttachmentLinks);
  const hydratedLinkedRefs = hydrateAttachmentRefs(linkedRefs, attachments);
  const hydratedEmbeddedRefs = hydrateAttachmentRefs(
    embeddedImageRefs,
    attachments,
  );
  const boundAttachmentRefs: AttachmentRef[] = attachments
    .filter((attachment) => attachment.issueCommentId === item.id)
    .map((attachment) => ({
      id: attachment.id,
      name: attachment.originalFilename?.trim() || "attachment",
      url: attachment.contentPath,
      contentType: attachment.contentType,
      byteSize: attachment.byteSize,
      openPath: attachment.openPath,
      downloadPath: attachment.downloadPath,
    }));
  const notRunFileCard = (ref: AttachmentRef) => {
    const id = ref.id ?? attachmentIdFromUrl(ref.url);
    return !(item.author === "agent" && item.sourceRunId && id && runFileCards.get(id) === item.sourceRunId);
  };
  // A person's message names its files in its text, so the text still names one that was deleted since. The task's list tells.
  const listedLater = isHuman && !item.optimistic && Boolean(item.createdAtIso) && (personDelete?.filesReadAt ?? 0) > Date.parse(item.createdAtIso!);
  const wasDeleted = (ref: AttachmentRef) => listedLater && !ref.id && ref.url.startsWith("/api/attachments/");
  const deletedFileCount = uniqueAttachmentRefs([...hydratedEmbeddedRefs, ...hydratedLinkedRefs]).filter(wasDeleted).length;
  const shown = (ref: AttachmentRef) => notRunFileCard(ref) && !wasDeleted(ref);
  const imageRefs = uniqueAttachmentRefs([
    ...hydratedEmbeddedRefs,
    ...hydratedLinkedRefs.filter(isImageAttachment),
    ...boundAttachmentRefs.filter(isImageAttachment),
  ]).filter(shown);
  const attachmentRefs = uniqueAttachmentRefs([
    ...hydratedLinkedRefs.filter((ref) => !isImageAttachment(ref)),
    ...boundAttachmentRefs.filter((ref) => !isImageAttachment(ref)),
  ]).filter(shown);
  // Only a file of this task, so never one that a message merely links to.
  const fileActions = (ref: AttachmentRef) => personDelete?.canDeleteFiles && ref.id && attachments.some((attachment) => attachment.id === ref.id)
    ? <DeleteFileButton attachmentId={ref.id} filename={ref.name}
      className={cn(ROW_ACTION_CLASS, "transition-opacity motion-reduce:transition-none sm:opacity-0 sm:group-hover/file:opacity-100 focus-visible:opacity-100 pointer-coarse:opacity-100")} /> : undefined;
  const mediaRefs = [...imageRefs, ...attachmentRefs.filter((ref) => isVideoLikeOutput(ref.contentType, ref.name))];
  const galleryItems: GalleryMediaItem[] =
    lightboxSrc !== null && !mediaRefs.some((ref) => ref.url === lightboxSrc)
      ? // A clicked image the extractor missed (e.g. inline HTML) still gets a
        // single-item lightbox rather than nothing.
        [galleryItemForMedia(lightboxSrc)]
      : mediaRefs.map((ref) => galleryItemForMedia(ref.url, ref.name, ref));
  const lightboxIndex =
    lightboxSrc === null
      ? -1
      : Math.max(0, mediaRefs.findIndex((ref) => ref.url === lightboxSrc));
  if (currentRunId && (!item.sourceRunId || item.sourceRunId === currentRunId) && item.author === "agent" &&
      !bodyText.trim() && imageRefs.length === 0 && attachmentRefs.length === 0 && !beforeTurn) return null;
  return (
    <div
      data-conversation-message={isHuman ? "human" : "agent"}
      // Ours: where focus goes when a Seen card under this message is answered (a ring for the keyboard only).
      {...(isHuman ? {} : { tabIndex: -1, "data-seen-focus-target": "" })}
      ref={readRef}
      className={cn(
        "flex w-full min-w-0 flex-col gap-1",
        !isHuman && "rounded-md outline-none focus-visible:ring-2 focus-visible:ring-ring",
        animateEntry && "tc-enter-bubble",
        isOwnMessage ? "items-end" : "items-start",
      )}
    >
      {!isHuman && Boolean(imageRefs.length || attachmentRefs.length || item.verificationCaveats?.length || item.chatMessage) ? <TaskChatRetainedContent /> : null}
      {beforeTurn ? <div className="w-full pb-1">{beforeTurn}</div> : null}
      {item.chatMessage && <Link to={`/issues/${item.chatMessage.sourceTaskIdentifier}`} className="px-1 text-xs text-muted-foreground underline underline-offset-4">
        From {item.chatMessage.sourceTaskIdentifier}
      </Link>}
      {isHuman && !isOwnMessage && item.actorProfileAttribution ? (
        <span className="px-1" data-testid="task-chat-human-identity" data-author-user-id={item.authorUserId}>
          <ActorProfileIdentity attribution={item.actorProfileAttribution} />
        </span>
      ) : isHuman && !isOwnMessage && item.authorName ? (
        <span className={uiStyle("px-1 text-sm font-semibold text-foreground", "px-1 text-label font-label text-foreground")} data-testid="task-chat-human-identity" data-author-user-id={item.authorUserId}>
          <Identity name={item.authorName} avatarUrl={paperclipHumanAvatarUrl(item.authorAvatarUrl)} size="default" className="gap-2" />
        </span>
      ) : null}
      {!isHuman && item.authorName && !hideAgentIdentity ? <TaskChatBubbleAnswerIdentity item={item} /> : null}
      {bodyText.length > 0 ? (
        <TaskChatPlacedAnswer disabled={isHuman} itemId={item.id} atMs={item.authoredAtMs ?? item.atMs ?? (item.createdAtIso ? Date.parse(item.createdAtIso) : undefined)}
          identity={item.authorName ? <TaskChatAnswerIdentity><TaskChatAgentIdentity agentName={item.authorName} agentIcon={item.agentIcon} agent={item.agent} /></TaskChatAnswerIdentity> : undefined}>
          <TaskChatMessageBody item={item} text={bodyText} onImageClick={openImage} replayPartial={replayPartial} unheard={unheard}>
            <StandaloneSchemaBlockList markdown={item.text} schemaBlocks={item.schemaBlocks} />
            <CommentKvLabelsBar kvLabels={item.kvLabels} />
          </TaskChatMessageBody>
          {/* Only relocated prose takes its footer; retained files stay at source. */}
          {!isHuman && answerTarget ? <>{seenCard}{footer}</> : null}
        </TaskChatPlacedAnswer>
      ) : item.schemaBlocks?.length || (item.kvLabels && Object.keys(item.kvLabels).length > 0) ? (
        <div className="w-full px-1 py-1">
          <StandaloneSchemaBlockList markdown={item.text} schemaBlocks={item.schemaBlocks} />
          <CommentKvLabelsBar kvLabels={item.kvLabels} />
        </div>
      ) : null}
      {!artifactsV1 && imageRefs.length > 0 ? (
        <div
          className="flex max-w-(--pct-85) flex-col gap-2"
          data-testid="task-chat-bubble-media"
        >
          <span className="text-xs text-muted-foreground">
            Images · {imageRefs.length}
          </span>
          <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
            {imageRefs
              .slice(0, imageRefs.length > 4 ? 3 : 4)
              .map((ref, index) => {
                const rawPreviewSrc = ref.openPath ?? ref.url;
                const previewSrc = withArtifactThumbnailSize(rawPreviewSrc, 512) ?? rawPreviewSrc;
                return (
                  <button
                    key={ref.url}
                    type="button"
                    className="group aspect-video min-w-0 overflow-hidden rounded-md bg-muted outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    aria-label={`Open ${ref.name || `image ${index + 1}`}`}
                    onClick={() => openImage(ref.url)}
                  >
                    <img
                      src={previewSrc}
                      alt={ref.name}
                      loading="lazy"
                      decoding="async"
                      className="h-full w-full object-cover transition-transform group-hover:scale-(--s-1_02)"
                    />
                  </button>
                );
              })}
            {imageRefs.length > 4 ? (
              <button
                type="button"
                className={`aspect-video min-w-0 rounded-md bg-muted ${uiStyle("text-sm font-semibold", "text-label font-label")} text-foreground outline-none focus-visible:ring-2 focus-visible:ring-ring`}
                aria-label={`Open ${imageRefs.length - 3} more screenshots`}
                onClick={() => openImage(imageRefs[3].url)}
              >
                +{imageRefs.length - 3}
              </button>
            ) : null}
          </div>
          <span className="truncate text-xs text-muted-foreground">
            {imageRefs.map((ref) => ref.name || "image").join(" · ")}
          </span>
        </div>
      ) : null}
      {!artifactsV1 && attachmentRefs.length > 0 ? (
        <div className="flex max-w-(--pct-85) flex-col gap-2">
          <span className="text-xs text-muted-foreground">
            Files · {attachmentRefs.length}
          </span>
          <AttachmentGroup data-testid="task-chat-bubble-attachments">
            {attachmentRefs.map((ref) => {
              const kind = fileKindForAttachment(ref);
              const KindIcon = kind.icon;
              const size = formatFileSize(ref.byteSize);
              const video = isVideoLikeOutput(ref.contentType, ref.name);
              return (
                <Attachment key={ref.url} size="sm">
                  <AttachmentMedia className={video ? "aspect-video group-data-[size=sm]/attachment:w-20" : undefined}>
                    {video ? <ArtifactPreview artifact={{ title: ref.name, contentPath: ref.openPath ?? ref.url, mediaKind: "video" }} /> : <KindIcon aria-hidden />}
                  </AttachmentMedia>
                  <AttachmentContent>
                    <AttachmentTitle className="max-w-48">
                      {ref.name}
                    </AttachmentTitle>
                    <AttachmentDescription className="max-w-48">
                      {size ? `${kind.label} · ${size}` : kind.label}
                    </AttachmentDescription>
                  </AttachmentContent>
                  <AttachmentTrigger
                    aria-label={`Open ${ref.name}`}
                    onClick={video ? () => openImage(ref.url) : undefined}
                    render={video ? <button type="button" /> :
                      <a
                        href={safeNavigableUrl(ref.openPath ?? ref.url) ?? undefined}
                        onClick={(event) => {
                          if (openText && ref.id && isTextAttachment({ contentType: ref.contentType ?? "", originalFilename: ref.name }) && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey) {
                            event.preventDefault(); openText(ref.id, ref.name);
                          }
                        }}
                        target="_blank"
                        rel="noreferrer"
                      />
                    }
                  />
                </Attachment>
              );
            })}
          </AttachmentGroup>
        </div>
      ) : null}
      {!isHuman && item.verificationCaveats?.length ? (
        <div
          className={`mx-1 w-(--sz-calc-7) rounded-md border ${uiStyle("border-amber-500/25 bg-amber-500/5", "border-warning/30 bg-warning-surface")} px-3 py-2 text-xs`}
          data-testid="task-chat-verification-caveats"
        >
          <p className={uiStyle("font-medium text-amber-800 dark:text-amber-200", "font-medium text-warning")}>
            Verification caveat
          </p>
          <ul className="mt-1 space-y-1 text-muted-foreground">
            {item.verificationCaveats.map((caveat, index) => (
              <li key={`${caveat.commandOrCheck}:${index}`}>
                <span className="font-mono text-foreground">
                  {caveat.commandOrCheck}
                </span>
                {caveat.reasonCode
                  ? ` · ${caveat.reasonCode.replaceAll("_", " ")}`
                  : ""}
                {caveat.detail ? (
                  <span className="block">{caveat.detail}</span>
                ) : null}
              </li>
            ))}
          </ul>
        </div>
      ) : null}
      {afterBody && <div className="self-stretch">{afterBody}</div>}
      {footer === undefined ? seenCard : null}
      {!item.hasContinuation && footer === undefined && coordinator && recordedTimestamp && attachedTurn ? <span className="px-1 text-(length:--text-micro) text-muted-foreground"><CoordinatorRelativeTime value={recordedTimestamp} /></span> : null}
      {footer !== undefined || (item.hasContinuation && !attachedTurn) ? null : item.optimistic ? (
        <span className="flex items-center gap-1 px-1 text-(length:--text-micro) text-muted-foreground">
          <span>{queuedLabelFor?.(item) ?? (item.optimistic === "queued" ? queuedLabel : "Sending…")}</span>
          {item.optimistic === "queued" ? queuedAction : null}
        </span>
      ) : attachedTurn ? (
        // The settled turn takes over the footer line: timestamp + "✓ Worked"
        // summary, always visible; expanding stretches beneath the bubble. The
        // copy/👍/👎 actions (PAP-413) ride the turn's summary row via its
        // `leading` slot — not this wrapper — so they stay anchored to the
        // summary line when the tool history expands beneath it.
        <div
          className="self-stretch"
          data-testid="task-chat-bubble-attached-turn"
        >
          {attachedTurn}
        </div>
      ) : isOwnMessage && item.isCurrentUser ? (
        <div className="group/message-toolbar flex items-center gap-1">
          <div className="transition-opacity motion-reduce:transition-none sm:opacity-0 sm:group-hover/message-toolbar:opacity-100 sm:group-focus-within/message-toolbar:opacity-100 pointer-coarse:opacity-100">
            {ownMessageActions?.onHover ? <div className="flex items-center gap-0.5">{ownMessageActions.onHover}<TaskChatBubbleActions copyText={item.text} /></div>
              : personDelete?.deleteMessage && isUuidLike(item.id) && !item.questionReceipt ? <div className="flex items-center gap-0.5">
                <DeleteMessageButton commentId={item.id} fileCount={attachments.filter((attachment) => attachment.issueCommentId === item.id).length} />
                <TaskChatBubbleActions copyText={item.text} /></div>
              : <TaskChatBubbleActions copyText={item.text} />}
          </div>
          {ownMessageActions?.always}
          <span className="px-1 text-(length:--text-micro) text-muted-foreground">
            {footerLine}
          </span>
        </div>
      ) : actions ? (
        streamlined ? (
          <div className="flex w-full items-center justify-between gap-2 px-1">
            {timestamp ? (
              <span className="text-(length:--text-micro) text-muted-foreground">
                {timestamp}
              </span>
            ) : null}
            {actions}
          </div>
        ) : (
          <div className="flex items-center gap-1">
            {actions}
            {timestamp ? (
              <span className="px-1 text-(length:--text-micro) text-muted-foreground">
                {timestamp}
              </span>
            ) : null}
          </div>
        )
      ) : timestamp || footerNotes.length > 0 ? (
        <span className="px-1 text-(length:--text-micro) text-muted-foreground">
          {footerLine}
        </span>
      ) : null}
      {artifactsV1 && imageRefs.length + attachmentRefs.length > 0 ? (
        // Artifacts V1 (doc/plans/2026-10-22-artifacts-mvp-v1.md): the files a message produced hang under its
        // footer, 12px below, as rows inline at equal widths, wrapping past three. Pictures and video open the
        // gallery, text opens a text tab when the panel offers one, anything else opens in a new tab.
        <div className="w-full pt-2" data-testid="task-chat-bubble-artifacts-v1">
          <ArtifactRowGroup>
            {[...imageRefs, ...attachmentRefs].map((ref) => {
              const subject = subjectFromAttachmentRef(ref);
              const picture = isImageAttachment(ref) || isVideoLikeOutput(ref.contentType, ref.name);
              const textTab = Boolean(openText && ref.id && isTextAttachment({ contentType: ref.contentType ?? "", originalFilename: ref.name }));
              const own = { subject, trailing: fileActions(ref), className: "group/file", style: inlineRowStyle };
              if (picture) return <ArtifactRow key={ref.url} {...own} onClick={() => openImage(ref.url)} />;
              // A text file keeps its link (modifier clicks, copying the address) while a plain click opens the text tab.
              if (textTab) return <ArtifactRow key={ref.url} {...own} href={ref.openPath ?? ref.url} external onClick={() => openText?.(ref.id!, ref.name)} />;
              return <ArtifactRow key={ref.url} {...own} href={ref.openPath ?? ref.url} external />;
            })}
          </ArtifactRowGroup>
        </div>
      ) : null}
      {deletedFileCount > 0 ? (
        <span className="px-1 text-xs text-muted-foreground">{deletedFileCount === 1 ? "1 file is" : `${deletedFileCount} files are`} no longer on this task.</span>
      ) : null}
      {/* Unmoved answers finish after every image, file and verification caveat. */}
      {footer !== undefined && (isHuman || !bodyText.length || !answerTarget) ? <>{seenCard}{footer}</> : null}
      {lightboxSrc !== null && lightboxIndex >= 0 ? (
        <ImageGalleryModal
          items={galleryItems}
          initialIndex={lightboxIndex}
          open
          onOpenChange={(open) => {
            if (!open) setLightboxSrc(null);
          }}
        />
      ) : null}
    </div>
  );
}
