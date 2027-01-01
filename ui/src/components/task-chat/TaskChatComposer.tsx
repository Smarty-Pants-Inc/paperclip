import { createUuid } from "@/lib/uuid";
import { useCurrentAccountGuard } from "@/hooks/useAccountBoundMutation";
import { ComposerFileDropTarget } from "./ComposerFileDropTarget";
import { ComposerStopButton } from "./ComposerStopButton";
import { AgentAvatar } from "../AgentAvatar";
import type { IssueChatComposerHandle } from "@/components/IssueChatThread";
import {
  Fragment,
  useCallback,
  useEffect,
  useId,
  useImperativeHandle,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
  type ChangeEvent,
  type ClipboardEvent as ReactClipboardEvent,
  type ReactNode,
  type Ref,
} from "react";
import { useVisibleWelcomeEntry } from "@/lib/onboarding-chat";
import { usePrefersReducedMotion } from "@/hooks/usePrefersReducedMotion";
import { cn } from "@/lib/utils";
import { taskChatComposerSurfaceClasses } from "./composer-surface";
import { useComposerStop } from "@/hooks/useComposerStop";
import { useComposerSubmitKey } from "@/hooks/useComposerSubmitKey";
import { useAgentPrewarm, useMentionedSkillKeys } from "@/hooks/useAgentPrewarm";
import { isSelectionInsideList } from "@/lib/list-selection";
import { useStreamlinedTaskChatPresentation } from "./presentation-mode";
import {
  DRAFT_DEBOUNCE_MS,
  clearDraft,
  draftOwnerChangedSinceRead,
  loadDraft,
  loadDraftAttachments,
  loadDraftRecoveryKey,
  preserveDraftInTab,
  saveDraft,
  saveRestoredDraft,
  restoreStoppedCommentDrafts,
  retireResubmittedDrafts,
  discardStoppedCommentDrafts,
  saveDraftAttachments,
  addFinishedDraftUpload,
  onFinishedDraftUpload,
  loadDraftSubmission,
  replayableRequest,
  saveDraftSubmission,
  clearDraftSubmission,
  settleDraftSubmission,
  textAbove,
  type ChatSendDelivery,
  type ChatSendMode,
  type ComposerDraftSubmission,
  type ComposerSendRequest,
} from "@/lib/composer-draft";
import {
  holdModeChangeSend,
  isModeChangeSendHeld,
  leaveModeChangeSend,
  moveIntoDraft,
  returnModeChangeSend,
  saveNextContent,
  takeBack,
  useUnsentModeChange,
  type ModeChangeSend,
} from "@/lib/mode-change-send.fork";
import { classifySendFailure, type SendOutcome } from "@/lib/pending-send";
import { describeError, errorCopy, errorStatus } from "@/api/errors";
import { useAutoResend } from "@/hooks/useDurableSubmit";
import { useDraftOwner } from "@/hooks/useDraftOwner";
import { useRequestOwnerBinding } from "@/hooks/useRequestOwnerBinding";
import { PendingSendNotice } from "@/components/PendingSendNotice";
import {
  ArrowUp,
  RotateCw,
  Square,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  ChevronUp,
  CircleHelp,
  Loader2,
  X,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import {
  Attachment,
  AttachmentAction,
  AttachmentActions,
  AttachmentContent,
  AttachmentDescription,
  AttachmentGroup,
  AttachmentMedia,
  AttachmentTitle,
} from "@/components/ui/attachment";
import { fileKindForName, formatFileSize, isImageAttachment } from "./task-chat-attachments";
import { MarkdownEditor, type MarkdownEditorProps, type MarkdownEditorRef, type MentionOption } from "@/components/MarkdownEditor";
import { planModeNote } from "@/lib/plan-mode-note";
import { nextWorkMode } from "@/lib/work-mode-meta";
import { trackRecentAssigneeSelection } from "@/lib/recent-assignees";
import {
  InlineEntitySelector,
  type InlineEntityOption,
} from "@/components/InlineEntitySelector";
import { Avatar, AvatarFallback, AvatarImage } from "@/components/ui/avatar";
import type { IssueAttachment, IssueComment, IssueWorkMode } from "@paperclipai/shared";
import type { RunnerGoalCapability } from "@paperclipai/shared";
import { antigravitySwarmAvailable, SWARM_REQUEST_MAX_CHARS, taskRetryModelCorrectionSchema, type TaskRetryModelCorrection } from "@paperclipai/shared";
import { useRetryDrawn } from "@/hooks/useVerifiedTaskRetry";
import { useAntigravitySwarmSetting } from "@/hooks/useAntigravitySwarmSetting";
import { parseRunnerGoalCommand, parseSwarmCommand, planSubmission, swarmRunSettingsRefusal, type RunnerGoalComposerCommand } from "./composer-commands";
import type { ActionCommandOption } from "@/context/EditorAutocompleteContext";
import { TaskChatComposerTakeoverActionsContext } from "./TaskChatComposerTakeoverContext";
import { useTakeoverScrollScrub } from "./useTakeoverScrollScrub";

import { TaskChatPausedTakeover, type TaskComposerPause } from "./TaskChatPausedTakeover";
import { ComposerImageAttachments, type ComposerImageAttachment } from "./ComposerImageAttachments";
import { ComposerRunSettingsPicker } from "./ComposerRunSettingsPicker";
import { TaskChatComposerBar } from "./TaskChatComposerBar";
import { ComposerAddMenu, ComposerModeChip, ComposerPrivacyChip, ComposerSandboxChip, type ComposerSandboxSize } from "./ComposerAddMenu";
import { composerCatalogProvider, supportsComposerModel, type ComposerRunSettings } from "./composer-run-settings";
import { useCoordinatorPresentation } from "@/components/coordinator/CoordinatorPresentation";
import type { Agent, IssueAssigneeAdapterOverrides } from "@paperclipai/shared";

/** Structurally identical to IssueChatThread's module-private CommentReassignment. */
export interface CommentReassignment {
  assigneeAgentId: string | null;
  assigneeUserId: string | null;
}

export interface TaskChatComposerPendingItem {
  id: string;
  label: string;
  /** Distinguishing excerpt rendered ahead of the shared label when batch items collide. */
  detail?: string;
  active: boolean;
}

export interface TaskChatComposerTakeover {
  /** The composer owns the deep link while the mobile timeline omits its duplicate. */
  anchoredInteractionId?: string;
  id: string;
  label: string;
  pendingCount: number;
  /** 0-based index of the active item in the pending batch, when applicable. */
  pendingIndex?: number;
  /** Compact queue items for jumping directly between pending approvals. */
  pendingItems?: TaskChatComposerPendingItem[];
  content: ReactNode;
  /** Hides the takeover without resolving it; the pending indicator can reopen it. */
  onDismiss: () => void;
  openRequests?: number;
  onSkip: () => Promise<void> | void;
  onShowPrevious?: () => void;
  onShowNext?: () => void;
  onSelectPending?: (id: string) => void;
  /** A chat question that stays open through another send on a phone. */
  fitQuestion?: boolean;
  /** Places Skip inside a structured question form's action row. */
  inlineSkip?: boolean;
  hideLabel?: boolean;
  /** Some decision surfaces already provide a non-accept path of their own. */
  hideSkip?: boolean;
}

export interface ChatModelRetryControl {
  runId: string;
  rejectedModel: string;
  enabled: boolean;
  pending: boolean;
  onDrawn: (runId: string) => void;
  onRetry: (choice: TaskRetryModelCorrection) => void;
}

interface TaskChatComposerProps {
  composerRef?: Ref<IssueChatComposerHandle>;
  modelRetryControl?: ChatModelRetryControl | null;
  onAdd?: (
    body: string,
    reopen?: boolean,
    reassignment?: CommentReassignment,
    attachmentIds?: string[],
    clientRequestId?: string,
    runSettings?: ComposerRunSettings,
    /** A native command the user started with a leading `/name`; only "swarm" exists. */
    nativeCommand?: "swarm",
    chatDelivery?: ChatSendDelivery,
  ) => Promise<IssueComment | void> | void;
  /** New tasks share the editor and controls, but retain their draft until creation succeeds. */
  creation?: {
    value: string;
    onChange: (value: string) => void;
    onSubmit: (body: string, mode: IssueWorkMode, settings: ComposerRunSettings | null) => Promise<void>;
    submitLabel: string;
    canSubmitWithoutBody?: boolean;
    header?: ReactNode;
    details?: ReactNode;
    contextBar?: ReactNode;
    submitDisabled?: boolean;
    /** Lock the editor, e.g. while a submitted create waits to resend. */
    readOnly?: boolean;
    privacy?: { private: boolean; inherited?: string; onChange: (value: boolean) => void };
    sandbox?: ComposerSandboxSize;
    onSelectFiles: (files: File[]) => void;
    images?: ComposerImageAttachment[];
    onRemoveImage?: (id: string) => void;
    runSettings: ComposerRunSettings | null;
    onRunSettingsChange: (settings: ComposerRunSettings | null) => void;
  };
  deliveryRun?: { id: string; canSteer: boolean; waitsForReply: boolean; hasBacklog: boolean; steersByDefault?: boolean;
    /** The agent's own default for a plain Send while it works (Queue or Interrupt); absent keeps Steer as today. */
    defaultMode?: Exclude<ChatSendMode, "steer">;
    /** The server would take a Steer into this reply now; absent falls back to canSteer. */
    offersSteer?: boolean;
    /** The server would apply a saved default the page holds back: a plain Send and a picked Steer post Steer explicitly. */
    postSteer?: boolean; };
  confirmedSubmissionIds?: ReadonlySet<string>;
  onRetainedSubmissionChange?: (requestId: string | null) => void;
  onRestoreReady?: () => void;
  resubmittedCommentIds?: ReadonlySet<string>;
  onStop?: () => Promise<void>;
  confirmedStoppedRunIds?: ReadonlySet<string>;
  stopPending?: boolean;
  stopScope?: "leaf" | "subtree";
  workMode: IssueWorkMode;
  onWorkModeChange?: (mode: IssueWorkMode) => Promise<void> | void;
  disabled?: boolean;
  disabledReason?: string | null;
  resendHeld?: boolean; // keep a waiting send, but send nothing by itself
  placeholder?: string;
  /** Preferred upload path: attaches the file to the task (mirrors legacy). */
  onAttachImage?: (file: File) => Promise<IssueAttachment | void>;
  onImageUpload?: (file: File) => Promise<string>;
  /** Mentionable entities for the editor's @-autocomplete. */
  mentions?: MentionOption[];
  currentIssueId?: string | null;
  enableReassign?: boolean;
  conversationMode?: boolean;
  reassignOptions?: InlineEntityOption[];
  agentMap?: ReadonlyMap<string, import("../AgentAvatar").AvatarAgent & { icon?: string | null }>;
  modelAgents?: ReadonlyMap<string, Agent>;
  companyId?: string | null;
  assigneeAdapterOverrides?: IssueAssigneeAdapterOverrides | null;
  userProfileMap?: ReadonlyMap<
    string,
    { label: string; image: string | null }
  > | null;
  currentAssigneeValue?: string;
  suggestedAssigneeValue?: string;
  onPendingAssigneeChange?: (value: string | null) => void;
  issueStatus?: string;
  /** Mobile document-flow host: 16px editor text so iOS doesn't zoom on focus. */
  mobile?: boolean;
  /** Storage key used to restore, persist, and clear this task's text draft. */
  draftKey?: string;
  /** When set, the main composer temporarily edits this queued message. */
  queuedEdit?: { commentId: string; body: string; stale?: boolean; revision?: string; conflict?: boolean } | null;
  onQueuedEditChange?: (body: string) => void;
  onSaveQueuedEdit?: (commentId: string, body: string) => Promise<void>;
  onCancelQueuedEdit?: (savedBody?: string) => void;
  pause?: TaskComposerPause | null;
  takeover?: TaskChatComposerTakeover | null;
  onWelcomeChoicesRevealed?: () => void;
  pendingTakeover?: {
    count: number;
    label?: string;
    onOpen: () => void;
  } | null;
  runnerGoalCapability?: RunnerGoalCapability | null;
  onRunnerGoalCommand?: (
    command: RunnerGoalComposerCommand,
  ) => Promise<void> | void;
  onRunnerGoalReassign?: (
    reassignment: CommentReassignment,
  ) => Promise<void> | void;
}

export { parsePlanCommand, parseRunnerGoalCommand } from "./composer-commands";
export type { ParsedRunnerGoalCommand, RunnerGoalComposerCommand } from "./composer-commands";

function identityInitials(label: string): string {
  const parts = label.trim().split(/\s+/).filter(Boolean);
  if (parts.length === 0) return "?";
  if (parts.length === 1) return parts[0]!.slice(0, 2).toUpperCase();
  return `${parts[0]![0]}${parts[parts.length - 1]![0]}`.toUpperCase();
}

function AssigneeIdentityAvatar({
  assigneeValue,
  label,
  agentMap,
  userProfileMap,
  placement,
}: {
  assigneeValue: string;
  label: string;
  agentMap: ReadonlyMap<string, import("../AgentAvatar").AvatarAgent & { icon?: string | null }> | undefined;
  userProfileMap:
    | ReadonlyMap<string, { label: string; image: string | null }>
    | null
    | undefined;
  placement: "trigger" | "option";
}) {
  if (assigneeValue.startsWith("agent:")) {
    const agentId = assigneeValue.slice("agent:".length);
    const icon = agentMap?.get(agentId)?.icon ?? "bot";
    return (
      <span
        className="shrink-0"
        data-assignee-identity={assigneeValue}
        data-assignee-trigger-icon={placement === "trigger" ? icon : undefined}
        data-assignee-option-icon={
          placement === "option" ? assigneeValue : undefined
        }
      >
        <AgentAvatar agent={agentMap?.get(agentId) ?? { id: agentId }} size={16} />
      </span>
    );
  }

  if (assigneeValue.startsWith("user:")) {
    const userId = assigneeValue.slice("user:".length);
    const profile = userProfileMap?.get(userId);
    const resolvedLabel = profile?.label ?? label;
    return (
      <Avatar
        size="xs"
        className="shrink-0"
        data-assignee-identity={assigneeValue}
        data-assignee-trigger-avatar={
          placement === "trigger" ? userId : undefined
        }
        data-assignee-option-avatar={
          placement === "option" ? assigneeValue : undefined
        }
      >
        {profile?.image ? <AvatarImage src={profile.image} alt="" /> : null}
        <AvatarFallback>{identityInitials(resolvedLabel)}</AvatarFallback>
      </Avatar>
    );
  }

  return null;
}

/** v7 per-mode placeholder copy; `{agent}` is the pending assignee's name. */
function modePlaceholder(mode: IssueWorkMode, agentName: string, mobile: boolean): string {
  if (mobile) {
    if (mode === "planning") return `Plan with ${agentName}…`;
    if (mode === "ask") return `Ask ${agentName}…`;
    return `Work with ${agentName}`;
  }
  switch (mode) {
    case "planning":
      return `Plan with ${agentName} — shapes the plan doc, no code changes…`;
    case "ask":
      return `Ask ${agentName} a question — read-only, nothing runs…`;
    default:
      return `Work with ${agentName}`;
  }
}

type ComposerAttachment = {
  id: string;
  attachmentId?: string;
  inline?: boolean;
  contentType?: string;
  name: string;
  size?: number;
  status: "uploading" | "attached" | "error";
  error?: string;
  /** Set once uploaded; the submit path appends `[name](contentPath)` lines. */
  contentPath?: string;
  /**
   * The picked file, kept after a failed upload so the chip can offer Retry.
   * Uploads are not deduped by the server, so they never resend on their own.
   */
  file?: File;
};

type QueuedEditBackup = {
  body: string;
  attachments: ComposerAttachment[];
  pendingMode: IssueWorkMode | null;
  pendingAssignee: string | null;
};

/** Local duplicate of IssueChatThread's module-private helper (same rule). */
function shouldImplicitlyReopenComment(
  issueStatus: string | undefined,
  assigneeValue: string,
) {
  const resumesToTodo =
    issueStatus === "done" ||
    issueStatus === "cancelled" ||
    issueStatus === "blocked";
  return resumesToTodo && assigneeValue.startsWith("agent:");
}

function parseAssigneeValue(value: string): CommentReassignment | undefined {
  if (!value) return { assigneeAgentId: null, assigneeUserId: null };
  if (value.startsWith("agent:")) {
    const id = value.slice("agent:".length);
    return id ? { assigneeAgentId: id, assigneeUserId: null } : undefined;
  }
  if (value.startsWith("user:")) {
    const id = value.slice("user:".length);
    return id ? { assigneeAgentId: null, assigneeUserId: id } : undefined;
  }
  return undefined;
}

function escapeMarkdownLabel(name: string): string {
  return name.replace(/[[\]]/g, "\\$&");
}

/**
 * A one-line message is trimmed. A message of several lines keeps each line's
 * own whitespace (a pasted indented block); only wholly blank leading and
 * trailing lines go.
 */
function trimMessage(body: string): string {
  const lines = body.replace(/^(?:[ \t]*\n)+/, "").replace(/(?:\n[ \t]*)+$/, "");
  return lines.includes("\n") ? lines : lines.trim();
}

// The editor needs every character. The controls only need transitions
// affecting Send, Stop, delivery choices, the paused chat and swarm hint.
function draftKind(value: string) {
  const trimmed = value.trim();
  if (!trimmed) return "empty";
  if (trimmed === "/new") return "reset";
  const swarm = parseSwarmCommand(value);
  return swarm ? (swarm.request ? "swarm" : "swarm-command") : "text";
}

function createReplyDraft(initial: string) {
  const listeners = new Set<() => void>();
  let text = initial;
  let kind = draftKind(initial);
  return {
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => { listeners.delete(listener); };
    },
    read: () => text,
    controls: () => kind,
    write(value: string) {
      if (text === value) return;
      text = value;
      kind = draftKind(value);
      for (const notify of listeners) notify();
    },
  };
}

// Keep the same editor mounted. Stop needs synchronous setValue and caret restore.
function ComposerEditor({ draft, value, companyId, assigneeAgentId, prewarmEnabled, ...props }: Omit<MarkdownEditorProps, "value"> & {
  draft: ReturnType<typeof createReplyDraft>;
  companyId?: string | null;
  assigneeAgentId: string | null;
  prewarmEnabled: boolean;
  value?: string;
  ref: Ref<MarkdownEditorRef>;
}) {
  const reply = useSyncExternalStore(draft.subscribe, draft.read, draft.read);
  const body = value ?? reply;
  const mentionedSkillKeys = useMentionedSkillKeys([body], companyId);
  useAgentPrewarm({
    agentId: assigneeAgentId,
    companyId,
    issueId: props.currentIssueId ?? null,
    mentionedSkillKeys,
    source: "composer",
    enabled: prewarmEnabled,
    onlyOnMentionedSkills: true,
  });
  return <MarkdownEditor {...props} value={body} />;
}

export function TaskChatComposer({
  composerRef,
  onAdd,
  modelRetryControl,
  creation,
  confirmedSubmissionIds,
  onRetainedSubmissionChange,
  onRestoreReady,
  resubmittedCommentIds,
  onStop,
  deliveryRun,
  confirmedStoppedRunIds,
  stopPending = false,
  workMode,
  onWorkModeChange,
  disabled = false,
  disabledReason,
  resendHeld = false,
  placeholder,
  onAttachImage,
  onImageUpload,
  currentIssueId,
  mentions,
  enableReassign = false,
  conversationMode = false,
  reassignOptions,
  agentMap,
  modelAgents,
  companyId,
  assigneeAdapterOverrides,
  userProfileMap,
  currentAssigneeValue = "",
  suggestedAssigneeValue,
  onPendingAssigneeChange,
  issueStatus,
  mobile = false,
  draftKey: sharedDraftKey,
  queuedEdit = null,
  onQueuedEditChange,
  onSaveQueuedEdit,
  onCancelQueuedEdit,
  pause = null,
  takeover = null,
  onWelcomeChoicesRevealed,
  pendingTakeover = null,
  runnerGoalCapability = null,
  onRunnerGoalCommand,
  onRunnerGoalReassign,
}: TaskChatComposerProps) {
  const streamlined = useStreamlinedTaskChatPresentation();
  const submitKey = useComposerSubmitKey();
  const stopControl = useComposerStop(onStop, stopPending, confirmedStoppedRunIds);
  // A different tab may own the task's pending send. Stay with this tab's
  // recovery draft through reload and send, without adopting the other request.
  const [recovery, setRecovery] = useState<{ source: string; key: string } | null>(null);
  const draftKey = useMemo(() => {
    if (!sharedDraftKey) return sharedDraftKey;
    if (recovery?.source === sharedDraftKey) return recovery.key;
    return loadDraftRecoveryKey(sharedDraftKey) ?? sharedDraftKey;
  }, [sharedDraftKey, recovery]);
  const [draft] = useState(() => createReplyDraft(draftKey ? loadDraft(draftKey) : ""));
  const replyKind = useSyncExternalStore(draft.subscribe, draft.controls, draft.controls);
  const kind = creation ? draftKind(creation.value) : replyKind;
  const hasText = kind !== "empty";
  const [submitting, setSubmitting] = useState(false);
  const [uncertainSubmission, setUncertainSubmission] =
    useState<ComposerDraftSubmission | null>(() =>
      draftKey ? loadDraftSubmission(draftKey) : null,
    );
  const mountedTaskKey = useRef(draftKey);
  const unsavedConfirmedDraft = useRef<{ draftKey: typeof draftKey; attemptId: string } | null>(null);
  useEffect(() => {
    mountedTaskKey.current = draftKey;
    if (unsavedConfirmedDraft.current?.draftKey !== draftKey) unsavedConfirmedDraft.current = null;
    if (!unsavedConfirmedDraft.current) setUncertainSubmission(draftKey ? loadDraftSubmission(draftKey) : null);
    return () => {
      mountedTaskKey.current = undefined;
    };
  }, [draftKey]);
  const [takeoverBusy, setTakeoverBusy] = useState(false);
  const [takeoverError, setTakeoverError] = useState<string | null>(null);
  const [takeoverHeaderClaimed, setTakeoverHeaderClaimed] = useState(false);
  const takeoverBodyId = useId();
  const [takeoverCollapsed, setTakeoverCollapsed] = useState(false);
  const [takeoverHeaderSlot, setTakeoverHeaderSlot] =
    useState<HTMLElement | null>(null);
  const [takeoverControlsSlot, setTakeoverControlsSlot] =
    useState<HTMLElement | null>(null);
  const [questionFooterSlot, setQuestionFooterSlot] = useState<HTMLDivElement | null>(null);
  const [pendingModeOverride, setPendingMode] = useState<IssueWorkMode | null>(null);
  const modeChoiceGeneration = useRef(0);
  const sentModeChoice = useRef<{ attemptId: string; generation: number } | null>(null);
  const pendingMode = creation ? workMode : pendingModeOverride ?? workMode;
  const [pendingAssignee, setPendingAssignee] = useState<string | null>(null);
  const coordinator = useCoordinatorPresentation();
  const [localRunSettings, setLocalRunSettings] = useState<ComposerRunSettings | null>(null);
  const localRunSettingsRef = useRef(localRunSettings);
  const runSettings = creation ? creation.runSettings : localRunSettings;
  const [actionError, setActionError] = useState<string | null>(null);
  const [interruptNoticeDraftKey, setInterruptNoticeDraftKey] = useState<string | undefined | null>(null);
  const showInterruptNotice = interruptNoticeDraftKey === draftKey;
  const attachmentDescriptionId = useId();
  const [attachments, setAttachmentState] = useState<ComposerAttachment[]>(
    () =>
      draftKey
        ? loadDraftAttachments(draftKey).map((item) => ({
            ...item,
            id: `receipt:${item.attachmentId}`,
            status: "attached",
          }))
        : [],
  );
  const attachmentsRef = useRef(attachments);
  // Keep upload receipts durable while the optimistic message owns the preview.
  // A rejected or uncertain send returns these same attachments to the draft.
  const [sendingAttachmentIds, setSendingAttachmentIds] = useState<ReadonlySet<string> | null>(null);
  type HeldSend = {
    draftKey: typeof draftKey;
    owner: string | undefined;
    body: string;
    attachments: ComposerAttachment[];
    sendingIds: ReadonlySet<string> | null;
    runSettings: ComposerRunSettings | null;
  };
  const heldSendRef = useRef<HeldSend | null>(null);
  const [heldSend, setHeldSend] = useState<HeldSend | null>(null);
  const changeLocalRunSettings = useCallback((next: ComposerRunSettings | null) => {
    const current = localRunSettingsRef.current;
    if (current === next || (current && next && current.model === next.model &&
        current.effort === next.effort && current.fast === next.fast)) return;
    heldSendRef.current = null;
    localRunSettingsRef.current = next;
    setLocalRunSettings(next);
  }, []);
  const setRunSettings = creation ? creation.onRunSettingsChange : changeLocalRunSettings;
  useEffect(() => changeLocalRunSettings(null), [draftKey, currentAssigneeValue, changeLocalRunSettings]);
  function stopResponse() {
    // Stop cancels a pending Enter, not the draft it was meant to send.
    heldSendRef.current = null;
    return stopControl.stop();
  }
  function setAttachments(
    update:
      | ComposerAttachment[]
      | ((previous: ComposerAttachment[]) => ComposerAttachment[]),
  ) {
    const next =
      typeof update === "function" ? update(attachmentsRef.current) : update;
    const held = heldSendRef.current;
    if (held) {
      // Completing the previous send only removes its own files. Any change
      // to the next draft's files, including a new upload, needs another Enter.
      const draft = next.filter(item => !held.sendingIds?.has(item.id));
      if (draft.length !== held.attachments.length || draft.some((item, i) => item !== held.attachments[i])) {
        heldSendRef.current = null;
      }
    }
    attachmentsRef.current = next;
    setAttachmentState(next);
    if (modeChangeSendRef.current && !queuedEditRef.current) saveNextContent(modeChangeSendRef.current, { files: next });
    const pending = pendingDraftRef.current;
    if (pending && pending.draftKey === draftKey) {
      saveDraftAttachments(pending.draftKey, next
        .filter(item => item.status === "attached" && item.attachmentId)
        .map(item => ({ ...item, inline: item.inline === true })), pending.attemptId);
    }
  }
  const submittingRef = useRef(submitting);
  submittingRef.current = submitting;
  const pendingAssigneeRef = useRef(pendingAssignee);
  pendingAssigneeRef.current = pendingAssignee;
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const inputRef = useRef<HTMLDivElement | null>(null);
  const editorRef = useRef<MarkdownEditorRef>(null);
  const bodyRef = useRef(creation?.value ?? draft.read());
  if (creation) bodyRef.current = creation.value;
  // Whether the stored draft can hold text of this box. An empty box without any stores nothing: it would only
  // take away what another tab has stored. An edit has a store of its own.
  const hasStoredText = useRef(Boolean(draft.read().trim()));
  function setBody(value: string) {
    if (value.trim() && !queuedEditRef.current) hasStoredText.current = true;
    bodyRef.current = value;
    draft.write(value);
  }
  // Only the account that made a request may replay it.
  const draftOwner = useDraftOwner();
  const isCurrentAccount = useCurrentAccountGuard();
  // Fork: the draft on screen, null once this composer is gone, and the uploads the person took back.
  const shownDraftKeyRef = useRef<typeof draftKey | null>(draftKey);
  useLayoutEffect(() => {
    shownDraftKeyRef.current = draftKey;
    return () => { shownDraftKeyRef.current = null; };
  }, [draftKey]);
  const removedUploadIdsRef = useRef(new Set<string>());
  /** True when the draft an upload was started for is no longer on screen: its file is saved with that draft instead. */
  function keepWithItsDraft(uploadDraftKey: typeof draftKey, id: string, file: File, attachment: { id: string; contentPath: string; originalFilename?: string | null; contentType?: string | null }) {
    if (!uploadDraftKey || shownDraftKeyRef.current === uploadDraftKey) return false;
    if (removedUploadIdsRef.current.has(id) || !isCurrentAccount()) return true;
    const pending = pendingDraftRef.current;
    addFinishedDraftUpload(uploadDraftKey, { attachmentId: attachment.id,
      name: attachment.originalFilename ?? file.name, size: file.size, inline: false, contentType: attachment.contentType ?? file.type, contentPath: attachment.contentPath },
      pending?.draftKey === uploadDraftKey ? pending.attemptId : undefined);
    return true;
  }
  useEffect(() => draftKey ? onFinishedDraftUpload(draftKey, item => setAttachments(previous =>
    previous.some(entry => entry.attachmentId === item.attachmentId) ? previous : [...previous, { ...item, id: `receipt:${item.attachmentId}`, status: "attached" }])) : undefined,
  // setAttachments reads refs only.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  [draftKey]);
  useEffect(() => {
    if (!heldSend) return;
    setHeldSend(null);
    if (heldSendRef.current !== heldSend) return;
    heldSendRef.current = null;
    if (heldSend.draftKey === draftKey && heldSend.owner === draftOwner && !queuedEdit &&
        !submittingRef.current && bodyRef.current === heldSend.body &&
        localRunSettingsRef.current === heldSend.runSettings) void submit();
  }, [heldSend]);
  const pendingDraftRef = useRef<{
    draftKey: string;
    attemptId: string;
    submittedBody: string;
    submittedAttachmentIds: string[];
    request: ComposerSendRequest;
    requestOwner?: string;
  } | null>(null);
  /** The message of this box whose change of mode is under way. Until it is stored as sent, the next text goes beside it, not into the draft. */
  const modeChangeSendRef = useRef<ModeChangeSend | null>(null);
  function storeText(value: string) {
    if (isModeChangeSendHeld(modeChangeSendRef.current)) saveNextContent(modeChangeSendRef.current, { text: value });
    else if (draftKey && (value.trim() || hasStoredText.current)) {
      saveDraft(draftKey, value);
      hasStoredText.current = Boolean(value.trim());
    }
  }
  const markRequestUnbound = useRequestOwnerBinding({
    draftKey, owner: draftOwner, uncertainSubmission, setUncertainSubmission, pendingDraftRef,
  });
  function changeBody(value: string) {
    if (heldSendRef.current && value !== heldSendRef.current.body) heldSendRef.current = null;
    bodyRef.current = value;
    if (creation) {
      creation.onChange(value);
      return;
    }
    setBody(value);
    if (queuedEdit) {
      if (savingQueuedEditIdRef.current !== queuedEdit.commentId) onQueuedEditChange?.(value);
      return;
    }
    if (modeChangeSendRef.current) saveNextContent(modeChangeSendRef.current, { text: value });
    storeBelowPending(value);
  }
  function storeBelowPending(value: string) {
    const pending = pendingDraftRef.current;
    if (!pending && !submittingRef.current && !uncertainSubmission && value.trim() &&
        draftKey?.startsWith("paperclip:issue-comment-draft:") &&
        !draftOwnerChangedSinceRead(draftKey) && loadDraftSubmission(draftKey)) {
      const files = attachmentsRef.current.map(item => ({ ...item, inline: item.inline === true }));
      const saved = preserveDraftInTab(draftKey, value, files);
      if (saved.persisted) setRecovery({ source: draftKey, key: saved.key });
      return;
    }
    if (!pending || pending.draftKey !== draftKey ||
        loadDraftSubmission(pending.draftKey)?.attemptId !== pending.attemptId) return;
    // Keep text typed during delivery durable too. Navigation may happen before
    // either the request promise or the matching live server receipt arrives.
    saveDraft(pending.draftKey,
      value ? `${pending.submittedBody}\n\n${value}` : pending.submittedBody,
      pending.attemptId);
    saveDraftSubmission(pending.draftKey, {
      attemptId: pending.attemptId, reviewed: false,
      nextDraftOffset: pending.submittedBody.length + (value ? 2 : 0),
      submittedAttachmentIds: pending.submittedAttachmentIds,
      request: pending.request,
      requestOwner: pending.requestOwner,
    });
  }
  useImperativeHandle(composerRef, () => ({
    focus: () => editorRef.current?.focus(),
    restoreStoppedMessages: (comments, orderedIds) => {
      if (!draftKey || creation || queuedEdit || submittingRef.current || uncertainSubmission) return [];
      const pending = comments.filter(comment => !resubmittedCommentIds?.has(comment.id));
      if (!pending.length) return [];
      const restored = restoreStoppedCommentDrafts(draftKey, bodyRef.current, pending, orderedIds);
      if (!restored) return [];
      bodyRef.current = restored.body;
      // Into the editor now: a keystroke before React renders must edit this text, not replace it.
      // Where the returns went tells the editor which text the caret stays with.
      editorRef.current?.setValue?.(restored.body, restored.insertedAt);
      setBody(restored.body);
      requestAnimationFrame(() => editorRef.current?.focus());
      return restored.commentIds;
    },
    restoreDraft: (submittedBody: string) => {
      if (!submittedBody) return;
      const next = bodyRef.current.includes(submittedBody) ? bodyRef.current : bodyRef.current ? `${bodyRef.current}\n\n${submittedBody}` : submittedBody;
      changeBody(next);
      // Written at once (not after the debounce), and kept past the tab, before the caller deletes the message.
      if (draftKey) { storeText(next); saveRestoredDraft(draftKey, next); }
      requestAnimationFrame(() => editorRef.current?.focus());
      return !draftKey || isModeChangeSendHeld(modeChangeSendRef.current) || loadDraft(draftKey).includes(submittedBody);
    },
  }));
  // A cancellation can return while the original POST is still settling.
  // Its page owner keeps the text visible and retries custody when this box
  // becomes available; never acknowledge it while a submission owns the draft.
  useLayoutEffect(() => {
    if (draftKey && !creation && !queuedEdit && !submitting && !uncertainSubmission) onRestoreReady?.();
  }, [draftKey, creation, queuedEdit, submitting, uncertainSubmission, onRestoreReady]);
  useLayoutEffect(() => {
    if (!draftKey || creation || queuedEdit || submitting || uncertainSubmission || !resubmittedCommentIds?.size) return;
    const next = retireResubmittedDrafts(draftKey, bodyRef.current, resubmittedCommentIds);
    if (next === null) return;
    bodyRef.current = next;
    editorRef.current?.setValue?.(next);
    setBody(next);
  }, [draftKey, creation, queuedEdit, submitting, uncertainSubmission, resubmittedCommentIds]);
  const draftTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const queuedEditRef = useRef(queuedEdit);
  queuedEditRef.current = queuedEdit;
  const queuedEditBackupRef = useRef<QueuedEditBackup | null>(null);
  const previousQueuedEditIdRef = useRef<string | null>(null);
  // While this edit is being saved, and until it closes, the box holds the next message and not the edit.
  const savingQueuedEditIdRef = useRef<string | null>(null);
  // On a phone the edit and the row are two places in the page, each with an editor of its own. Whoever is in
  // the box when an edit is saved keeps the editor they type in, until they leave it.
  const [keepsEditor, setKeepsEditor] = useState(false);

  useEffect(() => {
    // Sent with the button: see onBlur of the input.
    if (keepsEditor && !queuedEdit && !hasText && !inputRef.current?.contains(document.activeElement)) setKeepsEditor(false);
  }, [keepsEditor, queuedEdit, hasText]);

  useLayoutEffect(() => {
    setTakeoverBusy(false);
    setTakeoverError(null);
    setTakeoverCollapsed(false);
  }, [takeover?.id]);
  useEffect(() => setTakeoverCollapsed(false), [takeover?.openRequests]);

  // Restore the warning before the new revision can be saved, including
  // when an earlier composer received the rejection. Typing doesn't reset it.
  const conflictRevision = queuedEdit?.conflict && !queuedEdit.stale ? queuedEdit.revision : undefined;
  useLayoutEffect(() => {
    setActionError(conflictRevision !== undefined ? errorCopy("queued_comment_revision_conflict").body : null);
  }, [queuedEdit?.commentId, conflictRevision]);

  useEffect(() => {
    const previousId = previousQueuedEditIdRef.current;
    const nextEdit = queuedEdit;
    const nextId = nextEdit?.commentId ?? null;

    if (nextEdit && previousId !== nextId) {
      if (!queuedEditBackupRef.current) {
        queuedEditBackupRef.current = {
          body: bodyRef.current,
          attachments: attachmentsRef.current,
          pendingMode: pendingModeOverride,
          pendingAssignee: pendingAssigneeRef.current,
        };
        storeText(bodyRef.current);
      } else if (previousId && savingQueuedEditIdRef.current === previousId) {
        // Another edit is opened during the save: what was typed since waits with the draft.
        queuedEditBackupRef.current.body = textAbove(queuedEditBackupRef.current.body, bodyRef.current);
        storeText(queuedEditBackupRef.current.body);
        savingQueuedEditIdRef.current = null;
      }
      if (draftTimer.current) {
        clearTimeout(draftTimer.current);
        draftTimer.current = null;
      }
      bodyRef.current = nextEdit.body;
      setBody(nextEdit.body);
      setAttachments([]);
      requestAnimationFrame(() => editorRef.current?.focus());
    } else if (!nextId && previousId) {
      const backup = queuedEditBackupRef.current;
      if (backup) {
        // Cancel gives up the text in the box with the edit. A save emptied the box when it began: what is
        // in it now was typed since, and stays, below the draft from before the edit.
        const typed = savingQueuedEditIdRef.current === previousId ? bodyRef.current : "";
        const nextBody = textAbove(backup.body, typed);
        if (typed.trim()) editorRef.current?.setValue?.(nextBody, 0);
        bodyRef.current = nextBody;
        setBody(nextBody);
        setAttachments(backup.attachments);
        setPendingMode(backup.pendingMode);
        setPendingAssignee(backup.pendingAssignee);
        storeText(nextBody);
      }
      queuedEditBackupRef.current = null;
      savingQueuedEditIdRef.current = null;
      requestAnimationFrame(() => editorRef.current?.focus());
    }

    previousQueuedEditIdRef.current = nextId;
  }, [draftKey, pendingModeOverride, queuedEdit]);

  useEffect(() => {
    // A receipt can settle in the layout effect on mount. If its write failed,
    // the fenced storage copy still contains sent text; the editor has only the suffix.
    // Load only on entry. Closing an edit already restored the live draft;
    // reading it back here would lose new text if storage refused the write.
    if (!draftKey || queuedEditRef.current || unsavedConfirmedDraft.current?.draftKey === draftKey) return;
    setBody(loadDraft(draftKey));
  }, [draftKey]);

  useEffect(() => {
    if (!draftKey) return;
    setAttachments(
      loadDraftAttachments(draftKey).map((item) => ({
        ...item,
        id: `receipt:${item.attachmentId}`,
        status: "attached",
      })),
    );
  }, [draftKey]);

  useEffect(() => {
    if (
      !draftKey ||
      queuedEdit ||
      submitting ||
      uncertainSubmission ||
      attachments !== attachmentsRef.current
    )
      return;
    saveDraftAttachments(
      draftKey,
      attachments
        .filter((item) => item.status === "attached" && item.attachmentId)
        .map((item) => ({
          attachmentId: item.attachmentId,
          name: item.name,
          size: item.size,
          inline: item.inline === true,
          contentType: item.contentType,
          contentPath: item.contentPath,
        })),
    );
  }, [attachments, draftKey, queuedEdit, submitting]);

  useEffect(() => {
    if (!draftKey || queuedEdit || submitting) {
      if (draftTimer.current) {
        clearTimeout(draftTimer.current);
        draftTimer.current = null;
      }
      return;
    }
    const scheduleSave = () => {
      if (draftTimer.current) clearTimeout(draftTimer.current);
      draftTimer.current = setTimeout(() => {
        storeText(bodyRef.current);
      }, DRAFT_DEBOUNCE_MS);
    };
    scheduleSave();
    return draft.subscribe(scheduleSave);
  }, [draft, creation?.value, draftKey, queuedEdit, submitting]);

  // Leaving during the save of an edit: the edit is stored on its own, what was typed since goes with the draft.
  const keepTypedDuringSave = (key: string) => {
    if (savingQueuedEditIdRef.current && bodyRef.current.trim()) {
      saveDraft(key, textAbove(queuedEditBackupRef.current?.body ?? "", bodyRef.current));
      hasStoredText.current = true;
    }
  };
  useEffect(() => {
    return () => {
      if (draftTimer.current) clearTimeout(draftTimer.current);
      if (draftKey) keepTypedDuringSave(draftKey);
      if (draftKey && !queuedEditRef.current && !submittingRef.current)
        storeText(bodyRef.current);
      if (modeChangeSendRef.current) leaveModeChangeSend(modeChangeSendRef.current);
      modeChangeSendRef.current = null;
      hasStoredText.current = false;
    };
  }, [draftKey]);

  useEffect(() => {
    // Another account now owns this browser's data (switched here or in another
    // tab): the pending save of the previous account's text is dropped, and
    // the editor shows what the new owner's read returns.
    if (!draftKey || queuedEdit || draftOwner === undefined || !draftOwnerChangedSinceRead(draftKey)) return;
    if (draftTimer.current) {
      clearTimeout(draftTimer.current);
      draftTimer.current = null;
    }
    bodyRef.current = loadDraft(draftKey);
    setBody(bodyRef.current);
  }, [draftKey, draftOwner, queuedEdit]);

  useEffect(() => {
    if (!draftKey) return;
    const flushDraft = () => {
      keepTypedDuringSave(draftKey);
      if (!queuedEditRef.current && !submittingRef.current)
        storeText(bodyRef.current);
    };
    window.addEventListener("beforeunload", flushDraft);
    window.addEventListener("pagehide", flushDraft);
    return () => {
      window.removeEventListener("beforeunload", flushDraft);
      window.removeEventListener("pagehide", flushDraft);
    };
  }, [draftKey]);

  const unsentModeChange = useUnsentModeChange(creation ? undefined : draftKey, ({ text, files }) => {
    const own = queuedEditBackupRef.current?.attachments ?? attachmentsRef.current;
    return newMessageBody().trim().startsWith(text.trim()) && files.every(file => own.some(item => item.attachmentId === file.attachmentId));
  });
  useEffect(() => {
    // Its mode could not be changed, or its page was gone before: the message is text again.
    if (!draftKey || queuedEdit || submittingRef.current || uncertainSubmission || !isModeChangeSendHeld(unsentModeChange)) return;
    const othersSend = loadDraftSubmission(draftKey);
    if (othersSend) {
      // Another tab is sending from this draft. Wait for that first, with the draft in the box.
      unsentModeChange.nextInBox = false;
      modeChangeSendRef.current = null;
      setBody(loadDraft(draftKey));
      setUncertainSubmission(othersSend);
      return;
    }
    const { text, files } = takeBack(unsentModeChange, bodyRef.current);
    editorRef.current?.setValue?.(text, 0);
    setBody(text);
    setAttachments(current => [
      ...files.filter(file => !current.some(item => item.attachmentId === file.attachmentId))
        .map(file => ({ ...file, id: `receipt:${file.attachmentId}`, status: "attached" as const })),
      ...current,
    ]);
    setPendingMode(current => current ?? unsentModeChange.mode ?? null);
    if (unsentModeChange.error && classifySendFailure(unsentModeChange.error) === "rejected")
      setActionError(describeError(unsentModeChange.error, { action: "send this message" }).body);
  }, [unsentModeChange, draftKey, queuedEdit, submitting, uncertainSubmission]);

  const canAcceptFiles =
    !pause &&
    !queuedEdit &&
    !uncertainSubmission &&
    Boolean(creation || onAttachImage || onImageUpload);
  const showAssignee = Boolean(
    enableReassign && reassignOptions && reassignOptions.length > 0,
  );
  const assigneeValue = creation || conversationMode ? currentAssigneeValue : pendingAssignee ?? suggestedAssigneeValue ?? currentAssigneeValue;
  const conversationAgent = modelAgents?.get(assigneeValue.slice(6));
  const planNote = pendingMode === "planning" && !queuedEdit ? planModeNote(conversationAgent, conversationMode) : null;
  // A Pi chat's owner can always correct a refused level in the chat, in either workspace.
  const showConversationModel = conversationMode && (coordinator || composerCatalogProvider(conversationAgent) === "pi_rpc")
    && supportsComposerModel(conversationAgent);
  const swarmSetting = useAntigravitySwarmSetting();
  // A light hint that the message will start a swarm (the server decides on send).
  // A bare /swarm is refused on send, so it gets no hint.
  const showSwarmHint = !creation && !queuedEdit && !conversationMode && assigneeValue.startsWith("agent:") &&
    antigravitySwarmAvailable(modelAgents?.get(assigneeValue.slice(6)), swarmSetting, pendingMode) &&
    kind === "swarm";
  const assigneeAgentId = assigneeValue.startsWith("agent:")
    ? assigneeValue.slice("agent:".length)
    : null;
  const assigneeAgentName = assigneeAgentId
    ? (agentMap?.get(assigneeAgentId)?.name ?? modelAgents?.get(assigneeAgentId)?.name)
    : undefined;
  const assigneeLabel =
    reassignOptions?.find((o) => o.id === assigneeValue)?.label
    ?? assigneeAgentName
    ?? "Unassigned";
  const assigneeName =
    assigneeLabel === "Unassigned" ? "the agent" : assigneeLabel;
  const phoneRow = mobile && !creation && !queuedEdit && !keepsEditor;
  const effectivePlaceholder = queuedEdit
    ? "Edit queued message…"
    : (placeholder ?? (phoneRow && pendingMode === "standard" ? "Message…" : modePlaceholder(pendingMode, assigneeName, mobile)));
  const goalUnavailable = runnerGoalCapability?.availability !== "available";
  const hasRunnerGoalCapability = runnerGoalCapability !== null;
  const runnerGoalVerified = runnerGoalCapability?.verified;
  const runnerGoalReason = runnerGoalCapability?.reason;
  const hasCreation = Boolean(creation);
  const hasWorkModeChange = Boolean(onWorkModeChange);
  const hasQueuedEdit = Boolean(queuedEdit);
  const editorActionCommands = useMemo<ActionCommandOption[]>(() => {
    if (conversationMode) {
      return [{
        id: "action:new",
        kind: "action",
        command: "new",
        name: "New session",
        description: "Start fresh context here, preserving conversation history.",
        aliases: ["new"],
        disabled,
      }];
    }
    const planCommandOption: ActionCommandOption = {
      id: "action:plan",
      kind: "action",
      command: "plan",
      name: "Plan",
      description: "Plan before acting. Nothing changes until you accept the plan.",
      aliases: ["plan", "planning"],
    };
    if (hasCreation) {
      return hasWorkModeChange ? [planCommandOption] : [];
    }
    const goalCommandOption: ActionCommandOption = {
      id: "action:goal",
      kind: "action",
      command: "goal",
      name: "Goal",
      description:
        !hasRunnerGoalCapability || runnerGoalVerified === false
          ? "Support will be verified when the session starts."
          : "Pursue work across turns.",
      aliases: ["goal", "pursue", "continue"],
      disabled: goalUnavailable && hasRunnerGoalCapability,
      disabledReason:
        runnerGoalReason ??
        "Session goals are unsupported by this agent.",
    };
    // A queued edit keeps its exact text, so /plan cannot select Plan mode there.
    return hasWorkModeChange && !hasQueuedEdit
      ? [planCommandOption, goalCommandOption]
      : [goalCommandOption];
  }, [
    conversationMode,
    disabled,
    goalUnavailable,
    hasCreation,
    hasQueuedEdit,
    hasRunnerGoalCapability,
    hasWorkModeChange,
    runnerGoalReason,
    runnerGoalVerified,
  ]);

  function updatePendingAssignee(value: string | null) {
    setPendingAssignee(value);
    onPendingAssigneeChange?.(value);
  }

  function changeMode(mode: IssueWorkMode) {
    modeChoiceGeneration.current += 1;
    setPendingMode(mode);
    if (creation) void onWorkModeChange?.(mode);
  }

  function settleSentMode(attemptId: string) {
    const choice = sentModeChoice.current;
    if (choice?.attemptId !== attemptId) return;
    if (modeChoiceGeneration.current === choice.generation) setPendingMode(null);
    sentModeChoice.current = null;
  }

  async function uploadImage(file: File): Promise<string> {
    const uploadDraftKey = draftKey;
    const id = createUuid();
    setAttachments((prev) => [
      ...prev,
      {
        id,
        name: file.name,
        size: file.size,
        contentType: file.type,
        file,
        status: "uploading",
      },
    ]);
    try {
      const attachment = onAttachImage ? await onAttachImage(file) : undefined;
      const url = onAttachImage
        ? attachment?.contentPath
        : await onImageUpload?.(file);
      if (!url) throw new Error("Upload did not return a file URL");
      if (attachment && keepWithItsDraft(uploadDraftKey, id, file, { ...attachment, contentPath: url })) return url;
      if (!attachmentsRef.current.some((item) => item.id === id))
        throw new Error("Attachment was removed");
      setAttachments((prev) =>
        prev.map((item) =>
          item.id === id
            ? {
                ...item,
                attachmentId: attachment?.id,
                contentPath: url,
                status: "attached",
              }
            : item,
        ),
      );
      return url;
    } catch (err) {
      setAttachments((prev) =>
        prev.map((item) =>
          item.id === id
            ? {
                ...item,
                status: "error",
                error: describeError(err, { action: "upload the file" }).body,
                file,
              }
            : item,
        ),
      );
      throw err;
    }
  }

  /** Non-image files: attach to the task and track in the chip row. */
  async function attachNonImageFile(file: File) {
    const uploadDraftKey = draftKey;
    const id = `${file.name}:${file.size}:${file.lastModified}:${Math.random().toString(36).slice(2)}`;
    setAttachments((prev) => [
      ...prev,
      { id, name: file.name, size: file.size, contentType: file.type, status: "uploading" },
    ]);
    try {
      if (!onAttachImage) {
        setAttachments((prev) =>
          prev.map((item) =>
            item.id === id
              ? {
                  ...item,
                  status: "error",
                  error: "This file type cannot be attached here",
                }
              : item,
          ),
        );
        return;
      }
      const attachment = await onAttachImage(file);
      if (!attachment?.contentPath)
        throw new Error("Upload did not return a file URL");
      if (keepWithItsDraft(uploadDraftKey, id, file, { ...attachment, contentPath: attachment.contentPath })) return;
      const name = attachment?.originalFilename ?? file.name;
      setAttachments((prev) =>
        prev.map((item) =>
          item.id === id
            ? {
                ...item,
                name,
                attachmentId: attachment?.id,
                status: "attached",
                contentPath: attachment?.contentPath,
              }
            : item,
        ),
      );
    } catch (err) {
      setAttachments((prev) =>
        prev.map((item) =>
          item.id === id
            ? {
                ...item,
                status: "error",
                error: describeError(err, { action: "upload the file" }).body,
                file,
              }
            : item,
        ),
      );
    }
  }

  function removeUpload(id: string) {
    removedUploadIdsRef.current.add(id);
    setAttachments(current => current.filter(item => item.id !== id));
  }

  /** Retry a failed upload from its kept file; only ever on an explicit click. */
  function retryUpload(attachment: ComposerAttachment) {
    const file = attachment.file;
    if (!file) return;
    removeUpload(attachment.id);
    void attachPickedFile(file);
  }

  async function attachPickedFile(file: File) {
    if (!file.type.startsWith("image/")) {
      await attachNonImageFile(file);
      return;
    }
    await uploadImage(file).catch(() => undefined);
  }

  function handleFileInputChange(evt: ChangeEvent<HTMLInputElement>) {
    const files = evt.target.files;
    if (files && files.length > 0) {
      if (creation) {
        creation.onSelectFiles(Array.from(files));
        evt.target.value = "";
        return;
      }
      // All begin now: one that began after the person went to another task would be uploaded there.
      for (const file of Array.from(files)) void attachPickedFile(file);
    }
    evt.target.value = "";
  }

  function prepareGoal() {
    const current = bodyRef.current.trim();
    changeBody(/^\/goal(?:\s|$)/.test(current) ? current : `/goal ${current}`);
    setActionError(null);
    requestAnimationFrame(() => editorRef.current?.focus());
  }

  function handlePasteCapture(evt: ReactClipboardEvent<HTMLDivElement>) {
    if (!canAcceptFiles || disabled || creation?.readOnly) return;
    const files = Array.from(evt.clipboardData?.files ?? []);
    if (files.length === 0) return;
    evt.preventDefault();
    evt.stopPropagation();
    if (creation) {
      creation.onSelectFiles(files);
      return;
    }
    for (const file of files) void attachPickedFile(file);
  }

  function isImage(item: ComposerAttachment) {
    return isImageAttachment({ name: item.name, url: item.contentPath ?? "", contentType: item.contentType });
  }

  const attachedRefs = attachments.filter(
    (item) => item.status === "attached" && item.contentPath && !item.inline,
  );
  const draftAttachments = attachments.filter(item => !sendingAttachmentIds?.has(item.id));
  const imageAttachments = draftAttachments.filter(item => isImage(item) && !item.inline);
  const visibleAttachments = draftAttachments.filter(
    (item) => (!item.inline || item.status !== "attached") && !isImage(item),
  );
  // Sending mid-upload would silently drop the pending file from the comment;
  // sending past a failed chip would discard the file the user selected and
  // clear its error state, so both hold submission until resolved or removed.
  const canShowStop =
    !queuedEdit &&
    Boolean(onStop || stopControl.stopping);
  const hasDraftContent = hasText || draftAttachments.length > 0;
  const showStop = canShowStop && !submitting && !hasDraftContent;
  const showSecondaryStop = canShowStop && !showStop;
  const modelRetry = showConversationModel && !creation && !queuedEdit && !pause && !takeover && !canShowStop
    ? modelRetryControl : null;
  useRetryDrawn(modelRetry?.runId, modelRetry?.onDrawn);
  const agentModel = modelRetry ? modelAgents?.get(assigneeValue.slice(6))?.adapterConfig?.model : undefined;
  const retryChoice = modelRetry && localRunSettings && taskRetryModelCorrectionSchema.safeParse({
    model: localRunSettings.model ?? agentModel, effort: localRunSettings.effort,
  }).data;
  const namespace = typeof agentModel === "string" && agentModel.includes("/") ? agentModel.split("/")[0] : null;
  const selectedModel = retryChoice && namespace && !retryChoice.model.includes("/") ? `${namespace}/${retryChoice.model}` : retryChoice?.model;
  const changedModel = Boolean(selectedModel && selectedModel !== modelRetry?.rejectedModel);
  const uploadPending = attachments.some((item) => item.status === "uploading");
  const uploadFailed = attachments.some((item) => item.status === "error");
  const takeoverVisible = Boolean(takeover && !pause);
  const { element: takeoverElement, playing: revealChoices } = useVisibleWelcomeEntry<HTMLElement>(
    Boolean(onWelcomeChoicesRevealed), takeoverVisible,
  );
  const reducedMotion = usePrefersReducedMotion();
  const takeoverHeaderRef = useRef<HTMLDivElement | null>(null);
  const takeoverBodyRef = useRef<HTMLDivElement | null>(null);
  const { scrubbedCompact, shortQuestion, expandFromScrub } = useTakeoverScrollScrub({
    active: takeoverVisible,
    fitQuestion: takeover?.fitQuestion,
    mobile,
    reducedMotion,
    manualCollapsed: takeoverCollapsed,
    takeoverKey: takeover?.id ?? null,
    takeoverRef: takeoverElement,
    headerRef: takeoverHeaderRef,
    bodyRef: takeoverBodyRef,
  });
  useLayoutEffect(() => {
    if (revealChoices && reducedMotion) onWelcomeChoicesRevealed?.();
  }, [revealChoices, reducedMotion, onWelcomeChoicesRevealed]);
  // Phone row: the text keeps a readable minimum width (index.css). When the
  // controls beside it leave less, the text takes its own line above them.
  const [phoneRowElement, setPhoneRowElement] = useState<HTMLDivElement | null>(null);
  const fitPhoneRow = useCallback(() => {
    const row = phoneRowElement;
    if (!row) return;
    // The one-line trial must not shorten the row even for this measure: a
    // shorter composer moves the thread a reader is following.
    const own = row.getAttribute("data-input-line") === "own";
    const minHeight = row.style.minHeight;
    if (own) row.style.minHeight = `${row.offsetHeight}px`;
    row.removeAttribute("data-input-line");
    if (row.scrollWidth > row.clientWidth) row.setAttribute("data-input-line", "own");
    if (own) row.style.minHeight = minHeight;
  }, [phoneRowElement]);
  useLayoutEffect(() => {
    const row = phoneRowElement;
    if (!row) return;
    const controls = Array.from(row.children).filter(child => child.getAttribute("data-testid") !== "task-chat-composer-input");
    // A control's own subtree can change without a render here (the model label).
    const mutations = typeof MutationObserver === "undefined" ? null : new MutationObserver(() => fitPhoneRow());
    for (const group of controls) mutations?.observe(group, { childList: true, characterData: true, subtree: true });
    // The row width, and a control group's size (label fonts), can change without a mutation.
    const sizes = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(() => fitPhoneRow());
    sizes?.observe(row);
    for (const group of controls) sizes?.observe(group);
    return () => { mutations?.disconnect(); sizes?.disconnect(); };
  }, [phoneRowElement, fitPhoneRow]);
  const previousTakeoverVisibleRef = useRef(takeoverVisible);
  // Ours: a card can leave by itself (a Seen card moves under its note). Take focus only when the person used this card and nothing else has focus.
  const usedTakeoverIdRef = useRef<string | null>(null);
  const markTakeoverUsed = () => { usedTakeoverIdRef.current = takeover?.id ?? null; };
  const previousTakeoverIdRef = useRef<string | null>(null);
  useEffect(() => {
    if (previousTakeoverVisibleRef.current && !takeoverVisible && !queuedEdit && usedTakeoverIdRef.current === previousTakeoverIdRef.current) {
      requestAnimationFrame(() => { if (!document.activeElement || document.activeElement === document.body) editorRef.current?.focus(); });
    }
    previousTakeoverVisibleRef.current = takeoverVisible;
    previousTakeoverIdRef.current = takeoverVisible ? takeover?.id ?? null : null;
  }, [queuedEdit, takeover?.id, takeoverVisible]);

  const canResetPausedConversation = conversationMode && !queuedEdit && kind === "reset" && attachments.length === 0;

  const offerDelivery = deliveryRun && !showStop && !queuedEdit && !pause &&
    (kind === "text" || (kind === "empty" && attachedRefs.length > 0)) ? deliveryRun : undefined;
  const isMac = /^Mac/.test(navigator.platform);
  const defaultKey = submitKey === "mod-enter" ? "⌘/Ctrl+Enter" : "Enter";
  const queueKey = isMac ? "Ctrl+⌘+Enter" : "Ctrl+Alt+Enter";
  const interruptKey = isMac ? "Shift+⌘+Enter" : "Ctrl+Shift+Enter";
  const noteOnly = !conversationMode && !creation && !queuedEdit && issueStatus === "cancelled";
  const offerReopen = noteOnly && !showStop && assigneeValue.startsWith("agent:");
  const splitSend = Boolean(offerDelivery || offerReopen);
  const defaultSendLabel = noteOnly ? "Add note" : offerDelivery?.defaultMode === "interrupt" ? "Send now, stop this reply"
    : offerDelivery?.waitsForReply || offerDelivery?.defaultMode === "queue" ? "Send, after this reply" : "Send";
  const SendControlGroup = splitSend ? "div" : Fragment;
  // The controls beside the text, from props and state alone: a render that changes none of them does not touch layout.
  const phoneControls = [pendingMode, Boolean(onWorkModeChange), showAssignee && !conversationMode, showAssignee ? assigneeLabel : "",
    (showAssignee || showConversationModel) && Boolean(companyId && modelAgents), modelRetry ? modelRetry.pending : null,
    showSecondaryStop, showStop, splitSend, noteOnly].join("|");
  useLayoutEffect(() => fitPhoneRow(), [fitPhoneRow, phoneControls]);
  const sendDisabled = disabled || (Boolean(pause) && !canResetPausedConversation) || submitting || !!uncertainSubmission ||
    uploadPending || uploadFailed || Boolean(creation?.submitDisabled) || (!hasText && attachedRefs.length === 0 && !creation?.canSubmitWithoutBody);

  async function submit(mode?: ChatSendMode, reopenTask = false) {
    if (disabled || (pause && !canResetPausedConversation)) return;
    if (creation) {
      // A swarm is started from a comment on an existing task; never create an ordinary task from it.
      if (parseSwarmCommand(bodyRef.current)) {
        setActionError("Create the task first, then send /swarm in a comment on it.");
        return;
      }
      // Only a composer that offers Plan mode reads /plan; elsewhere it stays text.
      const plan = onWorkModeChange
        ? planSubmission(bodyRef.current, Boolean(creation.canSubmitWithoutBody && creation.images?.length))
        : ({ kind: "none" } as const);
      if (plan.kind === "switch_mode" && !submittingRef.current) {
        changeMode("planning");
        creation.onChange("");
        editorRef.current?.clear();
        return;
      }
      if (submittingRef.current || uploadPending || uploadFailed || creation.submitDisabled || (!bodyRef.current.trim() && !creation.canSubmitWithoutBody)) return;
      submittingRef.current = true;
      setSubmitting(true);
      setActionError(null);
      try {
        await creation.onSubmit(plan.kind === "send" ? plan.text : bodyRef.current, plan.kind === "send" ? "planning" : pendingMode, runSettings);
      } catch (error) {
        setActionError(describeError(error, { action: "create the task" }).body);
      } finally {
        submittingRef.current = false;
        setSubmitting(false);
      }
      return;
    }
    if (!onAdd) return;
    const retained =
      draftKey && !queuedEdit ? loadDraftSubmission(draftKey) : null;
    if (retained && !submitting) {
      setUncertainSubmission(retained);
      return;
    }
    const submittedBody = bodyRef.current;
    const submittedAttachments = attachmentsRef.current;
    const submittedAssignee = pendingAssigneeRef.current;
    const submittedRunSettings = localRunSettingsRef.current;
    const submittedModeGeneration = modeChoiceGeneration.current;
    // Plan mode belongs to tasks; a queued edit keeps its exact text.
    const planCommand = queuedEdit || conversationMode || !onWorkModeChange
      ? ({ kind: "none" } as const)
      : planSubmission(submittedBody, attachedRefs.length > 0);
    if (planCommand.kind === "switch_mode") {
      changeMode("planning");
      bodyRef.current = "";
      if (draftKey) clearDraft(draftKey);
      setBody("");
      editorRef.current?.clear();
      return;
    }
    const sendMode = planCommand.kind === "send" ? "planning" : pendingMode;
    // A queued edit keeps its exact text; everywhere else a leading /swarm is a request.
    const swarmCommand = queuedEdit ? null : parseSwarmCommand(submittedBody);
    if (swarmCommand && !swarmCommand.request) {
      setActionError("Write what the swarm should do after /swarm.");
      return;
    }
    if (swarmCommand && swarmCommand.request.length > SWARM_REQUEST_MAX_CHARS) {
      setActionError(`This swarm request is too long. Keep what follows /swarm under ${SWARM_REQUEST_MAX_CHARS.toLocaleString("en-US")} characters.`);
      return;
    }
    const swarmSettingsRefusal = swarmCommand ? swarmRunSettingsRefusal(submittedRunSettings) : null;
    if (swarmSettingsRefusal) {
      setActionError(swarmSettingsRefusal);
      return;
    }
    if (swarmCommand && showAssignee && assigneeValue !== currentAssigneeValue) {
      setActionError("Send /swarm without changing the assignee.");
      return;
    }
    const trimmed = swarmCommand ? swarmCommand.request : planCommand.kind === "send" ? planCommand.text
      : creation ? submittedBody.trim() : trimMessage(submittedBody);
    const goalCommand = queuedEdit
      ? ({ matched: false } as const)
      : parseRunnerGoalCommand(submittedBody);
    if (goalCommand.matched && conversationMode) {
      setActionError("Create a separate task for work that needs an ongoing execution goal.");
      return;
    }
    if (goalCommand.matched) {
      if ("error" in goalCommand) {
        setActionError(goalCommand.error);
        return;
      }
      if (attachmentsRef.current.length > 0) {
        setActionError("Remove attachments before using /goal.");
        return;
      }
      if (!onRunnerGoalCommand) {
        setActionError(
          runnerGoalCapability?.reason ??
            "Session goals are unsupported by this agent.",
        );
        return;
      }
      if (
        runnerGoalCapability &&
        runnerGoalCapability.availability !== "available"
      ) {
        setActionError(
          runnerGoalCapability.reason ??
            "Session goals are unsupported by this agent.",
        );
        return;
      }
      try {
        const hasReassignment =
          showAssignee && assigneeValue !== currentAssigneeValue;
        if (hasReassignment && goalCommand.command.action !== "focus") {
          const reassignment = parseAssigneeValue(assigneeValue);
          if (!reassignment?.assigneeAgentId || !onRunnerGoalReassign) {
            setActionError("Select an agent before starting a session goal.");
            return;
          }
          await onRunnerGoalReassign(reassignment);
          updatePendingAssignee(null);
        }
        await onRunnerGoalCommand(goalCommand.command);
        setActionError(null);
        bodyRef.current = "";
        if (draftTimer.current) clearTimeout(draftTimer.current);
        draftTimer.current = null;
        if (draftKey) clearDraft(draftKey);
        setBody("");
        editorRef.current?.clear();
      } catch (error) {
        setActionError(
          error instanceof Error
            ? error.message
            : "The goal action could not be applied.",
        );
      }
      return;
    }
    if (
      (!trimmed && attachedRefs.length === 0) ||
      uploadPending ||
      uploadFailed ||
      uncertainSubmission ||
      disabled
    )
      return;
    if (submittingRef.current) {
      if (!queuedEdit) {
        // Only hold what was in the next draft at this Enter, not files still
        // displayed optimistically on the previous message.
        const files = submittedAttachments.filter(item => !sendingAttachmentIds?.has(item.id));
        if (trimmed || files.some(item => item.status === "attached" && item.contentPath && !item.inline)) {
          heldSendRef.current = { draftKey, owner: draftOwner, body: submittedBody, attachments: files, sendingIds: sendingAttachmentIds, runSettings: submittedRunSettings };
        }
      }
      return;
    }

    // A queued edit is not a new send. Its exact text stays stored as the edit
    // through a failed or slow save, and never becomes the ordinary draft. The
    // box empties meanwhile: what is typed there is for the next message.
    if (queuedEdit) {
      if (!onSaveQueuedEdit) return;
      onQueuedEditChange?.(submittedBody);
      savingQueuedEditIdRef.current = queuedEdit.commentId;
      bodyRef.current = "";
      setBody("");
      editorRef.current?.clear?.();
      submittingRef.current = true;
      setSubmitting(true);
      setActionError(null);
      try {
        await onSaveQueuedEdit(queuedEdit.commentId, submittedBody);
        if (inputRef.current?.contains(document.activeElement)) setKeepsEditor(true);
        onCancelQueuedEdit?.(submittedBody);
      } catch (error) {
        if (mountedTaskKey.current === draftKey && queuedEditRef.current?.commentId === queuedEdit.commentId) {
          // The edit is open again, above what was typed since. Not when another edit was opened meanwhile and
          // then this one again: the box holds the edit itself then.
          if (savingQueuedEditIdRef.current === queuedEdit.commentId) {
            savingQueuedEditIdRef.current = null;
            const typed = bodyRef.current;
            const restoredBody = textAbove(submittedBody, typed);
            if (typed.trim()) {
              editorRef.current?.setValue?.(restoredBody, 0);
              // A reload breaks the save off after the draft took this text (keepTypedDuringSave): keep it once.
              if (draftKey) saveDraft(draftKey, queuedEditBackupRef.current?.body ?? "");
            }
            bodyRef.current = restoredBody;
            setBody(restoredBody);
            onQueuedEditChange?.(restoredBody);
          }
          setActionError(describeError(error, { action: "save this queued message" }).body);
        }
      } finally {
        submittingRef.current = false;
        setSubmitting(false);
      }
      return;
    }

    const refLines = attachedRefs
      .map((item) => `${isImage(item) ? "!" : ""}[${escapeMarkdownLabel(item.name)}](${item.contentPath})`)
      .join("\n");
    const fullBody = [trimmed, refLines].filter(Boolean).join("\n\n");
    const hasReassignment =
      showAssignee && assigneeValue !== currentAssigneeValue;
    const reassignment = hasReassignment
      ? parseAssigneeValue(assigneeValue)
      : undefined;
    const reopen = (noteOnly ? reopenTask : shouldImplicitlyReopenComment(issueStatus, assigneeValue))
      ? true
      : undefined;

    // The thread renders the outgoing comment optimistically, so remove its
    // text from the composer at the same time. The editor remains writable for
    // the next draft while the request is pending.
    bodyRef.current = "";
    if (draftTimer.current) {
      clearTimeout(draftTimer.current);
      draftTimer.current = null;
    }
    let modeChangeSend: ModeChangeSend | null = null;
    if (draftKey) {
      if (sendMode !== workMode && onWorkModeChange)
        modeChangeSend = modeChangeSendRef.current = holdModeChangeSend(draftKey, submittedBody, submittedAttachments, pendingModeOverride);
      if (
        !modeChangeSend && submittedAttachments.some(
          (item) => item.status === "attached" && item.attachmentId,
        )
      )
        saveDraft(draftKey, submittedBody);
      else clearDraft(draftKey);
    }
    setBody("");
    // Empty the editor itself too: when the text arrived just before Enter (a
    // paste), the parent's state may never have held it, so setting it to ""
    // again is no change and would leave the editor showing the sent text.
    editorRef.current?.clear?.();
    setSendingAttachmentIds(new Set(submittedAttachments.map(item => item.id)));
    setActionError(null);
    setInterruptNoticeDraftKey(null);
    submittingRef.current = true;
    setSubmitting(true);
    let attemptId: string | null = null;
    let saved = false;
    let request: ComposerSendRequest | null = null;
    let nextElsewhere: string | null = null;
    const requestOwner = draftOwner;
    try {
      if (sendMode !== workMode && onWorkModeChange) {
        await onWorkModeChange(sendMode);
      }
      const retainedAfterMode = draftKey ? loadDraftSubmission(draftKey) : null;
      if (modeChangeSend) {
        // Without its record, another tab has the message back as text. With `retainedAfterMode`, another tab is sending from this draft.
        if (retainedAfterMode || !isModeChangeSendHeld(modeChangeSend)) {
          returnModeChangeSend(modeChangeSend);
          return;
        }
        nextElsewhere = moveIntoDraft(modeChangeSend);
      } else if (retainedAfterMode) {
        setUncertainSubmission(retainedAfterMode);
        setBody(submittedBody);
        return;
      }
      attemptId = createUuid();
      if (requestOwner === undefined) markRequestUnbound(attemptId);
      // IDs come only from this composer's upload receipts, never from parsing
      // arbitrary Markdown. A removed inline image no longer selects its receipt.
      const attachmentIds = [
        ...new Set(
          submittedAttachments
            .filter(
              (item) =>
                item.status === "attached" &&
                item.attachmentId &&
                (!item.inline ||
                  (item.contentPath &&
                    submittedBody.includes(item.contentPath))),
            )
            .map((item) => item.attachmentId!),
        ),
      ];
      // The exact request is stored before it is sent, so a lost response or
      // an outage can resend it with the same ID instead of losing it.
      // A person's choice for this message wins; then the agent's default; then Steer where the reply takes it.
      const deliveryMode = mode ?? offerDelivery?.defaultMode ??
        (offerDelivery?.canSteer || offerDelivery?.steersByDefault || offerDelivery?.postSteer ? "steer" : undefined);
      // Only a person's pick goes to the server; a plain Send lets the server apply the agent's default. Steer is
      // sent only against a Queue or Interrupt default, where leaving it out would let the default win, and always
      // where the server would apply a saved default the page holds back (postSteer), plain Send included.
      const posted = offerDelivery?.postSteer && deliveryMode === "steer" ? true
        : mode !== undefined && (mode !== "steer" || offerDelivery?.defaultMode !== undefined);
      request = {
        body: fullBody,
        ...(reopen === undefined ? {} : { reopen }),
        ...(reassignment ? { reassignment } : {}),
        ...(attachmentIds.length ? { attachmentIds } : {}),
        ...(submittedRunSettings ? { runSettings: submittedRunSettings as unknown as Record<string, unknown> } : {}),
        ...(swarmCommand ? { nativeCommand: "swarm" as const } : {}),
        ...(offerDelivery && !swarmCommand && deliveryMode ? { chatDelivery: { mode: deliveryMode, runId: offerDelivery.id, posted } } : {}),
      };
      if (draftKey) {
        saveDraft(draftKey, submittedBody);
        saveDraftSubmission(draftKey, { attemptId, reviewed: false, request, requestOwner });
        pendingDraftRef.current = { draftKey, attemptId, submittedBody, submittedAttachmentIds: attachmentIds, request, requestOwner };
        // The mode can take long to change: an edit may be open by now.
        storeBelowPending(nextElsewhere ?? newMessageBody());
      }
      sentModeChoice.current = { attemptId, generation: submittedModeGeneration };
      let savedComment: IssueComment | void = undefined;
      try {
        if (swarmCommand) {
          savedComment = await onAdd(fullBody, reopen, reassignment, attachmentIds.length ? attachmentIds : undefined, attemptId, undefined, "swarm");
        } else if (request.chatDelivery) {
          savedComment = await onAdd(fullBody, reopen, reassignment, request.attachmentIds, attemptId, submittedRunSettings ?? undefined, undefined, request.chatDelivery);
        } else if (submittedRunSettings) {
          savedComment = await onAdd(fullBody, reopen, reassignment, attachmentIds.length ? attachmentIds : undefined, attemptId, submittedRunSettings);
        } else {
          savedComment = await onAdd(fullBody, reopen, reassignment, attachmentIds.length ? attachmentIds : undefined, attemptId);
        }
      } catch (error) {
        // The queue/history receipt can beat a lost POST response. Use that
        // existing receipt, rather than restore then remove the same text.
        const confirmed = (mountedTaskKey.current === draftKey && confirmedSubmissionIdsRef.current?.has(attemptId)) ||
          settledSubmissionIds.current.has(JSON.stringify([draftKey, attemptId]));
        if (!confirmed) throw error;
      }
      saved = true;
      // Navigation does not invalidate the server receipt. Settle the captured
      // task before checking whether this composer is still on screen.
      const nextDraft = newMessageBody();
      if (draftKey && !settleDraftSubmission(draftKey, attemptId,
        mountedTaskKey.current === draftKey ? nextDraft : undefined) && mountedTaskKey.current === draftKey) {
        const retained = loadDraftSubmission(draftKey);
        if (retained?.attemptId === attemptId) keepConfirmedDraft(retained, nextDraft);
      }
      if (mountedTaskKey.current !== draftKey) return;
      hasStoredText.current = Boolean(nextDraft.trim());
      if (savedComment?.chatInterrupt?.status === "not_applied" && isCurrentAccount()) setInterruptNoticeDraftKey(draftKey);
      settleSentMode(attemptId);
      const submittedIds = new Set(submittedAttachments.map((item) => item.id));
      const unsent = (current: ComposerAttachment[]) => current.filter((item) => !submittedIds.has(item.id));
      const backup = queuedEditBackupRef.current;
      if (backup) backup.attachments = unsent(backup.attachments);
      else setAttachments(unsent);
      if (pendingAssigneeRef.current === submittedAssignee) {
        updatePendingAssignee(null);
      }
      // A receipt only clears the choice that send used, not a newer choice
      // or one the next draft explicitly confirmed with a held Enter.
      if (localRunSettingsRef.current === submittedRunSettings && !heldSendRef.current) {
        changeLocalRunSettings(null);
      }
    } catch (error) {
      if (modeChangeSend && !attemptId) {
        returnModeChangeSend(modeChangeSend, error);
        return;
      }
      if (mountedTaskKey.current !== draftKey) return;
      if (classifySendFailure(error) === "rejected")
        setActionError(describeError(error, { action: "send this message" }).body);
      const nextDraft = newMessageBody();
      // Not delivered, or not known to be: keep it and resend with the same
      // ID when the connection allows. The server dedupes by that ID.
      if (attemptId && request && classifySendFailure(error) === "pending") {
        const uncertain = {
          attemptId, reviewed: false,
          nextDraftOffset: submittedBody.length + (nextDraft ? 2 : 0),
          submittedAttachmentIds: submittedAttachments.flatMap(item => item.attachmentId ? [item.attachmentId] : []),
          request,
          requestOwner,
        };
        setUncertainSubmission(uncertain);
        if (draftKey && loadDraftSubmission(draftKey)?.attemptId === attemptId)
          saveDraftSubmission(draftKey, uncertain);
      } else if (draftKey && attemptId)
        clearDraftSubmission(draftKey, attemptId);
      // A refusal (for example /swarm while the task is in Plan mode) stays
      // under the restored text until dismissed or the next send; a toast alone
      // disappears before it can be read.
      const status = errorStatus(error);
      if (status !== null && status >= 400 && status < 500 && classifySendFailure(error) === "rejected") {
        setActionError(describeError(error).body);
      }
      // Restore the failed message for retry without discarding a next draft
      // that was entered while the request was pending.
      const restoredBody = nextDraft
        ? `${submittedBody}\n\n${nextDraft}`
        : submittedBody;
      if (draftTimer.current) {
        clearTimeout(draftTimer.current);
        draftTimer.current = null;
      }
      if (draftKey) saveDraft(draftKey, restoredBody, attemptId ?? undefined);
      setNewMessageBody(restoredBody);
    } finally {
      if (pendingDraftRef.current?.attemptId === attemptId) pendingDraftRef.current = null;
      setSendingAttachmentIds(null);
      submittingRef.current = false;
      setSubmitting(false);
      const held = heldSendRef.current;
      if (held && saved && held.draftKey === draftKey && mountedTaskKey.current === draftKey) setHeldSend(held);
      else heldSendRef.current = null;
    }
  }

  /** A confirmed receipt for the retained send: drop its text, keep any next draft. */
  const settledSubmissionIds = useRef(new Set<string>());
  const confirmedSubmissionIdsRef = useRef(confirmedSubmissionIds);
  confirmedSubmissionIdsRef.current = confirmedSubmissionIds;
  function hasUnsavedConfirmation(attemptId: string) {
    const unsaved = unsavedConfirmedDraft.current;
    return unsaved?.attemptId === attemptId && unsaved.draftKey === draftKey;
  }
  // While a queued edit owns the editor, receipts for an ordinary send
  // belong to the draft behind it. Its offset never applies to the edit.
  function newMessageBody() {
    return queuedEditBackupRef.current?.body ?? bodyRef.current;
  }
  function setNewMessageBody(value: string) {
    if (queuedEditBackupRef.current) queuedEditBackupRef.current.body = value;
    else setBody(value);
  }
  function keepConfirmedDraft(submission: ComposerDraftSubmission, nextDraft: string) {
    unsavedConfirmedDraft.current = { draftKey, attemptId: submission.attemptId };
    setNewMessageBody(nextDraft);
    setUncertainSubmission(submission);
    setActionError("Message sent, but the next draft could not be saved. Copy it before leaving this task.");
  }
  function settleUncertainSubmission(submission: ComposerDraftSubmission) {
    const settlementKey = JSON.stringify([draftKey, submission.attemptId]);
    if (settledSubmissionIds.current.has(settlementKey)) return;
    const retrying = hasUnsavedConfirmation(submission.attemptId);
    const body = newMessageBody();
    let nextDraft = retrying ? body
      : submission.nextDraftOffset === undefined ? "" : body.slice(submission.nextDraftOffset);
    if (draftKey && loadDraftSubmission(draftKey)?.attemptId === submission.attemptId) {
      if (!settleDraftSubmission(draftKey, submission.attemptId, nextDraft)) {
        keepConfirmedDraft(submission, nextDraft);
        return;
      }
      nextDraft = loadDraft(draftKey);
    }
    if (retrying) unsavedConfirmedDraft.current = null;
    settledSubmissionIds.current.add(settlementKey);
    hasStoredText.current = Boolean(nextDraft.trim());
    settleSentMode(submission.attemptId);
    setUncertainSubmission(null);
    setActionError(null);
    setNewMessageBody(nextDraft);
    const submittedIds = submission.submittedAttachmentIds;
    const remaining = (current: ComposerAttachment[]) => submittedIds
      ? current.filter(item => !item.attachmentId || !submittedIds.includes(item.attachmentId))
      : [];
    const backup = queuedEditBackupRef.current;
    if (backup) backup.attachments = remaining(backup.attachments);
    else setAttachments(remaining);
  }

  const retainedSendConfirmed = Boolean(uncertainSubmission && (confirmedSubmissionIds?.has(uncertainSubmission.attemptId) ||
    hasUnsavedConfirmation(uncertainSubmission.attemptId)));
  useLayoutEffect(() => {
    const confirmed = uncertainSubmission && confirmedSubmissionIds?.has(uncertainSubmission.attemptId);
    onRetainedSubmissionChange?.(retainedSendConfirmed ? null : uncertainSubmission?.attemptId ?? null);
    // The receipt can arrive via the queue poll before the POST response.
    // Transfer box -> thread before paint, never through a second tray row.
    if (confirmed) settleUncertainSubmission(uncertainSubmission);
  }, [confirmedSubmissionIds, draftKey, uncertainSubmission, onRetainedSubmissionChange, retainedSendConfirmed]);

  async function resendUncertainSubmission(): Promise<SendOutcome> {
    if (!isCurrentAccount()) return "pending";
    const submission = uncertainSubmission;
    const request = replayableRequest(submission, draftOwner);
    if (!submission || !request || !onAdd) return "rejected";
    const taskKey = draftKey;
    const args = [
      request.body,
      request.reopen,
      request.reassignment,
      request.attachmentIds,
      submission.attemptId,
    ] as const;
    // Only Interrupt depends on the reply still being live. Keep the saved
    // payload and key; this choice affects delivery only if it hasn't saved yet.
    const chatDelivery: ChatSendDelivery | undefined = request.chatDelivery?.mode === "interrupt"
      ? deliveryRun ? { ...request.chatDelivery, runId: deliveryRun.id } : undefined
      : request.chatDelivery;
    let savedComment: IssueComment | void;
    try {
      if (chatDelivery) savedComment = await onAdd(...args, request.runSettings as ComposerRunSettings | undefined, undefined, chatDelivery);
      else if (request.nativeCommand === "swarm") savedComment = await onAdd(...args, undefined, "swarm");
      else if (request.runSettings) savedComment = await onAdd(...args, request.runSettings as unknown as ComposerRunSettings);
      else savedComment = await onAdd(...args);
    } catch (error) {
      if (!isCurrentAccount()) return "pending";
      const failure = classifySendFailure(error);
      if (settledSubmissionIds.current.has(JSON.stringify([taskKey, submission.attemptId]))) return failure;
      if (failure === "rejected") {
        // A definitive answer: the text is already back in the editor.
        if (taskKey) clearDraftSubmission(taskKey, submission.attemptId);
        if (mountedTaskKey.current === taskKey) {
          setUncertainSubmission(null);
          setActionError(describeError(error, { action: "send this message" }).body);
        }
      }
      return failure;
    }
    if (mountedTaskKey.current === taskKey) {
      settleUncertainSubmission(submission);
      if (savedComment?.chatInterrupt?.status === "not_applied" && isCurrentAccount()) setInterruptNoticeDraftKey(taskKey);
    } else if (taskKey) settleDraftSubmission(taskKey, submission.attemptId);
    return "sent";
  }

  const resendSourceId = useId();
  const autoResend = useAutoResend({
    sourceId: `task-chat-composer:${resendSourceId}`,
    active: !retainedSendConfirmed && Boolean(replayableRequest(uncertainSubmission, draftOwner)) && !submitting,
    resend: resendUncertainSubmission,
    auto: !resendHeld,
  });

  /** Stop resending; the text stays in the editor to edit or send again. */
  function cancelUncertainSubmission() {
    if (!uncertainSubmission) return;
    settledSubmissionIds.current.add(JSON.stringify([draftKey, uncertainSubmission.attemptId]));
    if (draftKey) clearDraftSubmission(draftKey, uncertainSubmission.attemptId);
    setUncertainSubmission(null);
  }

  function skipTakeover() {
    if (!takeover) return;
    setTakeoverBusy(true);
    setTakeoverError(null);
    Promise.resolve(takeover.onSkip()).catch((cause) => {
      setTakeoverBusy(false);
      setTakeoverError(
        cause instanceof Error
          ? cause.message
          : "This request could not be skipped.",
      );
    });
  }

  const takeoverSkipButton = takeover ? (
    <Button
      type="button"
      size="sm"
      variant="outline"
      disabled={takeoverBusy}
      onClick={skipTakeover}
    >
      {takeoverBusy ? (
        <Loader2 className="h-4 w-4 animate-spin" aria-hidden />
      ) : null}
      Skip
    </Button>
  ) : null;

  // Share the editor instance/handlers between the legacy layout and the phone row.
  const composerInput = (
    <div
      ref={inputRef}
      data-testid="task-chat-composer-input"
      onBlur={keepsEditor && !queuedEdit ? ({ currentTarget, relatedTarget }) => {
        // Not under a finger that is on its way to Send, and not when only the window loses the focus.
        const stays = currentTarget.contains(document.activeElement) ||
          currentTarget.closest("[data-editor-autocomplete-anchor]")?.contains(relatedTarget);
        if (!stays) setKeepsEditor(false);
      } : undefined}
      className={phoneRow ? undefined : "min-h-(--sz-48px)"}
      onScrollEndCapture={phoneRow ? (event) => {
        const field = event.target;
        if (!(field instanceof HTMLElement) || !field.classList.contains("task-chat-phone-editor")) return;
        // Lexical scrolls the caret's glyph rect, which can stop halfway
        // through a line. Keep the five-line phone scrollport on whole lines,
        // after a wheel/touch gesture ends, without fighting the gesture or
        // moving the page. Desktop and non-row editors retain native scrolling.
        const lineHeight = Number.parseFloat(getComputedStyle(field).lineHeight);
        if (lineHeight > 0 && field.scrollHeight > field.clientHeight) {
          const snapped = Math.round(field.scrollTop / lineHeight) * lineHeight;
          if (Math.abs(field.scrollTop - snapped) > 0.5) field.scrollTop = snapped;
        }
      } : undefined}
    >
      <ComposerEditor
        draft={draft}
        companyId={companyId}
        prewarmEnabled={!creation && !disabled}
        assigneeAgentId={assigneeAgentId}
        ref={editorRef}
        value={creation?.value}
        // A message is the agent's prompt: stored as typed, shown as Markdown in
        // the thread. A new task's description keeps the Markdown editor.
        plainText={!creation}
        onChange={(value) => {
          if (!value && bodyRef.current && draftKey && !queuedEdit && !submittingRef.current && !uncertainSubmission)
            discardStoppedCommentDrafts(draftKey);
          changeBody(value);
        }}
        placeholder={
          disabled
            ? (disabledReason ?? "Composer disabled")
            : effectivePlaceholder
        }
        readOnly={disabled || !!uncertainSubmission || Boolean(creation && (submitting || creation.readOnly))}
        mentions={mentions}
        taskMentionCompanyId={companyId}
        currentIssueId={currentIssueId}
        actionCommands={editorActionCommands}
        onSubmit={() => void submit()}
        submitKey={submitKey}
        fileDropTarget="parent"
        bordered={false}
        className={cn(disabled && "opacity-60")}
        contentClassName={
          phoneRow
            ? "task-chat-phone-editor max-h-(--tc-composer-editor-max-height) overflow-y-auto text-base scrollbar-auto-hide"
            : mobile
            ? "max-h-(--tc-composer-editor-max-height) min-h-(--sz-48px) overflow-y-auto px-1 py-1 text-base scrollbar-auto-hide"
            : "max-h-(--sz-28dvh) min-h-(--sz-48px) overflow-y-auto px-1 py-1 text-sm scrollbar-auto-hide"
        }
      />
    </div>
  );

  const takeoverCompact = takeoverCollapsed || scrubbedCompact || shortQuestion;
  const mobileSummary = mobile && takeoverCompact;
  const toggleTakeoverExpanded = () => {
    if ((scrubbedCompact || shortQuestion) && !takeoverCollapsed) {
      expandFromScrub();
      return;
    }
    setTakeoverCollapsed((collapsed) => {
      if (collapsed) expandFromScrub();
      return !collapsed;
    });
  };

  if (pause && (!conversationMode || queuedEdit)) {
    return <TaskChatPausedTakeover {...pause} hasDraft={hasText || attachments.length > 0} />;
  }

  return (
    <div className={cn("flex min-w-0 flex-col", creation?.contextBar ? "gap-0" : "gap-2")}>
      <ComposerFileDropTarget
        enabled={canAcceptFiles && !disabled && !submitting && !creation?.readOnly}
        newTask={Boolean(creation)}
        onFiles={(files) => {
          if (creation) creation.onSelectFiles(files);
          else for (const file of files) void attachPickedFile(file);
        }}
      />
      {takeoverVisible && takeover ? (
        <section
          id={takeover.anchoredInteractionId ? `interaction-${takeover.anchoredInteractionId}` : undefined}
          data-interaction-id={takeover.anchoredInteractionId}
          data-decision-card
          data-testid="task-chat-composer-takeover"
          data-scrubbed-compact={scrubbedCompact ? "true" : undefined}
          className={cn(
            "relative rounded-xl border border-border bg-card shadow-sm",
            mobileSummary ? "px-3 py-2" : "p-(--sz-18px)",
            scrubbedCompact && "cursor-pointer hover:border-foreground/25",
            onWelcomeChoicesRevealed && (revealChoices ? "tc-onboarding-choices" : "invisible"),
            mobile ? "flex flex-col overflow-hidden" : "overflow-y-auto scrollbar-auto-hide",
            mobile ? "max-h-(--tc-mobile-interaction-card-max-h) overscroll-y-contain" : "max-h-(--tc-interaction-card-max-h) overscroll-y-contain",
          )}
          ref={takeoverElement}
          inert={Boolean(onWelcomeChoicesRevealed) && !revealChoices}
          data-onboarding-choices-animation={onWelcomeChoicesRevealed ? "true" : undefined}
          onClick={scrubbedCompact ? expandFromScrub : undefined}
          onClickCapture={markTakeoverUsed}
          onKeyDownCapture={markTakeoverUsed}
          onAnimationEnd={event => {
            if (revealChoices && event.target === event.currentTarget && document.visibilityState === "visible") {
              onWelcomeChoicesRevealed?.();
            }
          }}
          aria-label={mobileSummary ? "Pending decision" : takeover.label}
        >
          <div
            ref={takeoverHeaderRef}
            className={cn(
              "flex min-w-0 shrink-0 items-center gap-2",
              takeoverCompact
                ? null
                : !mobile && takeover.hideLabel && takeover.pendingCount === 1
                  ? "absolute right-0 top-0 z-10"
                  : "mb-3",
            )}
            data-testid="task-chat-composer-takeover-header"
          >
            {(mobileSummary || scrubbedCompact) && <CircleHelp aria-hidden className={cn("tc-question-icon shrink-0 text-muted-foreground", mobileSummary ? "size-5" : "size-4")} />}
            <div className="min-w-0 flex-1">
              {mobileSummary && <div className="text-xs text-muted-foreground">Pending decision</div>}
              {mobileSummary ? (
                <div className="truncate text-sm font-medium">{takeover.label}</div>
              ) : !takeoverHeaderClaimed || scrubbedCompact ? (
                takeoverCompact || !takeover.hideLabel ? (
                  <strong className="block truncate text-sm font-medium text-foreground">
                    {takeover.label}
                  </strong>
                ) : takeover.pendingCount > 1 && typeof takeover.pendingIndex === "number" && takeover.pendingIndex >= 0 ? (
                  <span
                    className="block truncate text-xs font-medium tabular-nums text-muted-foreground"
                    data-testid="task-chat-composer-takeover-progress"
                  >
                    {takeover.pendingIndex + 1} of {takeover.pendingCount}
                  </span>
                ) : null
              ) : null}
              <div
                ref={setTakeoverHeaderSlot}
                className={cn("flex min-w-0 items-center", (mobileSummary || scrubbedCompact) && "hidden")}
                data-testid="task-chat-composer-takeover-title-slot"
              />
            </div>
            <div className="ml-auto flex shrink-0 items-center gap-1" onClick={scrubbedCompact ? (event) => event.stopPropagation() : undefined}>
              {takeover.pendingCount > 1 && !mobileSummary ? (
                <div className="flex shrink-0 items-center gap-0.5" data-testid="task-chat-composer-takeover-batch-nav">
                  {(!takeover.hideLabel || takeoverCompact) && typeof takeover.pendingIndex === "number" && takeover.pendingIndex >= 0 ? (
                    <span
                      className="px-1 text-xs font-medium tabular-nums text-muted-foreground"
                      data-testid="task-chat-composer-takeover-progress"
                    >
                      {takeover.pendingIndex + 1} of {takeover.pendingCount}
                    </span>
                  ) : null}
                  {takeover.onShowPrevious ? (
                    <Button
                      type="button"
                      size="icon-xs"
                      variant="ghost"
                      className="text-muted-foreground hover:text-foreground"
                      aria-label="Previous pending input"
                      onClick={takeover.onShowPrevious}
                    >
                      <ChevronLeft aria-hidden />
                    </Button>
                  ) : null}
                  <Button type="button" size="sm" variant="ghost" className="h-7 px-2 text-xs text-muted-foreground hover:text-foreground" onClick={takeover.onShowNext}>
                    {takeover.pendingCount} pending
                  </Button>
                  {takeover.onShowNext ? (
                    <Button
                      type="button"
                      size="icon-xs"
                      variant="ghost"
                      className="text-muted-foreground hover:text-foreground"
                      aria-label="Next pending input"
                      onClick={takeover.onShowNext}
                    >
                      <ChevronRight aria-hidden />
                    </Button>
                  ) : null}
                </div>
              ) : null}
              <div ref={setTakeoverControlsSlot} className={cn("flex shrink-0 items-center", takeoverCompact && "hidden")} data-testid="task-chat-composer-takeover-controls-slot" />
              {mobile ? (
                <Button type="button" size="sm" variant="outline" className="h-11 w-fit"
                  aria-controls={takeoverBodyId}
                  aria-expanded={!takeoverCompact}
                  onClick={toggleTakeoverExpanded}>
                  {takeoverCompact ? "See more" : "See less"}
                </Button>
              ) : (
                <Button type="button" size="icon-xs" variant="ghost" className="text-muted-foreground hover:text-foreground"
                  aria-label={takeoverCompact ? `Expand ${takeover.label}` : `Collapse ${takeover.label}`}
                  aria-expanded={!takeoverCompact}
                  onClick={toggleTakeoverExpanded}>
                  {takeoverCompact ? <ChevronUp aria-hidden /> : <ChevronDown aria-hidden />}
                </Button>
              )}
              <Button type="button" size="icon-xs" variant="ghost" className="text-muted-foreground hover:text-foreground"
                hidden={mobileSummary} aria-label={`Dismiss ${takeover.label}`} disabled={takeoverBusy} onClick={takeover.onDismiss}>
                <X aria-hidden />
              </Button>
            </div>
          </div>
          {takeover.pendingItems && takeover.pendingItems.length > 1 && !takeoverCompact && !mobileSummary ? (
            <div
              role="navigation"
              aria-label="Pending queue"
              data-testid="task-chat-composer-pending-queue"
              className="mb-3 flex shrink-0 items-center gap-1.5 overflow-x-auto pb-0.5 scrollbar-auto-hide"
            >
              {takeover.pendingItems.map((item, idx) => (
                <button
                  key={item.id}
                  type="button"
                  title={item.detail ? `${item.detail} (${item.label})` : item.label}
                  aria-current={item.active ? "step" : undefined}
                  onClick={() => takeover.onSelectPending?.(item.id)}
                  className={cn(
                    "inline-flex shrink-0 items-center gap-1.5 rounded-md border px-2 py-1 text-left text-xs transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                    item.detail ? "max-w-64" : "max-w-44",
                    item.active
                      ? "border-border bg-selected font-medium text-foreground"
                      : "border-transparent bg-muted/60 text-muted-foreground hover:bg-muted hover:text-foreground",
                  )}
                >
                  <span className="shrink-0 tabular-nums opacity-75">{idx + 1}.</span>
                  {item.detail ? (
                    <>
                      <span data-testid="pending-queue-item-detail" className="min-w-0 flex-1 truncate">
                        {item.detail}
                      </span>
                      <span className="max-w-24 shrink-0 truncate opacity-70">
                        · {item.label}
                      </span>
                    </>
                  ) : (
                    <span className="truncate">{item.label}</span>
                  )}
                </button>
              ))}
            </div>
          ) : null}
          <div ref={takeoverBodyRef} id={takeoverBodyId} className={cn(
            !mobile && takeover.hideLabel && takeover.pendingCount === 1 ? "pr-8" : "pr-1",
            mobile && "min-h-0 overflow-y-auto overscroll-y-contain",
            // A pinned footer already gives the last option clearance. Padding here would count as one more choice.
            mobile && !takeover.fitQuestion && "pb-1",
            (takeoverCollapsed || shortQuestion) && "hidden",
          )}
            data-testid="task-chat-composer-takeover-body">
            <TaskChatComposerTakeoverActionsContext.Provider
              value={{
                mobile,
                skipButton: takeover.inlineSkip && !takeover.hideSkip && takeoverSkipButton ? takeoverSkipButton : null,
                dismiss: takeover.onDismiss,
                headerSlot: takeoverHeaderSlot,
                controlsSlot: takeoverControlsSlot,
                questionFooterSlot: takeover.fitQuestion ? questionFooterSlot : null,
                setHeaderClaimed: setTakeoverHeaderClaimed,
              }}
            >
              {takeover.content}
            </TaskChatComposerTakeoverActionsContext.Provider>
          </div>
          {takeover.fitQuestion && <div ref={setQuestionFooterSlot} hidden={takeoverCompact} className="shrink-0" />}
          {takeoverError && !takeoverCompact ? <p className="mt-2 text-sm text-destructive" role="alert">{takeoverError}</p> : null}
          {!takeover.inlineSkip && !takeover.hideSkip && !takeoverCompact ? (
            <div className="mt-3 flex items-center justify-end gap-2">{takeoverSkipButton}</div>
          ) : null}
        </section>
      ) : null}
      {creation?.contextBar ? (
        <TaskChatComposerBar
          className="flex h-11 min-w-0 items-center gap-2 px-2.5"
          data-testid="task-chat-composer-context"
          role="group"
          aria-label="Task project and worktrees"
        >
          {creation.contextBar}
        </TaskChatComposerBar>
      ) : null}
      <div
        data-editor-autocomplete-anchor=""
        data-composer-layout={phoneRow ? "phone-row" : undefined}
        className={taskChatComposerSurfaceClasses(mobile, streamlined, phoneRow)}
        onKeyDownCapture={(e) => {
        // Capture mode shortcuts on the wrapper so they work while the rich
        // editor is focused and win over Lexical/browser bindings. Match the
        // period by key and code because hardware keyboards on iOS can omit
        // `code` for Cmd+Period.
        if (conversationMode && e.key === "Enter" && !e.nativeEvent.isComposing && e.keyCode !== 229 &&
          !e.getModifierState("AltGraph") && e.target instanceof HTMLElement &&
          e.target.closest('[contenteditable="true"], textarea')) {
          const queue = !e.shiftKey && e.ctrlKey && (isMac ? e.metaKey && !e.altKey : e.altKey && !e.metaKey);
          const interrupt = e.shiftKey && !e.altKey && (isMac ? e.metaKey && !e.ctrlKey : e.ctrlKey && !e.metaKey);
          if (queue || interrupt) {
            e.preventDefault();
            e.stopPropagation();
            if (offerDelivery && !sendDisabled && !e.repeat &&
              !document.querySelector('[data-testid="mention-autocomplete-menu"]')) void submit(interrupt ? "interrupt" : "queue");
            return;
          }
        }
        if (disabled || queuedEdit) return;
        // Lexical otherwise inserts a tab into the draft. In the phone row,
        // forward Tab leaves the field for the selector (or the send/stop
        // control when there is no selector). Keep autocomplete's Tab binding.
        if (phoneRow && e.key === "Tab" && !e.shiftKey && !e.altKey && !e.metaKey && !e.ctrlKey
          && e.target instanceof HTMLElement && e.target.closest('[contenteditable="true"], textarea')
          && !document.querySelector('[data-testid="mention-autocomplete-menu"]')) {
          const nextControl = e.currentTarget.querySelector<HTMLButtonElement>(
            '[data-testid="task-chat-composer-selection"] button:not(:disabled), [data-testid="task-chat-composer-send"]:not(:disabled), [data-testid="task-chat-composer-stop"]:not(:disabled)',
          );
          if (nextControl) {
            e.preventDefault();
            e.stopPropagation();
            nextControl.focus();
          }
        }
        const isPeriod = e.key === "." || e.code === "Period";
        const isShiftTab = e.key === "Tab" && e.shiftKey && !e.metaKey && !e.ctrlKey && !e.altKey;
        // Let Shift+Tab dedent list items when the caret is inside a list;
        // outside lists it continues to cycle the pending work mode.
        const isModeShortcut =
          (isPeriod && (e.metaKey || e.ctrlKey)) ||
          (isShiftTab && !isSelectionInsideList(e.target));
        if (isModeShortcut) {
          e.preventDefault();
          e.stopPropagation();
          changeMode(nextWorkMode(pendingMode));
        }
      }}
        onPasteCapture={handlePasteCapture}
      >
        {creation?.header}
        {uncertainSubmission && !retainedSendConfirmed ? (
          <PendingSendNotice
            className="mb-3"
            noun="message"
            persisted={Boolean(draftKey && loadDraftSubmission(draftKey)?.attemptId === uncertainSubmission.attemptId && replayableRequest(loadDraftSubmission(draftKey), draftOwner))}
            resending={autoResend.resending}
            stalled={autoResend.stalled}
            onResendNow={replayableRequest(uncertainSubmission, draftOwner) ? autoResend.resendNow : undefined}
            onCancel={cancelUncertainSubmission}
          />
        ) : null}
      {!takeoverVisible && (pendingTakeover || takeover) ? (
        <button
          type="button"
          className="mb-2 flex w-full items-center gap-2 rounded-md bg-muted/50 px-2.5 py-2 text-left text-xs text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
          onClick={pendingTakeover?.onOpen}
          data-testid="task-chat-pending-input-indicator"
        >
          <CircleHelp className="tc-question-icon h-4 w-4 shrink-0" aria-hidden />
          <span className="min-w-0 flex-1 truncate">
            {pendingTakeover?.label ?? takeover?.label ?? "Pending input"}
          </span>
          <span className="shrink-0 font-medium">
            {pendingTakeover?.count ?? takeover?.pendingCount ?? 1} pending
          </span>
        </button>
      ) : null}
          {pause && conversationMode ? (
            <div className="space-y-2">
              <TaskChatPausedTakeover {...pause} hasDraft={hasText || attachments.length > 0} />
              <p className="text-xs text-muted-foreground">Send /new to start a fresh session and resume this conversation.</p>
            </div>
          ) : null}
          <ComposerImageAttachments
            images={creation?.images ?? imageAttachments}
            disabled={disabled || !!uncertainSubmission || submitting || creation?.readOnly}
            onRemove={(id) => {
              if (creation) creation.onRemoveImage?.(id);
              else removeUpload(id);
            }}
            onRetry={creation ? undefined : (id) => {
              const image = attachments.find(item => item.id === id);
              if (image) retryUpload(image);
            }}
          />
          {!phoneRow ? composerInput : null}

          {actionError ? (
            <div className="flex items-start gap-1 px-1">
              <p
                className="min-w-0 flex-1 text-xs text-destructive"
                role="alert"
                data-testid={creation ? "task-chat-create-error" : queuedEdit ? "task-chat-queued-edit-error" : "task-chat-goal-error"}
              >
                {actionError}
              </p>
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                className="shrink-0 text-muted-foreground"
                aria-label="Dismiss"
                data-testid="task-chat-composer-error-dismiss"
                onClick={() => setActionError(null)}
              >
                <X aria-hidden />
              </Button>
            </div>
          ) : showSwarmHint ? (
            <p className="px-1 text-xs text-muted-foreground" data-testid="task-chat-swarm-hint">
              Sends as a swarm: helpers work on this together in the task folder.
            </p>
          ) : null}

          {conversationMode ? (
            <p role="status" className={showInterruptNotice ? "px-1 text-xs text-muted-foreground" : "sr-only"}>
              {showInterruptNotice ? "Message saved. It’s waiting for the current reply to finish." : null}
            </p>
          ) : null}

          {visibleAttachments.length > 0 ? (
            <AttachmentGroup
              className={cn("mb-1 px-1", visibleAttachments.some((item) => item.status === "error") && "flex-wrap")}
              data-testid="task-chat-composer-attachments"
            >
              {visibleAttachments.map((attachment, index) => {
                const kind = fileKindForName(attachment.name);
                const KindIcon = kind.icon;
                const sizeLabel = formatFileSize(attachment.size);
                const failed = attachment.status === "error";
                const errorId = failed ? `${attachmentDescriptionId}-${index}` : undefined;
                return (
                  <Attachment
                    key={attachment.id}
                    size="sm"
                    state={
                      attachment.status === "uploading"
                        ? "uploading"
                        : attachment.status === "error"
                          ? "error"
                          : "done"
                    }
                  >
                    <AttachmentMedia>
                      {attachment.status === "uploading" ? (
                        <Loader2 className="animate-spin" aria-hidden />
                      ) : (
                        <KindIcon aria-hidden />
                      )}
                    </AttachmentMedia>
                    <AttachmentContent>
                      <AttachmentTitle className="max-w-48">
                        {attachment.name}
                      </AttachmentTitle>
                      <AttachmentDescription
                        id={errorId}
                        role={failed ? "alert" : undefined}
                        className={failed ? "overflow-visible text-clip whitespace-normal wrap-anywhere" : "max-w-48"}
                      >
                        {attachment.status === "uploading"
                          ? "Uploading…"
                          : failed
                            ? (attachment.error ?? "Upload failed")
                            : [kind.label, sizeLabel]
                                .filter(Boolean)
                                .join(" · ")}
                      </AttachmentDescription>
                    </AttachmentContent>
                    <AttachmentActions>
                      {failed && attachment.file ? (
                        <AttachmentAction
                          aria-label={`Retry ${attachment.name}`}
                          aria-describedby={errorId}
                          disabled={!!uncertainSubmission}
                          onClick={() => retryUpload(attachment)}
                        >
                          <RotateCw aria-hidden />
                        </AttachmentAction>
                      ) : null}
                      <AttachmentAction
                        aria-label={`Remove ${attachment.name}`}
                        aria-describedby={errorId}
                        disabled={!!uncertainSubmission}
                        onClick={() => removeUpload(attachment.id)}
                      >
                        <X aria-hidden />
                      </AttachmentAction>
                    </AttachmentActions>
                  </Attachment>
                );
              })}
            </AttachmentGroup>
          ) : null}

          {creation?.details}

          <div
            className={phoneRow ? undefined : cn("mt-2 flex items-center gap-x-2 gap-y-3", mobile && !queuedEdit ? "flex-nowrap" : "flex-wrap")}
            data-testid="task-chat-composer-actions"
          >
            <div className={phoneRow ? "task-chat-composer-row" : "contents"} data-testid={phoneRow ? "task-chat-composer-row" : undefined}
              ref={phoneRow ? setPhoneRowElement : undefined}>
            <div className={cn("flex min-w-0 max-w-full items-center gap-2", phoneRow && "task-chat-phone-add-group")}>
            {canAcceptFiles ? (
              <input ref={fileInputRef} type="file" className="hidden" multiple onChange={handleFileInputChange} />
            ) : null}
            <ComposerAddMenu
              privacy={creation?.privacy}
              sandbox={creation?.sandbox}
              mode={pendingMode}
              onModeChange={!queuedEdit && onWorkModeChange ? changeMode : undefined}
              onAttachFile={canAcceptFiles ? () => fileInputRef.current?.click() : undefined}
              onGoal={!queuedEdit && !conversationMode && attachments.length === 0 &&
                runnerGoalCapability?.availability === "available" && onRunnerGoalCommand
                ? prepareGoal : undefined}
              disabled={disabled || !!uncertainSubmission || Boolean(creation?.readOnly)}
              mobile={mobile}
              triggerTestId="task-chat-composer-add"
              menuTestId="task-chat-composer-add-menu"
            />
            {creation?.privacy?.private ? <ComposerPrivacyChip inherited={creation.privacy.inherited} onRemove={() => creation.privacy!.onChange(false)} disabled={disabled} /> : null}
            {creation?.sandbox?.value ? <ComposerSandboxChip size={creation.sandbox.value} refused={creation.sandbox.refused} onRemove={() => creation.sandbox!.onChange(undefined)} disabled={disabled} /> : null}
            {queuedEdit ? (
              <span className="px-1 text-xs font-medium text-muted-foreground">
                {queuedEdit.stale
                  ? "Queued message changed"
                  : "Editing queued message"}
              </span>
            ) : (
              <ComposerModeChip mode={pendingMode} onRemove={onWorkModeChange ? () => changeMode("standard") : undefined}
                disabled={disabled || !!uncertainSubmission} testId="task-chat-composer-mode" mobile={mobile} />
            )}
            </div>

            {phoneRow ? composerInput : null}
            <div className={phoneRow ? "task-chat-phone-controls" : cn("ml-auto flex min-w-0 max-w-full items-center gap-2", mobile && !queuedEdit && "flex-1 justify-end")}>

            {(showAssignee || showConversationModel) && !queuedEdit && companyId && modelAgents ? (
              <ComposerRunSettingsPicker
                companyId={companyId}
                assigneeValue={assigneeValue}
                currentAssigneeValue={currentAssigneeValue}
                options={reassignOptions ?? []}
                agents={modelAgents}
                overrides={assigneeAdapterOverrides}
                settings={runSettings}
                rememberTaskSettings={Boolean(creation)}
                onSettingsChange={setRunSettings}
                onAssigneeChange={updatePendingAssignee}
                allowAssigneeChange={showAssignee && !conversationMode}
                triggerLayout={phoneRow ? "stacked" : "inline"}
                showDeliveryDefault={conversationMode}
                steerUnavailable={deliveryRun?.waitsForReply === true}
                renderAssigneeIdentity={(value, label, placement) => (
                  <AssigneeIdentityAvatar
                    assigneeValue={value}
                    label={label}
                    agentMap={agentMap}
                    userProfileMap={userProfileMap}
                    placement={placement}
                  />
                )}
                disabled={disabled}
                mobile={mobile}
              />
            ) : showAssignee && !queuedEdit ? (
              <InlineEntitySelector
                value={assigneeValue}
                options={reassignOptions ?? []}
                placeholder="Assignee"
                mobileTitle="Select assignee"
                noneLabel="No assignee"
                searchPlaceholder="Search assignees…"
                emptyMessage="No matches."
                onChange={(value) => {
                  if (value && companyId) trackRecentAssigneeSelection(value, companyId);
                  updatePendingAssignee(value);
                }}
                disabled={disabled}
                triggerTestId="task-chat-composer-assignee"
                className="h-8 gap-1.5 border-0 bg-transparent px-2.5 text-xs shadow-none hover:bg-accent focus-visible:bg-accent focus-visible:ring-0"
                renderTriggerValue={(option) => {
                  return (
                    <>
                      <AssigneeIdentityAvatar
                        assigneeValue={option?.id ?? ""}
                        label={assigneeLabel}
                        agentMap={agentMap}
                        userProfileMap={userProfileMap}
                        placement="trigger"
                      />
                      <span className="max-w-40 truncate">{assigneeLabel}</span>
                      <ChevronDown
                        className="h-3 w-3 shrink-0 text-muted-foreground"
                        aria-hidden
                      />
                    </>
                  );
                }}
                renderOption={(option) => {
                  return (
                    <>
                      <AssigneeIdentityAvatar
                        assigneeValue={option.id}
                        label={option.label}
                        agentMap={agentMap}
                        userProfileMap={userProfileMap}
                        placement="option"
                      />
                      <span className="truncate">{option.label}</span>
                    </>
                  );
                }}
              />
            ) : null}

            {queuedEdit ? (
              <button
                type="button"
                onClick={() => onCancelQueuedEdit?.()}
                disabled={submitting}
                className="h-8 shrink-0 rounded-md px-2.5 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground disabled:opacity-50"
              >
                Cancel
              </button>
            ) : null}
            {modelRetry ? (
              <Button type="button" variant="outline" size="sm" className={cn("shrink-0", mobile && "min-h-11")}
                data-testid="task-chat-model-retry" aria-busy={modelRetry.pending}
                title={changedModel ? "Retry the original message with this model" : "Choose a different model to retry the original message"}
                disabled={disabled || !modelRetry.enabled || !changedModel || submitting || Boolean(uncertainSubmission)}
                onClick={() => { if (retryChoice) modelRetry.onRetry(retryChoice); }}>
                {modelRetry.pending ? "Retrying…" : "Retry"}
              </Button>
            ) : null}
            {showSecondaryStop ? (
              <ComposerStopButton
                stopping={stopControl.stopping}
                disabled={disabled}
                onStop={() => void stopResponse()}
                variant="secondary"
                testId="task-chat-composer-stop"
              />
            ) : null}
            <SendControlGroup {...(splitSend ? { className: "flex shrink-0 items-center" } : {})}>
            <button
              type="button"
              onClick={() => void (showStop ? stopResponse() : submit())}
              disabled={showStop ? disabled || stopControl.stopping : sendDisabled}
              title={
                showStop
                  ? stopControl.stopping
                    ? "Stopping…"
                    : "Stop response"
                  : queuedEdit
                    ? queuedEdit.stale
                      ? "Queue as new message"
                      : "Save queued message"
                    : uploadPending
                      ? "Waiting for upload to finish"
                      : uploadFailed
                        ? "Remove the failed attachment to send"
                        : `${creation?.submitLabel ?? defaultSendLabel} (${defaultKey})`
              }
              aria-label={
                showStop
                  ? stopControl.stopping
                    ? "Stopping…"
                    : "Stop"
                  : queuedEdit
                    ? queuedEdit.stale
                      ? "Queue as new message"
                      : "Save queued message"
                    : creation?.submitLabel ?? defaultSendLabel
              }
              aria-busy={submitting}
              className={cn(
                "flex h-8 min-w-8 shrink-0 items-center justify-center rounded-full focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                splitSend || noteOnly ? cn(splitSend && "rounded-r-none", "px-2.5 text-xs font-medium", mobile && "h-11") : "aspect-square transition-transform hover:scale-105 disabled:scale-100",
                streamlined
                  ? "bg-foreground text-background disabled:bg-foreground disabled:text-background disabled:opacity-100"
                  : "bg-primary text-primary-foreground disabled:bg-muted disabled:text-muted-foreground",
              )}
              data-testid={
                showStop ? "task-chat-composer-stop" : "task-chat-composer-send"
              }
              data-slot="icon-button"
            >
              {(showStop ? stopControl.stopping : submitting) ? (
                <Loader2 className="h-4 w-4 animate-spin" aria-hidden />
              ) : showStop ? (
                <Square className="h-4 w-4 fill-current" aria-hidden />
              ) : noteOnly ? "Add note" : offerDelivery ? "Send" : (
                <ArrowUp className="h-4 w-4" aria-hidden />
              )}
            </button>
            {splitSend ? <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button type="button" variant={streamlined ? "cta" : "default"} size="icon" className={cn("rounded-l-none rounded-r-full", mobile ? "size-11" : "size-8")}
                  aria-label="Send options" disabled={sendDisabled} data-testid="task-chat-composer-send-menu">
                  <ChevronDown className="size-4" aria-hidden />
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                {offerReopen ? (
                  <DropdownMenuItem onSelect={() => void submit(undefined, true)}>Reopen and send</DropdownMenuItem>
                ) : null}
                {offerDelivery ? [
                  // Steer is offered only where the server would take it into this reply (offersSteer); otherwise the
                  // menu offers Queue ("After this reply finishes") and Interrupt. The send key shows beside Steer only
                  // when a plain Send steers (no Queue or Interrupt default).
                  ...((offerDelivery.offersSteer ?? offerDelivery.canSteer)
                    ? [["steer", "Steer", "Joins this reply at its next step, or the next turn if it can't", offerDelivery.defaultMode ? "" : defaultKey]] : []),
                  ["queue", "Queue", "After this reply finishes", queueKey],
                  ["interrupt", offerDelivery.hasBacklog ? "Interrupt and send waiting messages in order" : "Interrupt", "Stop this reply and send now", interruptKey],
                ]
                  .map(([choice, label, description, shortcut]) => (
                    <DropdownMenuItem key={choice} onSelect={() => void submit(choice as ChatSendMode)} data-testid={`task-chat-send-mode-${choice}`}>
                      <span><span className="block">{label}</span><span className="block text-xs text-muted-foreground">{description}</span></span>
                      {shortcut ? <kbd className="ml-auto whitespace-nowrap text-xs">{shortcut}</kbd> : null}
                    </DropdownMenuItem>
                  )) : null}
              </DropdownMenuContent>
            </DropdownMenu> : null}
            </SendControlGroup>
            </div>
            </div>
          </div>
          {planNote ? <p className="mt-1 text-xs text-muted-foreground" data-testid="task-chat-plan-note">{planNote}</p> : null}
          {stopControl.error ? (
            <p role="alert" className="text-xs text-destructive">
              {stopControl.error}
            </p>
          ) : null}
      </div>
    </div>
  );
}
