/**
 * Live adapter: normalize the existing IssueChatComment stream (including
 * optimistic echoes) into the redesign's TaskChatItem[] model. This is the
 * seam that lets the new render layer show live task data without touching the
 * comment data pipeline. Rich agent-run streaming (thinking/tool/diff) is
 * demonstrated in the harness and layered onto this adapter as a later step;
 * the baseline live thread renders the author-typed message history + optimistic
 * echo, which is the core legibility win.
 */
import type { AvatarAgent } from "../AgentAvatar";
import type { IssueChatComment } from "@/lib/issue-chat-messages";
import { resolveCommentAttribution } from "@/lib/comment-attribution";
import { isUnrecoveredFilesNotice } from "./adjacent-errors";
import { resolveIssueChatHumanAuthor } from "@/lib/issue-chat-human-author";
import { resolveActorProfileAttribution } from "../CommentStructuredMeta";
import type { CompanyUserProfile } from "@/lib/company-members";
import type { TaskChatAuthorKind, TaskChatItem, TaskChatMessageItem } from "./task-chat-model";

const LEGACY_RECOVERY_MARKER_WINDOW_MS = 15 * 60_000;

const PRIMARY_AGENT_LINK_STATE_LABELS = {
  not_confirmed: "not confirmed",
  delivered: "delivered",
  refused: "refused",
  cancelled: "cancelled",
  undelivered: "undelivered",
} as const;

export interface TaskChatAdapterContext {
  agentMap?: ReadonlyMap<string, AvatarAgent & { icon?: string | null }>;
  userLabelMap?: ReadonlyMap<string, string> | null;
  userProfileMap?: ReadonlyMap<string, CompanyUserProfile> | null;
  currentUserId?: string | null;
  /** Whose chat this is. Unset on a task, a draft and a chat with no recorded owner. */
  chatOwnerUserId?: string | null;
  /**
   * Task's current assignee. Agent comments from anyone else are cross-issue
   * writes and get a "for {user}" attribution chip (the open cross-task write design (attribution)).
   */
  issueAssigneeAgentId?: string | null;
  verificationCaveatsByRunId?: ReadonlyMap<string, TaskChatMessageItem["verificationCaveats"]>;
}

function effectiveAgentId(comment: IssueChatComment): string | null {
  return comment.authorAgentId ?? comment.derivedAuthorAgentId ?? null;
}

function authorKind(comment: IssueChatComment): TaskChatAuthorKind {
  // The server-authored presentation contract wins over attribution. Some
  // control-plane notices keep the run agent as their author for audit and
  // authorization, but they must still use the system-notice renderer.
  // System authorship also wins over any derivable run→agent linkage
  // (PAP-443): recovery notices carry a derivedAuthorAgentId but must not
  // render as agent bubbles.
  if (
    comment.presentation?.kind === "system_notice" ||
    comment.authorType === "system"
  ) {
    return "system";
  }
  if (effectiveAgentId(comment)) return "agent";
  if (comment.authorType === "user") return "human";
  return "agent";
}

// A formatter is immutable and shared across a history's footers. Constructing
// one through Date.toLocaleTimeString for every row repeats locale setup.
let timestampFormatter: Intl.DateTimeFormat | undefined;

/** Shared bubble-footer time format ("2:34 PM") — also used by the description bubble (PAP-375). */
export function formatTaskChatTimestamp(value: unknown): string | undefined {
  if (!value) return undefined;
  const d = value instanceof Date ? value : new Date(value as string);
  if (Number.isNaN(d.getTime())) return undefined;
  timestampFormatter ??= new Intl.DateTimeFormat([], { hour: "numeric", minute: "2-digit" });
  return timestampFormatter.format(d);
}

/** Keep every comment footer on the same compact, user-visible timestamp. */
export function formatTaskChatCommentTimestamp(
  comment: IssueChatComment,
  _kind: TaskChatAuthorKind,
): string | undefined {
  return formatTaskChatTimestamp(comment.createdAt);
}

export function isConversationSessionStartComment(
  comment: Pick<IssueChatComment, "conversationSessionGeneration" | "origin" | "authorType">,
): boolean {
  // A person's /new opens generation 1 or later. The automatic divider the
  // server writes when a run starts a fresh session carries the chat's current
  // generation, which is 0 in a chat that never had /new.
  return (
    comment.origin !== "fast_response" &&
    typeof comment.conversationSessionGeneration === "number" &&
    (comment.conversationSessionGeneration > 0 || comment.authorType === "system")
  );
}

/** The reason the server wrote into a "New session" notice: its "Conversation" section's "Reason" row. */
function sessionStartReason(comment: IssueChatComment): string | null {
  for (const section of comment.metadata?.sections ?? []) {
    if (section.title !== "Conversation") continue;
    for (const row of section.rows) {
      if (row.type === "key_value" && row.label === "Reason" && row.value.trim()) return row.value.trim();
    }
  }
  return null;
}

export function commentsToTaskChatItems(
  comments: IssueChatComment[],
  ctx: TaskChatAdapterContext = {},
): TaskChatItem[] {
  const items: TaskChatItem[] = [];
  // Admission writes the receipt BEFORE session.started publishes its marker.
  // Marker createdAt is backdated for display; its initial updatedAt is the DB
  // insertion time. These system markers are not edited. Match the next inserted
  // marker within the legacy recovery window, never the preceding session or
  // an unrelated session hours later. Older partial rows without updatedAt can
  // only use their unbackdated createdAt.
  // Sorting separately preserves the caller's comment/item index alignment.
  const publishedAt = (comment: IssueChatComment) => new Date(comment.updatedAt ?? comment.createdAt).getTime();
  const sessionMarkers = comments.filter(comment => !comment.deletedAt &&
    comment.authorType === "system" && comment.conversationSessionGeneration != null)
    .sort((a, b) => publishedAt(a) - publishedAt(b));
  const lostFilesSessions = new Set<string>();
  for (const comment of comments) {
    if (comment.deletedAt || !isUnrecoveredFilesNotice({ author: authorKind(comment), text: comment.body,
      presentation: comment.presentation })) continue;
    const at = new Date(comment.createdAt).getTime();
    const marker = sessionMarkers.find(marker => publishedAt(marker) >= at &&
      publishedAt(marker) - at <= LEGACY_RECOVERY_MARKER_WINDOW_MS);
    if (marker) lostFilesSessions.add(marker.id);
  }
  for (const comment of comments) {
    if (comment.deletedAt) continue;
    if (isConversationSessionStartComment(comment)) {
      const resetAt = comment.authorType === "user" ? comment.conversationAnchorAt : null;
      const reason = comment.authorType === "system" ? sessionStartReason(comment) : null;
      const started = `This reply started a new conversation: the agent does not have the earlier one in front of it.${reason ? ` Reason: ${reason}.` : ""}`;
      items.push({ id: comment.id, kind: "marker", variant: "session_start", label: "New session",
        detail: comment.authorType === "system"
          ? lostFilesSessions.has(comment.id)
            ? `${started} Your earlier messages are still here; files the stopped run did not save or push were not brought into this workspace.`
            : `${started} Your earlier messages are still here.`
          : "Earlier messages and files are still available.", createdAtIso: new Date(resetAt ?? comment.createdAt).toISOString() });
      continue;
    }
    const kind = authorKind(comment);
    let authorName: string | undefined;
    let agentIcon: string | null | undefined;
    let onBehalfOfUserName: string | undefined;
    const humanAuthor = kind === "human" ? resolveIssueChatHumanAuthor({
      authorUserId: comment.authorUserId,
      authorName: comment.authorUserId ? ctx.userLabelMap?.get(comment.authorUserId) : null,
      actorProfile: comment.actorProfile,
      currentUserId: ctx.currentUserId,
      userProfileMap: ctx.userProfileMap,
    }) : undefined;
    const actorProfileAttribution = kind === "human"
      ? resolveActorProfileAttribution({
          actorProfile: comment.actorProfile,
          authorUserId: comment.authorUserId,
          userLabelMap: ctx.userLabelMap,
          userProfileMap: ctx.userProfileMap,
        })
      : null;
    if (kind === "agent") {
      const agentId = effectiveAgentId(comment);
      authorName = (agentId && ctx.agentMap?.get(agentId)?.name) || "Agent";
      agentIcon = agentId ? ctx.agentMap?.get(agentId)?.icon : undefined;
      onBehalfOfUserName = resolveCommentAttribution({
        authorAgentId: agentId,
        onBehalfOfUserId: comment.onBehalfOfUserId ?? null,
        issueAssigneeAgentId: ctx.issueAssigneeAgentId,
        resolveUserLabel: (userId) => ctx.userLabelMap?.get(userId),
      })?.userName;
      // A message over the person's link: from their own primary agent in another company (an agent's word, never
      // the person's), or this primary agent's own copy with where it stands.
      const linkMessage = comment.metadata?.primaryAgentLink;
      if (linkMessage?.direction === "inbound") authorName = "Your primary agent in another company";
      else if (linkMessage?.direction === "outbound" && linkMessage.state) {
        authorName = `${authorName} · ${PRIMARY_AGENT_LINK_STATE_LABELS[linkMessage.state]}`;
      }
    } else if (kind === "human") {
      authorName = humanAuthor!.authorName;
    }
    const queued = comment.queueState === "queued" || comment.clientStatus === "queued";
    const optimistic =
      queued
        ? "queued"
        : comment.clientStatus === "pending"
          ? "pending"
          : undefined;
    const createdAtIso =
      comment.createdAt instanceof Date
        ? comment.createdAt.toISOString()
        : comment.createdAt
          ? String(comment.createdAt)
          : undefined;
    // Durable run-authored comments already carry their source run directly.
    // Activity-derived `runId` is a useful fallback for older rows, but it may
    // arrive later (or be omitted entirely for server-materialized final
    // replies). Prefer the stored provenance so settled-response decorations
    // such as verification caveats are never lost.
    const sourceRunId = comment.createdByRunId
      ?? comment.runId
      ?? comment.derivedCreatedByRunId
      ?? null;
    items.push({
      id: comment.id || comment.clientId || `${comment.createdAt}`,
      renderKey: comment.clientId ?? comment.id,
      kind: "message",
      author: kind,
      authorName,
      ...(humanAuthor ? {
        authorUserId: comment.authorUserId,
        authorAvatarUrl: humanAuthor.avatarUrl,
        isCurrentUser: humanAuthor.isCurrentUser,
        ownSide: ctx.chatOwnerUserId ? !comment.actorProfile?.trim() && comment.authorUserId === ctx.chatOwnerUserId : undefined,
      } : {}),
      ...(actorProfileAttribution ? { actorProfileAttribution } : {}),
      ...(comment.kvLabels && Object.keys(comment.kvLabels).length > 0 ? { kvLabels: comment.kvLabels } : {}),
      ...(comment.schemaBlocks && comment.schemaBlocks.length > 0 ? { schemaBlocks: comment.schemaBlocks } : {}),
      agent: effectiveAgentId(comment) ? ctx.agentMap?.get(effectiveAgentId(comment)!) ?? { id: effectiveAgentId(comment)! } : undefined,
      text: comment.body,
      ...(kind === "human" && comment.metadata?.bodyFormat === "plain" ? { bodyFormat: "plain" as const } : {}),
      ...(comment.questionReceipt ? { questionReceipt: comment.questionReceipt } : {}),
      // A person's own main agent answered for them: name the person ("Answered for you").
      ...(comment.questionReceipt?.resolvedForUserId ? {
        answeredForLabel: comment.questionReceipt.resolvedForUserId === ctx.currentUserId
          ? "you" : ctx.userLabelMap?.get(comment.questionReceipt.resolvedForUserId) ?? "another person",
      } : {}),
      origin: comment.origin ?? "comment",
      chatMessage: comment.metadata?.chatMessage,
      sourceChannel: kind === "human" ? comment.metadata?.sourceChannel : undefined,
      ...(kind === "human" && comment.nativeCommand === "swarm" ? { nativeCommand: "swarm" as const } : {}),
      timestamp: formatTaskChatCommentTimestamp(comment, kind),
      optimistic,
      queueTargetRunId: queued ? comment.queueTargetRunId ?? null : null,
      verificationCaveats: sourceRunId
        ? ctx.verificationCaveatsByRunId?.get(sourceRunId)
        : undefined,
      agentIcon,
      onBehalfOfUserName,
      ...(kind === "agent" && sourceRunId ? { sourceRunId } : {}),
      // System notices carry their structured hints through to the render
      // layer (PAP-443); other authors keep the item lean.
      presentation: kind === "system" ? comment.presentation ?? null : undefined,
      metadata: kind === "system" ? comment.metadata ?? null : undefined,
      runAgentId: kind === "system" ? comment.runAgentId ?? null : undefined,
      createdAtIso,
    });
  }
  return items;
}

function continuationAt(item: TaskChatItem | undefined) {
  const turn = item?.kind === "turn" && item.standaloneHeader ? item : undefined;
  const reply = item?.kind === "message" ? item : turn?.finalResponse;
  if (!reply || reply.author !== "agent" || reply.origin === "fast_response" ||
      reply.chatMessage || reply.optimistic || reply.interstitial || !reply.text.trim() ||
      turn?.summary.failed || reply.attachedTurn?.summary.failed) return;
  return {
    reply, turn,
    runId: reply.sourceRunId ?? turn?.sourceRunId,
    authorId: reply.agent?.id ?? turn?.agent?.id,
  };
}

export function groupFastReplies(
  items: TaskChatItem[],
  comments: ReadonlyMap<string, IssueChatComment>,
  { tailRunId, tailAgentId, initialRunId }: {
    tailRunId?: string | null;
    tailAgentId?: string | null;
    initialRunId?: string;
  } = {},
) {
  let grouped: TaskChatItem[] | undefined;
  let tailOpening: string | undefined;
  for (let i = 0; i < items.length; i++) {
    const receipt = items[i];
    if (receipt.kind !== "message" || receipt.origin !== "fast_response" || !receipt.text.trim()) continue;
    const agentId = receipt.agent?.id;
    if (!agentId || receipt.author !== "agent") continue;
    const next = items[i + 1];
    let current = continuationAt(next);
    const runId = next ? current?.runId : tailRunId;
    const authorId = next ? current?.authorId : tailAgentId;
    if (!runId || authorId !== agentId) continue;

    const sourceId = comments.get(receipt.id)?.fastResponseSourceCommentId;
    const previous = items[i - 1];
    if (sourceId === null) {
      if (runId !== initialRunId || (i !== 0 && !(i === 1 && previous.kind === "brief"))) continue;
    } else if (
      !sourceId || previous?.kind !== "message" || previous.author !== "human" ||
      previous.id !== sourceId || comments.get(sourceId)?.consumedByRunId !== runId
    ) continue;

    grouped ??= items.slice();
    grouped[i] = { ...receipt, hasContinuation: true };
    const opening = [receipt.text];
    if (!current) tailOpening = receipt.text;
    while (current) {
      const { reply, turn } = current;
      const following = continuationAt(items[i + 2]);
      const more = following?.runId === runId && following.authorId === agentId;
      const continuation = {
        ...reply,
        fastReplyText: more ? receipt.text : opening.join("\n\n"),
        ...(more ? { hasContinuation: true } : {}),
      };
      grouped[++i] = turn ? { ...turn, finalResponse: continuation } : continuation;
      if (!more) break;
      opening.push(reply.text);
      current = following;
    }
  }
  return { items: grouped ?? items, tailOpening };
}

export function replyCopyText(item: TaskChatMessageItem) {
  return item.fastReplyText ? `${item.fastReplyText}\n\n${item.text}` : item.text;
}
