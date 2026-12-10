import type { Issue } from "@paperclipai/shared";
import { isAgentChatDraftId } from "@/lib/agent-chat-draft";
import { useResolvedViewerId } from "./useResolvedViewerId";

/** A task and an unsaved chat draft do not have a persisted conversation owner. */
export function agentChatOwnerId(
  issue: Pick<Issue, "id" | "conversationAgentId" | "conversationUserId"> | null | undefined,
) {
  return issue?.conversationAgentId && !isAgentChatDraftId(issue.id)
    ? issue.conversationUserId ?? null
    : null;
}

/** Resolve whether owner-only chat controls belong to the signed-in viewer. */
export function useAgentChatViewer(ownerUserId: string | null | undefined) {
  const viewer = useResolvedViewerId({ enabled: Boolean(ownerUserId) });
  return !ownerUserId || viewer.userId === ownerUserId ? "owner" : viewer.userId ? "other" : "checking";
}
