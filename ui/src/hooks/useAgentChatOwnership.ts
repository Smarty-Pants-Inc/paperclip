import type { Issue } from "@paperclipai/shared";
import { isAgentChatDraftId } from "@/lib/agent-chat-draft";
import { useResolvedViewerId } from "./useResolvedViewerId";

/** A task or genuine local draft has no saved-chat owner restriction. */
export function agentChatOwnerId(
  issue: Pick<Issue, "id" | "conversationAgentId" | "conversationUserId"> | null | undefined,
): string | null | undefined {
  if (!issue?.conversationAgentId || isAgentChatDraftId(issue.id)) return undefined;
  return issue.conversationUserId ?? null;
}

export type AgentChatViewer = "owner" | "other" | "checking";

/** Keep upstream controls when no chat owner is recorded; otherwise require a matching viewer. */
export function useAgentChatViewer(ownerUserId: string | null | undefined): AgentChatViewer {
  const viewer = useResolvedViewerId({ enabled: ownerUserId != null });
  if (ownerUserId == null) return "owner";
  return viewer.userId === ownerUserId ? "owner" : viewer.userId ? "other" : "checking";
}
