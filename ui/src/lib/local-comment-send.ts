import type { QueryClient } from "@tanstack/react-query";
import type { IssueComment } from "@paperclipai/shared";
import { queryKeys } from "./queryKeys";
import type { ChatSendDelivery } from "./composer-draft";

// The app's query client survives a chat remount but is not shared across tabs.
const chatSendChoices = new WeakMap<QueryClient, Map<string, ChatSendDelivery | null>>();
export function getChatSendChoices(client: QueryClient) {
  const existing = chatSendChoices.get(client);
  if (existing) return existing;
  const choices = new Map<string, ChatSendDelivery | null>();
  chatSendChoices.set(client, choices);
  return choices;
}

function record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : null;
}

/** A cached comment is not ownership: this browser must also hold its send mutation. */
export function hasLocalCommentSend(
  queryClient: QueryClient,
  companyId: string,
  issueId: string,
  commentId: string,
  clientRequestId?: string | null,
): boolean {
  if (!commentId || clientRequestId === null) return false;
  const acknowledged = queryClient.getQueryData<IssueComment[]>(queryKeys.issues.acknowledgedComments(issueId)) ?? [];
  return (queryClient.getMutationCache?.().getAll() ?? []).some(({ state }) => {
    if (state.status !== "pending" && state.status !== "success") return false;
    const variables = record(state.variables);
    const input = record(variables?.input) ?? variables;
    const requestId = input?.clientRequestId;
    if (typeof requestId !== "string" || !requestId ||
      (clientRequestId !== undefined && requestId !== clientRequestId)) return false;
    const comment = record(state.data) ?? acknowledged.find(row => row.clientRequestId === requestId);
    return comment?.companyId === companyId && comment?.issueId === issueId
      && comment?.id === commentId && comment?.clientRequestId === requestId;
  });
}
