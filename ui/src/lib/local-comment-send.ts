import type { QueryClient } from "@tanstack/react-query";
import type { IssueComment } from "@paperclipai/shared";
import { queryKeys } from "./queryKeys";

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

const autoSteerChoices = new WeakMap<QueryClient, { cancelled: Set<string>; attempted: Set<string> }>();

export function localAutoSteerChoices(queryClient: QueryClient): { cancelled: Set<string>; attempted: Set<string> } {
  let choices = autoSteerChoices.get(queryClient);
  if (!choices) autoSteerChoices.set(queryClient, choices = { cancelled: new Set(), attempted: new Set() });
  return choices;
}
