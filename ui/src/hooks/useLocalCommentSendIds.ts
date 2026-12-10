import { useMemo } from "react";
import { useMutationState, useQueryClient } from "@tanstack/react-query";
import type { IssueQueuedCommentQueue } from "@paperclipai/shared";
import { hasLocalCommentSend } from "@/lib/local-comment-send";

/** Only this browser's pending or settled sends may arm an automatic action. */
export function useLocalCommentSendIds(
  companyId: string | null | undefined,
  issueId: string | null,
  queue: IssueQueuedCommentQueue | null | undefined,
): ReadonlySet<string> {
  const queryClient = useQueryClient();
  // Mutation receipts deliberately do not survive reload. Subscribe so a send
  // settling after the queue refresh can still arm its countdown.
  const mutations = useMutationState({ select: mutation => mutation.state });
  return useMemo(() => new Set((queue?.entries ?? []).filter(({ comment }) => Boolean(
    companyId && issueId && comment.clientRequestId &&
    hasLocalCommentSend(queryClient, companyId, issueId, comment.id, comment.clientRequestId),
  )).map(({ comment }) => comment.id)), [queryClient, companyId, issueId, queue, mutations]);
}
