import { useContext } from "react";
import { QueryClient, QueryClientContext, useQuery } from "@tanstack/react-query";
import type { IssueThreadInteraction, RequestConfirmationTarget } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { decisionReceiptHref } from "@/lib/decision-receipt-navigation";
import { canPreviewTextAttachment } from "@/lib/issue-attachments";
import { readFromIssueChatBootstrap } from "@/lib/issue-chat-bootstrap";
import { queryKeys } from "@/lib/queryKeys";
import { useCoordinatorWorkspaceEnabled } from "./useCoordinatorWorkspaceEnabled";

let detachedClient: QueryClient | undefined;

export function useAttachmentReceiptHref(
  interaction: Pick<IssueThreadInteraction, "id" | "issueId" | "kind">,
  target: RequestConfirmationTarget | null | undefined,
) {
  const { enabled, loaded } = useCoordinatorWorkspaceEnabled();
  const client = useContext(QueryClientContext);
  const bound = target?.type === "issue_attachment" && interaction.kind !== "request_item_verdicts" ? target : null;
  const issueId = bound ? bound.issueId ?? interaction.issueId : "";
  const queryKey = queryKeys.issues.attachments(issueId);
  const { data } = useQuery({
    queryKey,
    queryFn: ({ client }) => readFromIssueChatBootstrap(client, queryKey, issueId, item => item.attachments, () => issuesApi.listAttachments(issueId)),
    enabled: !!client && enabled && loaded && !!bound,
  }, client ?? (detachedClient ??= new QueryClient()));
  if (!enabled || !loaded || !bound) return null;
  const attachment = data?.find(item => item.id === bound.attachmentId);
  return attachment && canPreviewTextAttachment(attachment)
    ? decisionReceiptHref({ issueHref: `/issues/${issueId}`, interactionId: interaction.id, target: bound })
    : null;
}
