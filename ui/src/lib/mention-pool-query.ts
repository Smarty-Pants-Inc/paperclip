import { queryOptions } from "@tanstack/react-query";
import type { CompactIssue } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { keepPreviousDataForSameQueryTail } from "@/lib/query-placeholder-data";
import { queryKeys } from "@/lib/queryKeys";

export const MENTION_POOL_STALE_TIME_MS = 60_000;

export function mentionPoolIndexQuery(companyId: string | null | undefined) {
  return queryOptions<CompactIssue[]>({
    // LiveUpdatesProvider refreshes the compact pool by this exact key.
    queryKey: companyId
      ? queryKeys.issues.mentionPoolIndex(companyId)
      : (["issues", "mention-pool", "pending", "index"] as const),
    queryFn: () =>
      issuesApi.listCompact(companyId!, {
        projection: "index",
        limit: 100,
        sortField: "updated",
        sortDir: "desc",
      }),
    staleTime: MENTION_POOL_STALE_TIME_MS,
    placeholderData: keepPreviousDataForSameQueryTail<CompactIssue[]>(companyId ?? "pending"),
  });
}
