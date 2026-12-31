import { useEffect } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { attentionTasksQuery } from "@/lib/attention-query";
import { isAttentionFeedLocation, isAttentionTasksLocation } from "@/lib/live-invalidation-policy";
import { useCoordinatorWorkspaceEnabled } from "./useCoordinatorWorkspaceEnabled";
import { useChatInitialLoadSettled } from "./useChatInitialLoadSettled";
import { seedSharedAttentionSummaryCache, selectLatestAttentionCounts, useCoordinatorAttentionCounts } from "./useAttentionSummary";
import { useAttentionDeadline } from "./useAttentionDeadline";
import { useLocation } from "@/lib/router";

export interface CoordinatorAttentionCountOptions {
  /** Optional off-surface polling interval (foreground tabs only); on Decisions and
   * coordinator Needs Attention, the active surface owns refreshes via live updates. */
  refetchInterval?: number | false;
}

/** Navigation never starts a full-feed read. Reuse it on pages that own one;
 * elsewhere (including `/decisions/queues/:key`, which uses a queue-specific
 * query) desktop and mobile navigation share the same count-only summary read. */
export function useCoordinatorAttentionCount(
  companyId: string | null | undefined,
  enabled = true,
  options: CoordinatorAttentionCountOptions = {},
) {
  const { enabled: coordinatorWorkspaceEnabled, userId } = useCoordinatorWorkspaceEnabled();
  const location = useLocation();
  const canRead = enabled && !!companyId && !!userId;
  const chatChromeReady = useChatInitialLoadSettled();
  const feedPage = isAttentionFeedLocation(location.pathname, location.search ?? "");
  const taskPage = coordinatorWorkspaceEnabled !== false && isAttentionTasksLocation(location.pathname, location.search ?? "");
  const queryClient = useQueryClient();
  const { feed: attention, summary } = useCoordinatorAttentionCounts(companyId, {
    view: "mine",
    enabled: canRead,
    enableFeed: false,
    enableSummaryFallback: !feedPage && !taskPage && chatChromeReady,
    refetchInterval: options.refetchInterval,
  });
  const tasks = useQuery({ ...attentionTasksQuery(companyId!, userId), enabled: false });
  // These are three projections of the same company/person count. Keep the
  // newest known count during route changes, including an explicit fresh zero.
  // Server generation time wins over a delayed older response arriving later.
  useEffect(() => {
    if (!canRead || !companyId || !userId || !tasks.data) return;
    const { taskIds: _taskIds, ...sharedSummary } = tasks.data;
    seedSharedAttentionSummaryCache(queryClient, companyId, userId, sharedSummary, tasks.dataUpdatedAt || Date.now());
  }, [canRead, companyId, userId, tasks.data, tasks.dataUpdatedAt, queryClient]);

  const snapshots = feedPage ? [attention, tasks, summary] : taskPage ? [tasks, attention, summary] : [summary, attention, tasks];
  const latest = selectLatestAttentionCounts(snapshots);
  const answeredAt = Math.max(attention.dataUpdatedAt, tasks.dataUpdatedAt, summary.dataUpdatedAt);
  useAttentionDeadline(companyId, userId, canRead ? latest : undefined, answeredAt);
  return canRead ? latest?.deskBadgeCount ?? 0 : 0;
}
