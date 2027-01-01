import { useEffect } from "react";
import { queryKeys } from "@/lib/queryKeys";
import { useQuery, useQueryClient, type Query, type QueryClient } from "@tanstack/react-query";
import { attentionApi } from "@/api/attention";
import { isAttentionFeedLocation, isAttentionTasksLocation } from "@/lib/live-invalidation-policy";
import { useCoordinatorWorkspaceEnabled } from "./useCoordinatorWorkspaceEnabled";
import { useChatInitialLoadSettled } from "./useChatInitialLoadSettled";
import { seedSharedAttentionSummaryCache, selectLatestAttentionCounts, useCoordinatorAttentionCounts } from "./useAttentionSummary";
import { coordinatorAttentionTasksQueryKey } from "@/lib/coordinator-attention";
import { useLocation } from "@/lib/router";
import { noteServerTime, serverNow } from "@/lib/server-clock";

const MAX_TRACKED_DEADLINES = 64;
/** The pause after each of the first reads for one deadline, then after every further one. They grow with the time gone by. */
const PAUSES_MS = [1_000, 2_000, 4_000, 5_000, 5_000, 5_000, 10_000, 10_000, 15_000, 15_000];
const LATER_PAUSE_MS = 30_000;
/** The sixth read, 17 seconds after the first, replaces one that still has no answer. Until then it may just be slow. The
 * next one to do that is the twelfth, then the 24th, and so on. So each gets longer, and a slow answer arrives in the end. */
const READS_PER_LOST_READ = 6;
/** Look at the clock again this often: a timer stands still while the computer sleeps. */
const MAX_TIMER_MS = 5_000;

/** The reads this page started because one deadline passed. `notBefore` is a time on the page's stopwatch. */
interface DeadlineReads { started: number; replaceAt: number; notBefore: number; answeredAt: number }
const readsByClient = new WeakMap<QueryClient, Map<string, DeadlineReads>>();

/** Shared by every navigation on the page and kept across remounts, so together they read once. */
function deadlineReads(queryClient: QueryClient, deadlineKey: string): DeadlineReads {
  let byDeadline = readsByClient.get(queryClient);
  if (!byDeadline) readsByClient.set(queryClient, byDeadline = new Map());
  let reads = byDeadline.get(deadlineKey);
  if (!reads) {
    if (byDeadline.size >= MAX_TRACKED_DEADLINES) byDeadline.delete(byDeadline.keys().next().value!);
    byDeadline.set(deadlineKey, reads = { started: 0, replaceAt: READS_PER_LOST_READ, notBefore: 0, answeredAt: 0 });
  }
  return reads;
}

/** The cards and their number. The histories lie under the same key, but no deadline waits for them. */
const showsCards = ({ queryKey }: Query) => queryKey[2] !== "history" && queryKey.at(-1) !== "run-history";

/** Read for the next time since a deadline passed. Only the first read takes the histories along. A later one could drop
 * the older rows that a person has just asked for. */
async function readForDeadline(queryClient: QueryClient, companyId: string, reads: DeadlineReads) {
  const queryKey = queryKeys.attention(companyId);
  const first = reads.started === 0;
  reads.started += 1;
  const replaceLost = reads.started === reads.replaceAt;
  if (replaceLost) {
    reads.replaceAt *= 2;
    // `cancelRefetch` replaces a read under way only if an earlier one was answered. A page's first read has no such
    // answer, so a lost one is called off here, or every later read would only join it.
    await queryClient.cancelQueries({ queryKey, predicate: (query) => showsCards(query) && query.state.data === undefined });
  }
  await queryClient.invalidateQueries(first ? { queryKey } : { queryKey, predicate: showsCards }, { cancelRefetch: replaceLost });
}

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
  const tasks = useQuery({ queryKey: coordinatorAttentionTasksQueryKey(companyId!, userId),
    queryFn: ({ signal }) => attentionApi.taskIndex(companyId!, { signal }), enabled: false });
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
  const nextSnoozeAt = latest?.nextSnoozeAt;
  const generatedAt = latest?.generatedAt;
  // The server can hand out the same saved answer twice. Only its arrival tells the two apart.
  const answeredAt = Math.max(attention.dataUpdatedAt, tasks.dataUpdatedAt, summary.dataUpdatedAt);
  useEffect(() => {
    if (!canRead || !companyId || !nextSnoozeAt) return;
    // One deadline per viewer: the end of a snooze, or of a refused task's first hour.
    const due = Date.parse(nextSnoozeAt);
    if (!Number.isFinite(due)) return;
    noteServerTime(generatedAt);
    const reads = deadlineReads(queryClient, `${companyId}:${userId}:${nextSnoozeAt}`);
    // This answer came after the deadline and still names it. The first few times, don't sit out a long pause.
    if (reads.started > 0 && reads.started < READS_PER_LOST_READ && answeredAt !== reads.answeredAt) {
      reads.notBefore = Math.min(reads.notBefore, performance.now() + PAUSES_MS[0]);
    }
    reads.answeredAt = answeredAt;
    let timer: number;
    // The server set the deadline, so its clock says when to read, not this computer's. Then read until an answer no
    // longer names the deadline, which ends this effect. One read isn't enough: it can fail, join a read that began
    // before the deadline, or get an answer that was saved before it.
    const readWhenDue = () => {
      if (serverNow() >= due && performance.now() >= reads.notBefore) {
        reads.notBefore = performance.now() + (PAUSES_MS[reads.started] ?? LATER_PAUSE_MS);
        void readForDeadline(queryClient, companyId, reads);
      }
      const wait = Math.max(due - serverNow(), reads.notBefore - performance.now(), 0);
      timer = window.setTimeout(readWhenDue, Math.min(wait, MAX_TIMER_MS));
    };
    readWhenDue();
    return () => window.clearTimeout(timer);
  }, [canRead, companyId, userId, nextSnoozeAt, generatedAt, answeredAt, queryClient]);
  return canRead ? latest?.deskBadgeCount ?? 0 : 0;
}
