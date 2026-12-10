import type { QueryClient } from "@tanstack/react-query";
import type { ActivityEvent, Issue, IssueComment, IssueRecentComments } from "@paperclipai/shared";
import { activityApi, type RunForIssue } from "@/api/activity";
import { detachInflightGet } from "@/api/client";
import { heartbeatsApi } from "@/api/heartbeats";
import { issuesApi } from "@/api/issues";
import { prefetchIssueIdBatches } from "@/hooks/useIssueIdBatches";
import { readFromIssueChatBootstrap } from "@/lib/issue-chat-bootstrap";
import { isLiveRunStatus } from "@/lib/liveIssueIds";
import { isRestoredSavedRead } from "@/lib/persisted-query-cache";
import { queryKeys } from "@/lib/queryKeys";

// The compact task chat reveals its first frame only after these reads settle
// (see `initialHistoryPending` in IssueDetail). The page and navigation prefetch
// both build them here, so a prefetch fills exactly the keys the page reads.

export interface RecentIssueRunWindow {
  runs: RunForIssue[];
  hasEarlierRuns: boolean;
  earlierRun?: Pick<RunForIssue, "runId" | "status" | "resultJson"> | null;
}

export function recentIssueActivityQueryKey(issueRef: string) {
  return [...queryKeys.issues.activity(issueRef), "recent"] as const;
}

export function recentIssueRunWindowQueryKey(issueRef: string) {
  return [...queryKeys.issues.runs(issueRef), "recent-window"] as const;
}

// Runs a person stopped on this page, by history ref, until their row is no longer live. The compact window keeps only
// the newest run and the runs it already shows; a stopped run older than a newer linked run would fall out of it.
const stoppedRunIdsByRef = new Map<string, Set<string>>();

/** A Stop changed the run's row on the server. Read both history shapes again, from requests sent after it. */
export function rereadRunHistory(client: QueryClient, ref: string, stoppedRunId?: string) {
  if (stoppedRunId) stoppedRunIdsByRef.set(ref, new Set([...(stoppedRunIdsByRef.get(ref) ?? []), stoppedRunId]));
  // The next history read must not join a request sent before the Stop.
  detachInflightGet(`/issues/${ref}/runs?view=recent`);
  detachInflightGet(`/issues/${ref}/runs`);
  const recent = recentIssueRunWindowQueryKey(ref);
  // A first read in flight was sent before the Stop, and invalidation only joins it. Let it land, then read again;
  // a read already started by then was sent after the Stop, so join it rather than end it.
  const afterFirstReads = [queryKeys.issues.runs(ref), recent].flatMap((queryKey) => {
    const query = client.getQueryCache().find({ queryKey, exact: true });
    return query && query.state.data === undefined && query.state.fetchStatus === "fetching" && query.promise
      ? [query.promise.catch(() => undefined).then(() => client.invalidateQueries({ queryKey, exact: true }, { cancelRefetch: false }))]
      : [];
  });
  // More messages open: nobody watches the recent window, but the thread still falls back to its rows.
  void client.refetchQueries({ queryKey: recent, exact: true, type: "inactive" });
  return Promise.all([client.invalidateQueries({ queryKey: queryKeys.issues.runs(ref) }), ...afterFirstReads]);
}

/** Base key of the batched input facts for the comments in the chat window. */
export function issueCommentInputFactsQueryKey(issueRef: string) {
  return ["issues", "comment-inputs", issueRef] as const;
}

/** New IDs get their first read from useIssueIdBatches. A later receipt refreshes its existing batch. */
export function invalidateCommentInputFacts(client: QueryClient, ref: string, commentId: string | null) {
  const key = issueCommentInputFactsQueryKey(ref);
  const batches = client.getQueryData<string[][]>([...key, "batch-ids"]);
  const batch = commentId && batches?.find(ids => ids.includes(commentId));
  if (commentId && !batch) return;
  const filters = batch ? { queryKey: [...key, "batch", batch], exact: true } : { queryKey: [...key, "batch"] };
  // An initial read already in flight can predate this receipt. Invalidation alone would join it.
  void client.cancelQueries(filters);
  void client.invalidateQueries(filters);
}

/** The saved (not optimistic) comment ids whose input facts the chat reads, sorted. */
export function issueInputCommentIds(comments: readonly IssueComment[]) {
  return comments
    .filter((comment) => !("clientStatus" in comment) || !comment.clientStatus)
    .map((comment) => comment.id)
    .sort();
}

/**
 * Warm the input facts of the recent comments already in cache, under the
 * batch keys that `useIssueIdBatches` reads in the chat.
 */
export function prefetchIssueCommentInputFacts(queryClient: QueryClient, issueRef: string, staleTime: number) {
  const recent = queryClient.getQueryData<IssueRecentComments>([...queryKeys.issues.comments(issueRef), "recent"]);
  return prefetchIssueIdBatches(
    queryClient,
    issueCommentInputFactsQueryKey(issueRef),
    issueInputCommentIds(recent?.comments ?? []),
    (ids) => activityApi.inputFactsForIssue(issueRef, ids),
    staleTime,
  );
}

/** Recent activity, merged with events already observed while the task is open. */
export async function fetchRecentIssueActivity(queryClient: QueryClient, issueRef: string) {
  const key = recentIssueActivityQueryKey(issueRef);
  // Restored (saved) events are replaced by the first read, never merged.
  const cached = isRestoredSavedRead(queryClient, key) ? undefined : queryClient.getQueryData<ActivityEvent[]>(key);
  // A cold open may already have this in a loading bootstrap; a refresh asks the server.
  const recent = cached
    ? await activityApi.recentForIssue(issueRef)
    : await readFromIssueChatBootstrap(queryClient, recentIssueActivityQueryKey(issueRef), issueRef, (item) => item.recentActivity, () => activityApi.recentForIssue(issueRef));
  const previous = cached ?? [];
  return [...new Map([...previous, ...recent].map((event) => [event.id, event])).values()];
}

/** The latest run, plus every run observed while the task is open. */
export async function fetchRecentIssueRunWindow(
  queryClient: QueryClient,
  issueRef: string,
  options: { conversationMode?: boolean } = {},
): Promise<RecentIssueRunWindow> {
  const key = recentIssueRunWindowQueryKey(issueRef);
  // A restored (saved) window is replaced by the first read, never merged.
  const previousWindow = isRestoredSavedRead(queryClient, key) ? undefined : queryClient.getQueryData<RecentIssueRunWindow>(key);
  let recent = previousWindow
    ? await activityApi.recentRunsForIssue(issueRef)
    : await readFromIssueChatBootstrap(queryClient, key, issueRef, (item) => item.recentRuns, () => activityApi.recentRunsForIssue(issueRef));
  let previous = previousWindow?.runs ?? [];
  let reconciledFullHistory = false;
  if (previous.some((run) =>
    (run.status === "running" || run.status === "queued") && !recent.some((next) => next.runId === run.runId),
  )) {
    // After a reconnect, several turns may have completed beyond the small
    // window. Reconcile watched runs once against authoritative summaries.
    recent = options.conversationMode
      ? await activityApi.runsByIdsForIssue(issueRef, [...new Set([...previous.map(run => run.runId), ...recent.map(run => run.runId)])])
      : await activityApi.runsForIssue(issueRef);
    reconciledFullHistory = true;
    const existingRunIds = new Set(recent.map((run) => run.runId));
    previous = previous.filter((run) => existingRunIds.has(run.runId));
  }
  // A run a person stopped here stays in the window, with the server's row: from this read when it is in it (the window
  // otherwise keeps only the newest), else read by ID. Until it is no longer live.
  const stopped = stoppedRunIdsByRef.get(issueRef);
  if (stopped?.size) {
    const missing = [...stopped].filter((runId) => !recent.some((run) => run.runId === runId));
    const rows = [...recent.filter((run) => stopped.has(run.runId)), ...(missing.length ? await activityApi.runsByIdsForIssue(issueRef, missing) : [])];
    previous = [...previous.filter((run) => !rows.some((row) => row.runId === run.runId)), ...rows];
    for (const row of rows) if (!isLiveRunStatus(row.status)) stopped.delete(row.runId);
  }
  return buildRecentIssueRunWindow(recent, previous, reconciledFullHistory ? false : previousWindow?.hasEarlierRuns === true, reconciledFullHistory ? null : previousWindow?.earlierRun);
}

/**
 * The run window for a `/runs?view=recent` answer. `previous` holds runs
 * already observed while the task is open; a cold open passes none.
 */
export function buildRecentIssueRunWindow(
  recent: RunForIssue[],
  previous: RunForIssue[] = [],
  previouslyHadEarlierRuns = false,
  previousEarlierRun?: RecentIssueRunWindow["earlierRun"],
): RecentIssueRunWindow {
  // The second row refreshes a just-finished predecessor. Start with only
  // the latest run, then keep every run observed while this task is open.
  const visible = new Set([...previous.map((run) => run.runId), ...recent.slice(0, 1).map((run) => run.runId)]);
  const omitted = recent.find((run) => !visible.has(run.runId));
  const retained = recent.length >= 2 && previouslyHadEarlierRuns;
  const window: RecentIssueRunWindow = {
    runs: [...new Map([...previous, ...recent].filter((run) => visible.has(run.runId)).map((run) => [run.runId, run])).values()],
    // A first run is already visible. The disclosure needs evidence of an
    // omitted run, and must retain that evidence as later turns arrive.
    hasEarlierRuns: !!omitted || retained,
  };
  const earlierRun = omitted ? { runId: omitted.runId, status: omitted.status, resultJson: omitted.resultJson } : retained ? previousEarlierRun : undefined;
  if (earlierRun) window.earlierRun = earlierRun;
  return window;
}

/** Prefetched answers for live state stay usable only briefly. */
const LIVE_STATE_PREFETCH_STALE_TIME_MS = 5_000;

/**
 * Warm the reads that gate the compact chat's first frame, so a task the person
 * is about to open renders from cache. Comments and the core issue are warmed by
 * `prefetchIssueDetailForNavigation`; this adds the rest of the gate.
 */
export function prefetchIssueChatHistory(
  queryClient: QueryClient,
  issueRef: string,
  options: {
    issue?: Pick<Issue, "status" | "executionRunId" | "conversationAgentId"> | null;
    staleTime: number;
  },
) {
  const { staleTime } = options;
  // Same mode as the page, so a reconnect reconciles only the watched runs.
  const conversationMode = !!options.issue?.conversationAgentId;
  const reads: Promise<unknown>[] = [
    queryClient.prefetchQuery({
      queryKey: recentIssueActivityQueryKey(issueRef),
      queryFn: () => fetchRecentIssueActivity(queryClient, issueRef),
      staleTime,
    }),
    queryClient.prefetchQuery({
      queryKey: recentIssueRunWindowQueryKey(issueRef),
      queryFn: () => fetchRecentIssueRunWindow(queryClient, issueRef, { conversationMode }),
      staleTime,
    }),
    queryClient.prefetchQuery({
      queryKey: queryKeys.issues.interactions(issueRef),
      queryFn: () => issuesApi.listInteractions(issueRef),
      staleTime,
    }),
    queryClient.prefetchQuery({
      queryKey: queryKeys.issues.attachments(issueRef),
      queryFn: () => issuesApi.listAttachments(issueRef),
      staleTime,
    }),
    queryClient.prefetchQuery({
      queryKey: queryKeys.issues.liveRuns(issueRef),
      queryFn: () => heartbeatsApi.liveRunsForIssue(issueRef),
      staleTime: LIVE_STATE_PREFETCH_STALE_TIME_MS,
    }),
  ];
  // The page reads the active run only for work that is running.
  if (options.issue && (options.issue.executionRunId || options.issue.status === "in_progress")) {
    reads.push(queryClient.prefetchQuery({
      queryKey: queryKeys.issues.activeRun(issueRef),
      queryFn: () => heartbeatsApi.activeRunForIssue(issueRef),
      staleTime: LIVE_STATE_PREFETCH_STALE_TIME_MS,
    }));
  }
  return Promise.all(reads);
}
