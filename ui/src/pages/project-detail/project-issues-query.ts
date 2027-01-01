import { useCallback, useEffect, useMemo, useState } from "react";
import { hashKey, useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { useStreamlinedUiEnabled } from "../../hooks/useStreamlinedUiEnabled";
import type { WholeIssueCollection } from "../../lib/issue-collection-need";
import { getNextIssuesPageOffset, mergeIssuePagesStable } from "../../lib/issue-pages";
import { issuesApi } from "../../api/issues";
import type { ProjectWorkspaceLinkedIssue } from "../../lib/project-workspaces-tab";
import { queryKeys } from "../../lib/queryKeys";

export const PROJECT_ISSUES_STALE_TIME_MS = 30_000;

const PROJECT_TASKS_FIRST_PAGE_SIZE = 100;
const PROJECT_TASKS_NEXT_PAGE_SIZE = 500;

/** A small first page draws soon; larger later pages keep a whole-project view to few reads. */
function projectTasksPageSize(offset: number) {
  return offset === 0 ? PROJECT_TASKS_FIRST_PAGE_SIZE : PROJECT_TASKS_NEXT_PAGE_SIZE;
}

export function useProjectTasks(
  companyId: string | null | undefined,
  projectId: string | null,
  showAgentCreatedTasks: boolean,
  active: boolean,
) {
  const enabled = Boolean(active && companyId && projectId);
  const queryClient = useQueryClient();
  const { enabled: streamlinedUiEnabled } = useStreamlinedUiEnabled();
  const projection = streamlinedUiEnabled ? "index" as const : undefined;
  const projectTasksKey = [...queryKeys.issues.listByProject(companyId ?? "__none__", projectId ?? "__none__"), showAgentCreatedTasks, projection ?? "compact"];
  const filters = { projectId: projectId!, projection, includeRoutineExecutions: true, includeAgentCreatedTasks: showAgentCreatedTasks };
  const pageKey = [...projectTasksKey, "paged"];
  const issuesQuery = useInfiniteQuery({
    queryKey: pageKey,
    queryFn: ({ pageParam, signal }) => issuesApi.listCompact(companyId!, {
      ...filters,
      limit: projectTasksPageSize(pageParam),
      offset: pageParam,
      sortField: "updated",
      sortDir: "desc",
    }, { signal }),
    initialPageParam: 0,
    getNextPageParam: (lastPage, _pages, offset) => getNextIssuesPageOffset(lastPage.length, offset, projectTasksPageSize(offset)),
    enabled,
    staleTime: PROJECT_ISSUES_STALE_TIME_MS,
    refetchOnWindowFocus: false,
  });
  // fetchNextPage with cancelRefetch: false joins an in-flight refresh instead of
  // advancing. Keep one request for this collection until its refresh settles.
  const { fetchNextPage, hasNextPage, isFetching, isFetchingNextPage, isRefetchError } = issuesQuery;
  const scope = hashKey(pageKey);
  const [pending, setPending] = useState<string | null>(null);
  const loadMoreIssues = useCallback(() => {
    if (!isFetchingNextPage) setPending(scope);
  }, [isFetchingNextPage, scope]);
  useEffect(() => {
    if (pending === null) return;
    if (enabled && pending === scope && isFetching) return;
    setPending(null);
    if (enabled && pending === scope && hasNextPage && !isRefetchError) {
      void fetchNextPage({ cancelRefetch: false });
    }
  }, [pending, scope, enabled, isFetching, hasNextPage, isRefetchError, fetchNextPage]);

  // Offsets by last update are fine for scrolling, but an edit can move an unread task ahead of the
  // offset, so a scroll to the end does not prove that every task is in. A single short page does.
  const firstPage = issuesQuery.data?.pages[0];
  const onlyPage = useMemo(() => firstPage && firstPage.length < PROJECT_TASKS_FIRST_PAGE_SIZE
    // In the order of the whole read, which decides between equal sort values.
    ? [...firstPage].sort((a, b) => (a.id < b.id ? -1 : 1)) as Issue[]
    : undefined, [firstPage]);
  // Start after the first page commits. Even an unfiltered list needs later
  // parents and live descendants. Never publish an intermediate ID page.
  const everyTaskQuery = useQuery({
    queryKey: [...projectTasksKey, "every-task"],
    queryFn: ({ signal }) => issuesApi.listAllCompact(companyId!, filters, { signal }) as Promise<Issue[]>,
    enabled: enabled && firstPage !== undefined && onlyPage === undefined,
    staleTime: PROJECT_ISSUES_STALE_TIME_MS,
    refetchOnWindowFocus: false,
  });
  const everyTask = onlyPage ?? everyTaskQuery.data;
  const { refetch: refetchEveryTask } = everyTaskQuery;
  const wholeCollection = useMemo(() => ({
    issues: everyTask,
    isFetching: everyTaskQuery.isFetching,
    error: onlyPage ? null : everyTaskQuery.error,
    retry: () => { void refetchEveryTask(); },
  }), [everyTask, onlyPage, everyTaskQuery.isFetching, everyTaskQuery.error, refetchEveryTask]);

  // Finishing an auxiliary read must not replace the rows being scrolled.
  const pageRows = useMemo(
    () => issuesQuery.data && mergeIssuePagesStable(issuesQuery.data.pages) as Issue[],
    [issuesQuery.data],
  );
  const issues = pageRows ?? everyTask ?? [];
  // The workspace index is unfiltered and must never contain an offset page.
  const updatedAt = onlyPage ? issuesQuery.dataUpdatedAt : everyTaskQuery.dataUpdatedAt;
  useEffect(() => {
    if (!enabled || !showAgentCreatedTasks || !everyTask) return;
    const { queryKey } = projectWorkspaceIssuesQueryOptions(companyId, projectId);
    if ((queryClient.getQueryState(queryKey)?.dataUpdatedAt ?? 0) < updatedAt) {
      queryClient.setQueryData(queryKey, everyTask, { updatedAt });
    }
  }, [companyId, projectId, enabled, showAgentCreatedTasks, everyTask, updatedAt, queryClient]);

  return { issuesQuery, everyTaskQuery, wholeCollection, issues, loadMoreIssues, loadingMore: pending === scope || isFetchingNextPage };
}

/**
 * The current style's rows carry no description, but the board searches its rows in the browser. The first search
 * there reads the descriptions once and joins them to the rows by id.
 */
export function useBoardSearchCollection(
  companyId: string,
  projectId: string,
  showAgentCreatedTasks: boolean,
  wholeCollection: WholeIssueCollection,
  searching: boolean,
): WholeIssueCollection {
  const { enabled: streamlinedUiEnabled } = useStreamlinedUiEnabled();
  const { issues } = wholeCollection;
  const enabled = searching && streamlinedUiEnabled && issues !== undefined;
  const { data, isFetching, error, refetch } = useQuery({
    queryKey: [...queryKeys.issues.listByProject(companyId, projectId), showAgentCreatedTasks, "board-search"],
    queryFn: ({ signal }) => issuesApi.listAllCompact(companyId, {
      projectId, includeRoutineExecutions: true, includeAgentCreatedTasks: showAgentCreatedTasks,
    }, { signal }),
    enabled,
    staleTime: PROJECT_ISSUES_STALE_TIME_MS,
    refetchOnWindowFocus: false,
  });
  return useMemo(() => {
    if (!enabled || !issues) return wholeCollection;
    const descriptions = new Map(data?.map((issue) => [issue.id, issue.description]));
    return {
      issues: data ? issues.map((issue) => ({ ...issue, description: descriptions.get(issue.id) ?? null })) : issues,
      matchesPending: data === undefined,
      isFetching: isFetching || wholeCollection.isFetching,
      error: error ?? wholeCollection.error,
      retry: () => {
        if (error) void refetch();
        if (wholeCollection.error) wholeCollection.retry();
      },
    };
  }, [enabled, issues, data, isFetching, error, refetch, wholeCollection]);
}

export function projectWorkspaceIssuesQueryOptions(
  companyId: string | null | undefined,
  projectId: string | null | undefined,
) {
  return {
    queryKey: [...queryKeys.issues.listByProject(companyId ?? "__none__", projectId ?? "__none__"), true, "index"] as const,
    queryFn: ({ signal }: { signal?: AbortSignal }): Promise<readonly ProjectWorkspaceLinkedIssue[]> =>
      issuesApi.listAll(companyId!, { projectId: projectId!, includeRoutineExecutions: true, includeAgentCreatedTasks: true, projection: "index" }, { signal }),
    staleTime: PROJECT_ISSUES_STALE_TIME_MS,
    refetchOnWindowFocus: false as const,
  };
}
