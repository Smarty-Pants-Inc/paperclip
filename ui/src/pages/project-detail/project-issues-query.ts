import { useCallback, useEffect, useMemo, useState } from "react";
import { useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { useStreamlinedUiEnabled } from "../../hooks/useStreamlinedUiEnabled";
import type { IssueCollectionNeed } from "../../lib/issue-collection-need";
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
  workspaceProbe: boolean,
) {
  const enabled = Boolean(active && companyId && projectId);
  const queryClient = useQueryClient();
  const { enabled: streamlinedUiEnabled } = useStreamlinedUiEnabled();
  const projection = streamlinedUiEnabled ? "index" as const : undefined;
  const projectTasksKey = [...queryKeys.issues.listByProject(companyId ?? "__none__", projectId ?? "__none__"), showAgentCreatedTasks, projection ?? "compact"];
  const filters = { projectId: projectId!, projection, includeRoutineExecutions: true, includeAgentCreatedTasks: showAgentCreatedTasks };
  const issuesQuery = useInfiniteQuery({
    queryKey: [...projectTasksKey, "paged"],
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
  });
  const { fetchNextPage } = issuesQuery;
  const loadMoreIssues = useCallback(() => { void fetchNextPage({ cancelRefetch: false }); }, [fetchNextPage]);

  // Offsets by last update are fine for scrolling, but an edit can move an unread task ahead of the
  // offset, so a scroll to the end does not prove that every task is in. A single short page does.
  const firstPage = issuesQuery.data?.pages[0];
  const onlyPage = useMemo(() => firstPage && firstPage.length < PROJECT_TASKS_FIRST_PAGE_SIZE
    // In the order of the whole read, which decides between equal sort values.
    ? [...firstPage].sort((a, b) => (a.id < b.id ? -1 : 1)) as Issue[]
    : undefined, [firstPage]);
  const [collectionNeed, setCollectionNeed] = useState<IssueCollectionNeed>("page");
  // Sorts, groupings, filters and the filter menu work on every task. One query reads them all, so the
  // rows on screen stay until a refresh has every new one, however many pages that takes or if it fails.
  const everyTaskQuery = useQuery({
    queryKey: [...projectTasksKey, "every-task"],
    queryFn: ({ signal }) => issuesApi.listAllCompact(companyId!, filters, { signal }) as Promise<Issue[]>,
    // Once read, it follows live changes, so a later sort or filter does not start from an old list.
    enabled: (query) => enabled && (workspaceProbe || collectionNeed !== "page" || query.state.data !== undefined),
    initialData: () => onlyPage,
    initialDataUpdatedAt: issuesQuery.dataUpdatedAt,
  });
  const everyTask = everyTaskQuery.data ?? onlyPage;
  const { refetch: refetchEveryTask } = everyTaskQuery;
  const wholeCollection = useMemo(() => ({
    issues: everyTask,
    isFetching: everyTaskQuery.isFetching,
    error: everyTaskQuery.error,
    retry: () => { void refetchEveryTask(); },
    onNeedChange: setCollectionNeed,
  }), [everyTask, everyTaskQuery.isFetching, everyTaskQuery.error, refetchEveryTask]);

  const issues = useMemo(
    () => (issuesQuery.data ? mergeIssuePagesStable(issuesQuery.data.pages) as Issue[] : everyTask ?? []),
    [issuesQuery.data, everyTask],
  );
  // The workspace index is unfiltered and must never contain an offset page.
  const updatedAt = everyTaskQuery.data ? everyTaskQuery.dataUpdatedAt : issuesQuery.dataUpdatedAt;
  useEffect(() => {
    if (!enabled || !showAgentCreatedTasks || !everyTask) return;
    const { queryKey } = projectWorkspaceIssuesQueryOptions(companyId, projectId);
    if ((queryClient.getQueryState(queryKey)?.dataUpdatedAt ?? 0) < updatedAt) {
      queryClient.setQueryData(queryKey, everyTask, { updatedAt });
    }
  }, [companyId, projectId, enabled, showAgentCreatedTasks, everyTask, updatedAt, queryClient]);

  return { issuesQuery, everyTaskQuery, wholeCollection, issues, loadMoreIssues, onlyPage };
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
