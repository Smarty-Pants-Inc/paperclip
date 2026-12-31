import { useEffect, useMemo, useState } from "react";
import type { Issue } from "@paperclipai/shared";
import { issueCollectionNeed, type WholeIssueCollection } from "../lib/issue-collection-need";

/** The newest-first pages read so far, and the state of reading more. */
interface IssuePages {
  issues: Issue[];
  hasMore: boolean;
  isLoadingMore: boolean;
  error: unknown;
  retry: (() => void) | undefined;
}

// Match issueListOrderBy after last activity. The whole read arrives in ascending ID order.
function newestFirstTieBreak(a: Issue, b: Issue) {
  if (a.updatedAt < b.updatedAt) return 1;
  if (a.updatedAt > b.updatedAt) return -1;
  return a.id < b.id ? 1 : a.id > b.id ? -1 : 0;
}

/**
 * Which rows a list draws: the pages read so far, or the whole collection once
 * the view needs every row. It follows the view being rendered, so a changed
 * sort never shows the previous view's rows for a frame.
 */
export function useIssueCollectionRows(
  view: Parameters<typeof issueCollectionNeed>[0],
  options: { readsOwnRows: boolean; agentCreatedVisibilityFilter: boolean },
  pages: IssuePages,
  whole: WholeIssueCollection | undefined,
) {
  const [filterMenuOpen, setFilterMenuOpen] = useState(false);
  const need = issueCollectionNeed(view, { ...options, filterMenuOpen });
  const onNeedChange = whole?.onNeedChange;
  useEffect(() => {
    onNeedChange?.(need);
  }, [onNeedChange, need]);

  // The pages can refresh ahead of the whole list. The menu deduplicates by creator.
  const wholeIssues = whole?.issues;
  const filterOptionIssues = useMemo(
    () => wholeIssues && wholeIssues !== pages.issues ? wholeIssues.concat(pages.issues) : pages.issues,
    [wholeIssues, pages.issues],
  );
  const rowsMissing = whole !== undefined && wholeIssues === undefined;
  const drawsWhole = whole !== undefined && (need === "every_row" || need === "every_row_first");
  return {
    issues: (drawsWhole ? wholeIssues : undefined) ?? pages.issues,
    tieBreak: drawsWhole && view.sortField === "updated" && view.sortDir === "desc" ? newestFirstTieBreak : undefined,
    filterOptionIssues,
    creatorsPending: whole && (rowsMissing || whole.error) ? { error: whole.error, retry: whole.retry } : undefined,
    /** A later row can belong first, so no row may show yet. */
    waitingForOrder: rowsMissing && need === "every_row_first",
    /** A later row can match, so no match yet is not "no match". */
    waitingForMatch: rowsMissing && need === "every_row",
    setFilterMenuOpen,
    ...(drawsWhole ? {
      hasMoreIssues: false,
      // A refresh of rows already on screen is not worth a line; a retry is.
      isLoadingMoreIssues: whole.isFetching && (rowsMissing || Boolean(whole.error)),
      loadMoreIssuesError: whole.error,
      onRetryLoadMoreIssues: whole.retry,
    } : {
      hasMoreIssues: pages.hasMore && !options.readsOwnRows,
      isLoadingMoreIssues: pages.isLoadingMore,
      loadMoreIssuesError: options.readsOwnRows ? null : pages.error,
      onRetryLoadMoreIssues: pages.retry,
    }),
  };
}
