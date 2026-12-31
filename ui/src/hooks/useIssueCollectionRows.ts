import { useMemo } from "react";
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
  const need = issueCollectionNeed(view, options);
  // Lookups are independent of the rows drawn. Keep both snapshots when a
  // refresh of one finishes first; the newer copy of a task wins by ID.
  const wholeIssues = whole?.issues;
  const lookupIssues = useMemo(() => {
    if (!wholeIssues || wholeIssues === pages.issues) return pages.issues;
    const byId = new Map(wholeIssues.map((issue) => [issue.id, issue]));
    for (const issue of pages.issues) {
      const known = byId.get(issue.id);
      if (!known || known.updatedAt <= issue.updatedAt) byId.set(issue.id, issue);
    }
    return [...byId.values()];
  }, [wholeIssues, pages.issues]);
  const rowsMissing = whole !== undefined && wholeIssues === undefined;
  const drawsWhole = whole !== undefined && (need === "every_row" || need === "every_row_first");
  // A large project's board reads its own columns. While they load it shows and counts these rows, never one page.
  const showsWhole = drawsWhole || view.viewMode === "board";
  return {
    issues: (showsWhole ? wholeIssues : undefined) ?? pages.issues,
    tieBreak: drawsWhole && view.viewMode === "list" && view.sortField === "updated" && view.sortDir === "desc" ? newestFirstTieBreak : undefined,
    lookupIssues,
    detailsFailure: !drawsWhole && whole?.error ? whole : undefined,
    creatorsPending: whole && (rowsMissing || whole.error) ? { error: whole.error, retry: whole.retry } : undefined,
    /** A later row can belong first, so no row may show yet. */
    waitingForOrder: rowsMissing && need === "every_row_first",
    /** A later row can match, so no match yet is not "no match". */
    waitingForMatch: (rowsMissing && need === "every_row") || (drawsWhole && Boolean(whole.matchesPending)),
    ...(drawsWhole ? {
      hasMoreIssues: false,
      // A refresh of rows already on screen is not worth a line; a retry is.
      isLoadingMoreIssues: whole.isFetching && (rowsMissing || Boolean(whole.matchesPending) || Boolean(whole.error)),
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
