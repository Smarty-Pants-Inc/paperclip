import type { Issue } from "@paperclipai/shared";
import { countActiveIssueFilters, type IssueFilterState } from "./issue-filters";
import type { IssueSort } from "./issue-sort";

/**
 * How much of a paged collection a view must read to be right.
 * - `page`: newest-first rows, or rows the list reads for itself. Pages follow the scroll.
 * - `every_row`: a filter can match on any page. Keep existing matches, but defer the empty state.
 * - `every_row_first`: a grouping or another sort can place a later page's task first, and a board counts its columns.
 */
export type IssueCollectionNeed = "page" | "every_row" | "every_row_first";

/** The whole of a collection whose owner pages it. Without one, the list's `issues` are the collection. */
export interface WholeIssueCollection {
  /** Every row once all of them are read, and still while a later read of them runs or fails. */
  issues: Issue[] | undefined;
  /** What a search looks through is still being read: matches may show, but no match is not final yet. */
  matchesPending?: boolean;
  isFetching: boolean;
  error: Error | null;
  retry: () => void;
}

export function issueCollectionNeed(
  view: IssueFilterState & IssueSort & { groupBy: string; viewMode: string },
  options: { readsOwnRows: boolean; agentCreatedVisibilityFilter: boolean },
): IssueCollectionNeed {
  if (options.readsOwnRows) return "page";
  if (view.viewMode === "board") return "every_row_first";
  if (view.groupBy !== "none" || view.sortField !== "updated" || view.sortDir !== "desc") return "every_row_first";
  // The server applies the agent-created filter itself, so it alone needs no further page.
  const filters = countActiveIssueFilters(view, options.agentCreatedVisibilityFilter)
    - (options.agentCreatedVisibilityFilter && !view.showAgentCreatedTasks ? 1 : 0);
  return filters > 0 ? "every_row" : "page";
}
