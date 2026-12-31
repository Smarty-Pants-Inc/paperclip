import type { Issue } from "@paperclipai/shared";
import { countActiveIssueFilters, type IssueFilterState } from "./issue-filters";
import type { IssueSort } from "./issue-sort";

/**
 * How much of a paged collection a view must read to be right.
 * - `page`: newest-first rows, or rows the list reads for itself. Pages follow the scroll.
 * - `filter_options`: the same rows, with the filter menu open. It offers the creators of every row.
 * - `every_row`: a filter can match on any page. Keep existing matches, but defer the empty state.
 * - `every_row_first`: a grouping or another sort can place a later page's task first.
 */
export type IssueCollectionNeed = "page" | "filter_options" | "every_row" | "every_row_first";

/** The whole of a collection whose owner pages it. Without one, the list's `issues` are the collection. */
export interface WholeIssueCollection {
  /** Every row once all of them are read, and still while a later read of them runs or fails. */
  issues: Issue[] | undefined;
  isFetching: boolean;
  error: unknown;
  retry: () => void;
  onNeedChange: (need: IssueCollectionNeed) => void;
}

export function issueCollectionNeed(
  view: IssueFilterState & IssueSort & { groupBy: string },
  options: { readsOwnRows: boolean; agentCreatedVisibilityFilter: boolean; filterMenuOpen: boolean },
): IssueCollectionNeed {
  const page = options.filterMenuOpen ? "filter_options" : "page";
  if (options.readsOwnRows) return page;
  if (view.groupBy !== "none" || view.sortField !== "updated" || view.sortDir !== "desc") return "every_row_first";
  // The server applies the agent-created filter itself, so it alone needs no further page.
  const filters = countActiveIssueFilters(view, options.agentCreatedVisibilityFilter)
    - (options.agentCreatedVisibilityFilter && !view.showAgentCreatedTasks ? 1 : 0);
  return filters > 0 ? "every_row" : page;
}
