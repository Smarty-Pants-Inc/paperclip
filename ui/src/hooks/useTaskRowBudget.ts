import { useEffect, useRef, useState } from "react";

const INITIAL_ROWS = 100;
const ROW_BATCH = 150;
// Room for a day of Inbox visits, one count each, without dropping the count of a task list.
const MAX_REMEMBERED = 500;
const rememberedBudgets = new Map<string, number>();

export interface RowBudgetOptions {
  /** Rows in the first frame. */
  initial?: number;
  /** Rows added each time the end of the drawn rows comes near. */
  batch?: number;
  /** How far below the visible area the end counts as near, as an IntersectionObserver margin. */
  ahead?: string;
  /** The name the number of rows is remembered under. Default: the view, which its next opening shares. */
  rememberAs?: string;
  /** Start from the remembered number of rows. Default true. */
  restore?: boolean;
}

/** Bound React work across the whole tree. A view/filter change resets the
 * budget; paging and background changes retain every already revealed row. */
export function useTaskRowBudget(rowIds: readonly string[], viewKey: string, options: RowBudgetOptions = {}) {
  const { initial = INITIAL_ROWS, batch = ROW_BATCH, ahead = "0px", rememberAs = viewKey, restore = true } = options;
  const key = rowIds.join("\0");
  const openingLimit = () => (restore ? rememberedBudgets.get(rememberAs) : undefined) ?? initial;
  const [budget, setBudget] = useState(() => ({ viewKey, key, ids: rowIds, limit: openingLimit() }));
  const sameView = budget.viewKey === viewKey;
  let limit = sameView ? budget.limit : openingLimit();
  if (sameView && budget.key !== key) {
    const revealed = new Set(budget.ids.slice(0, budget.limit));
    // Older pages can sort before existing rows. Keep the last revealed row
    // inside the new prefix rather than assuming that fetched pages append.
    rowIds.forEach((id, index) => { if (revealed.has(id)) limit = Math.max(limit, index + 1); });
  }
  const hasMore = rowIds.length > limit;
  const sentinel = useRef<HTMLDivElement>(null);
  const loadMore = () => setBudget({ viewKey, key, ids: rowIds, limit: limit + batch });
  const loadAll = () => setBudget({ viewKey, key, ids: rowIds, limit: Math.max(limit, rowIds.length) });

  useEffect(() => {
    if (!sameView || budget.key !== key || budget.limit !== limit) setBudget({ viewKey, key, ids: rowIds, limit });
    // Remember only presentation counts, never records. Reopening the same view
    // has its previous height before the shell restores the reading position.
    rememberedBudgets.delete(rememberAs);
    rememberedBudgets.set(rememberAs, limit);
    if (rememberedBudgets.size > MAX_REMEMBERED) rememberedBudgets.delete(rememberedBudgets.keys().next().value!);
  }, [viewKey, rememberAs, key, sameView, budget.key, budget.limit, limit, rowIds]);

  useEffect(() => {
    const element = sentinel.current;
    if (!hasMore || !element || typeof IntersectionObserver === "undefined") return;
    let root = element.parentElement;
    while (root && root !== document.body) {
      const style = window.getComputedStyle(root);
      if (["auto", "scroll", "overlay"].includes(style.overflowY) && root.scrollHeight > root.clientHeight) break;
      root = root.parentElement;
    }
    const observer = new IntersectionObserver(entries => {
      if (entries.some(entry => entry.isIntersecting)) setBudget({ viewKey, key, ids: rowIds, limit: limit + batch });
    }, { root: root === document.body ? null : root, rootMargin: `0px 0px ${ahead} 0px` });
    observer.observe(element);
    return () => observer.disconnect();
  }, [hasMore, viewKey, key, limit, rowIds, batch, ahead]);

  return { limit, hasMore, sentinel, loadMore, loadAll };
}
