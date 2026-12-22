import { useEffect, useRef, useState } from "react";

const INITIAL_ROWS = 100;
const ROW_BATCH = 150;
const rememberedBudgets = new Map<string, number>();

export interface RowBudgetOptions {
  /** Rows in the first frame. */
  initial?: number;
  /** Rows added each time the end of the drawn rows comes near. */
  batch?: number;
  /** How far below the visible area the end counts as near, as an IntersectionObserver margin. */
  ahead?: string;
  /** Start from the rows this view had when it was last open. Default true. */
  restore?: boolean;
}

/** Bound React work across the whole tree. A view/filter change resets the
 * budget; paging and background changes retain every already revealed row. */
export function useTaskRowBudget(rowIds: readonly string[], viewKey: string, options: RowBudgetOptions = {}) {
  const { initial = INITIAL_ROWS, batch = ROW_BATCH, ahead = "0px", restore = true } = options;
  const key = rowIds.join("\0");
  const openingLimit = () => (restore ? rememberedBudgets.get(viewKey) : undefined) ?? initial;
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
    rememberedBudgets.delete(viewKey);
    rememberedBudgets.set(viewKey, limit);
    if (rememberedBudgets.size > 50) rememberedBudgets.delete(rememberedBudgets.keys().next().value!);
  }, [viewKey, key, sameView, budget.key, budget.limit, limit, rowIds]);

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
