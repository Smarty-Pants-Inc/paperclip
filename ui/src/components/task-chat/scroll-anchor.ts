/** Keep a reading position by logical row identity, not total scroll height. */
export interface ThreadScrollAnchor {
  id: string;
  top: number;
  /** The row that contains this one; used when this row is no longer drawn. */
  outer?: ThreadScrollAnchor;
}

// IDs are opaque and need not be safe CSS selectors.
function rowsWithId(scope: Element, id: string) {
  return [...scope.querySelectorAll<HTMLElement>("[data-thread-anchor]")]
    .filter((candidate) => candidate.dataset.threadAnchor === id);
}

/** A row with this attribute keeps its identity when it moves to another turn. */
const THREAD_ANCHOR_MOVES_ATTRIBUTE = "data-thread-anchor-moves";

function drawn(row: HTMLElement) {
  return row.getBoundingClientRect().height > 0;
}

/**
 * Finds each held row inside the row found for the one that contains it. Work
 * rows (changed files, tools, timeline rows) are found only there: when one
 * leaves its container, the container holds instead, as on a full reload.
 * Only a row marked as moving (an answer) is followed to another container,
 * and only when exactly one drawn row has its ID.
 */
function resolveHeldRows(root: Element, anchor: ThreadScrollAnchor | null) {
  const chain: ThreadScrollAnchor[] = [];
  for (let held = anchor; held; held = held.outer ?? null) chain.unshift(held);
  const found = new Map<ThreadScrollAnchor, HTMLElement>();
  let scope: Element | null = root;
  for (const held of chain) {
    let row: HTMLElement | undefined = scope ? rowsWithId(scope, held.id)[0] : undefined;
    if (!row && scope !== root) {
      const moved: HTMLElement[] = rowsWithId(root, held.id).filter(drawn);
      if (moved.length === 1 && moved[0]!.hasAttribute(THREAD_ANCHOR_MOVES_ATTRIBUTE)) row = moved[0];
    }
    // An answer drawn elsewhere can leave an empty shell: hold its container.
    if (row && drawn(row)) found.set(held, row);
    scope = row ?? null;
  }
  return found;
}

function firstVisibleRow(scope: Element, viewportTop: number, viewportBottom: number) {
  for (const row of scope.querySelectorAll<HTMLElement>("[data-thread-anchor]")) {
    const rect = row.getBoundingClientRect();
    if (rect.height > 0 && rect.bottom > viewportTop && rect.top < viewportBottom) return { row, rect };
  }
  return null;
}

export function readThreadScrollAnchor(root: Element, viewportTop: number, viewportBottom: number): ThreadScrollAnchor | null {
  // A running reply is one row that grows inside. Hold the innermost row at
  // the reading position, so growth above it inside the same reply is seen.
  // Go into a child row only when it starts at or above the viewport top: when
  // the row's own content (a header or a closed disclosure) is read first,
  // that row stays the anchor and its own content does not move.
  let anchor = null as ThreadScrollAnchor | null;
  let scope: Element = root;
  for (let visible = firstVisibleRow(scope, viewportTop, viewportBottom); visible;
    visible = firstVisibleRow(scope, viewportTop, viewportBottom)) {
    if (anchor && visible.rect.top > viewportTop) break;
    const id = visible.row.dataset.threadAnchor!;
    if (id !== anchor?.id) {
      anchor = { id, top: visible.rect.top - viewportTop, ...(anchor ? { outer: anchor } : {}) };
    }
    scope = visible.row;
  }
  return anchor;
}

/** Offset of the held row, or of the nearest row containing it that is still drawn. */
export function findThreadScrollAnchorDelta(root: Element, anchor: ThreadScrollAnchor | null, viewportTop: number): number | null {
  const found = resolveHeldRows(root, anchor);
  for (let held = anchor; held; held = held.outer ?? null) {
    const row = found.get(held);
    if (row) return row.getBoundingClientRect().top - viewportTop - held.top;
  }
  return null;
}

/** After compensating, record where every held row now sits, so a later fallback starts from here. */
export function refreshThreadScrollAnchor(root: Element, anchor: ThreadScrollAnchor | null, viewportTop: number) {
  if (!anchor?.outer) return;
  for (const [held, row] of resolveHeldRows(root, anchor)) held.top = row.getBoundingClientRect().top - viewportTop;
}

export function threadScrollAnchorDelta(root: Element, anchor: ThreadScrollAnchor | null, viewportTop: number): number {
  return findThreadScrollAnchorDelta(root, anchor, viewportTop) ?? 0;
}

/**
 * Like readThreadScrollAnchor, but holds the innermost row at the reading line (a third of the way down the
 * viewport) instead of the first visible row. Content added between the first visible row and the line
 * being read moves the reading line's row, not the first one, so only this anchor sees it.
 */
export function readThreadReadingAnchor(root: Element, viewportTop: number, viewportBottom: number): ThreadScrollAnchor | null {
  const line = viewportTop + (viewportBottom - viewportTop) / 3;
  let anchor = null as ThreadScrollAnchor | null;
  let scope: Element = root;
  for (;;) {
    let found: HTMLElement | null = null;
    let rect: DOMRect | null = null;
    for (const row of scope.querySelectorAll<HTMLElement>("[data-thread-anchor]")) {
      const r = row.getBoundingClientRect();
      if (r.height > 0 && r.top <= line && r.bottom > line) { found = row; rect = r; break; }
    }
    if (!found || !rect) return anchor;
    const id = found.dataset.threadAnchor!;
    if (id !== anchor?.id) anchor = { id, top: rect.top - viewportTop, ...(anchor ? { outer: anchor } : {}) };
    scope = found;
  }
}
