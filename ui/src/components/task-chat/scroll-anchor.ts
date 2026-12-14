/** Keep a reading position by logical row identity, not total scroll height. */
export interface ThreadScrollAnchor {
  id: string;
  top: number;
  /** The row that contains this one; used when this row is no longer drawn. */
  outer?: ThreadScrollAnchor;
}

// IDs are opaque and need not be safe CSS selectors.
function heldRow(rows: readonly HTMLElement[], held: ThreadScrollAnchor) {
  return rows.find((candidate) => candidate.dataset.threadAnchor === held.id);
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
  const rows = [...root.querySelectorAll<HTMLElement>("[data-thread-anchor]")];
  for (let held = anchor; held; held = held.outer ?? null) {
    const row = heldRow(rows, held);
    if (row) return row.getBoundingClientRect().top - viewportTop - held.top;
  }
  return null;
}

/** After compensating, record where every held row now sits, so a later fallback starts from here. */
export function refreshThreadScrollAnchor(root: Element, anchor: ThreadScrollAnchor | null, viewportTop: number) {
  if (!anchor?.outer) return;
  const rows = [...root.querySelectorAll<HTMLElement>("[data-thread-anchor]")];
  for (let held: ThreadScrollAnchor | undefined = anchor; held; held = held.outer) {
    const row = heldRow(rows, held);
    if (row) held.top = row.getBoundingClientRect().top - viewportTop;
  }
}

export function threadScrollAnchorDelta(root: Element, anchor: ThreadScrollAnchor | null, viewportTop: number): number {
  return findThreadScrollAnchorDelta(root, anchor, viewportTop) ?? 0;
}
