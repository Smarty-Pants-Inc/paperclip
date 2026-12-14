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

function rowAtLine(scope: Element, line: number) {
  for (const row of scope.querySelectorAll<HTMLElement>("[data-thread-anchor]")) {
    const rect = row.getBoundingClientRect();
    if (rect.height > 0 && rect.top <= line && rect.bottom > line) return { row, rect };
  }
  return null;
}

/**
 * Marks an element drawn over the thread, with the edge it covers: `top` (a
 * pinned task header) or `bottom` (a docked composer).
 */
export const THREAD_OVERLAY_ATTRIBUTE = "data-thread-overlay";

/**
 * The part of the scroller the reader can see, without the overlays drawn
 * over it, and the reading line a third of the way down that part. A top
 * overlay hides the scroller down to its bottom edge, a bottom overlay from
 * its top edge, wherever the overlay sits. If overlays hide everything, the
 * whole scroller is used.
 */
export function threadReadingLine(scroller: Element) {
  const rect = scroller.getBoundingClientRect();
  let top = rect.top;
  let bottom = rect.bottom;
  for (const overlay of scroller.ownerDocument.querySelectorAll(`[${THREAD_OVERLAY_ATTRIBUTE}]`)) {
    const box = overlay.getBoundingClientRect();
    if (box.height <= 0 || box.right <= rect.left || box.left >= rect.right || box.bottom <= rect.top || box.top >= rect.bottom) continue;
    if (overlay.getAttribute(THREAD_OVERLAY_ATTRIBUTE) === "top") top = Math.max(top, Math.min(box.bottom, rect.bottom));
    else bottom = Math.min(bottom, Math.max(box.top, rect.top));
  }
  if (bottom <= top) ({ top, bottom } = rect);
  return { top, bottom, line: top + (bottom - top) / 3 };
}

/** The visible part of the scroller and its reading line (see `threadReadingLine`). */
export type ThreadReadingBand = ReturnType<typeof threadReadingLine>;

/**
 * Hold the row under `reading.line`; with nothing under it, the first row
 * visible inside `reading` (or the viewport). Offsets are from `viewportTop`.
 */
export function readThreadScrollAnchor(root: Element, viewportTop: number, viewportBottom: number, reading?: number | ThreadReadingBand): ThreadScrollAnchor | null {
  const band = typeof reading === "number" ? { line: reading, top: viewportTop, bottom: viewportBottom } : reading;
  const readingLine = band?.line;
  const visibleTop = band?.top ?? viewportTop;
  const visibleBottom = band?.bottom ?? viewportBottom;
  // Hold the innermost row under the reading line, with the rows containing it
  // as fallbacks, so anything inserted or grown above the line (a message, a
  // header, a work row, an earlier answer) is compensated. A row's own content
  // (a header, a closed disclosure) under the line keeps that row the anchor.
  if (readingLine !== undefined) {
    let anchor = null as ThreadScrollAnchor | null;
    let scope: Element = root;
    for (let crossing = rowAtLine(scope, readingLine); crossing; crossing = rowAtLine(scope, readingLine)) {
      const id = crossing.row.dataset.threadAnchor!;
      if (id !== anchor?.id) anchor = { id, top: crossing.rect.top - viewportTop, ...(anchor ? { outer: anchor } : {}) };
      scope = crossing.row;
    }
    if (anchor) return anchor;
  }
  // Nothing under the line: hold the first visible row. Go into a child row
  // only when it starts at or above the top of the visible part.
  let anchor = null as ThreadScrollAnchor | null;
  let scope: Element = root;
  for (let visible = firstVisibleRow(scope, visibleTop, visibleBottom); visible;
    visible = firstVisibleRow(scope, visibleTop, visibleBottom)) {
    if (anchor && visible.rect.top > visibleTop) break;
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
