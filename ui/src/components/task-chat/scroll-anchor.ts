/** Keep a reading position by logical row identity, not total scroll height. */
export interface ThreadScrollAnchor {
  id: string;
  top: number;
  /** Body identity within its stable run/question row, not a live/comment id. */
  textKind?: string;
  textIndex?: number;
}

interface AnchorIndex {
  rows: HTMLElement[];
  byId: Map<string, HTMLElement>;
  descendants: WeakMap<HTMLElement, HTMLElement[]>;
  bodies: WeakMap<HTMLElement, HTMLElement[]>;
}
const indexes = new WeakMap<Element, AnchorIndex>();

/** Content commits can replace live bodies without changing their logical key. */
export function invalidateThreadScrollAnchors(root: Element): void {
  indexes.delete(root);
}

function anchorIndex(root: Element): AnchorIndex {
  let index = indexes.get(root);
  if (!index) {
    const all = [...root.querySelectorAll<HTMLElement>("[data-thread-anchor]")];
    const byId = new Map(all.map(row => [row.dataset.threadAnchor!, row]));
    // Only sibling backbone rows have monotone bounds. Nested run rows can
    // contain one another, so search those inside the selected backbone row.
    const rows = all.filter(row => {
      const parent = row.parentElement?.closest("[data-thread-anchor]");
      return !parent || !root.contains(parent);
    });
    index = { rows, byId, descendants: new WeakMap(), bodies: new WeakMap() };
    indexes.set(root, index);
  }
  return index;
}

function textBodies(index: AnchorIndex, owner: HTMLElement): HTMLElement[] {
  let bodies = index.bodies.get(owner);
  if (!bodies) {
    bodies = [...owner.querySelectorAll<HTMLElement>("[data-conversation-text]")];
    index.bodies.set(owner, bodies);
  }
  return bodies;
}

export function readThreadScrollAnchor(root: Element, viewportTop: number, viewportBottom: number): ThreadScrollAnchor | null {
  const index = anchorIndex(root);
  let low = 0, high = index.rows.length;
  // Avoid laying out every historical turn on each scroll event. Bounds are
  // measured, not cached: reflow can change them without changing row identity.
  while (low < high) {
    const middle = (low + high) >>> 1;
    if (index.rows[middle]!.getBoundingClientRect().bottom <= viewportTop) low = middle + 1;
    else high = middle;
  }
  let first: HTMLElement | null = null;
  for (let i = low; i < index.rows.length; i++) {
    const row = index.rows[i]!;
    const box = row.getBoundingClientRect();
    if (box.top >= viewportBottom) break;
    if (box.height <= 0 || box.bottom <= viewportTop) continue;
    let descendants = index.descendants.get(row);
    if (!descendants) {
      descendants = [row, ...row.querySelectorAll<HTMLElement>("[data-thread-anchor], [data-conversation-text]")];
      index.descendants.set(row, descendants);
    }
    for (const body of descendants) {
      const rect = body === row ? box : body.getBoundingClientRect();
      if (rect.height <= 0 || rect.bottom <= viewportTop || rect.top >= viewportBottom) continue;
      if (first && !first.contains(body)) break;
      first = body;
    }
    if (first) break;
  }
  if (!first) return null;
  const owner = first.hasAttribute("data-thread-anchor") ? first : first.closest<HTMLElement>("[data-thread-anchor]");
  if (!owner) return null;
  const textKind = first.dataset.conversationText;
  const textIndex = textKind === undefined ? undefined : textBodies(index, owner)
    .filter(row => row.dataset.conversationText === textKind).indexOf(first);
  return { id: owner.dataset.threadAnchor!, top: first.getBoundingClientRect().top - viewportTop,
    ...(textKind === undefined ? {} : { textKind, textIndex }) };
}

export function threadScrollAnchorDelta(root: Element, anchor: ThreadScrollAnchor | null, viewportTop: number): number {
  if (!anchor) return 0;
  const index = anchorIndex(root);
  // IDs are opaque and need not be safe CSS selectors. Cache lookup by ID,
  // while retaining the body ordinal across live-to-saved DOM replacement.
  const row = index.byId.get(anchor.id);
  if (!row) return 0;
  const body = anchor.textKind === undefined ? row : textBodies(index, row)
    .filter(body => body.dataset.conversationText === anchor.textKind)[anchor.textIndex ?? 0];
  return body ? body.getBoundingClientRect().top - viewportTop - anchor.top : 0;
}
