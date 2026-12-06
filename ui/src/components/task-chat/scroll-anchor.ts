/** Keep a reading position by logical row identity, not total scroll height. */
export interface ThreadScrollAnchor {
  id: string;
  top: number;
}

export function readThreadScrollAnchor(root: Element, viewportTop: number, viewportBottom: number): ThreadScrollAnchor | null {
  // A turn's top can stay fixed while its earlier reasoning grows. Prefer the
  // visible answer itself; compensating its row keeps the words being read in
  // place without freezing reasoning or changing authored order. Bottom-follow
  // remains the scroller's explicit policy, not a reading-anchor decision.
  for (const selector of ['[data-thread-anchor][data-conversation-text="final"]', "[data-thread-anchor]"]) {
    for (const row of root.querySelectorAll<HTMLElement>(selector)) {
      const rect = row.getBoundingClientRect();
      if (rect.height > 0 && rect.bottom > viewportTop && rect.top < viewportBottom) {
        return { id: row.dataset.threadAnchor!, top: rect.top - viewportTop };
      }
    }
  }
  return null;
}

export function threadScrollAnchorDelta(root: Element, anchor: ThreadScrollAnchor | null, viewportTop: number): number {
  if (!anchor) return 0;
  // IDs are opaque and need not be safe CSS selectors.
  for (const row of root.querySelectorAll<HTMLElement>("[data-thread-anchor]")) {
    if (row.dataset.threadAnchor === anchor.id) {
      return row.getBoundingClientRect().top - viewportTop - anchor.top;
    }
  }
  return 0;
}
