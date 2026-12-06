/** Keep a reading position by logical row identity, not total scroll height. */
export interface ThreadScrollAnchor {
  id: string;
  top: number;
  /** Body identity within its stable run/question row, not a live/comment id. */
  textKind?: string;
  textIndex?: number;
}

export function readThreadScrollAnchor(root: Element, viewportTop: number, viewportBottom: number): ThreadScrollAnchor | null {
  let first: HTMLElement | null = null;
  for (const row of root.querySelectorAll<HTMLElement>("[data-thread-anchor], [data-conversation-text]")) {
    const rect = row.getBoundingClientRect();
    if (rect.height <= 0 || rect.bottom <= viewportTop || rect.top >= viewportBottom) continue;
    // Descend into the first visible row, but never prefer a later answer's
    // edge over the reasoning or human message already being read above it.
    if (first && !first.contains(row)) break;
    first = row;
  }
  if (!first) return null;
  const owner = first.hasAttribute("data-thread-anchor") ? first : first.closest<HTMLElement>("[data-thread-anchor]");
  if (!owner) return null;
  const textKind = first.dataset.conversationText;
  const textIndex = textKind === undefined ? undefined : [...owner.querySelectorAll<HTMLElement>("[data-conversation-text]")]
    .filter(row => row.dataset.conversationText === textKind).indexOf(first);
  return { id: owner.dataset.threadAnchor!, top: first.getBoundingClientRect().top - viewportTop,
    ...(textKind === undefined ? {} : { textKind, textIndex }) };
}

export function threadScrollAnchorDelta(root: Element, anchor: ThreadScrollAnchor | null, viewportTop: number): number {
  if (!anchor) return 0;
  // IDs are opaque and need not be safe CSS selectors.
  for (const row of root.querySelectorAll<HTMLElement>("[data-thread-anchor]")) {
    if (row.dataset.threadAnchor === anchor.id) {
      const body = anchor.textKind === undefined ? row : [...row.querySelectorAll<HTMLElement>("[data-conversation-text]")]
        .filter(body => body.dataset.conversationText === anchor.textKind)[anchor.textIndex ?? 0];
      return body ? body.getBoundingClientRect().top - viewportTop - anchor.top : 0;
    }
  }
  return 0;
}
