// The proposal surface lives below html, but portals need the same tokens.
// Register only the actual marker nodes, never watch the document subtree.
const markers = new Set<HTMLElement>();

export function bindDesignProposalTheme(marker: HTMLElement | null) {
  if (!marker) return;
  const root = marker.ownerDocument.documentElement;
  const sync = () => {
    const active = Array.from(markers).some((node) =>
      node.ownerDocument === marker.ownerDocument && node.classList.contains("design-proposal-theme"),
    );
    root.toggleAttribute("data-design-proposal-theme", active);
  };
  markers.add(marker);
  sync();
  // A preview can switch the class without unmounting its host.
  const observer = new MutationObserver(sync);
  observer.observe(marker, { attributeFilter: ["class"] });
  return () => {
    observer.disconnect();
    markers.delete(marker);
    sync();
  };
}
