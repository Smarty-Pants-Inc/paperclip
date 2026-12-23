/**
 * Ours. The browser keeps a page a person left in its memory, with the message field as it was, and Back brings it back. The same
 * chat can stand in a later page too, and the draft may have been changed there. The older page would show its old text, and write
 * it over the newer draft when it is left again. So a page writes its draft down when it goes, and reads it again when it is back.
 */
export function keepDraftAcrossBack(save: () => void, readAgain: () => void, page: Window = window): () => void {
  const back = (event: PageTransitionEvent) => {
    // Still hidden: this browser belongs to somebody else by now, and the page is being loaded anew (kept-page-owner.ts).
    if (event.persisted && !page.document.documentElement.hasAttribute("data-kept-page")) readAgain();
  };
  page.addEventListener("pagehide", save);
  page.addEventListener("pageshow", back);
  return () => {
    page.removeEventListener("pagehide", save);
    page.removeEventListener("pageshow", back);
  };
}
