import { stopSavingDrafts } from "./composer-draft";

/**
 * Ours. The browser keeps a page a person left in its memory, with the message field as it was, and Back brings it back. The same
 * chat can stand in a later page too, and the draft may have been changed there. The older page would show its old text, and write
 * it over the newer draft when it is left again. So a page writes its draft down when it goes, and reads it again when it is back.
 *
 * Only a plain draft is read again. With anything more (a send on its way, a waiting message open for a change, a file that did not
 * arrive), here or in what is stored, the page is loaded anew, as it was before pages were kept, and writes nothing on its way out.
 */
export function keepDraftAcrossBack(draft: {
  /** Write the draft down as the page is left. Says whether it is stored. */
  save: () => boolean;
  /** There is nothing but a draft, in this page and in what is stored. */
  isPlain: () => boolean;
  readAgain: () => void;
}, page: Window = window): () => void {
  let stored = true;
  const leave = () => { stored = draft.save(); };
  const back = (event: PageTransitionEvent) => {
    // Still hidden: this browser belongs to somebody else by now, and the page is being loaded anew (kept-page-owner.ts).
    if (!event.persisted || page.document.documentElement.hasAttribute("data-kept-page")) return;
    if (!draft.isPlain()) {
      stopSavingDrafts();
      page.location.reload();
    } else if (stored) draft.readAgain(); // If it could not be stored, the only copy is the one in the field.
  };
  page.addEventListener("beforeunload", leave);
  page.addEventListener("pagehide", leave);
  page.addEventListener("pageshow", back);
  return () => {
    page.removeEventListener("beforeunload", leave);
    page.removeEventListener("pagehide", leave);
    page.removeEventListener("pageshow", back);
  };
}
