/**
 * Ours. The browser can keep a page a person left in its memory, with everything as it was, and Back brings it back at once. But the
 * same chat can stand in a later page too, and what was typed there is newer. So only a page that can be brought up to date is kept:
 * one with no field of the person's but a message field that holds a plain draft. It writes the draft down when it is left, and reads
 * it again, with whatever a later page has added, when it is back.
 *
 * A page that holds more (an open dialog, any other field, a change to a waiting message, a send on its way, a file that has not
 * arrived) is not kept: it stays on the company's channel, and the browser gives it up as it always did (cross-tab-poll.ts).
 * A question card with nothing but choices is no such field: it follows what is stored by itself (question-draft.ts).
 */
const plainDrafts = new Set<() => boolean>();
const FIELDS = '[role="dialog"], [role="alertdialog"], textarea, select, input:not([type="file"]), [contenteditable="true"]';

/** On the element that holds a message field whose draft is kept here. */
export const KEPT_DRAFT = "data-kept-draft";

export function mayKeepPage(page: Document = document): boolean {
  return [...page.querySelectorAll(FIELDS)].every(field => field.closest(`[${KEPT_DRAFT}]`)) && [...plainDrafts].every(isPlain => isPlain());
}

export function keepDraftAcrossBack(draft: {
  /** Write the draft down as the page is left. Says whether it is stored. */
  save: () => boolean;
  /** There is nothing but a draft. */
  isPlain: () => boolean;
  readAgain: () => void;
}, page: Window = window): () => void {
  let current = false;
  const leave = () => { current = draft.save() && draft.isPlain(); };
  const back = (event: PageTransitionEvent) => {
    // Still hidden: this browser belongs to somebody else by now, and the page is being loaded anew (kept-page-owner.ts).
    // Not current: what the field holds is the only copy, or more than a draft.
    if (event.persisted && current && !page.document.documentElement.hasAttribute("data-kept-page")) draft.readAgain();
  };
  plainDrafts.add(draft.isPlain);
  page.addEventListener("beforeunload", leave);
  page.addEventListener("pagehide", leave);
  page.addEventListener("pageshow", back);
  return () => {
    plainDrafts.delete(draft.isPlain);
    page.removeEventListener("beforeunload", leave);
    page.removeEventListener("pagehide", leave);
    page.removeEventListener("pageshow", back);
  };
}
