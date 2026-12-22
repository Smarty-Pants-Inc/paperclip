import { BROWSER_DATA_OWNER_KEY } from "./account-browser-data";

/**
 * Ours. The browser keeps a page a person left in its memory (the back/forward cache) and Back brings it back already
 * drawn, before any of its code runs. If the person has signed out since, on another page of this browser, whoever sits
 * there now would see it.
 *
 * So a page goes into that memory hidden (index.css, `data-kept-page`). When it comes back it is shown at once if this
 * browser's data still belongs to the same account, and is loaded anew if not: the ordinary load then asks for the
 * sign-in. The owner is read from this browser (`account-browser-data.ts` records it at sign-in and at sign-out), so
 * Back waits for no answer and works while the server is away. A session that ended elsewhere is found as on any open
 * page: by the next read.
 */
export function startKeptPageOwnerGuard(page: Window = window): () => void {
  const root = page.document.documentElement;
  // Storage that can't be read names nobody: such a page is loaded anew.
  const owner = () => { try { return page.localStorage.getItem(BROWSER_DATA_OWNER_KEY); } catch { return null; } };
  let kept: string | null = null;
  const onHide = (event: PageTransitionEvent) => {
    if (!event.persisted) return;
    kept = owner();
    root.setAttribute("data-kept-page", "");
  };
  const onShow = (event: PageTransitionEvent) => {
    if (!event.persisted) return;
    if (kept !== null && owner() === kept) root.removeAttribute("data-kept-page");
    else page.location.reload();
  };
  page.addEventListener("pagehide", onHide);
  page.addEventListener("pageshow", onShow);
  return () => {
    page.removeEventListener("pagehide", onHide);
    page.removeEventListener("pageshow", onShow);
  };
}
