import type { QueryClient } from "@tanstack/react-query";
import { BROWSER_DATA_OWNER_KEY, sessionUserId } from "./account-browser-data";
import { queryKeys } from "./queryKeys";

/**
 * Ours. The browser keeps a page a person left in its memory (the back/forward cache) and Back brings it back already
 * drawn, before any of its code runs. If the person has signed out since, whoever sits there now would see it.
 *
 * So a page goes into that memory hidden (index.css, `data-kept-page`). When it comes back it is shown at once if this
 * browser's data belongs to the account whose session drew the page, and is loaded anew if not: the ordinary load then
 * asks for the sign-in. The account comes from the page's own session read, not from the browser's note at the time the
 * page was left: a sign-out writes that note first and leaves the page after, and another tab can change it under a page
 * that still shows the last person's work. The note (`account-browser-data.ts` writes it at sign-in and at sign-out) is
 * read when the page returns, so Back waits for no answer and works while the server is away. A session that ended
 * elsewhere is found as on any open page: by the next read.
 */
export function startKeptPageOwnerGuard(client: QueryClient, page: Window = window): () => void {
  const root = page.document.documentElement;
  // Storage that can't be read names nobody: such a page is loaded anew.
  const owner = () => { try { return page.localStorage.getItem(BROWSER_DATA_OWNER_KEY); } catch { return null; } };
  let drawnFor: string | null = null;
  const onHide = (event: PageTransitionEvent) => {
    if (!event.persisted) return;
    drawnFor = sessionUserId(client.getQueryData(queryKeys.auth.session));
    root.setAttribute("data-kept-page", "");
  };
  const onShow = (event: PageTransitionEvent) => {
    if (!event.persisted) return;
    if (drawnFor !== null && owner() === drawnFor) root.removeAttribute("data-kept-page");
    else page.location.reload();
  };
  page.addEventListener("pagehide", onHide);
  page.addEventListener("pageshow", onShow);
  return () => {
    page.removeEventListener("pagehide", onHide);
    page.removeEventListener("pageshow", onShow);
  };
}
