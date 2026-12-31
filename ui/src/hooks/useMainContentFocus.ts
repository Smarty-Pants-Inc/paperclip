import { useEffect, useRef, type RefObject } from "react";
import { useLocation, useNavigationType } from "@/lib/router";
import { scheduleMainContentFocus } from "@/lib/main-content-focus";

/** History state of a `replace` that corrects the address of the page on screen, such as its id to its short name. */
export const SAME_PAGE_STATE = { paperclipSamePage: true } as const;

function isSamePageState(state: unknown) {
  return (state as Partial<typeof SAME_PAGE_STATE> | null)?.paperclipSamePage === true;
}

/**
 * Gives the page the focus after each move to another page. A corrected address is no move. On a busy computer it is
 * drawn long after it was set: by then a person can have opened a menu, which closes when it loses the focus.
 */
export function useMainContentFocus(mainContentRef: RefObject<HTMLElement | null>) {
  const { pathname, state } = useLocation();
  // Back, forward and a reload keep the state, but are "POP".
  const samePage = useNavigationType() === "REPLACE" && isSamePageState(state);
  const cancelFocus = useRef<(() => void) | null>(null);

  useEffect(() => {
    // The move to this page can still wait for its frame: a corrected address must not cancel that.
    if (samePage && cancelFocus.current) return;
    cancelFocus.current?.();
    cancelFocus.current = scheduleMainContentFocus(mainContentRef.current);
  }, [pathname]);

  useEffect(() => () => {
    cancelFocus.current?.();
    cancelFocus.current = null;
  }, []);
}
