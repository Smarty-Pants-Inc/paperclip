import { useEffect } from "react";

const WINDOW = '[role="dialog"], [role="alertdialog"]';
const OPENED = `${WINDOW}, [role="menu"], [role="listbox"]`;

/**
 * The product opens most of its windows from state, so the window library has no button to give the keyboard back to and
 * leaves it nowhere. This gives it back to what was used last outside a window or menu, or, while another window is still
 * open, to that window. The frame mounts it in Float.
 */
export function FloatKeyboardBack() {
  useEffect(() => {
    let last: HTMLElement | null = null;
    let timer = 0;
    // What is pressed counts too: a menu's button takes no focus from a mouse, and some browsers give a button none.
    const remember = (event: Event) => {
      const used = event.target instanceof Element ? event.target.closest<HTMLElement>("button, a[href], input, select, textarea, [tabindex]") : null;
      if (used && !used.closest(OPENED)) last = used;
    };
    const giveBack = () => {
      if (document.activeElement && document.activeElement !== document.body) return;
      // What was used last may be gone with what the window did: then the part of the page that says so, or the page.
      const target = document.querySelector<HTMLElement>(WINDOW)
        ?? (last?.isConnected ? last : document.querySelector<HTMLElement>("[data-float-back]") ?? document.getElementById("main-content"));
      target?.focus({ preventScroll: true });
    };
    // Windows and menus are put at the end of the body and taken away from there. The library moves the focus just after.
    const observer = new MutationObserver((changes) => {
      const closed = changes.some((change) => [...change.removedNodes].some((node) =>
        node instanceof Element && (node.matches(OPENED) || node.querySelector(OPENED) !== null)));
      if (!closed) return;
      window.clearTimeout(timer);
      timer = window.setTimeout(giveBack, 50);
    });
    document.addEventListener("focusin", remember);
    document.addEventListener("pointerdown", remember, true);
    observer.observe(document.body, { childList: true });
    return () => {
      document.removeEventListener("focusin", remember);
      document.removeEventListener("pointerdown", remember, true);
      observer.disconnect();
      window.clearTimeout(timer);
    };
  }, []);
  return null;
}
