import { useEffect, useLayoutEffect, useRef, useState, type MouseEvent, type ReactNode } from "react";

const CAN_FOCUS = "a[href], button:not(:disabled), input:not(:disabled), select:not(:disabled), textarea:not(:disabled), [tabindex]:not([tabindex='-1'])";
/** The first thing in it that somebody can see and use. */
export const firstUsable = (inside: Element | null) =>
  [...(inside?.querySelectorAll<HTMLElement>(CAN_FOCUS) ?? [])].find((one) => !one.closest("[inert]") && one.checkVisibility({ visibilityProperty: true })) ?? null;

/**
 * Something that opens over the page: while it is open the keyboard is in it and nothing behind it can be pressed or read
 * out. Closed, it gives the keyboard back to what opens it, unless somebody has gone on elsewhere. `parts` are what stays
 * usable, each a direct child of the app's shell. Notices stay usable too. The page's own keys, such as those that put a card
 * away in the Inbox, ask for the mark `data-float-over` (hasBlockingShortcutDialog) and wait. It is no `aria-modal`, because
 * the bar under the panel belongs to it and must not be hidden from a screen reader.
 */
export function useOver(open: boolean, { parts, into, opener }: { parts: () => (Element | null)[]; into: () => HTMLElement | null; opener: () => HTMLElement | null }) {
  const now = useRef({ parts, into, opener });
  now.current = { parts, into, opener };
  const last = useRef<(Element | null)[] | null>(null);
  useLayoutEffect(() => {
    if (!open) {
      // Here and not in the clean-up below: after that one, React puts the focus back to where it was.
      const at = document.activeElement;
      if (last.current && (!at || at === document.body || last.current.some((one) => one?.contains(at)))) now.current.opener()?.focus({ preventScroll: true });
      last.current = null;
      return;
    }
    const own = last.current = now.current.parts();
    const shell = own.find(Boolean)?.closest(".paperclip-app-shell");
    const behind = [...(shell?.children ?? [])].filter((one) => !own.includes(one) && !one.hasAttribute("inert") && !one.hasAttribute("aria-live"));
    for (const one of behind) one.setAttribute("inert", "");
    shell?.setAttribute("data-float-over", "");
    now.current.into()?.focus({ preventScroll: true });
    return () => {
      for (const one of behind) one.removeAttribute("inert");
      shell?.removeAttribute("data-float-over");
    };
  }, [open]);
}

/**
 * A press counts only where it began. A finger that closes an open menu would otherwise press what lies there too, because
 * the menu is gone before the click arrives. What this returns goes on whatever holds the buttons.
 */
export function useOwnPress() {
  const began = useRef(false);
  useEffect(() => {
    const elsewhere = () => { began.current = false; };
    document.addEventListener("pointerdown", elsewhere, true);
    return () => document.removeEventListener("pointerdown", elsewhere, true);
  }, []);
  return {
    onPointerDownCapture: () => { began.current = true; },
    // A key's click has no count.
    onClickCapture: (event: MouseEvent) => { if (event.detail && !began.current) { event.preventDefault(); event.stopPropagation(); } },
  };
}

/**
 * True where the browser draws even the smallest letters big, which a person can set. A name under an icon then has no
 * room on the bar. `probe` has to be drawn once.
 */
export function useBigLetters(): { big: boolean; probe: ReactNode } {
  const letter = useRef<HTMLElement>(null);
  const [big, setBig] = useState(false);
  useLayoutEffect(() => {
    const element = letter.current;
    if (!element) return;
    const measure = () => setBig(element.offsetHeight > 17);
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  return { big, probe: <i ref={letter} className="fl-letter" aria-hidden /> };
}
