import { useRef } from "react";
import { isFloat } from "./float";

/**
 * A window that its owner opens has no trigger of its own, so closing it would leave the keyboard nowhere. This keeps
 * what had the keyboard when the window opened, and gives it back. Spread the result on the window's content.
 */
export function useGiveBackFocus(open: boolean) {
  const opener = useRef<HTMLElement | null>(null);
  const was = useRef(false);
  if (open && !was.current) opener.current = document.activeElement as HTMLElement | null;
  was.current = open;
  if (!isFloat()) return {};
  return {
    onCloseAutoFocus: (event: Event) => {
      const to = opener.current;
      if (!to?.isConnected || to === document.body) return;
      event.preventDefault();
      to.focus();
    },
  };
}
