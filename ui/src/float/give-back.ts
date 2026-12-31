import { useState } from "react";
import { isFloat } from "./float";

/**
 * A window or a sheet that closes gives the keyboard back to what opened it. `keep` takes note of that before the window
 * opens: the element given, or the one the keyboard is on. `back` is the window's `onCloseAutoFocus`. Off, both leave all
 * as it is.
 */
export function useGiveBack() {
  const [handle] = useState(() => {
    let from: HTMLElement | null = null;
    return {
      keep: (element: Element | null = document.activeElement) => { from = element instanceof HTMLElement ? element : null; },
      back: (event: Event) => {
        if (!isFloat() || !from?.isConnected || from === document.body) return;
        event.preventDefault();
        from.focus({ preventScroll: true });
      },
    };
  });
  return handle;
}
