import { isFloat } from "../float";

/*
 * Where the keyboard was when the New task window was asked for, so that closing the window can give it back. The
 * window itself cannot see it: on its first opening another window has stood in its place while its code loaded.
 */
let opener: HTMLElement | null = null;

/** Called by the one function that opens the window. */
export function rememberNewTaskOpener() {
  if (!isFloat()) return;
  const active = document.activeElement;
  if (!(active instanceof HTMLElement) || active === document.body) { opener = null; return; }
  // An entry of a menu leaves with its menu, so the button that opened the menu stands for it.
  const menu = active.closest('[role="menu"], [role="dialog"]');
  const button = menu?.id ? document.querySelector<HTMLElement>(`[aria-controls="${CSS.escape(menu.id)}"]`) : null;
  opener = button ?? active;
}

export function takeNewTaskOpener() {
  const back = opener;
  opener = null;
  return back?.isConnected ? back : null;
}
