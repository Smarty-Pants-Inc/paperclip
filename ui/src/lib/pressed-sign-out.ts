import { BROWSER_DATA_OWNER_KEY, SIGNED_OUT_OWNER } from "./account-browser-data";

/**
 * Whether the Sign out button is why this page has no session. With the short menus the next
 * sign-in then opens the person's home, not the page that was left.
 *
 * Kept in memory only, so a link opened afterwards, a reload and a session that simply runs
 * out still lead back to their page. Other open tabs hear of the press through storage, and
 * forget it when an account signs in again.
 */
const PRESSED_KEY = "paperclip:sign-out-pressed";

let pressed = false;

export function wasSignOutPressed() {
  return pressed;
}

export function noteSignOutPressed() {
  pressed = true;
}

export function forgetSignOutPressed() {
  pressed = false;
}

export function tellOtherTabsOfSignOut() {
  try { window.localStorage.setItem(PRESSED_KEY, String(Date.now())); } catch { /* This tab still knows. */ }
}

if (typeof window !== "undefined") {
  window.addEventListener("storage", (event) => {
    if (!event.newValue) return;
    if (event.key === PRESSED_KEY) noteSignOutPressed();
    else if (event.key === BROWSER_DATA_OWNER_KEY && event.newValue !== SIGNED_OUT_OWNER) forgetSignOutPressed();
  });
}
