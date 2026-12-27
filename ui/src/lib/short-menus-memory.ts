import { DEVICE_STORAGE_KEYS } from "./device-storage";

/**
 * What this browser last heard from its server about `navigation.advanced`. The look is
 * chosen while the page loads, before the server has answered, so the answer is kept here.
 * The key starts with a registered device key, so signing out keeps it. `index.html`
 * reads the same key.
 */
export const SHORT_MENUS_KEY = `${DEVICE_STORAGE_KEYS.legacyUi}:short-menus`;

/** Throws where the browser blocks storage. */
export function savedShortMenus(): boolean {
  return window.localStorage.getItem(SHORT_MENUS_KEY) === "true";
}
