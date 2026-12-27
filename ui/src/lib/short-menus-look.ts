import { hashKey, type QueryClient } from "@tanstack/react-query";
import type { HealthStatus } from "@/api/health";
import { DEVICE_STORAGE_KEYS } from "./device-storage";
import { queryKeys } from "./queryKeys";
import { savedShortMenus, SHORT_MENUS_KEY } from "./short-menus-memory";

/** Set once this tab has reloaded for its look. Nothing removes it. */
const RELOADED_KEY = `${DEVICE_STORAGE_KEYS.legacyUi}:short-menus-reloaded`;

/** True only the first time in a tab, and only if the tab can remember that it was asked. */
function claimOneReload(): boolean {
  if (window.sessionStorage.getItem(RELOADED_KEY)) return false;
  window.sessionStorage.setItem(RELOADED_KEY, "true");
  return window.sessionStorage.getItem(RELOADED_KEY) === "true";
}

/**
 * With the short menus there is one look: the standard one. A browser that turned
 * Legacy UI off keeps that choice saved, but it is not applied.
 *
 * The page has already chosen its look when the server answers. So the answer is kept for
 * the next load, and the page reloads only if all of this holds: it is the first answer of
 * this load (nobody has typed anything yet), the answer differs from the one the page
 * loaded with, this browser turned Legacy UI off (otherwise the look is the same), and
 * this tab has not reloaded for it before. The last one rules out a loop, whatever the
 * server answers afterwards.
 */
export function startShortMenusLook(client: QueryClient, reload = () => window.location.reload()) {
  const healthHash = hashKey(queryKeys.health);
  let loadedShort: boolean | null = null;
  try { loadedShort = savedShortMenus(); } catch { /* Blocked storage: the standard look, and nothing to keep. */ }
  let firstAnswer = true;
  return client.getQueryCache().subscribe((event) => {
    if (event.type !== "updated" || event.action.type !== "success" || event.query.queryHash !== healthHash) return;
    const health = event.query.state.data as HealthStatus | undefined;
    const short = health?.hiddenSettings?.includes("navigation.advanced") === true;
    const first = firstAnswer;
    firstAnswer = false;
    try {
      if (loadedShort === null) return;
      if (short !== savedShortMenus()) {
        if (short) window.localStorage.setItem(SHORT_MENUS_KEY, "true");
        else window.localStorage.removeItem(SHORT_MENUS_KEY);
      }
      if (!first || short === loadedShort || savedShortMenus() !== short) return;
      if (window.localStorage.getItem(DEVICE_STORAGE_KEYS.legacyUi) !== "false") return;
      if (claimOneReload()) reload();
    } catch { /* Storage refused: the page stays as it loaded. */ }
  });
}
