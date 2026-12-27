import { DEVICE_STORAGE_KEYS } from "./device-storage";
import { savedShortMenus } from "./short-menus-memory";

function readLegacyUi() {
  try {
    // Fork: with the short menus there is one look, whatever this browser saved.
    if (savedShortMenus()) return true;
    return window.localStorage.getItem(DEVICE_STORAGE_KEYS.legacyUi) !== "false";
  } catch {
    return true;
  }
}

export const uiRefresh = !readLegacyUi();

export function saveLegacyUi(enabled: boolean) {
  window.localStorage.setItem(DEVICE_STORAGE_KEYS.legacyUi, String(enabled));
}

export function uiStyle(production: string, refresh: string) {
  return uiRefresh ? refresh : production;
}
