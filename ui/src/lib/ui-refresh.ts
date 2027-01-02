import { DEVICE_STORAGE_KEYS } from "./device-storage";
import { isFloat } from "@/float/float";
import { savedShortMenus } from "./short-menus-memory";

function readLegacyUi() {
  try {
    const painted = (document as Document & { paperclipUiRefresh?: boolean }).paperclipUiRefresh;
    if (painted !== undefined) return !painted;
    // Other entry points may not run index.html's inline script.
    // Fork: with the short menus or the Float look there is one look, whatever this browser saved.
    if (isFloat() || savedShortMenus()) return true;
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
