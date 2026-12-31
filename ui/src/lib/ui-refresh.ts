import { DEVICE_STORAGE_KEYS } from "./device-storage";
import { isFloat } from "@/float/float";

function readLegacyUi() {
  try {
    // Fork: with the Float look there is one look, whatever this browser saved.
    if (isFloat()) return true;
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
