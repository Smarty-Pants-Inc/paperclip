import { useLayoutEffect } from "react";
import { DEVICE_STORAGE_KEYS } from "@/lib/device-storage";
import { isFloat } from "./float";

/** The room around the islands: 12 px at each side of them, less the 4 px they are wider than the saved width. */
const AROUND = 28;

/**
 * The one place where the width of the sidebar stands: `--float-column` on <html>, from the edge of the screen to where
 * every page begins, 0 while the sidebar is hidden. Whoever makes the column wider for a while sets it here.
 */
export function useFloatColumn(storageKey: string, width: number) {
  const on = isFloat() && storageKey === DEVICE_STORAGE_KEYS.coordinatorSidebarWidth;
  useLayoutEffect(() => {
    if (on) document.documentElement.style.setProperty("--float-column", width ? `${width + AROUND}px` : "0px");
  }, [on, width]);
  useLayoutEffect(() => {
    if (on) return () => { document.documentElement.style.removeProperty("--float-column"); };
  }, [on]);
}
