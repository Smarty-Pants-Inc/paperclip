import { useLayoutEffect } from "react";
import { settingsRowFor } from "@/lib/settings-short";
import { FloatKeyboardBack } from "./keyboard-back";
import "./settings-pages.css";

/**
 * The rows of Settings whose list and title stand where every page stands: the pages the drawing lays out, and the
 * Server pages, so that the list doesn't jump on the way there. Connections and Activity get their own layouts later.
 */
const PLACED = new Set(["you", "org", "people", "keys", "server"]);

/**
 * What Float adds to the frame around Settings. The list is beside the main area, not inside it, so the style sheet
 * can't see how wide that area's scrollbar is; without it the list would stand a few pixels off the other pages.
 */
export function FloatSettingsFrame({ segments, search }: { segments: readonly string[]; search: string }) {
  const row = settingsRowFor(segments, search);
  const placed = row !== null && PLACED.has(row);
  useLayoutEffect(() => {
    const main = document.getElementById("main-content");
    const frame = main?.closest<HTMLElement>(".app-content-row");
    if (!placed || !main || !frame) return;
    const measure = () => frame.style.setProperty("--fl-scrollbar", `${main.offsetWidth - main.clientWidth}px`);
    frame.setAttribute("data-float-column", "");
    measure();
    // A scrollbar is narrower in the dark, which changes the width that is left inside.
    const observer = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(measure);
    observer?.observe(main);
    return () => {
      observer?.disconnect();
      frame.removeAttribute("data-float-column");
      frame.style.removeProperty("--fl-scrollbar");
    };
  }, [placed]);
  return <FloatKeyboardBack />;
}
