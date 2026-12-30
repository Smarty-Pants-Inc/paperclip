import { savedShortMenus } from "@/lib/short-menus-memory";
import { useShortMenus } from "./useShortMenus";

/**
 * `useShortMenus()` for the sidebar and the menus. A chat page can paint before the server has said which
 * settings are hidden, so until then this answers what this browser heard last: a row that is about to
 * leave must not flash. Never write anything saved on this answer; use `useShortMenus().loaded` for that.
 */
export function useShortNavigation(): boolean {
  const { short, loaded } = useShortMenus();
  if (loaded) return short;
  try { return savedShortMenus(); } catch { return false; }
}
