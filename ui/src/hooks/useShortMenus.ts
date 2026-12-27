import { useHiddenSettings } from "./useHiddenSettings";

/**
 * True when the operator hides `navigation.advanced`: the short sidebar, settings
 * list and agent page. While `loaded` is false, draw neither version: a row that
 * is about to leave must not flash.
 */
export function useShortMenus(): { short: boolean; loaded: boolean } {
  const { hidden, loaded } = useHiddenSettings();
  return { short: hidden.has("navigation.advanced"), loaded };
}
