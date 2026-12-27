import { useQuery, type QueryClient } from "@tanstack/react-query";
import { healthApi } from "@/api/health";
import { queryKeys } from "@/lib/queryKeys";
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

/** The same answer for a hook that also runs with no provider above it, from the client it holds. */
export function useShortMenusFrom(client: QueryClient): boolean {
  const health = useQuery({ queryKey: queryKeys.health, queryFn: () => healthApi.get(), enabled: false }, client);
  return health.data?.hiddenSettings?.includes("navigation.advanced") === true;
}
