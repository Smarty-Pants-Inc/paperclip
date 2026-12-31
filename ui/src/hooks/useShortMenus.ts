import type { QueryClient } from "@tanstack/react-query";
import { savedShortMenus } from "@/lib/short-menus-memory";

// The document itself is the answer, including when neither setting is hidden.
export function useShortMenus(): { short: boolean; loaded: boolean } {
  return { short: savedShortMenus(), loaded: true };
}

/** Also used by workspace hooks that can run without a query provider. */
export function useShortMenusFrom(_client: QueryClient): boolean {
  return savedShortMenus();
}
