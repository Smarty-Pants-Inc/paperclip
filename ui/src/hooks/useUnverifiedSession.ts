import { useCallback, useSyncExternalStore } from "react";
import type { QueryClient } from "@tanstack/react-query";
import { hasUnverifiedSession, subscribeCachedSession } from "@/lib/cached-session";

/** Reactive read of the persisted-session verification gate. */
export function useUnverifiedSession(client: QueryClient): boolean {
  const subscribe = useCallback(
    (listener: () => void) => subscribeCachedSession(client, listener),
    [client],
  );
  return useSyncExternalStore(
    subscribe,
    () => hasUnverifiedSession(client),
    () => false,
  );
}
