import { useCallback, useSyncExternalStore } from "react";
import type { QueryClient } from "@tanstack/react-query";
import { hasUnverifiedSession, subscribeCachedSession } from "@/lib/cached-session";
import { useConnectivity } from "@/lib/connectivity";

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

/**
 * Whether restored saved content must stay behind the loading shell: the saved
 * session is not yet verified while the server is reachable, so the identity
 * answer is still pending. Once the connectivity layer has declared an outage,
 * no identity answer can arrive, and restored content shows as it did before
 * (the restore-in-an-outage behaviour); a 401 or another account still clears it.
 */
export function useHoldUnverifiedSavedPaint(client: QueryClient): boolean {
  const sessionUnverified = useUnverifiedSession(client);
  const { status } = useConnectivity();
  return sessionUnverified && status === "online";
}
