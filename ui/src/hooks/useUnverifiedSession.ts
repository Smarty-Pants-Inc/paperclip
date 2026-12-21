import { useCallback, useEffect, useSyncExternalStore } from "react";
import type { QueryClient } from "@tanstack/react-query";
import {
  hasOutageReleasedSession,
  hasUnverifiedSession,
  releaseCachedSessionForOutage,
  subscribeCachedSession,
} from "@/lib/cached-session";
import { useConnectivity } from "@/lib/connectivity";

/** Reactive read of the persisted-session verification gate. */
export function useUnverifiedSession(client: QueryClient | null | undefined): boolean {
  const subscribe = useCallback(
    (listener: () => void) => client ? subscribeCachedSession(client, listener) : () => {},
    [client],
  );
  return useSyncExternalStore(
    subscribe,
    () => client ? hasUnverifiedSession(client) : false,
    () => false,
  );
}

/**
 * Whether restored saved content must stay behind the loading shell: the saved
 * session is not yet verified while the server is reachable, so the identity
 * answer is still pending. Once the connectivity layer has declared an outage,
 * no identity answer can arrive, and restored content shows as it did before
 * (the restore-in-an-outage behaviour); a 401 or another account still clears it.
 * Once released in an outage, the release lasts until the session is verified, so
 * recovering from the outage does not hide the page again and lose its local state.
 */
export function useHoldUnverifiedSavedPaint(client: QueryClient | null | undefined): boolean {
  const sessionUnverified = useUnverifiedSession(client);
  const { status } = useConnectivity();
  const subscribe = useCallback(
    (listener: () => void) => client ? subscribeCachedSession(client, listener) : () => {},
    [client],
  );
  const releasedInOutage = useSyncExternalStore(
    subscribe,
    () => client ? hasOutageReleasedSession(client) : false,
    () => false,
  );
  const inOutage = sessionUnverified && status !== "online";
  useEffect(() => {
    if (inOutage && client) releaseCachedSessionForOutage(client);
  }, [client, inOutage]);
  return sessionUnverified && status === "online" && !releasedInOutage;
}
