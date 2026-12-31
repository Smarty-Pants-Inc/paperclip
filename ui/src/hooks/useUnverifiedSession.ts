import { useCallback, useEffect, useState, useSyncExternalStore } from "react";
import type { QueryClient } from "@tanstack/react-query";
import { hasUnverifiedSession, subscribeCachedSession } from "@/lib/cached-session";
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
 * answer is still pending. In a declared outage no answer can arrive, and
 * restored content shows as it did before (the restore-in-an-outage behaviour);
 * a 401 or another account still clears it.
 *
 * `viewKey` names what this view is showing, for example the task or agent. A
 * view shown during the outage stays shown when the connection returns, so
 * recovering does not hide it again and lose its local state. That release
 * belongs to this mounted view and to its uninterrupted display of this key: a
 * view opened later, one moved to other content, or one that comes back to the
 * first content waits for the identity answer like any other. A view without a
 * key names no content, so it is never released.
 */
export function useHoldUnverifiedSavedPaint(client: QueryClient | null | undefined, viewKey: string | null | undefined): boolean {
  const sessionUnverified = useUnverifiedSession(client);
  const { status } = useConnectivity();
  const [shownInOutage, setShownInOutage] = useState<string | null>(null);
  const key = viewKey || null;
  const inOutage = sessionUnverified && status !== "online";
  useEffect(() => {
    if (inOutage) setShownInOutage(key);
    else setShownInOutage(shown => (sessionUnverified && shown === key ? shown : null));
  }, [inOutage, key, sessionUnverified]);
  return sessionUnverified && status === "online" && (key === null || shownInOutage !== key);
}
