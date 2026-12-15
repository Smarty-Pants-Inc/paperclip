import { useEffect, useRef } from "react";
import { hashKey, type Query, type QueryClient, type QueryKey } from "@tanstack/react-query";

/**
 * An invalidation that lands while a read is in flight joins that read
 * (`cancelRefetch: false`), and TanStack clears it when the older read settles.
 * That older read can predate the change the invalidation announced (for example
 * a card created before the first live subscription), so read once more after it.
 */
export function useRereadAfterJoinedInvalidation(
  queryClient: QueryClient,
  queryKey: QueryKey,
  enabled: boolean,
): void {
  const keyRef = useRef(queryKey);
  keyRef.current = queryKey;
  const hash = hashKey(queryKey);
  useEffect(() => {
    if (!enabled) return undefined;
    let joined = false;
    return queryClient.getQueryCache().subscribe((event) => {
      if (event.type !== "updated" || event.query.queryHash !== hash) return;
      const { action } = event;
      if (action.type === "invalidate" && event.query.state.fetchStatus === "fetching") {
        joined = true;
      } else if (joined && (action.type === "success" || action.type === "error")) {
        joined = false;
        void queryClient.invalidateQueries({ queryKey: keyRef.current, exact: true });
      }
    });
  }, [queryClient, hash, enabled]);
}

const rereadAfterInFlight = new WeakSet<Query>();

/** Read a query once more after its in-flight read settles, without restarting that read. */
export function readAgainAfterInFlightRead(queryClient: QueryClient, query: Query): void {
  if (query.state.fetchStatus !== "fetching" || rereadAfterInFlight.has(query)) return;
  rereadAfterInFlight.add(query);
  const cache = queryClient.getQueryCache();
  const unsubscribe = cache.subscribe((event) => {
    if (event.query !== query) return;
    const settled = event.type === "removed" ||
      (event.type === "updated" && (event.action.type === "success" || event.action.type === "error"));
    if (!settled) return;
    unsubscribe();
    rereadAfterInFlight.delete(query);
    if (event.type !== "removed") void queryClient.invalidateQueries({ queryKey: query.queryKey, exact: true });
  });
}

/**
 * A live change can arrive while a read of the same key is already in flight and
 * already invalidated (for example by the first healthy socket open). That
 * invalidation is then no state change, and the read, or the identical GET the API
 * client shares with it, can predate the change. Invalidate now, and read once more
 * after each such in-flight read settles.
 */
export function invalidateAfterInFlightRead(queryClient: QueryClient, queryKey: QueryKey): Promise<void> {
  for (const query of queryClient.getQueryCache().findAll({ queryKey })) readAgainAfterInFlightRead(queryClient, query);
  return queryClient.invalidateQueries({ queryKey });
}
