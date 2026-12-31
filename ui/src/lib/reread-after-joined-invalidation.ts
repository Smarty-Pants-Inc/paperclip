import { useEffect } from "react";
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
  const hash = hashKey(queryKey);
  useEffect(() => {
    if (!enabled) return undefined;
    return queryClient.getQueryCache().subscribe((event) => {
      if (event.type !== "updated" || event.query.queryHash !== hash) return;
      // One shared read-again per in-flight read, whoever joined it first.
      if (event.action.type === "invalidate") readAgainAfterInFlightRead(queryClient, event.query);
    });
  }, [queryClient, hash, enabled]);
}

const rereadAfterInFlight = new WeakMap<Query, { defer?: () => void }>();

/** Read a query once more after its in-flight read settles, without restarting that read. */
export function readAgainAfterInFlightRead(queryClient: QueryClient, query: Query, defer?: () => void): void {
  if (query.state.fetchStatus !== "fetching") return;
  const pending = rereadAfterInFlight.get(query);
  if (pending) {
    // A chat can wait for its first picture only if every caller can. Reviews has no chat.
    if (!defer) delete pending.defer;
    return;
  }
  const repeat = { defer };
  rereadAfterInFlight.set(query, repeat);
  const cache = queryClient.getQueryCache();
  const unsubscribe = cache.subscribe((event) => {
    if (event.query !== query) return;
    // A manual cache write is not the in-flight read settling.
    const settled = event.type === "removed" || (event.type === "updated" &&
      ((event.action.type === "success" && !event.action.manual) || event.action.type === "error"));
    if (!settled) return;
    unsubscribe();
    rereadAfterInFlight.delete(query);
    if (event.type === "removed") return;
    if (repeat.defer) repeat.defer();
    else void queryClient.invalidateQueries({ queryKey: query.queryKey, exact: true });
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
