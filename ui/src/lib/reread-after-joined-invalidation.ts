import { useEffect, useRef } from "react";
import { hashKey, type QueryClient, type QueryKey } from "@tanstack/react-query";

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
