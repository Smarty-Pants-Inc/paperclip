import { useContext } from "react";
import { QueryClient, QueryClientContext, useQuery } from "@tanstack/react-query";
import { experimentalSettingsQueryOptions } from "@/api/companies-query";
import { isRestoredSavedRead } from "@/lib/persisted-query-cache";
import { useShortMenusFrom } from "./useShortMenus";

/** Keeps `useQuery` mountable without a provider; never fetches (query disabled). */
let detachedClient: QueryClient | null = null;
function getDetachedClient(): QueryClient {
  detachedClient ??= new QueryClient();
  return detachedClient;
}

/**
 * Areas of responsibility experimental flag (`enableResponsibilities`).
 *
 * Reads the shared experimental-settings query, so it costs nothing beyond
 * what the shell already loads. Until the first answer, `enabled` is false.
 * A saved answer keeps navigation stable during a refresh. Only the home
 * decision waits for confirmation before redirecting; on failure it shows
 * the error with `retry` instead of guessing the flag is off.
 *
 * Without a QueryClientProvider it resolves to the flag-off default
 * (`{ enabled: false, loaded: true }`), so shared nav components stay
 * mountable in isolation.
 */
export interface ResponsibilitiesFlag {
  enabled: boolean;
  loaded: boolean;
  /** The settings read failed and nothing is cached. */
  error: unknown;
  retry: () => void;
}

const noop = () => {};

export function useResponsibilitiesEnabled({ forHome = false } = {}): ResponsibilitiesFlag {
  const contextClient = useContext(QueryClientContext);
  const client = contextClient ?? getDetachedClient();
  // A saved flag can be up to five minutes behind the operator. On the
  // short sidebar it decides between two different homes; don't redirect
  // on the restored value before this document has heard from the server.
  const short = useShortMenusFrom(client);
  const verify = forHome && short && isRestoredSavedRead(client, experimentalSettingsQueryOptions.queryKey);
  const { data, error, refetch, isFetching } = useQuery(
    {
      ...experimentalSettingsQueryOptions,
      enabled: contextClient != null,
      staleTime: verify ? 0 : experimentalSettingsQueryOptions.staleTime,
    },
    client,
  );
  if (!contextClient) return { enabled: false, loaded: true, error: null, retry: noop };
  const loaded = data !== undefined && !(verify && (isFetching || error != null));
  return {
    enabled: data?.enableResponsibilities === true,
    loaded,
    error: loaded ? null : error ?? null,
    retry: () => void refetch(),
  };
}
