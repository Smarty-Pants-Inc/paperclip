import { useEffect, useMemo, type ReactNode } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useAccountIdentity } from "@/api/companies-query";
import { sidebarPreferencesApi } from "@/api/sidebarPreferences";
import { useAccountBoundMutation } from "@/hooks/useAccountBoundMutation";
import { PinnedNavigationContext } from "@/hooks/usePinnedNavigation";
import { legacyPinKey } from "@/lib/navigation-pin-keys";
import { retryTransientOnly } from "@/lib/query-client";
import { queryKeys } from "@/lib/queryKeys";
import { useCompany } from "./CompanyContext";

const initialPages = ["new-task", "/issues", "/decisions"];
const defaults = [...initialPages, "/apps"];

function cachedPins(key: string): string[] | undefined {
  try {
    const value: unknown = JSON.parse(localStorage.getItem(key) ?? "null");
    return Array.isArray(value) && value.every(pin => typeof pin === "string") ? [...new Set(value)] : undefined;
  } catch { return undefined; }
}

function cachePins(key: string, pins: string[]) {
  try { localStorage.setItem(key, JSON.stringify(pins)); } catch { /* Optional browser cache. */ }
}

function browserPins(userId: string, companyId: string) {
  try {
    const saved: unknown = JSON.parse(localStorage.getItem(legacyPinKey(userId)) ?? "null");
    if (!Array.isArray(saved)) return null;
    // Page pins were global. Leave this key read-only until sign-out: each
    // company imports its own resources on its first visit, never before.
    const pins = saved.filter((key): key is string => typeof key === "string" &&
      (key.startsWith("/") || ["task", "project", "agent-chat"].some(kind => key.startsWith(`${kind}:${companyId}:`))));
    return [...new Set([...initialPages, ...pins])];
  } catch { return null; }
}

async function loadPins(userId: string, companyId: string) {
  const result = await sidebarPreferencesApi.getProjectOrder(companyId);
  // An in-flight GET can have been coalesced with one made under an earlier session.
  if (result.userId !== userId) throw new Error("The signed-in account changed");
  if (result.pinnedNavigation != null) return result.pinnedNavigation;
  const legacy = browserPins(userId, companyId);
  if (!legacy) return defaults;
  const saved = await sidebarPreferencesApi.savePins(companyId, userId, legacy, true);
  return saved.pinnedNavigation ?? defaults;
}

/** One list for the sidebar, project rows and agent pages. Never draw a default over a pending server read. */
export function PinnedNavigationProvider({ children }: { children: ReactNode }) {
  const { selectedCompanyId: companyId, companies } = useCompany();
  const { userId, current } = useAccountIdentity();
  const client = useQueryClient();
  const queryKey = useMemo(() => queryKeys.sidebarPreferences.pins(companyId, userId), [companyId, userId]);
  const cacheKey = `paperclip.coordinator.pins:${companyId}:${userId}`;
  const enabled = Boolean(current && companyId && userId && companies.some(company => company.id === companyId));
  const query = useQuery({
    queryKey,
    enabled,
    queryFn: () => loadPins(userId!, companyId!),
    // Do not leave the main navigation blank during the transient-error backoff.
    retry: retryTransientOnly(0),
    placeholderData: () => enabled ? cachedPins(cacheKey) : undefined,
  });
  // A failed refresh keeps the last list visible, but only a successful read allows edits.
  const pins = query.data ?? (query.error ? defaults : undefined);
  const canPin = enabled && query.isSuccess && !query.isPlaceholderData;
  useEffect(() => {
    if (canPin && query.data && !client.isMutating({ mutationKey: queryKey })) cachePins(cacheKey, query.data);
  }, [cacheKey, canPin, client, query.data, queryKey]);
  const mutation = useAccountBoundMutation({
    mutationKey: queryKey,
    // Do not let a slower earlier drag arrive after a newer edit.
    scope: { id: cacheKey },
    mutationFn: (pins: string[]) => sidebarPreferencesApi.savePins(companyId!, userId!, pins),
    onSuccess: ({ pinnedNavigation }) => {
      if (client.isMutating({ mutationKey: queryKey }) !== 1 || !pinnedNavigation) return;
      client.setQueryData(queryKey, pinnedNavigation);
      cachePins(cacheKey, pinnedNavigation);
    },
    onError: () => {
      if (client.isMutating({ mutationKey: queryKey }) === 1) void client.invalidateQueries({ queryKey });
    },
  });
  useEffect(() => {
    if (!enabled) return;
    const changed = (event: StorageEvent) => {
      if (event.key === cacheKey && event.newValue !== null && !client.isMutating({ mutationKey: queryKey })) {
        void client.invalidateQueries({ queryKey });
      }
    };
    window.addEventListener("storage", changed);
    return () => window.removeEventListener("storage", changed);
  }, [client, cacheKey, enabled, queryKey]);

  return <PinnedNavigationContext.Provider value={{
    userId,
    pins: enabled ? pins : undefined,
    canPin,
    read: () => canPin ? client.getQueryData<string[]>(queryKey) : undefined,
    save: pins => {
      if (!canPin) return;
      void client.cancelQueries({ queryKey });
      client.setQueryData(queryKey, pins);
      mutation.mutate(pins);
    },
    error: query.error ? "Couldn’t load pinned items. Reload to try again."
      : mutation.error ? "Couldn’t save pinned items. Check your connection and try again." : null,
  }}>{children}</PinnedNavigationContext.Provider>;
}
