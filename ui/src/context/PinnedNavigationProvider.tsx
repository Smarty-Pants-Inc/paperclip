import { useEffect, useMemo, useRef, type ReactNode } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "@/api/client";
import { useAccountIdentity } from "@/api/companies-query";
import { sidebarPreferencesApi } from "@/api/sidebarPreferences";
import { useAccountBoundMutation } from "@/hooks/useAccountBoundMutation";
import { useCoordinatorWorkspaceEnabled } from "@/hooks/useCoordinatorWorkspaceEnabled";
import { useShortMenus } from "@/hooks/useShortMenus";
import { useShortNavigation } from "@/hooks/useShortNavigation";
import { PinnedNavigationContext, type PinUpdate } from "@/hooks/usePinnedNavigation";
import { legacyPinKey } from "@/lib/navigation-pin-keys";
import { retryTransientOnly } from "@/lib/query-client";
import { queryKeys } from "@/lib/queryKeys";
import { DEFAULT_PINS, INITIAL_PAGES, withShortPages } from "@/lib/short-navigation";
import { useCompany } from "./CompanyContext";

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
    return [...new Set([...INITIAL_PAGES, ...pins])];
  } catch { return null; }
}

async function loadPins(userId: string, companyId: string, importLegacy: boolean) {
  const result = await sidebarPreferencesApi.getProjectOrder(companyId);
  // An in-flight GET can have been coalesced with one made under an earlier session.
  if (result.userId !== userId) throw new Error("The signed-in account changed");
  if (result.pinnedNavigation != null) return result.pinnedNavigation;
  const legacy = importLegacy ? browserPins(userId, companyId) : null;
  if (!legacy) return null;
  const saved = await sidebarPreferencesApi.savePins(companyId, userId, legacy, { importOnly: true });
  return saved.pinnedNavigation ?? null;
}

/** One list for the sidebar, project rows and agent pages. Never draw a default over a pending server read. */
export function PinnedNavigationProvider({ children }: { children: ReactNode }) {
  const { selectedCompanyId: companyId, companies } = useCompany();
  const { userId, current } = useAccountIdentity();
  const coordinatorWorkspace = useCoordinatorWorkspaceEnabled();
  // With the short menus everybody has all its pages. They are drawn at once, and saved with the first
  // edit, which the effect below makes by itself once the server has said so.
  const shortNavigation = useShortNavigation();
  const menus = useShortMenus();
  const adds = menus.loaded && menus.short;
  const client = useQueryClient();
  const queryKey = useMemo(() => queryKeys.sidebarPreferences.pins(companyId, userId), [companyId, userId]);
  const cacheKey = `paperclip.coordinator.pins:${companyId}:${userId}`;
  const enabled = Boolean(current && companyId && userId && companies.some(company => company.id === companyId));
  // Classic navigation reads and saves pins but never imports the old browser list.
  // Wait for the workspace choice, so the one-time import never runs by guess.
  const queryEnabled = enabled && coordinatorWorkspace.loaded;
  // The query cache also contains optimistic edits. Only server answers may
  // supply the comparison value, including null for an unsaved default list.
  const confirmed = useRef(new Map<string, string[] | null>());
  const query = useQuery({
    queryKey,
    enabled: queryEnabled,
    queryFn: async ({ signal }) => {
      const saved = await loadPins(userId!, companyId!, coordinatorWorkspace.enabled);
      if (!signal.aborted) confirmed.current.set(cacheKey, saved);
      return saved ?? DEFAULT_PINS;
    },
    // Do not leave the main navigation blank during the transient-error backoff.
    retry: retryTransientOnly(0),
    placeholderData: () => enabled ? cachedPins(cacheKey) : undefined,
  });
  // A failed refresh keeps the last list visible, but only a successful read allows edits.
  // A failed first read falls back to this account's cached list before defaults.
  const pins = query.data ?? (query.error ? cachedPins(cacheKey) ?? DEFAULT_PINS : undefined);
  const canPin = enabled && query.isSuccess && !query.isPlaceholderData;
  useEffect(() => {
    if (canPin && query.data && !client.isMutating({ mutationKey: queryKey })) cachePins(cacheKey, query.data);
  }, [cacheKey, canPin, client, query.data, queryKey]);
  const mutation = useAccountBoundMutation({
    mutationKey: queryKey,
    // Do not let a slower earlier drag arrive after a newer edit.
    scope: { id: cacheKey },
    mutationFn: async (update: PinUpdate, { assertCurrentAccount }) => {
      for (let attempt = 1; ; attempt++) {
        assertCurrentAccount();
        const expected = confirmed.current.get(cacheKey) ?? null;
        try {
          // With no saved list, the first edit starts from the old browser list, as the import would have.
          return await sidebarPreferencesApi.savePins(companyId!, userId!, update(expected ?? browserPins(userId!, companyId!) ?? DEFAULT_PINS), {
            expectedPinnedNavigation: expected,
          });
        } catch (error) {
          if (!(error instanceof ApiError) || error.status !== 409) throw error;
          const latest = (error.body as { pinnedNavigation?: unknown } | null)?.pinnedNavigation;
          if (latest !== null && !(Array.isArray(latest) && latest.every(key => typeof key === "string"))) throw error;
          confirmed.current.set(cacheKey, latest);
          if (attempt >= 3) throw error;
        }
      }
    },
    onSuccess: ({ pinnedNavigation }) => {
      if (!pinnedNavigation) return;
      confirmed.current.set(cacheKey, pinnedNavigation);
      if (client.isMutating({ mutationKey: queryKey }) !== 1) return;
      client.setQueryData(queryKey, pinnedNavigation);
      cachePins(cacheKey, pinnedNavigation);
    },
    onError: () => {
      if (client.isMutating({ mutationKey: queryKey }) === 1) void client.invalidateQueries({ queryKey });
    },
  });
  // Classic skips the import, so read again once the person switches to the coordinator sidebar.
  const wasCoordinator = useRef(coordinatorWorkspace.enabled);
  useEffect(() => {
    if (coordinatorWorkspace.enabled && !wasCoordinator.current) void client.invalidateQueries({ queryKey });
    wasCoordinator.current = coordinatorWorkspace.enabled;
  }, [client, coordinatorWorkspace.enabled, queryKey]);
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

  const complete = (list: string[]) => adds ? withShortPages(list) : list;
  const save = (update: PinUpdate) => {
    if (!canPin) return;
    void client.cancelQueries({ queryKey });
    client.setQueryData<string[]>(queryKey, current => current && update(complete(current)));
    mutation.mutate(current => update(complete(current)));
  };
  // Once per person and company: after a refused save the next load tries again, not this one.
  const added = useRef<string | null>(null);
  const due = adds && canPin && !!query.data && withShortPages(query.data) !== query.data;
  useEffect(() => {
    if (!due || added.current === cacheKey) return;
    added.current = cacheKey;
    save(list => list);
  }, [due, cacheKey]);

  return <PinnedNavigationContext.Provider value={{
    userId,
    pins: enabled ? pins && (shortNavigation ? withShortPages(pins) : pins) : undefined,
    canPin,
    read: () => {
      const saved = canPin ? client.getQueryData<string[]>(queryKey) : undefined;
      return saved && complete(saved);
    },
    save,
    error: query.error ? "Couldn’t load pinned items. Reload to try again."
      : mutation.error ? "Couldn’t save pinned items. Check your connection and try again." : null,
  }}>{children}</PinnedNavigationContext.Provider>;
}
