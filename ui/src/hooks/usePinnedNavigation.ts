import { useEffect, useMemo } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import {
  isNavigationPin,
  navigationPinCompanyId,
  NEW_TASK_NAVIGATION_PIN,
  SIDEBAR_NAVIGATION_PINS_MAX,
  type SidebarNavigationPins,
} from "@paperclipai/shared";
import { sidebarPreferencesApi } from "@/api/sidebarPreferences";
import { queryKeys } from "@/lib/queryKeys";
import { useAccountBoundMutation } from "./useAccountBoundMutation";
export { projectPinKey } from "@/lib/navigation-pin-keys";

/** New task, Tasks and Inbox lead the pins until the person changes them. */
const LEADING_PINS = [NEW_TASK_NAVIGATION_PIN, "/issues", "/decisions"];
const DEFAULT_PINS = [...LEADING_PINS, "/apps"];
const NO_PINS: string[] = [];
/** Company and person pairs whose browser pins this page has already offered the server, once per load. */
const importedScopes = new Set<string>();
/** Where pins were kept in each browser before the server kept them. Read once to import, never written. */
const legacyStorageKey = (userId: string) => `paperclip.coordinator.pinned-nav.v1:${encodeURIComponent(userId)}`;

/** The pins this browser kept for this company, after the three rows that always sat above them. */
function legacyPins(userId: string, companyId: string): string[] | null {
  let stored: string | null;
  try { stored = localStorage.getItem(legacyStorageKey(userId)); } catch { return null; }
  if (stored === null) return null;
  let entries: unknown;
  try { entries = JSON.parse(stored); } catch { return null; }
  if (!Array.isArray(entries)) return null;
  const own = entries.filter((entry): entry is string => typeof entry === "string" && isNavigationPin(entry)
    && (navigationPinCompanyId(entry) ?? companyId.toLowerCase()) === companyId.toLowerCase());
  return [...new Set([...LEADING_PINS, ...own])].slice(0, SIDEBAR_NAVIGATION_PINS_MAX);
}

/** A person's pinned sidebar items in one company, kept on the server so every browser shows the same. */
export function usePinnedNavigation(userId: string | null | undefined, companyId?: string | null) {
  const queryClient = useQueryClient();
  const enabled = Boolean(companyId && userId);
  const queryKey = useMemo(
    () => queryKeys.navigationPins(companyId ?? "__none__", userId ?? "__anon__"),
    [companyId, userId],
  );
  const query = useQuery({ queryKey, queryFn: () => sidebarPreferencesApi.getNavigationPins(companyId!), enabled });
  const saved = query.data?.pins;
  // Until the first read answers, show nothing rather than pins this person may have moved.
  const pins = !enabled ? NO_PINS : query.data ? saved ?? DEFAULT_PINS : query.isError ? DEFAULT_PINS : NO_PINS;
  const keys = useMemo(() => new Set(pins), [pins]);
  // Pins change only once the server's list is known; a failed refetch keeps that list.
  const canPin = enabled && query.data !== undefined;

  // The server saves for the request's user, so a restored sidebar must not
  // send (or optimistically apply) pins before the session is verified.
  const mutation = useAccountBoundMutation({
    scope: { id: `navigation-pins:${companyId}:${userId}` },
    mutationFn: (next: string[]) => sidebarPreferencesApi.updateNavigationPins(companyId!, { pins: next }),
    onMutate: async (next) => {
      // A read in flight must not land over the pins just chosen.
      await queryClient.cancelQueries({ queryKey });
      queryClient.setQueryData<SidebarNavigationPins>(queryKey, current => ({ pins: next, updatedAt: current?.updatedAt ?? null }));
    },
    onError: () => queryClient.invalidateQueries({ queryKey }),
  });

  useEffect(() => {
    if (!enabled || !query.isSuccess || saved !== null) return;
    const scope = `${companyId}:${userId}`;
    if (importedScopes.has(scope)) return;
    importedScopes.add(scope);
    const legacy = legacyPins(userId!, companyId!);
    if (legacy) mutation.mutate(legacy);
  }, [companyId, enabled, mutation, query.isSuccess, saved, userId]);

  function current() {
    return queryClient.getQueryData<SidebarNavigationPins>(queryKey)?.pins ?? DEFAULT_PINS;
  }

  function toggle(to: string) {
    if (!canPin) return;
    const pinned = current();
    mutation.mutate(pinned.includes(to) ? pinned.filter(entry => entry !== to) : [...pinned, to]);
  }

  /** Reorders the pins shown; a pin that is not shown keeps its slot. */
  function reorder(visibleOrder: string[]) {
    if (!canPin) return;
    const pinned = current();
    const pinnedKeys = new Set(pinned);
    const ordered = [...new Set(visibleOrder)].filter(entry => pinnedKeys.has(entry));
    const visible = new Set(ordered);
    let index = 0;
    mutation.mutate(pinned.map(entry => visible.has(entry) ? ordered[index++] : entry));
  }

  return {
    pins,
    keys,
    toggle,
    reorder,
    canPin,
    error: mutation.isError ? "Couldn’t save pinned items. Try again." : null,
  };
}
