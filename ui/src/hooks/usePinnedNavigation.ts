import { useEffect, useMemo, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import {
  isNavigationPin,
  navigationPinCompanyId,
  NEW_TASK_NAVIGATION_PIN,
  SIDEBAR_NAVIGATION_PINS_MAX,
  type SidebarNavigationPins,
} from "@paperclipai/shared";
import { ApiError } from "@/api/client";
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
/** The list each company and person pair last read from or saved to the server: what a change is sent against. */
const serverLists = new Map<string, string[] | null>();
/** A list too long for the server, kept in this page until the person unpins enough for it to fit. */
const unsavedLists = new Map<string, string[]>();
/** Where pins were kept in each browser before the server kept them. Read once to import, never written. */
const legacyStorageKey = (userId: string) => `paperclip.coordinator.pinned-nav.v1:${encodeURIComponent(userId)}`;

/** The pins this browser kept for this company, after the three rows that always sat above them, all of them. */
function legacyPins(userId: string, companyId: string): string[] | null {
  let stored: string | null;
  try { stored = localStorage.getItem(legacyStorageKey(userId)); } catch { return null; }
  if (stored === null) return null;
  let entries: unknown;
  try { entries = JSON.parse(stored); } catch { return null; }
  if (!Array.isArray(entries)) return null;
  const own = entries.filter((entry): entry is string => typeof entry === "string" && isNavigationPin(entry)
    && (navigationPinCompanyId(entry) ?? companyId.toLowerCase()) === companyId.toLowerCase());
  return [...new Set([...LEADING_PINS, ...own])];
}

class TooManyPinsError extends Error {
  constructor(readonly count: number) { super(`${count} pins`); }
}

type PinsChange = { edit: (pins: string[]) => string[]; onlyIfNeverSaved?: boolean };

/** A person's pinned sidebar items in one company, kept on the server so every browser shows the same. */
export function usePinnedNavigation(userId: string | null | undefined, companyId?: string | null) {
  const queryClient = useQueryClient();
  const enabled = Boolean(companyId && userId);
  const scope = `${companyId}:${userId}`;
  const queryKey = useMemo(
    () => queryKeys.navigationPins(companyId ?? "__none__", userId ?? "__anon__"),
    [companyId, userId],
  );
  const query = useQuery({
    queryKey,
    queryFn: async () => {
      const read = await sidebarPreferencesApi.getNavigationPins(companyId!);
      serverLists.set(scope, read.pins);
      return read;
    },
    enabled,
  });
  const saved = query.data?.pins;
  const legacy = useMemo(() => enabled && saved === null ? legacyPins(userId!, companyId!) : null, [enabled, saved, userId, companyId]);
  /** Before the first save: a list kept in this page, else the browser's old list, else the default. */
  const unsavedBase = () => unsavedLists.get(scope) ?? legacy ?? DEFAULT_PINS;
  // Until the first read answers, show nothing rather than pins this person may have moved.
  const pins = !enabled ? NO_PINS : query.data ? saved ?? unsavedLists.get(scope) ?? legacy ?? DEFAULT_PINS
    : query.isError ? DEFAULT_PINS : NO_PINS;
  const keys = useMemo(() => new Set(pins), [pins]);
  // Pins change only once the server's list is known; a failed refetch keeps that list.
  const canPin = enabled && query.data !== undefined;
  const [tooMany, setTooMany] = useState<{ scope: string; count: number } | null>(null);

  // The server saves for the request's user, so a restored sidebar must not
  // send (or optimistically apply) pins before the session is verified.
  const mutation = useAccountBoundMutation({
    mutationKey: ["navigation-pins", scope],
    scope: { id: `navigation-pins:${scope}` },
    mutationFn: async ({ edit, onlyIfNeverSaved }: PinsChange) => {
      if (!serverLists.has(scope)) serverLists.set(scope, (await sidebarPreferencesApi.getNavigationPins(companyId!)).pins);
      // The change is made on the server's list, and saved only while that list is unchanged; when another
      // client saved first, the change is made again on the list it saved, so neither change is lost.
      for (let attempt = 0; ; attempt += 1) {
        const expected = serverLists.get(scope) ?? null;
        if (onlyIfNeverSaved && expected !== null) return { pins: expected, updatedAt: null } satisfies SidebarNavigationPins;
        const next = edit(expected ?? unsavedBase());
        if (next.length > SIDEBAR_NAVIGATION_PINS_MAX) {
          if (expected === null) unsavedLists.set(scope, next);
          throw new TooManyPinsError(next.length);
        }
        try {
          const result = await sidebarPreferencesApi.updateNavigationPins(companyId!, { pins: next, expected });
          serverLists.set(scope, result.pins);
          unsavedLists.delete(scope);
          return result;
        } catch (error) {
          const current = error instanceof ApiError && error.status === 409
            ? (error.body as { current?: SidebarNavigationPins } | null)?.current : undefined;
          if (!current || attempt >= 3) throw error;
          serverLists.set(scope, current.pins);
        }
      }
    },
    onMutate: async ({ edit, onlyIfNeverSaved }) => {
      // A read in flight must not land over the pins just chosen.
      await queryClient.cancelQueries({ queryKey });
      setTooMany(null);
      if (onlyIfNeverSaved) return;
      queryClient.setQueryData<SidebarNavigationPins>(queryKey, current => ({
        pins: edit(current?.pins ?? unsavedBase()), updatedAt: current?.updatedAt ?? null,
      }));
    },
    onSuccess: (result) => {
      // Later changes still waiting keep showing; the last one to finish shows what the server holds.
      if (queryClient.isMutating({ mutationKey: ["navigation-pins", scope] }) <= 1) queryClient.setQueryData(queryKey, result);
    },
    onError: (error) => {
      if (error instanceof TooManyPinsError) {
        setTooMany({ scope, count: error.count });
        // A list that was never saved stays as the person left it, in this page, until it fits.
        if (serverLists.get(scope) === null) return;
      }
      return queryClient.invalidateQueries({ queryKey });
    },
  });

  useEffect(() => {
    if (!enabled || !query.isSuccess || saved !== null || !legacy || importedScopes.has(scope)) return;
    if (legacy.length > SIDEBAR_NAVIGATION_PINS_MAX) {
      // Saving would cut pins off: keep the whole list here, and save it once enough are unpinned.
      unsavedLists.set(scope, legacy);
      setTooMany(previous => previous?.scope === scope && previous.count === legacy.length ? previous : { scope, count: legacy.length });
      return;
    }
    importedScopes.add(scope);
    mutation.mutate({ edit: () => legacy, onlyIfNeverSaved: true });
  }, [enabled, legacy, mutation, query.isSuccess, saved, scope]);

  function toggle(to: string) {
    if (!canPin) return;
    mutation.mutate({ edit: pinned => pinned.includes(to) ? pinned.filter(entry => entry !== to) : [...pinned, to] });
  }

  /** Reorders the pins shown; a pin that is not shown keeps its slot. */
  function reorder(visibleOrder: string[]) {
    if (!canPin) return;
    mutation.mutate({
      edit: pinned => {
        const pinnedKeys = new Set(pinned);
        const ordered = [...new Set(visibleOrder)].filter(entry => pinnedKeys.has(entry));
        const visible = new Set(ordered);
        let index = 0;
        return pinned.map(entry => visible.has(entry) ? ordered[index++] : entry);
      },
    });
  }

  const tooManyHere = tooMany?.scope === scope ? tooMany.count : null;
  return {
    pins,
    keys,
    toggle,
    reorder,
    canPin,
    error: tooManyHere !== null
      ? `${tooManyHere} items are pinned, and up to ${SIDEBAR_NAVIGATION_PINS_MAX} can be saved. Unpin ${tooManyHere - SIDEBAR_NAVIGATION_PINS_MAX} to save your pins.`
      : mutation.isError ? "Couldn’t save pinned items. Try again." : null,
  };
}
