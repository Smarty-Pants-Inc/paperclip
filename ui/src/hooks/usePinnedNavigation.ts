import { createContext, useCallback, useContext, useMemo, useState, useSyncExternalStore } from "react";
import { legacyPinKey } from "@/lib/navigation-pin-keys";
export { projectPinKey } from "@/lib/navigation-pin-keys";

export type PinUpdate = (current: string[]) => string[];

export const PinnedNavigationContext = createContext<{
  userId: string | null;
  pins?: string[];
  canPin: boolean;
  read: () => string[] | undefined;
  save: (update: PinUpdate) => void;
  error: string | null;
} | null>(null);

const UPDATED = "paperclip:pinned-navigation-updated";
const EMPTY = "[]";
const DEFAULT_PINS = JSON.stringify(["/apps"]);

function read(key: string | null) {
  try { return key ? localStorage.getItem(key) ?? DEFAULT_PINS : EMPTY; }
  catch { return EMPTY; }
}

function parse(value: string): string[] {
  try {
    const entries: unknown = JSON.parse(value);
    return Array.isArray(entries) ? [...new Set(entries.filter((entry): entry is string => typeof entry === "string"))] : [];
  } catch { return []; }
}

/** The app supplies a company preference. Standalone navigation without a company provider stays browser-local. */
export function usePinnedNavigation(userId: string | null | undefined) {
  const store = useContext(PinnedNavigationContext);
  const key = !store && userId ? legacyPinKey(userId) : null;
  const [failure, setFailure] = useState<{ key: string; message: string } | null>(null);
  const subscribe = useCallback((notify: () => void) => {
    if (!key) return () => {};
    const storage = (event: StorageEvent) => { if (event.key === key || event.key === null) notify(); };
    const updated = (event: Event) => { if ((event as CustomEvent<string>).detail === key) notify(); };
    window.addEventListener("storage", storage);
    window.addEventListener(UPDATED, updated);
    return () => { window.removeEventListener("storage", storage); window.removeEventListener(UPDATED, updated); };
  }, [key]);
  const snapshot = useSyncExternalStore(subscribe, () => read(key), () => EMPTY);
  const local = useMemo(() => parse(snapshot), [snapshot]);
  const active = store && userId && store.userId === userId && store.pins ? store : null;
  const pins = active?.pins ?? local;
  const currentPins = () => active ? active.read() : key ? parse(read(key)) : undefined;

  const keys = useMemo(() => new Set(pins), [pins]);

  function save(update: PinUpdate) {
    if (active) return active.save(update);
    if (!key) return;
    try {
      localStorage.setItem(key, JSON.stringify(update(parse(read(key)))));
      setFailure(null);
      window.dispatchEvent(new CustomEvent(UPDATED, { detail: key }));
    } catch {
      setFailure({ key, message: "Couldn’t save pinned items. Allow browser storage and try again." });
    }
  }

  function toggle(to: string) {
    const current = currentPins();
    if (!current) return;
    // Replay the intended action, not a second toggle if another browser
    // already made the same change.
    if (current.includes(to)) save(list => list.filter(entry => entry !== to));
    else save(list => list.includes(to) ? list : [...list, to]);
  }

  function reorder(visibleOrder: string[]) {
    save(current => {
      const currentKeys = new Set(current);
      const ordered = [...new Set(visibleOrder)].filter(entry => currentKeys.has(entry));
      const visible = new Set(ordered);
      let index = 0;
      return current.map(entry => visible.has(entry) ? ordered[index++] : entry);
    });
  }

  return { pins, keys, toggle, reorder, canPin: active?.canPin ?? !!key, error: store ? store.error : failure?.key === key ? failure.message : null };
}
