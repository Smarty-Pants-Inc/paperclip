import { useCallback, useLayoutEffect, useMemo, useRef } from "react";

/**
 * One function identity for an action handler whose owner makes a new one on
 * each render. It calls the latest handler, so use it only for handlers that
 * run on a person's action, never while drawing. Undefined while there is none.
 */
export function useLatestHandler<T extends (...args: never[]) => unknown>(handler: T | undefined): T | undefined {
  const latest = useRef(handler);
  useLayoutEffect(() => { latest.current = handler; });
  const stable = useCallback((...args: unknown[]) => (latest.current as ((...args: unknown[]) => unknown) | undefined)?.(...args), []);
  return handler ? stable as unknown as T : undefined;
}

function sameEntries(a: ReadonlySet<unknown> | ReadonlyMap<unknown, unknown>, b: ReadonlySet<unknown> | ReadonlyMap<unknown, unknown>) {
  if (a.size !== b.size || (a instanceof Map) !== (b instanceof Map)) return false;
  if (a instanceof Map) return [...a].every(([key, value]) => (b as ReadonlyMap<unknown, unknown>).has(key) && Object.is((b as ReadonlyMap<unknown, unknown>).get(key), value));
  return [...a].every(value => b.has(value));
}

/** The previous Set or Map while its entries are the same, so what reads it keeps its identity across live updates. */
export function useSameEntries<T extends ReadonlySet<unknown> | ReadonlyMap<unknown, unknown>>(value: T): T {
  const kept = useRef(value);
  if (kept.current !== value && !sameEntries(kept.current, value)) kept.current = value;
  return kept.current;
}

const plain = (value: unknown): value is Record<string, unknown> =>
  !!value && typeof value === "object" && Object.getPrototypeOf(value) === Object.prototype && !("$$typeof" in value);

/** React Query's structural sharing (`replaceEqualDeep`), which also keeps a Date that names the same time and a Map's entries. */
function share<T>(previous: unknown, next: T, depth = 0): T {
  if (Object.is(previous, next)) return previous as T;
  if (previous instanceof Date && next instanceof Date) return (previous.getTime() === next.getTime() ? previous : next) as T;
  if (previous instanceof Map && next instanceof Map) {
    const copy = new Map([...next].map(([key, value]) => [key, share(previous.get(key), value, depth + 1)]));
    return (copy.size === previous.size && [...copy].every(([key, value]) => previous.has(key) && previous.get(key) === value) ? previous : copy) as T;
  }
  const arrays = Array.isArray(previous) && Array.isArray(next);
  if (depth > 100 || (!arrays && !(plain(previous) && plain(next)))) return next;
  const before = previous as Record<string, unknown>;
  const keys = Object.keys(next as object);
  const copy: Record<string, unknown> = arrays ? [] as unknown as Record<string, unknown> : {};
  let same = keys.length === Object.keys(before).length;
  for (const key of keys) {
    copy[key] = share(before[key], (next as Record<string, unknown>)[key], depth + 1);
    if (copy[key] !== before[key] || !Object.hasOwn(before, key)) same = false;
  }
  return (same ? previous : copy) as T;
}

/** Keeps each row's object (by key) while its data is unchanged, so a live update gives new objects only to the rows it changed. */
export function useSharedRows<T>(rows: readonly T[], keyOf: (row: T) => string): T[] {
  const previous = useRef({ byKey: new Map<string, T>(), rows: [] as T[] });
  return useMemo(() => {
    const byKey = new Map<string, T>();
    const shared = rows.map(row => {
      const next = share(previous.current.byKey.get(keyOf(row)), row);
      byKey.set(keyOf(row), next);
      return next;
    });
    const last = previous.current.rows;
    // The same rows in the same order keep the list's identity too.
    previous.current = { byKey, rows: shared.length === last.length && shared.every((row, index) => row === last[index]) ? last : shared };
    return previous.current.rows;
  }, [rows]); // eslint-disable-line react-hooks/exhaustive-deps -- keyOf is a pure key function
}

/** The previous value while it holds the same data (structural sharing, as `useSharedRows`). */
export function useShared<T>(value: T): T {
  const kept = useRef(value);
  kept.current = share(kept.current, value);
  return kept.current;
}
