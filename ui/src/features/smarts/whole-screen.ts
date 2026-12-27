import { useCallback, useSyncExternalStore } from "react";
import { useLocation, useNavigate } from "@/lib/router";

/**
 * `?smart=<document id>` puts a living document on the whole screen, over
 * whatever page it is on. So the document has an address, and the browser's
 * Back leads out of it.
 */
export const SMART_PARAM = "smart";

/** Set by the server on a task's document that opens in the editor. */
export const isSmart = (document: object | null | undefined) => (document as { smart?: boolean } | null | undefined)?.smart === true;

type Opened = { smartOpenedHere?: boolean } | null;

export function useWholeScreen() {
  const location = useLocation();
  const navigate = useNavigate();
  const id = new URLSearchParams(location.search).get(SMART_PARAM);
  const openedHere = (location.state as Opened)?.smartOpenedHere === true;

  const go = useCallback((next: string | null) => {
    const params = new URLSearchParams(location.search);
    if (next) params.set(SMART_PARAM, next);
    else params.delete(SMART_PARAM);
    const search = params.toString();
    const to = { pathname: location.pathname, search: search && `?${search}`, hash: location.hash };
    if (next) navigate(to, { state: { ...(location.state as object | null), smartOpenedHere: true }, preventScrollReset: true });
    // Back over our own step, so that the browser's Back doesn't open it once more. From a link there is no such step.
    else if (openedHere) navigate(-1);
    else navigate(to, { replace: true, preventScrollReset: true });
  }, [location, navigate, openedHere]);
  return { id, open: useCallback((next: string) => go(next), [go]), leave: useCallback(() => go(null), [go]) };
}

/** Documents that stand in a side panel right now: those go to the whole screen from where they are. */
const docked = new Map<string, number>();
const listeners = new Set<() => void>();
const count = (id: string, by: 1 | -1) => {
  const next = (docked.get(id) ?? 0) + by;
  if (next > 0) docked.set(id, next);
  else docked.delete(id);
  listeners.forEach(fn => fn());
};
export function dock(id: string) {
  count(id, 1);
  return () => count(id, -1);
}
const subscribe = (fn: () => void) => { listeners.add(fn); return () => void listeners.delete(fn); };
export const useIsDocked = (id: string | null) => useSyncExternalStore(subscribe, () => id !== null && docked.has(id));
