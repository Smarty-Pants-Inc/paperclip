import { createContext, useContext, useLayoutEffect, useRef, useSyncExternalStore, type ReactNode } from "react";
import { QueryClient, QueryClientContext } from "@tanstack/react-query";
import { findUIAdapter } from "@/adapters/registry";
import { useResolvedViewerId } from "@/hooks/useResolvedViewerId";

export type ReasoningDisplay = "inline" | "folded";
const changeEvent = "paperclip:reasoning-display";
const volatilePreferences = new Map<string, ReasoningDisplay>();
let detachedClient: QueryClient | undefined;
const InlineReasoningContext = createContext(false);
const FrozenReasoningContext = createContext<ReadonlySet<string> | undefined>(undefined);
export const useInlineReasoning = () => useContext(InlineReasoningContext);

/** Keep preceding reasoning readable without growing above a painted answer. */
export function useReasoningFrame(id: string) {
  const locked = useContext(FrozenReasoningContext)?.has(id) ?? false;
  const ref = useRef<HTMLDivElement>(null);
  const paintedHeight = useRef<number | undefined>(undefined);
  useLayoutEffect(() => {
    const node = ref.current;
    if (!node) return;
    if (!locked) node.style.height = "";
    if (!locked || paintedHeight.current === undefined) paintedHeight.current = node.getBoundingClientRect().height;
    if (locked) node.style.height = `${paintedHeight.current}px`;
  });
  return { ref, className: locked ? "overflow-auto" : undefined,
    tabIndex: locked ? 0 : undefined, role: locked ? "region" : undefined,
    "aria-label": locked ? "Reasoning" : undefined };
}

function subscribe(notify: () => void) {
  const onStorage = (event: StorageEvent) => {
    if (event.key) volatilePreferences.delete(event.key);
    else volatilePreferences.clear();
    notify();
  };
  window.addEventListener("storage", onStorage);
  window.addEventListener(changeEvent, notify);
  return () => {
    window.removeEventListener("storage", onStorage);
    window.removeEventListener(changeEvent, notify);
  };
}

/** Presentation only: one viewer's browser choice never changes agent config. */
export function useReasoningDisplay(adapterType?: string) {
  const contextClient = useContext(QueryClientContext);
  const client = contextClient ?? (detachedClient ??= new QueryClient());
  const { userId } = useResolvedViewerId({ client, enabled: Boolean(contextClient) });
  const key = userId ? `paperclip.reasoning-display.${userId}` : null;
  const preference = useSyncExternalStore(subscribe, () => {
    if (!key) return null;
    const volatile = volatilePreferences.get(key);
    if (volatile) return volatile;
    try {
      const value = window.localStorage.getItem(key);
      if (value === "inline" || value === "folded") return value;
    } catch { /* Storage can be denied; the current page still works. */ }
    return volatilePreferences.get(key) ?? null;
  }, () => null);
  const supported = Boolean(adapterType && findUIAdapter(adapterType)?.transcriptPresentation?.liveReasoningView === "inline");
  return {
    supported,
    display: supported ? preference ?? "inline" : "folded",
    canSave: Boolean(key),
    setDisplay(display: ReasoningDisplay) {
      if (!key) return;
      volatilePreferences.set(key, display);
      try { window.localStorage.setItem(key, display); } catch { /* Keep the in-page choice. */ }
      window.dispatchEvent(new Event(changeEvent));
    },
  };
}

export function RunnerReasoningDisplay({ children, frozenReasoningIds }: { children: ReactNode; frozenReasoningIds?: ReadonlySet<string> }) {
  const { display } = useReasoningDisplay("paperclip_runner");
  return <FrozenReasoningContext.Provider value={frozenReasoningIds}><InlineReasoningContext.Provider value={display === "inline"}>{children}</InlineReasoningContext.Provider></FrozenReasoningContext.Provider>;
}
