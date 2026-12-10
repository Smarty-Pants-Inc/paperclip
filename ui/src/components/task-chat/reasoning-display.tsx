import { createContext, useContext, useSyncExternalStore, type ReactNode } from "react";
import { QueryClient, QueryClientContext } from "@tanstack/react-query";
import { findUIAdapter } from "@/adapters/registry";
import { useResolvedViewerId } from "@/hooks/useResolvedViewerId";

export type ReasoningDisplay = "inline" | "folded";
const changeEvent = "paperclip:reasoning-display";
const volatilePreferences = new Map<string, ReasoningDisplay>();
let detachedClient: QueryClient | undefined;
const InlineReasoningContext = createContext(false);
export const useInlineReasoning = () => useContext(InlineReasoningContext);
const FinishedInlineReasoningContext = createContext(false);
/** A finished reply keeps the stock work disclosure unless the viewer's choice, or the app's default, is Inline. */
export const useFinishedInlineReasoning = () => useContext(FinishedInlineReasoningContext);
/** Set by the app shell for a viewer who has not chosen. The bare component has none. */
export const FinishedReasoningDefault = createContext<ReasoningDisplay | null>(null);
/** The agent a thread belongs to: its turns follow the viewer's choice for that agent. */
export const ReasoningDisplayAgentContext = createContext<string | null>(null);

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

function storedChoice(key: string | null): ReasoningDisplay | null {
  if (!key) return null;
  const volatile = volatilePreferences.get(key);
  if (volatile) return volatile;
  try {
    const value = window.localStorage.getItem(key);
    if (value === "inline" || value === "folded") return value;
  } catch { /* Storage can be denied; the current page still works. */ }
  return null;
}

/** Presentation only: one viewer's browser choice for one agent never changes agent config. */
export function useReasoningDisplay(adapterType?: string, agentId?: string | null) {
  const contextClient = useContext(QueryClientContext);
  const client = contextClient ?? (detachedClient ??= new QueryClient());
  const { userId } = useResolvedViewerId({ client, enabled: Boolean(contextClient) });
  const threadAgentId = useContext(ReasoningDisplayAgentContext);
  const finishedDefault = useContext(FinishedReasoningDefault);
  const viewerKey = userId ? `paperclip.reasoning-display.${userId}` : null;
  const agent = agentId ?? threadAgentId;
  const key = viewerKey && agent ? `${viewerKey}.${agent}` : viewerKey;
  // An agent with no choice of its own keeps the viewer's earlier choice for every agent.
  const preference = useSyncExternalStore(subscribe, () => storedChoice(key) ?? storedChoice(viewerKey), () => null);
  const supported = Boolean(adapterType && findUIAdapter(adapterType)?.transcriptPresentation?.liveReasoningView === "inline");
  return {
    supported,
    display: supported ? preference ?? "inline" : "folded",
    finished: supported ? preference ?? finishedDefault : null,
    canSave: Boolean(key),
    setDisplay(display: ReasoningDisplay) {
      if (!key) return;
      volatilePreferences.set(key, display);
      try { window.localStorage.setItem(key, display); } catch { /* Keep the in-page choice. */ }
      window.dispatchEvent(new Event(changeEvent));
    },
  };
}

export function RunnerReasoningDisplay({ children }: { children: ReactNode }) {
  const { display, finished } = useReasoningDisplay("paperclip_runner");
  return <InlineReasoningContext.Provider value={display === "inline"}>
    <FinishedInlineReasoningContext.Provider value={finished === "inline"}>{children}</FinishedInlineReasoningContext.Provider>
  </InlineReasoningContext.Provider>;
}
