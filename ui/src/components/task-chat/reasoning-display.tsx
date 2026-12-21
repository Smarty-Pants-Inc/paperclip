import { createContext, useContext, useEffect, type ReactNode } from "react";
import type { ReasoningDisplay, WorkspacePreference } from "@paperclipai/shared";
import { findUIAdapter } from "@/adapters/registry";
import { workspacePreferencesApi } from "@/api/workspacePreferences";
import { useAccountBoundMutation } from "@/hooks/useAccountBoundMutation";
import { useWorkspacePreferenceQuery } from "@/hooks/useWorkspacePreferenceQuery";
import { queryKeys } from "@/lib/queryKeys";
import { legacyReasoningKeyPrefix } from "@/lib/reasoning-display-keys";

export type { ReasoningDisplay };
const InlineReasoningContext = createContext(false);
export const useInlineReasoning = () => useContext(InlineReasoningContext);
const FinishedInlineReasoningContext = createContext(false);
/** A finished reply keeps the stock work disclosure unless the viewer's choice, or the app's default, is Inline. */
export const useFinishedInlineReasoning = () => useContext(FinishedInlineReasoningContext);
/** Set by the app shell for a viewer who has not chosen. The bare component has none. */
export const FinishedReasoningDefault = createContext<ReasoningDisplay | null>(null);
/** The agent a thread belongs to: its turns follow the viewer's choice for that agent. */
export const ReasoningDisplayAgentContext = createContext<string | null>(null);
const mutationKey = ["reasoning-display"];
const imported = new Set<string>(); // Each browser key is offered to the server once per page load.

function useReasoningChoice(adapterType?: string, agentId?: string | null) {
  const { client, userId, preference } = useWorkspacePreferenceQuery();
  const threadAgentId = useContext(ReasoningDisplayAgentContext);
  const finishedDefault = useContext(FinishedReasoningDefault);
  const agent = agentId ?? threadAgentId;
  const saved = userId && preference.data?.userId === userId ? preference.data : undefined;
  const choice = agent ? saved?.reasoningDisplay?.[agent] ?? null : null;
  const supported = Boolean(adapterType && findUIAdapter(adapterType)?.transcriptPresentation?.liveReasoningView === "inline");
  return { client, userId, agent, saved, choice, supported, display: supported ? choice ?? "inline" : "folded", finished: supported ? choice ?? finishedDefault : null };
}

/** Presentation only: one person's choice for one agent, kept on the server, never changes agent config. */
export function useReasoningDisplay(adapterType?: string, agentId?: string | null, companyId?: string | null) {
  const { client, userId, agent, saved, choice, ...shown } = useReasoningChoice(adapterType, agentId);
  const setEntry = (owner: string, id: string, display?: ReasoningDisplay) =>
    client.setQueryData<WorkspacePreference>(queryKeys.workspacePreferences.mine(owner), current => {
      if (!current) return current;
      const { [id]: _replaced, ...others } = current.reasoningDisplay ?? {};
      return { ...current, reasoningDisplay: display ? { ...others, [id]: display } : others };
    });
  const mutation = useAccountBoundMutation({
    mutationKey,
    scope: { id: "reasoning-display" },
    mutationFn: async ({ companyId, id, display, owner, onlyIfUnset }: { companyId: string; id: string; display: ReasoningDisplay; owner: string; onlyIfUnset?: true }) => {
      const result = await workspacePreferencesApi.update(companyId, { reasoningDisplay: { agentId: id, display, onlyIfUnset } });
      if (result.userId !== owner) throw new Error("Your account changed. Reload and try again.");
      try { localStorage.removeItem(legacyReasoningKeyPrefix(owner) + id); } catch { /* The server holds it now. */ }
      return result;
    },
    onMutate: async ({ id, display, owner }) => {
      await client.cancelQueries({ queryKey: queryKeys.workspacePreferences.mine(owner) });
      const before = client.getQueryData<WorkspacePreference>(queryKeys.workspacePreferences.mine(owner))?.reasoningDisplay?.[id];
      setEntry(owner, id, display);
      return { before };
    },
    // A failed save must not look saved.
    onError: (_error, { id, owner }, context) => setEntry(owner, id, context?.before),
    onSuccess: result => {
      if (client.isMutating({ mutationKey }) === 1) client.setQueryData(queryKeys.workspacePreferences.mine(result.userId), result);
    },
  }, client);
  const save = (display: ReasoningDisplay, onlyIfUnset?: true) => {
    if (companyId && userId && agent) mutation.mutate({ companyId, id: agent, display, owner: userId, onlyIfUnset });
  };
  // Once: the choice an earlier build kept only in this browser.
  const legacyKey = userId && agent ? legacyReasoningKeyPrefix(userId) + agent : null;
  useEffect(() => {
    if (!companyId || !legacyKey || !saved || choice || imported.has(legacyKey)) return;
    let value: string | null = null;
    try { value = localStorage.getItem(legacyKey); } catch { /* Storage can be denied. */ }
    if (value !== "inline" && value !== "folded") return;
    imported.add(legacyKey);
    // This page's copy of the preference can be older than the server's: a choice saved since then wins.
    save(value, true);
  });
  return { ...shown, canSave: Boolean(companyId && userId && agent), error: mutation.variables?.owner === userId ? mutation.error : null, setDisplay: (display: ReasoningDisplay) => save(display) };
}

export function RunnerReasoningDisplay({ children }: { children: ReactNode }) {
  const { display, finished } = useReasoningChoice("paperclip_runner");
  return <InlineReasoningContext.Provider value={display === "inline"}>
    <FinishedInlineReasoningContext.Provider value={finished === "inline"}>{children}</FinishedInlineReasoningContext.Provider>
  </InlineReasoningContext.Provider>;
}
