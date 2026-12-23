import { createContext, useContext, useEffect, type ReactNode } from "react";
import { useMutationState } from "@tanstack/react-query";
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
type SaveRequest = { companyId: string; id: string; display: ReasoningDisplay; owner: string; onlyIfUnset?: true };

function useReasoningChoice(adapterType?: string, agentId?: string | null) {
  const { client, userId, preference } = useWorkspacePreferenceQuery();
  const threadAgentId = useContext(ReasoningDisplayAgentContext);
  const finishedDefault = useContext(FinishedReasoningDefault);
  const agent = agentId ?? threadAgentId;
  const saved = userId && preference.data?.userId === userId ? preference.data : undefined;
  const choice = agent ? saved?.reasoningDisplay?.[agent] ?? null : null;
  // A save still on its way shows at once; the cache holds only what the server confirmed, so a failed save shows that again.
  const pending = useMutationState({
    filters: { mutationKey, status: "pending" },
    select: mutation => (mutation.state.variables as { input?: SaveRequest } | undefined)?.input,
  }, client).filter(request => request?.owner === userId && request.id === agent).at(-1)?.display;
  // The server's own default stands behind the person's choice; without one the app's default does.
  const shown = pending ?? choice ?? saved?.reasoningDisplayDefault;
  const supported = Boolean(adapterType && findUIAdapter(adapterType)?.transcriptPresentation?.liveReasoningView === "inline");
  return { client, userId, agent, saved, choice, supported, display: supported ? shown ?? "inline" : "folded", finished: supported ? shown ?? finishedDefault : null };
}

/** Presentation only: one person's choice for one agent, kept on the server, never changes agent config. */
export function useReasoningDisplay(adapterType?: string, agentId?: string | null, companyId?: string | null) {
  const { client, userId, agent, saved, choice, ...shown } = useReasoningChoice(adapterType, agentId);
  const mutation = useAccountBoundMutation({
    mutationKey,
    scope: { id: "reasoning-display" },
    mutationFn: async ({ companyId, id, display, owner, onlyIfUnset }: SaveRequest) => {
      const result = await workspacePreferencesApi.update(companyId, { reasoningDisplay: { agentId: id, display, onlyIfUnset } });
      if (result.userId !== owner) throw new Error("Your account changed. Reload and try again.");
      try { localStorage.removeItem(legacyReasoningKeyPrefix(owner) + id); } catch { /* The server holds it now. */ }
      return result;
    },
    // Saves run one at a time, so each answer is the newest the server holds.
    onSuccess: result => client.setQueryData<WorkspacePreference>(queryKeys.workspacePreferences.mine(result.userId),
      current => current ? { ...current, reasoningDisplay: result.reasoningDisplay } : result),
  }, client);
  const save = (display: ReasoningDisplay, onlyIfUnset?: true) => {
    if (companyId && userId && agent) mutation.mutate({ companyId, id: agent, display, owner: userId, onlyIfUnset });
  };
  // Once: the choice an earlier build kept only in this browser.
  const legacyKey = userId && agent ? legacyReasoningKeyPrefix(userId) + agent : null;
  useEffect(() => {
    if (!legacyKey || !saved || imported.has(legacyKey)) return;
    let value: string | null = null;
    try { value = localStorage.getItem(legacyKey); } catch { /* Storage can be denied. */ }
    if (value === null) return;
    if (choice || (value !== "inline" && value !== "folded")) {
      // The server's choice wins over the earlier build's, so the key goes without a request.
      imported.add(legacyKey);
      try { localStorage.removeItem(legacyKey); } catch { /* Storage can be denied. */ }
      return;
    }
    if (!companyId) return;
    imported.add(legacyKey);
    // This page's copy of the preference can be older than the server's: a choice saved since then wins.
    // A failed import keeps the key, so the next page load offers it again.
    save(value, true);
  });
  const request = mutation.variables;
  // A failed save's error shows only under the account and agent it was for.
  const error = request?.owner === userId && request?.id === agent && !request?.onlyIfUnset ? mutation.error : null;
  return { ...shown, canSave: Boolean(companyId && userId && agent), error, setDisplay: (display: ReasoningDisplay) => save(display) };
}

export function RunnerReasoningDisplay({ children }: { children: ReactNode }) {
  const { display, finished } = useReasoningChoice("paperclip_runner");
  return <InlineReasoningContext.Provider value={display === "inline"}>
    <FinishedInlineReasoningContext.Provider value={finished === "inline"}>{children}</FinishedInlineReasoningContext.Provider>
  </InlineReasoningContext.Provider>;
}
