import { useQuery } from "@tanstack/react-query";
import { api } from "@/api/client";
import { pluginsApi } from "@/api/plugins";
import { queryKeys } from "@/lib/queryKeys";

const OFFERED = { available: true, reason: null as string | null };
const UNCHECKED = "Couldn’t check whether you can send messages here. Refresh to try again.";

/**
 * Whether Agent Chat offers the composer for this agent to the signed-in person. Every enabled plugin that declares a
 * board GET route with the reserved routeKey `agent-chat.composer-availability`, scoped to agent `:entityId`, is asked
 * and answers `{ available, reason? }`; with none, Agent Chat is unchanged. A page default, not authorization.
 */
export function useAgentChatComposerAvailability(agentId: string | null | undefined, userId: string | null) {
  const plugins = useQuery({ queryKey: queryKeys.plugins.all, queryFn: () => pluginsApi.list(), enabled: !!agentId });
  const paths = (plugins.data ?? []).filter(plugin => plugin.status !== "disabled").flatMap(plugin =>
    (plugin.manifestJson?.apiRoutes ?? []).filter(route => route.routeKey === "agent-chat.composer-availability")
      .map(route => `/plugins/${encodeURIComponent(plugin.id)}/api${route.path.replace(":entityId", encodeURIComponent(agentId ?? ""))}`));
  const answers = useQuery({
    queryKey: ["agent-chat-composer-availability", userId, agentId, paths],
    queryFn: ({ signal }) => Promise.all(paths.map(path => api.get<{ available?: unknown; reason?: unknown }>(path, { signal, cache: "no-store" }))),
    enabled: !!agentId && paths.length > 0,
    staleTime: 0,
  });
  if (agentId && (plugins.isError || answers.isError || plugins.failureCount || answers.failureCount)) return { available: false, reason: UNCHECKED };
  if (!agentId || (plugins.data && paths.length === 0)) return OFFERED;
  if (!answers.data) return { available: false, reason: null };
  const refusal = answers.data.find(answer => answer.available !== true);
  return refusal ? { available: false, reason: typeof refusal.reason === "string" && refusal.reason ? refusal.reason : UNCHECKED } : OFFERED;
}
