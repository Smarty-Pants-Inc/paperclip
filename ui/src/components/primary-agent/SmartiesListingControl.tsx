import { useId } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { Agent } from "@paperclipai/shared";
import { accessApi } from "@/api/access";
import { describeError } from "@/api/errors";
import { primaryAgentApi } from "@/api/primaryAgent";
import { AgentPanel } from "@/components/agent-detail/AgentPanels";
import { ToggleSwitch } from "@/components/ui/toggle-switch";
import { usePrimaryAgent } from "@/hooks/usePrimaryAgent";
import { queryKeys } from "@/lib/queryKeys";

export const SMARTIES_LISTING_LABEL = "Show my Smarty in SMARTIES";

/**
 * The person's own switch, on their own Smarty's identity page: show or hide it in other people's SMARTIES list.
 * Only the viewer's own main agent shows it, and only to a signed-in person (the server refuses everyone else,
 * and has no route for another person's choice). Hidden changes nothing else: it still gets messages, and its
 * person still sees it as theirs.
 */
export function SmartiesListingControl({ agent }: { agent: Pick<Agent, "id" | "companyId"> }) {
  const labelId = useId();
  const descriptionId = useId();
  const client = useQueryClient();
  const preference = usePrimaryAgent(agent.companyId);
  const access = useQuery({ queryKey: queryKeys.access.currentBoardAccess, queryFn: () => accessApi.getCurrentBoardAccess() });
  const key = queryKeys.primaryAgent.mine(agent.companyId, preference.userId);
  const change = useMutation({
    mutationFn: (listed: boolean) => primaryAgentApi.setListing(agent.companyId, { listed }),
    onSuccess: data => client.setQueryData(key, data),
    onSettled: () => { void client.invalidateQueries({ queryKey: key }); },
  });
  // A server without sign-in (the implicit local board) lists nobody's main agent to anyone: nothing to choose.
  if (access.data?.source === "local_implicit") return null;
  if (!preference.data || preference.data.primaryAgentId !== agent.id) return null;
  const listed = change.isPending ? change.variables : preference.data.listed;
  return <AgentPanel aria-label={SMARTIES_LISTING_LABEL} className="mb-3">
    <div className="flex min-h-11 items-center justify-between gap-4 px-(--agent-detail-module-inset) py-3 text-sm">
      <div className="space-y-1">
        <div id={labelId} className="font-medium text-foreground">{SMARTIES_LISTING_LABEL}</div>
        <p id={descriptionId} className="text-xs text-muted-foreground">
          {listed
            ? "Other people and their Smarties see it in their SMARTIES list."
            : "Hidden from other people's SMARTIES list. It still gets messages, and you still see it."}
          {" "}Only you can change this.
        </p>
      </div>
      <ToggleSwitch
        aria-labelledby={labelId}
        aria-describedby={descriptionId}
        checked={listed}
        disabled={change.isPending}
        onCheckedChange={next => change.mutate(next)}
      />
    </div>
    {change.error ? <p role="alert" className="px-(--agent-detail-module-inset) pb-3 text-xs text-destructive">
      {describeError(change.error).body}
    </p> : null}
  </AgentPanel>;
}
