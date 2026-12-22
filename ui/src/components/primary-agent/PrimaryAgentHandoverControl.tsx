import { useId } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { Agent, PrimaryAgentHandoverChoice } from "@paperclipai/shared";
import { accessApi } from "@/api/access";
import { describeError } from "@/api/errors";
import { primaryAgentApi } from "@/api/primaryAgent";
import { AgentPanel } from "@/components/agent-detail/AgentPanels";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { usePrimaryAgent } from "@/hooks/usePrimaryAgent";
import { queryKeys } from "@/lib/queryKeys";

export const PRIMARY_AGENT_HANDOVER_LABEL = "When someone else's agent gives it work";

const CHOICES: Array<{ value: PrimaryAgentHandoverChoice; label: string; description: string }> = [
  { value: "start", label: "Start at once", description: "It starts right away, for the person who asked, and sees only what they may see too." },
  { value: "wait", label: "Wait for my yes", description: "The task waits in the backlog until you accept it." },
  { value: "no", label: "Don't take it", description: "The task is refused, and the other agent is told why." },
];

/**
 * The person's own choice, on their own main agent's page. Only the viewer's own main agent shows it, and only to a
 * signed-in person: the server refuses everyone else. It decides the next hand-over and changes no existing task.
 */
export function PrimaryAgentHandoverControl({ agent }: { agent: Pick<Agent, "id" | "companyId"> }) {
  const labelId = useId();
  const descriptionId = useId();
  const client = useQueryClient();
  const preference = usePrimaryAgent(agent.companyId);
  const access = useQuery({ queryKey: queryKeys.access.currentBoardAccess, queryFn: () => accessApi.getCurrentBoardAccess() });
  const key = queryKeys.primaryAgent.mine(agent.companyId, preference.userId);
  const change = useMutation({
    mutationFn: (handover: PrimaryAgentHandoverChoice) => primaryAgentApi.setHandover(agent.companyId, { handover }),
    onSuccess: data => client.setQueryData(key, data),
    onSettled: () => { void client.invalidateQueries({ queryKey: key }); },
  });
  if (access.data?.source === "local_implicit") return null;
  if (!preference.data || preference.data.primaryAgentId !== agent.id) return null;
  const value = change.isPending ? change.variables : preference.data.handover;
  const failure = change.error ? describeError(change.error, { action: "save this setting" }) : null;
  return <AgentPanel aria-label={PRIMARY_AGENT_HANDOVER_LABEL} className="mb-(--agent-identity-panel-gap) gap-3 p-(--agent-identity-panel-gap)">
    <div className="flex flex-wrap items-center justify-between gap-4 text-sm">
      <div className="min-w-0 flex-1 space-y-0.5">
        <div id={labelId} className="font-semibold text-foreground">{PRIMARY_AGENT_HANDOVER_LABEL}</div>
        <p id={descriptionId} className="text-xs text-muted-foreground">
          {CHOICES.find(choice => choice.value === value)?.description} Tasks it already has don't change.
        </p>
      </div>
      <Select value={value} disabled={change.isPending} onValueChange={next => change.mutate(next as PrimaryAgentHandoverChoice)}>
        <SelectTrigger aria-labelledby={labelId} aria-describedby={descriptionId}><SelectValue /></SelectTrigger>
        <SelectContent>
          {CHOICES.map(choice => <SelectItem key={choice.value} value={choice.value}>{choice.label}</SelectItem>)}
        </SelectContent>
      </Select>
    </div>
    {failure ? <p role="alert" className="text-xs text-destructive">
      {failure.title}. {failure.body}
    </p> : null}
  </AgentPanel>;
}
