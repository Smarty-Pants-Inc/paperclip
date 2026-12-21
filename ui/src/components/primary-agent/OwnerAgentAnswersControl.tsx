import { useId } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import type { Agent } from "@paperclipai/shared";
import { describeError } from "@/api/errors";
import { primaryAgentApi } from "@/api/primaryAgent";
import { AgentPanel } from "@/components/agent-detail/AgentPanels";
import { ToggleSwitch } from "@/components/ui/toggle-switch";
import { usePrimaryAgent } from "@/hooks/usePrimaryAgent";
import { queryKeys } from "@/lib/queryKeys";

export const OWNER_AGENT_ANSWERS_LABEL = "My main agent may answer my cards and approvals for me";

/**
 * The person's own switch, on their own main agent's identity page: when on, that agent may read the person's Inbox
 * at any time (the read right has no origin test), and may answer the cards and approvals that are theirs, in a
 * conversation they started with it. Off by default. Only the viewer's own main agent
 * shows it, and only the person, signed in, can change it (the server refuses everyone else).
 */
export function OwnerAgentAnswersControl({ agent }: { agent: Pick<Agent, "id" | "companyId"> }) {
  const labelId = useId();
  const descriptionId = useId();
  const client = useQueryClient();
  const preference = usePrimaryAgent(agent.companyId);
  const key = queryKeys.primaryAgent.mine(agent.companyId, preference.userId);
  const change = useMutation({
    mutationFn: (enabled: boolean) => primaryAgentApi.setAnswers(agent.companyId, { enabled }),
    onSuccess: data => client.setQueryData(key, data),
    onSettled: () => { void client.invalidateQueries({ queryKey: key }); },
  });
  if (!preference.data || preference.data.primaryAgentId !== agent.id) return null;
  const enabled = change.isPending ? change.variables : preference.data.answersEnabled === true;
  const failure = change.error ? describeError(change.error, { action: "save this setting" }) : null;
  return <AgentPanel aria-label={OWNER_AGENT_ANSWERS_LABEL} className="mb-(--agent-identity-panel-gap) gap-3 p-(--agent-identity-panel-gap)">
    <div className="flex items-center justify-between gap-4 text-sm">
      <div className="space-y-0.5">
        <div id={labelId} className="font-semibold text-foreground">{OWNER_AGENT_ANSWERS_LABEL}</div>
        <p id={descriptionId} className="text-xs text-muted-foreground">
          When on, it may read your Inbox at any time, not only while you are writing to it. It may answer a card or
          approval that is yours only when you write to it in its chat, and each answer reads &quot;Answered by&quot; it,
          for you. It leaves a card for you when it needs your word, and never answers a card marked for your own click
          or a question that a connected app asks. Only you can change this.
        </p>
      </div>
      <ToggleSwitch
        aria-labelledby={labelId}
        aria-describedby={descriptionId}
        checked={enabled}
        disabled={change.isPending}
        onCheckedChange={next => change.mutate(next)}
      />
    </div>
    {failure ? <p role="alert" className="text-xs text-destructive">
      {failure.title}. {failure.body}
    </p> : null}
  </AgentPanel>;
}
