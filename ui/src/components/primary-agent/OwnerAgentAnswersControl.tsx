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
 * The person's own switch, on their own main agent's identity page: when on, in a turn that the person's own message in
 * its chat started, that agent may read the person's Inbox and answer the cards and approvals that are theirs (never
 * from a routine, a monitor or another agent's request). Rights given another way are separate from it. Off by
 * default. Only the viewer's own main agent shows it, and only the person, signed in, can change it (the server
 * refuses everyone else).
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
        <div id={descriptionId} className="space-y-1 text-xs text-muted-foreground">
          <p>
            When you write to your main agent in its chat, in that turn it may read your Inbox and answer the cards and
            approvals that are yours. It does not do this from a routine, a monitor or another agent&apos;s request.
            It also knows the earlier messages and saved documents in that chat, including those of your other agents and
            assistants. It can also read other things, such as tasks, files and web pages, and may go by what it finds
            there, whoever wrote it. It may answer a card that a helper raised for it. It answers only cards and approvals
            that were there before you wrote. If one comes up while it works, write again, even if you told it beforehand
            to approve what comes up.
            To stop it while it works, write in its chat.
            This switch never lets it answer cards that need your own click, cards that ask you to consent to a change of
            another agent or of a skill, cards you raised yourself, reviews that only a person may accept, approvals on
            tasks whose reviews only a person may accept, suggested tasks, approvals that are not linked to a task, governed
            decisions, a connected app&apos;s questions or other people&apos;s decisions. A card or an approval also
            stays with you if it was not yours when it was made, or if its task, or a task above it, has since changed
            its assigned or responsible person, project, parent task or channel. Turn this off to stop it at once.
          </p>
          <p>
            If a card or an approval is about money, words that leave the org, access or deleting, your main agent answers
            it only after you have written to it since it came up. Any message from you in its chat counts, even one about
            something else; your main agent judges whether you meant this. It has to name the message, and the page links to
            it. The agent that asks has to say on the card that it&apos;s about one of these. If it marks one wrongly and
            your main agent misses it too, it can still be answered.
          </p>
          <p>
            Rights given another way, such as an admin&apos;s grant or the org&apos;s Inbox policy, are separate from this
            switch. So are cards that anyone may answer: any agent can answer those, whether this is on or off, unless the
            agent that asked marked the card as being about money, words that leave the org, access or deleting. The review
            of a task&apos;s plan stays open to other agents even then.
          </p>
        </div>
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
