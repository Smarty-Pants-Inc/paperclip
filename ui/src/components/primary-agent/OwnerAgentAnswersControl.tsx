import { useId } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { PRIMARY_AGENT_AUTHORITY_MEANING, type Agent } from "@paperclipai/shared";
import { describeError } from "@/api/errors";
import { primaryAgentApi } from "@/api/primaryAgent";
import { AgentPanel } from "@/components/agent-detail/AgentPanels";
import { ToggleSwitch } from "@/components/ui/toggle-switch";
import { usePrimaryAgent } from "@/hooks/usePrimaryAgent";
import { queryKeys } from "@/lib/queryKeys";

export const OWNER_AGENT_ANSWERS_LABEL = "My Smarty acts with my authority here";

/**
 * The person's own switch, on their own main agent's identity page, under its wider label. Each right it gives is one
 * line. Turning it on here, or confirming here while it is already on, records the person's one confirmation of the
 * wider meaning (the page sends the meaning); a switch turned on under the earlier label keeps that label's meaning
 * (its Inbox read, cards and approvals in the person's own chat turn) until the person confirms here. Off by default.
 * Only the viewer's own main agent shows it, and only the person, signed in, can change it (the server refuses
 * everyone else).
 */
export function OwnerAgentAnswersControl({ agent }: { agent: Pick<Agent, "id" | "companyId"> }) {
  const labelId = useId();
  const descriptionId = useId();
  const client = useQueryClient();
  const preference = usePrimaryAgent(agent.companyId);
  const key = queryKeys.primaryAgent.mine(agent.companyId, preference.userId);
  const change = useMutation({
    mutationFn: (enabled: boolean) => primaryAgentApi.setAnswers(agent.companyId,
      enabled ? { enabled, confirmMeaning: PRIMARY_AGENT_AUTHORITY_MEANING } : { enabled }),
    onSuccess: data => client.setQueryData(key, data),
    onSettled: () => { void client.invalidateQueries({ queryKey: key }); },
  });
  if (!preference.data || preference.data.primaryAgentId !== agent.id) return null;
  const enabled = change.isPending ? change.variables : preference.data.answersEnabled === true;
  const failure = change.error ? describeError(change.error, { action: "save this setting" }) : null;
  const needsConfirmation = enabled && !change.isPending && !preference.data.authorityConfirmedAt;
  return <AgentPanel aria-label={OWNER_AGENT_ANSWERS_LABEL} className="mb-(--agent-identity-panel-gap) gap-3 p-(--agent-identity-panel-gap)">
    <div className="flex items-center justify-between gap-4 text-sm">
      <div className="space-y-0.5">
        <div id={labelId} className="font-semibold text-foreground">{OWNER_AGENT_ANSWERS_LABEL}</div>
        <ul id={descriptionId} className="list-disc space-y-0.5 pl-4 text-xs text-muted-foreground">
          <li>When you write to your main agent in its chat, in that turn it may read your Inbox and answer the cards and
            approvals that are yours. It does not do this from a routine, a monitor or another agent&apos;s request.</li>
          <li>It also knows the earlier messages and saved documents in that chat, including those of your other agents and
            assistants. It can also read other things, such as tasks, files and web pages, and may go by what it finds
            there, whoever wrote it. It may answer a card that a helper raised for it.</li>
          <li>It answers only cards and approvals that were there before you wrote. If one comes up while it works, write
            again, even if you told it beforehand to approve what comes up. To stop it while it works, write in its
            chat.</li>
          <li>This switch never lets it answer cards that need your own click, cards that ask you to consent to a change
            of another agent or of a skill, cards you raised yourself, reviews that only a person may accept, approvals
            on tasks whose reviews only a person may accept, suggested tasks, approvals that are not linked to a task,
            governed decisions, a connected app&apos;s questions or other people&apos;s decisions. A card or an approval
            also stays with you if it was not yours when it was made, or if its task, or a task above it, has since
            changed its assigned or responsible person, project, parent task or channel.</li>
          <li>It presses Retry for you on a stopped run of a task that is yours, up to 3 times a day on one task. On a
            task that it cannot tell is yours, it leaves the Retry and says why on the task. It does not ask you to press
            it. A new message doesn&apos;t keep it from pressing Retry. Stop ends that for the turn that is running, and
            turning this off ends it altogether. If a person stopped the work, it presses Retry only after a new message
            from you.</li>
          <li>Rights given another way, such as an admin&apos;s grant or the org&apos;s Inbox policy, are separate from
            this switch. So are cards that anyone may answer: any agent can answer those, whether this is on or off.</li>
          <li>Turn this off to stop it at once. Only you can change this.</li>
        </ul>
      </div>
      <ToggleSwitch
        aria-labelledby={labelId}
        aria-describedby={descriptionId}
        checked={enabled}
        disabled={change.isPending}
        onCheckedChange={next => change.mutate(next)}
      />
    </div>
    {needsConfirmation ? <div className="flex items-center justify-between gap-4 text-xs">
      <p className="text-muted-foreground">
        You turned this on when it covered only your cards and approvals. Confirm to let your Smarty act with your
        authority here as listed above, including pressing Retry for you.
      </p>
      <button type="button" className="shrink-0 rounded-md border px-2 py-1 font-medium text-foreground"
        onClick={() => change.mutate(true)}>Confirm</button>
    </div> : null}
    {failure ? <p role="alert" className="text-xs text-destructive">
      {failure.title}. {failure.body}
    </p> : null}
  </AgentPanel>;
}
