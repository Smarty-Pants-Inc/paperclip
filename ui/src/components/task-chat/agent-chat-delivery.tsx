import { useId, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import type { Agent } from "@paperclipai/shared";
import { agentsApi } from "@/api/agents";
import { ApiError } from "@/api/client";
import { describeError } from "@/api/errors";
import { queryKeys } from "@/lib/queryKeys";
import type { ChatSendMode } from "@/lib/composer-draft";

/** What a plain Send does while the agent is working: the agent's default, saved in runtimeConfig.heartbeat. */
export type AgentChatDelivery = ChatSendMode;

const DELIVERIES: readonly AgentChatDelivery[] = ["steer", "queue", "interrupt"];

function record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
}

/**
 * Whether an Interrupt default may be chosen and applied. Off until an interrupted reply keeps the conversation: the
 * option shows disabled with a note, and a saved Interrupt default is not applied (a plain Send steers as without one).
 * The per-message Interrupt in the Send menu is not affected. Turn this on, and nothing else changes, once it does.
 */
export const INTERRUPT_DEFAULT_ENABLED = false;

/** The agent's saved default as stored. Absent or unknown is Steer. */
function savedAgentChatDelivery(agent: Pick<Agent, "runtimeConfig"> | null | undefined): AgentChatDelivery {
  const value = record(record(agent?.runtimeConfig)?.heartbeat)?.chatDelivery;
  return DELIVERIES.includes(value as AgentChatDelivery) ? value as AgentChatDelivery : "steer";
}

/**
 * Whether the server would apply a saved default the page holds back: an Interrupt default while it is not enabled.
 * The server applies the saved default to a send with no delivery choice, so every Steer, plain Send included, then
 * posts an explicit Steer, which wins over the saved default.
 */
export function agentChatDeliveryNeedsExplicitSteer(agent: Pick<Agent, "runtimeConfig"> | null | undefined): boolean {
  return !INTERRUPT_DEFAULT_ENABLED && savedAgentChatDelivery(agent) === "interrupt";
}

/** The default a plain Send applies: the saved one, except an Interrupt default while it is not enabled. */
export function agentChatDeliveryDefault(agent: Pick<Agent, "runtimeConfig"> | null | undefined): AgentChatDelivery {
  const saved = savedAgentChatDelivery(agent);
  return saved === "interrupt" && !INTERRUPT_DEFAULT_ENABLED ? "steer" : saved;
}

/**
 * The agent's default for a message sent while it works, beside its reasoning settings. It is the agent's own setting,
 * not the viewer's: it saves to runtimeConfig.heartbeat.chatDelivery with the agent update. The update replaces the
 * whole runtimeConfig, so the saved configuration is read first and only this key changes; its revision guards a
 * concurrent edit, and the server restores any value it showed redacted.
 */
export function AgentChatDeliverySetting({ agent, companyId, steerUnavailable = false }: {
  agent: Agent;
  companyId: string;
  /** The live reply cannot take a steer (its runner does not support it). */
  steerUnavailable?: boolean;
}) {
  const queryClient = useQueryClient();
  // The control shows what is stored, so a saved Interrupt default reads as chosen (and not available).
  const saved = savedAgentChatDelivery(agent);
  const [chosen, setChosen] = useState<{ agentId: string; value: AgentChatDelivery } | null>(null);
  const [refusal, setRefusal] = useState<{ agentId: string; text: string; readOnly: boolean } | null>(null);
  const value = chosen?.agentId === agent.id ? chosen.value : saved;
  const problem = refusal?.agentId === agent.id ? refusal : null;
  const save = useMutation({
    mutationFn: async (next: AgentChatDelivery) => {
      const current = await agentsApi.getConfiguration(agent.id, companyId);
      const runtimeConfig = record(current.runtimeConfig) ?? {};
      return agentsApi.update(agent.id, {
        runtimeConfig: { ...runtimeConfig, heartbeat: { ...(record(runtimeConfig.heartbeat) ?? {}), chatDelivery: next } },
        expectedConfigurationRevision: current.configurationRevision,
      }, companyId);
    },
    onMutate: (next) => {
      setRefusal(null);
      setChosen({ agentId: agent.id, value: next });
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.agents.list(companyId) });
      void queryClient.invalidateQueries({ queryKey: queryKeys.agents.detail(agent.id) });
    },
    onError: (error) => {
      setChosen(null);
      const forbidden = error instanceof ApiError && error.status === 403;
      setRefusal({ agentId: agent.id, readOnly: forbidden,
        text: forbidden ? `Only someone who can edit ${agent.name} can change this.` : describeError(error).body });
    },
  });
  const readOnly = problem?.readOnly === true;
  const selectId = useId();
  // Stacked (label above a full-width select, like Model): the label is too long to sit beside a select in the popover.
  return <div className="mt-3 px-1 text-sm" data-testid="agent-chat-delivery-setting">
    <label htmlFor={selectId} className="block text-muted-foreground">While it works, a new message</label>
    <select id={selectId} aria-label="While it works, a new message" value={value} disabled={readOnly || save.isPending}
      onChange={event => save.mutate(event.target.value as AgentChatDelivery)}
      className="mt-1 w-full rounded-md border border-border bg-background px-2 py-1 text-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">
      <option value="steer" disabled={steerUnavailable && value !== "steer"}>Steer it in, or next turn</option>
      <option value="queue">Queue for after</option>
      <option value="interrupt" disabled={!INTERRUPT_DEFAULT_ENABLED}>Interrupt and answer now</option>
    </select>
    {INTERRUPT_DEFAULT_ENABLED ? null
      : <p className="mt-1 text-xs text-muted-foreground">Interrupt is available once it keeps the conversation.</p>}
    <p className="mt-1 text-xs text-muted-foreground">
      {problem ? problem.text : steerUnavailable && value === "steer"
        ? `${agent.name}'s current reply can't take a steer, so a message waits for it to finish.`
        : "Applies to every message into this chat; Interrupt stops a reply only for a person's message, others are steered in."}
    </p>
  </div>;
}
