import { useState } from "react";
import { ChevronDown } from "lucide-react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import type { Agent } from "@paperclipai/shared";
import { agentsApi } from "@/api/agents";
import { ApiError } from "@/api/client";
import { describeError } from "@/api/errors";
import { queryKeys } from "@/lib/queryKeys";
import type { ChatSendMode } from "@/lib/composer-draft";
import {
  DropdownMenu, DropdownMenuContent, DropdownMenuLabel, DropdownMenuRadioGroup, DropdownMenuRadioItem, DropdownMenuSeparator, DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

/** What a plain Send does while the agent is working: the agent's default, saved in runtimeConfig.heartbeat. */
export type AgentChatDelivery = ChatSendMode;

const DELIVERIES: readonly AgentChatDelivery[] = ["steer", "queue", "interrupt"];

/** The Send menu's names, so a default and a per-message pick read the same. */
const DELIVERY_LABELS: Record<AgentChatDelivery, string> = { steer: "Steer", queue: "Queue", interrupt: "Interrupt" };
const DELIVERY_DESCRIPTIONS: Record<AgentChatDelivery, string> = {
  steer: "Joins the reply at its next step, or the next turn if it can't",
  queue: "After the reply finishes",
  interrupt: "Stop the reply and send now",
};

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
  const heldBack = value === "interrupt" && !INTERRUPT_DEFAULT_ENABLED;
  // One quiet line, only when something is off: a refused save, a reply that can't take a steer, a held-back default.
  const note = problem ? problem.text
    : heldBack ? "Not available yet, so messages steer in."
      : steerUnavailable && value === "steer" ? "Messages wait: this reply can't take a steer." : null;
  // A row like Model's: the choice's meaning, its scope and the per-message override live in the menu, not on the popover.
  return <div data-testid="agent-chat-delivery-setting">
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button type="button" aria-label={`While it works: ${DELIVERY_LABELS[value]}`} disabled={readOnly || save.isPending}
          data-testid="agent-chat-delivery-trigger"
          className="composer-run-setting-row hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:hover:bg-transparent disabled:opacity-60 data-[state=open]:bg-accent">
          <span className="min-w-0 flex-1 truncate text-muted-foreground">While it works</span>
          <span className="shrink-0 font-medium">{DELIVERY_LABELS[value]}</span>
          <ChevronDown className="size-4 shrink-0 text-muted-foreground" aria-hidden />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" sideOffset={4} className="composer-run-delivery-menu" data-testid="agent-chat-delivery-menu">
        <DropdownMenuLabel className="text-xs font-normal text-muted-foreground">{agent.name}'s default for this chat</DropdownMenuLabel>
        <DropdownMenuRadioGroup value={value} onValueChange={next => { if (next !== value) save.mutate(next as AgentChatDelivery); }}>
          {DELIVERIES.map(choice => {
            const unavailable = choice === "interrupt" ? !INTERRUPT_DEFAULT_ENABLED : choice === "steer" && steerUnavailable && value !== "steer";
            return <DropdownMenuRadioItem key={choice} value={choice} disabled={unavailable} data-testid={`agent-chat-delivery-${choice}`}
              className="items-start data-[disabled]:opacity-100 [&>span:first-child]:mt-1">
              <span className="min-w-0">
                <span className={unavailable ? "block text-muted-foreground" : "block"}>{DELIVERY_LABELS[choice]}</span>
                <span className="block text-xs text-muted-foreground">{unavailable
                  ? choice === "interrupt" ? "Not yet: it would start a new conversation" : "This reply can't take a steer"
                  : DELIVERY_DESCRIPTIONS[choice]}</span>
              </span>
            </DropdownMenuRadioItem>;
          })}
        </DropdownMenuRadioGroup>
        <DropdownMenuSeparator />
        <p className="px-2 py-1.5 text-xs text-muted-foreground">Only a person's message interrupts; others steer in. The Send menu still picks per message.</p>
      </DropdownMenuContent>
    </DropdownMenu>
    {note ? <p role={problem ? "alert" : undefined} className={problem && !problem.readOnly ? "px-2 pb-1 text-xs text-destructive" : "px-2 pb-1 text-xs text-muted-foreground"}>{note}</p> : null}
  </div>;
}
