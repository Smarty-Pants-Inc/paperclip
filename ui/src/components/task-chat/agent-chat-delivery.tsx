import { useId, useState } from "react";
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
  const [refusal, setRefusal] = useState<{ agentId: string; text: string; readOnly: boolean } | null>(null);
  const problem = refusal?.agentId === agent.id ? refusal : null;
  const save = useMutation({
    mutationFn: async ({ value: next }: { agentId: string; value: AgentChatDelivery }) => {
      const current = await agentsApi.getConfiguration(agent.id, companyId);
      const runtimeConfig = record(current.runtimeConfig) ?? {};
      return agentsApi.update(agent.id, {
        runtimeConfig: { ...runtimeConfig, heartbeat: { ...(record(runtimeConfig.heartbeat) ?? {}), chatDelivery: next } },
        expectedConfigurationRevision: current.configurationRevision,
      }, companyId);
    },
    onMutate: () => setRefusal(null),
    onSuccess: (_updated, { agentId, value: next }) => {
      // The agents list feeds this control. Write the saved value into it before the save stops pending, so the row
      // goes straight from the pick to the stored value; the refetch below then brings any later change from elsewhere.
      queryClient.setQueryData<Agent[]>(queryKeys.agents.list(companyId), list => list?.map(item => item.id !== agentId ? item : {
        ...item,
        runtimeConfig: { ...(record(item.runtimeConfig) ?? {}), heartbeat: { ...(record(record(item.runtimeConfig)?.heartbeat) ?? {}), chatDelivery: next } },
      }));
    },
    onError: (error) => {
      const forbidden = error instanceof ApiError && error.status === 403;
      setRefusal({ agentId: agent.id, readOnly: forbidden,
        text: forbidden ? `Only someone who can edit ${agent.name} can change this.` : describeError(error).body });
    },
    onSettled: (_updated, error) => {
      const refetch = Promise.all([
        queryClient.invalidateQueries({ queryKey: queryKeys.agents.list(companyId) }),
        queryClient.invalidateQueries({ queryKey: queryKeys.agents.detail(agent.id) }),
      ]);
      // A refused save (a 409 after someone else's edit, say) stays busy until the list shows what is stored now.
      return error ? refetch : undefined;
    },
  });
  // A pick shows only while its save runs; otherwise the row and the menu show the stored value, which follows the
  // agents list, so an edit from another tab or person replaces an earlier pick here.
  const value = save.isPending && save.variables?.agentId === agent.id ? save.variables.value : saved;
  const readOnly = problem?.readOnly === true;
  // Saving or refused: the row stays focusable (aria-disabled, never disabled) so the closing menu can return focus to it.
  const locked = readOnly || save.isPending;
  const [menuOpen, setMenuOpen] = useState(false);
  const heldBack = value === "interrupt" && !INTERRUPT_DEFAULT_ENABLED;
  const unavailable = (choice: AgentChatDelivery) =>
    choice === "interrupt" ? !INTERRUPT_DEFAULT_ENABLED : choice === "steer" && steerUnavailable && value !== "steer";
  const ids = useId();
  // One quiet line, only when something is off: a refused save, a reply that can't take a steer, a held-back default.
  // A held-back Interrupt sends as Steer, so a reply that can't take a steer makes its messages wait too.
  const note = problem ? problem.text
    : steerUnavailable && (value === "steer" || heldBack) ? "Messages wait: this reply can't take a steer."
      : heldBack ? "Not available yet, so messages steer in." : null;
  // A row like Model's: the choice's meaning, its scope and the per-message override live in the menu, not on the popover.
  return <div data-testid="agent-chat-delivery-setting">
    <DropdownMenu open={menuOpen} onOpenChange={next => setMenuOpen(next && !locked)}>
      <DropdownMenuTrigger asChild>
        <button type="button" aria-label={`While it works, a new message: ${DELIVERY_LABELS[value]}`}
          aria-disabled={locked || undefined} aria-busy={save.isPending || undefined} aria-describedby={note ? `${ids}-note` : undefined}
          data-testid="agent-chat-delivery-trigger"
          className="composer-run-setting-row hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring aria-disabled:hover:bg-transparent aria-disabled:opacity-60 data-[state=open]:bg-accent">
          <span className="min-w-0 flex-1 truncate text-muted-foreground">While it works</span>
          <span className="shrink-0 font-medium">{DELIVERY_LABELS[value]}</span>
          <ChevronDown className="size-4 shrink-0 text-muted-foreground" aria-hidden />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" sideOffset={4} className="composer-run-delivery-menu" data-testid="agent-chat-delivery-menu"
        aria-describedby={`${ids}-footer`}>
        <DropdownMenuLabel id={`${ids}-label`} className="text-xs font-normal text-muted-foreground">{agent.name}'s default for all chats</DropdownMenuLabel>
        <DropdownMenuRadioGroup aria-labelledby={`${ids}-label`} value={value}
          onValueChange={next => { const choice = next as AgentChatDelivery; if (choice !== value && !locked && !unavailable(choice)) save.mutate({ agentId: agent.id, value: choice }); }}>
          {DELIVERIES.map(choice => {
            const off = unavailable(choice);
            // An unavailable choice stays on the arrow-key path (Radix skips a disabled item), so a screen reader reaches
            // it and reads its reason. aria-disabled and data-disabled keep its look and keep the mouse off it; the pick
            // is cancelled here and refused in onValueChange.
            return <DropdownMenuRadioItem key={choice} value={choice} data-testid={`agent-chat-delivery-${choice}`}
              aria-disabled={off || undefined} data-disabled={off ? "" : undefined} onSelect={off ? event => event.preventDefault() : undefined}
              aria-labelledby={`${ids}-${choice}-name`} aria-describedby={`${ids}-${choice}-reason`}
              className="items-start data-[disabled]:opacity-100 [&>span:first-child]:mt-1">
              <span className="min-w-0">
                <span id={`${ids}-${choice}-name`} className={off ? "block text-muted-foreground" : "block"}>{DELIVERY_LABELS[choice]}</span>
                <span id={`${ids}-${choice}-reason`} className="block text-xs text-muted-foreground">{off
                  ? choice === "interrupt" ? "Not yet: it would start a new conversation" : "This reply can't take a steer"
                  : DELIVERY_DESCRIPTIONS[choice]}</span>
              </span>
            </DropdownMenuRadioItem>;
          })}
        </DropdownMenuRadioGroup>
        <DropdownMenuSeparator />
        <p id={`${ids}-footer`} className="px-2 py-1.5 text-xs text-muted-foreground">Only a person's message interrupts; others steer in. The Send menu still picks per message.</p>
      </DropdownMenuContent>
    </DropdownMenu>
    {note ? <p id={`${ids}-note`} role={problem ? "alert" : undefined} className={problem && !problem.readOnly ? "px-2 pb-1 text-xs text-destructive" : "px-2 pb-1 text-xs text-muted-foreground"}>{note}</p> : null}
  </div>;
}
