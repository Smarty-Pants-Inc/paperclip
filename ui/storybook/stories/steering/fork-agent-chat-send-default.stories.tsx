import { useState } from "react";
import type { Meta, StoryObj } from "@storybook/react-vite";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { Agent } from "@paperclipai/shared";
import { ComposerRunSettingsPicker } from "@/components/task-chat/ComposerRunSettingsPicker";
import type { ComposerRunSettings } from "@/components/task-chat/composer-run-settings";
import { ToolDisplayContext } from "@/components/task-chat/expansion-state";
import type { ChatSendMode } from "@/lib/composer-draft";
import { queryKeys } from "@/lib/queryKeys";
import { storybookAgents, storybookAuthSession } from "../../fixtures/paperclipData";

// Fork-only: Agent Chat's run settings with the agent's send-type default. Kept out of upstream story files.
const companyId = "company-storybook", agentId = "agent-codex";
const models = [{ id: "gpt-6.1-sol", label: "GPT-6.1 Sol · Codex" }, { id: "claude-sonnet-5", label: "Claude Sonnet 5 · Claude ACP" }];

interface Args {
  mobile?: boolean;
  /** The agent's saved default (runtimeConfig.heartbeat.chatDelivery). */
  saved?: ChatSendMode;
  /** The live reply cannot take a steer. */
  steerUnavailable?: boolean;
}

function AgentChatRunSettings({ mobile = false, saved = "steer", steerUnavailable = false }: Args) {
  const [client] = useState(() => {
    const query = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
    query.setQueryData(queryKeys.instance.settings, {});
    query.setQueryData(queryKeys.auth.session, storybookAuthSession);
    return query;
  });
  const [agent] = useState<Agent>(() => ({ ...storybookAgents.find(a => a.id === agentId)!, adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "gpt-6.1-sol" }, runtimeConfig: { heartbeat: { chatDelivery: saved } } }));
  const [settings, setSettings] = useState<ComposerRunSettings | null>({ model: "gpt-6.1-sol", effort: "high", fast: false });
  const [full, setFull] = useState(false);
  return <QueryClientProvider client={client}><ToolDisplayContext.Provider value={{ full, setFull }}>
    <main className="mx-auto max-w-3xl space-y-6 p-6"><section className="space-y-2">
      <h2 className="text-sm font-semibold">Agent Chat run settings</h2>
      <div className="flex min-h-160 items-end justify-end rounded-xl border bg-card p-4">
        <ComposerRunSettingsPicker companyId={companyId} assigneeValue={`agent:${agentId}`} currentAssigneeValue={`agent:${agentId}`}
          options={[{ id: `agent:${agentId}`, label: agent.name }]} agents={new Map([[agentId, agent]])} allowAssigneeChange={false}
          settings={settings} onSettingsChange={setSettings} onAssigneeChange={() => undefined}
          modelOptionsOverride={models} mobile={mobile} initialOpen showDeliveryDefault steerUnavailable={steerUnavailable} />
      </div>
    </section></main>
  </ToolDisplayContext.Provider></QueryClientProvider>;
}

const meta = {
  id: "steering-agent-chat-send-default",
  title: "Tasks and conversations/Steering and queued messages/Surfaces/Agent Chat send default",
  component: AgentChatRunSettings,
  parameters: {
    layout: "fullscreen",
    docs: { description: { component: "The production run-settings picker as Agent Chat opens it while a reply runs: model, reasoning, the agent's default for a message sent while it works (Steer, Queue or Interrupt, chosen from a menu), and the viewer's reasoning and tool display. Interrupt is offered but held back while INTERRUPT_DEFAULT_ENABLED is off. Saving is not wired: the agent is a fixture and no request reaches a server." } },
    paperclip: {
      "capabilities": [
        "steering/steer",
        "steering/queue",
        "steering/interrupt",
        "agent-chat/history"
      ],
      "status": "current",
      "implementation": "production",
      "boundary": "fixtures",
      "notes": "Fork-only. A choice opens a save that fails without a server; the stories show the popover and its menu, not a saved default."
    },
  },
  render: args => <AgentChatRunSettings key={JSON.stringify(args)} {...args} />,
} satisfies Meta<typeof AgentChatRunSettings>;
export default meta;
type Story = StoryObj<typeof meta>;

export const Desktop: Story = { args: {} };
export const Phone: Story = { args: { mobile: true } };
/** A saved Interrupt default is held back, so a plain Send steers; this reply can't take a steer, so messages wait. */
export const HeldBackInterruptReplyCantSteer: Story = { args: { saved: "interrupt", steerUnavailable: true } };
