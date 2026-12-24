// @vitest-environment jsdom
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { Agent, IssueWorkMode } from "@paperclipai/shared";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { expect, it } from "vitest";
import { ThemeProvider } from "@/context/ThemeContext";
import { TaskChatComposer } from "./TaskChatComposer";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

// Fork: the choice says what Plan mode really does with the chosen agent.
it("says under the Plan choice what holds the agent back, and nothing in another mode", async () => {
  const container = document.body.appendChild(document.createElement("div"));
  const root = createRoot(container);
  const queries = new QueryClient({ defaultOptions: { queries: { enabled: false } } });
  const note = async (workMode: IssueWorkMode, provider: string) => {
    const agents = new Map([["agent-1", { id: "agent-1", name: "Worker", adapterType: "paperclip_runner", adapterConfig: { provider } } as unknown as Agent]]);
    await act(async () => root.render(
      <MemoryRouter><QueryClientProvider client={queries}><ThemeProvider>
        <TaskChatComposer onAdd={async () => undefined} onWorkModeChange={() => undefined} currentAssigneeValue="agent:agent-1"
          workMode={workMode} modelAgents={agents} />
      </ThemeProvider></QueryClientProvider></MemoryRouter>));
    expect(container.querySelector('[data-testid="task-chat-composer-send"]')).not.toBeNull();
    return container.querySelector('[data-testid="task-chat-plan-note"]')?.textContent ?? null;
  };
  try {
    expect(await note("standard", "pi_rpc")).toBeNull();
    expect(await note("planning", "pi_rpc")).toBe("This agent plans first and can't change anything.");
    expect(await note("planning", "codex")).toBe("This agent is asked to plan first and not to change anything. It isn't prevented.");
  } finally {
    await act(async () => root.unmount());
    container.remove();
  }
});
