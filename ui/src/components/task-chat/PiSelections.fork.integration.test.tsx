// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider, skipToken, useQuery } from "@tanstack/react-query";
import { renderToStaticMarkup } from "react-dom/server";
import { MemoryRouter } from "react-router-dom";
import { expect, it } from "vitest";
import { CompanyProvider } from "@/context/CompanyContext";
import { SidebarProvider } from "@/context/SidebarContext";
import { ThemeProvider } from "@/context/ThemeContext";
import { issueChatUxAgentMap } from "@/fixtures/issueChatUxFixtures";
import { TooltipProvider } from "../ui/tooltip";
import { TaskChatThread } from "../TaskChatThread";
import { PiModelChoices } from "./PiModelChoices";
import type { ComposerRunSettings } from "./composer-run-settings";
import { ComposerRunSettingsPicker } from "./ComposerRunSettingsPicker";

const runIds = Array.from({ length: 4 }, () => crypto.randomUUID());

function thread(client: QueryClient, companyId: string, loadEarlier = false) {
  const issueId = "task";
  client.setQueryData(["issues", "documents", issueId, "plan"], null);
  const agent = { ...issueChatUxAgentMap.get("agent-1")!, companyId, adapterType: "paperclip_runner" as const,
    adapterConfig: { provider: "pi_rpc", model: "paperclip/claude-current" } };
  const agents = new Map([[agent.id, agent]]);
  const assignee = `agent:${agent.id}`;
  const at = (step: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, step));
  const linkedRuns = (["agent_default", "person_pick", "agent_default", "agent_default"] as const).map((source, i) => ({
    runId: runIds[i]!, agentId: agent.id, adapterType: agent.adapterType, runtimeMode: "native" as const,
    status: "succeeded", wakeCommentId: `question-${i}`,
    createdAt: at(4 * i + 1), startedAt: at(4 * i + 1), finishedAt: at(4 * i + 3),
    admittedModel: { source, nativeSessionId: "session", level: "high", defaultModel: "paperclip/claude-original",
      model: source === "person_pick" ? "paperclip/gpt-sample" : "paperclip/claude-original" },
  }));
  const comments = linkedRuns.flatMap(({ runId, wakeCommentId }, i) => {
    const common = { companyId, issueId, presentation: null, metadata: null };
    return [
      { ...common, id: wakeCommentId, body: `Question ${i}`, authorType: "user" as const, authorUserId: "person",
        authorAgentId: null, createdAt: at(4 * i), updatedAt: at(4 * i) },
      { ...common, id: `reply-${i}`, body: `Answer ${i}`, authorType: "agent" as const, authorUserId: null,
        authorAgentId: agent.id, runId, createdByRunId: runId, createdAt: at(4 * i + 2), updatedAt: at(4 * i + 2) },
    ];
  });
  const page = document.createElement("div");
  const render = () => renderToStaticMarkup(
    <MemoryRouter><QueryClientProvider client={client}><CompanyProvider><ThemeProvider><SidebarProvider><TooltipProvider>
      <TaskChatThread companyId={companyId} issueId={issueId} agentMap={agents} linkedRuns={linkedRuns.slice(-1)}
        comments={comments} preferImmediateReveal compactHistory onExpandHistory={() => {}}
        historyControl="Earlier" showComposer={false} onAdd={async () => {}} />
      <ComposerRunSettingsPicker companyId={companyId} issueId={issueId} agents={agents} options={[]}
        assigneeValue={assignee} currentAssigneeValue={assignee} settings={null}
        onSettingsChange={() => {}} onAssigneeChange={() => {}} />
    </TooltipProvider></SidebarProvider></ThemeProvider></CompanyProvider></QueryClientProvider></MemoryRouter>,
  );
  page.innerHTML = render();
  if (loadEarlier) {
    // The compact thread has one linked turn. Supply the saved run records for the three older replies.
    const read = client.getQueryCache().getAll().find(q => q.queryKey.includes("reply-models"))!;
    client.setQueryData(read.queryKey, linkedRuns.slice(0, -1));
    page.innerHTML = render();
  }
  return page;
}

it("shows the recorded model on every reply before, during and after a switch", () => {
  const page = thread(new QueryClient(), "north", true);
  const labels = page.querySelectorAll<HTMLElement>('[data-testid="task-chat-reply-model"]');
  expect(Array.from(labels, label => [label.dataset.runId, label.textContent])).toEqual([
    [runIds[0], "claude-original"], [runIds[1], "gpt-sample"], [runIds[2], "claude-original"],
  ]);
});

it.each(["pi-selection-rows", "switch-predecessor", "reply-models"])(
  "separates %s entries for the same task and agent across companies", name => {
    const client = new QueryClient();
    thread(client, "north");
    thread(client, "south");
    const entries = client.getQueryCache().getAll().filter(q => q.queryKey.includes(name));
    expect(entries.map(q => q.queryKey)).toEqual([
      expect.arrayContaining(["north", "task"]), expect.arrayContaining(["south", "task"]),
    ]);
  },
);

it("keeps the clicked connection when two copies of a model need a level", async () => {
  const rows = ["Team", "Other"].map(connectionName => ({
    model: "paperclip/claude-sample", connectionName, family: "anthropic" as const, harness: "pi_rpc" as const,
    isAgentDefault: false, available: true, unavailableReason: null, carries: true, level: "high", levels: ["high"],
    aiConnection: { mode: "shared" as const, provider: "anthropic" as const, method: "api_key" as const,
      connectionId: crypto.randomUUID(), grantId: crypto.randomUUID() },
  }));
  const changes: ComposerRunSettings[] = [];
  function Picker() {
    const choices = useQuery({ queryKey: ["choices"], queryFn: skipToken, initialData: rows });
    return <PiModelChoices choices={choices} selected={{ model: null, effort: "low", fast: false }}
      onChange={value => changes.push(value)} />;
  }
  const page = document.createElement("div");
  const root = createRoot(page);
  try {
    await act(() => root.render(<QueryClientProvider client={new QueryClient()}><Picker /></QueryClientProvider>));
    const options = page.querySelectorAll<HTMLButtonElement>('[role="option"]');
    expect(options[0]!.textContent).toContain("Team");
    expect(options[1]!.textContent).toContain("Other");
    await act(() => options[1]!.click());
    const levels = page.querySelectorAll<HTMLButtonElement>("button:not([role=option])");
    expect(levels).toHaveLength(1);
    await act(() => levels[0]!.click());
    expect(changes).toMatchObject([{ aiConnection: rows[1]!.aiConnection, effort: "high" }]);
  } finally {
    await act(() => root.unmount());
  }
});
