// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { ExecutionProjection } from "@paperclipai/shared";
import { CompanyProvider } from "../context/CompanyContext";
import { SidebarProvider } from "../context/SidebarContext";
import { ThemeProvider } from "../context/ThemeContext";
import { queryKeys } from "../lib/queryKeys";
import { TaskChatThread } from "./TaskChatThread";
import { TooltipProvider } from "./ui/tooltip";

let host: HTMLDivElement, root: ReturnType<typeof createRoot>, client: QueryClient;
beforeEach(() => {
  window.matchMedia = vi.fn(() => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} })) as unknown as typeof window.matchMedia;
  host = document.body.appendChild(document.createElement("div"));
  root = createRoot(host);
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(queryKeys.auth.session, null);
  client.setQueryData(queryKeys.companies.list(null), { companies: [], unauthorized: false });
  vi.stubGlobal("fetch", async (path: string) => Response.json(path === "/api/auth/get-session" ? null : []));
});
afterEach(async () => {
  await act(async () => root.unmount());
  client.clear();
  host.remove();
  vi.unstubAllGlobals();
});

async function line(execution: Partial<ExecutionProjection>) {
  const at = new Date(Date.now() - 5_000).toISOString();
  const run = { id: "turn", companyId: "team", agentId: "worker", agentName: "Worker", adapterType: "paperclip_runner", status: "running",
    invocationSource: "automation", triggerDetail: null, createdAt: at, startedAt: at, finishedAt: null, issueId: "chat",
    execution: { phase: "working", label: "Working", cause: null, retryAt: null, ...execution } };
  await act(async () => root.render(
    <MemoryRouter><QueryClientProvider client={client}><CompanyProvider><SidebarProvider><ThemeProvider><TooltipProvider>
      <TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="in_progress" companyId="team" conversationMode
        showComposer={false} liveRuns={[run as never]} linkedRuns={[{ ...run, runId: run.id } as never]} />
    </TooltipProvider></ThemeProvider></SidebarProvider></CompanyProvider></QueryClientProvider></MemoryRouter>,
  ));
  return host.querySelector('[data-testid="task-chat-status-line"]')?.textContent ?? "";
}

it("says that a turn that broke off goes on, and when, instead of a start that takes minutes", async () => {
  const retryAt = new Date(Date.now() + 10 * 60_000);
  const text = await line({ phase: "retry_scheduled", label: "Retry scheduled", retryAt: retryAt.toISOString() as never });
  expect(text).toContain("The agent will continue.");
  expect(text).toContain(`Next try at ${retryAt.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" })}.`);
  expect(host.textContent).not.toMatch(/Starting|Getting ready/);
});

it("names no hour for a try that comes in a moment, and no wait once it is due", async () => {
  expect(await line({ phase: "retry_scheduled", label: "Retry scheduled", retryAt: new Date(Date.now() + 20_000).toISOString() as never }))
    .toMatch(/The agent will continue\.$/);
  expect(await line({ phase: "retry_scheduled", label: "Retry scheduled", retryAt: new Date(Date.now() - 1_000).toISOString() as never }))
    .not.toContain("will continue");
  expect(await line({})).not.toContain("will continue");
});
