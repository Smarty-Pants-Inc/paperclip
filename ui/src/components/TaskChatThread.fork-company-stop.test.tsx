// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { Agent, TaskInterruptionPresentation } from "@paperclipai/shared";
import { CompanyProvider } from "../context/CompanyContext";
import { SidebarProvider } from "../context/SidebarContext";
import { ThemeProvider } from "../context/ThemeContext";
import { queryKeys } from "../lib/queryKeys";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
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
  vi.useRealTimers();
});

it.each([false, true])("replaces individual Resume only for a company hold (chat: %s)", async conversationMode => {
  const resume = vi.fn();
  async function show(holds: string[]) {
    const agent = { id: "worker", name: "Worker", companyId: "team", status: "paused", lifecycleHolds: holds,
      pauseReason: holds[0] } as unknown as Agent;
    await act(async () => root.render(
      <MemoryRouter><QueryClientProvider client={client}><CompanyProvider><SidebarProvider><ThemeProvider><TooltipProvider>
        <TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="in_progress" companyId="team"
          showComposer={false} conversationMode={conversationMode} agentMap={new Map([[agent.id, agent]])}
          currentAssigneeValue="agent:worker" onResumeAssignee={resume} />
      </TooltipProvider></ThemeProvider></SidebarProvider></CompanyProvider></QueryClientProvider></MemoryRouter>,
    ));
  }
  await show(["company_paused"]);
  expect(host.textContent).toContain("The company is stopped. Messages will wait until it resumes.");
  expect(host.textContent).not.toContain("Resume agent");
  expect(host.querySelector('[data-testid="issue-assignee-paused-resume"]')).toBeNull();
  await show(["manual", "company_paused"]);
  expect(host.textContent).not.toContain("Resume agent");
  await show(["manual"]);
  expect(host.textContent).toContain("Resume agent");
  await show(["budget"]);
  expect(host.textContent).toContain("Review budget");
});

const automatic = "Work is resuming. Your agent will continue automatically.";
function notice(extra: Partial<TaskInterruptionPresentation>, chat = false) {
  const presentation: TaskInterruptionPresentation = { intentId: null, responsibility: "system", state: "failed",
    nextRetryAt: null, canRetry: true, userAction: null, sourceRunIds: ["turn"], observedRunId: "turn",
    observedRunStatus: "cancelled", ...extra };
  act(() => root.render(<ExecutionBlockerNotice presentation={presentation} observedStatus="cancelled"
    conversationMode={chat} canRetry onRetry={vi.fn()} />));
}

it("does not require Retry during the server's company Resume window and expires in place", () => {
  vi.useFakeTimers();
  const until = new Date(Date.now() + 120_000).toISOString();
  notice({ companyStopContinuation: { until } });
  act(() => { vi.advanceTimersByTime(119_999); });
  expect(host.textContent).toContain(automatic);
  expect(host.textContent).not.toContain("Press Retry");
  act(() => { vi.advanceTimersByTime(1); });
  expect(host.textContent).not.toContain(automatic);
  expect(host.textContent).toContain("Press Retry to continue.");
});

it("names a planned continuation but never promises one for an ordinary cancellation or chat", () => {
  notice({ companyStopContinuation: "planned", state: "working", canRetry: false });
  expect(host.textContent).toContain(automatic);
  expect(host.textContent).not.toContain("Press Retry");
  notice({});
  expect(host.textContent).toContain("Press Retry to continue.");
  notice({ companyStopContinuation: "planned" }, true);
  expect(host.textContent).not.toContain(automatic);
});
