// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider, useQuery } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { Agent, IssueQueuedCommentQueue, TaskInterruptionPresentation } from "@paperclipai/shared";
import { agentsApi } from "../api/agents";
import { __liveUpdatesTestUtils } from "../context/LiveUpdatesProvider";
import { CompanyProvider } from "../context/CompanyContext";
import { SidebarProvider } from "../context/SidebarContext";
import { ThemeProvider } from "../context/ThemeContext";
import { queryKeys } from "../lib/queryKeys";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
import { loadTaskChatQueuedMessages, TaskChatThread } from "./TaskChatThread";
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

const stopped = "The company is stopped. Messages will wait until it resumes.";
const finishing = "The company has resumed. This agent is still finishing up.";
const saved = "Message saved. Your agent will pick it up.";
const inactive = "Company is not active. Your message is saved.";
const individualResume = () => host.querySelector<HTMLButtonElement>('[data-testid="issue-assignee-paused-resume"]');

// Leave the saved wake untouched. Only the company and roster reads hear the other owner's press.
async function openStoppedThread(queue?: IssueQueuedCommentQueue, manual = false) {
  if (queue) await loadTaskChatQueuedMessages();
  vi.useFakeTimers();
  const company = { id: "team", name: "Team", issuePrefix: "TM" };
  const worker = { id: "worker", companyId: company.id, name: "Worker", adapterType: "paperclip_runner",
    adapterConfig: {}, runtimeConfig: {}, status: "paused", lifecycleState: manual ? "paused" : "pausing" };
  let holds = manual ? ["manual", "company_paused"] : ["company_paused"];
  let active = false;
  const companies = () => [
    { id: "elsewhere", name: "Elsewhere", issuePrefix: "EL", status: "active", pauseReason: null },
    { ...company, status: active ? "active" : "paused", pauseReason: active ? null : "emergency_stop" },
  ];
  const roster = () => [{ ...worker, lifecycleHolds: holds, pauseReason: holds[0] ?? null }];
  client.setQueryData(queryKeys.companies.list(null), { companies: companies(), unauthorized: false });
  client.setQueryData(queryKeys.agents.list(company.id), roster());
  client.setQueryData([...queryKeys.issues.documents("task"), "plan"], null);
  vi.stubGlobal("fetch", async (path: string) => {
    if (path.startsWith("/api/companies?")) return Response.json(companies());
    if (path === "/api/companies/team/agents") return Response.json(roster());
    return Response.json(path.includes("/auth/get-session") ? null : []);
  });
  const resume = vi.fn();
  function Thread() {
    const { data } = useQuery({ queryKey: queryKeys.agents.list(company.id), queryFn: () => agentsApi.list(company.id), staleTime: Infinity });
    return <TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="in_progress" companyId={company.id}
      issueId="task" currentUserId="viewer" preferImmediateReveal showComposer={!!queue} conversationMode={!queue}
      queuedCommentQueue={queue} agentMap={new Map(data?.map(agent => [agent.id, agent]))}
      currentAssigneeValue="agent:worker" issueAssigneeAgentId="worker" onResumeAssignee={resume} />;
  }
  await act(async () => root.render(
    <MemoryRouter><QueryClientProvider client={client}><CompanyProvider><SidebarProvider><ThemeProvider><TooltipProvider>
      <Thread />
    </TooltipProvider></ThemeProvider></SidebarProvider></CompanyProvider></QueryClientProvider></MemoryRouter>,
  ));
  expect(host.textContent).toContain(stopped);
  expect(individualResume()).toBeNull();

  async function press(action: "company.emergency_resumed" | "company.emergency_stopped", nextHolds: string[]) {
    active = action === "company.emergency_resumed";
    holds = nextHolds;
    await act(async () => {
      __liveUpdatesTestUtils.handleLiveEvent(client, company.id, "/TM/issues/task", {
        id: 1, companyId: company.id, type: "activity.logged", createdAt: new Date().toISOString(),
        payload: { entityType: "company", entityId: company.id, action },
      }, () => null, { cooldownHits: new Map(), suppressUntil: 0, observedRunOutcomes: new Set() }, { userId: "viewer", agentId: null });
      await vi.advanceTimersByTimeAsync(50);
    });
    expect(client.getQueryData(queryKeys.agents.list(company.id))).toMatchObject([{ lifecycleHolds: nextHolds }]);
  }
  return { press, resume };
}

it.each([
  ["company.inactive", inactive, saved],
  ["remote_cleanup", "Waiting for the previous environment to stop.", "Waiting for the previous environment to stop."],
])("updates only the task's company wait on Resume without a new queue or run (%s)", async (reason, message, expected) => {
  const comment = { id: "input", companyId: "team", issueId: "task", authorType: "user" as const, authorAgentId: null,
    authorUserId: "viewer", body: "Keep this message", metadata: null, presentation: null, createdAt: new Date(), updatedAt: new Date() };
  const queue: IssueQueuedCommentQueue = { issueId: "task", queueId: "wake", revision: "first", state: "deferred",
    protocol: "paperclip_runner_v1", targetRunId: null, steeringDisposition: "unsupported",
    entries: [{ comment, position: 0, canDiscard: true, canEdit: true }], executionWait: { reason, message } };
  const { press } = await openStoppedThread(queue);
  expect(host.textContent).toContain(message);
  await press("company.emergency_resumed", ["company_paused"]);
  expect(host.textContent).toContain(expected);
  expect(host.textContent).not.toContain("Company is not active");
  expect(host.textContent).not.toContain(stopped);
  expect(host.textContent).toContain(comment.body);
  expect(host.querySelector('[data-testid="task-chat-queued-message-input"]')?.textContent).toContain("Held");
  expect(queue.executionWait?.message).toBe(message);
  await press("company.emergency_stopped", []);
  expect(host.textContent).toContain(stopped);
  expect(host.textContent).not.toContain(saved);
  expect(individualResume()).toBeNull();
});

it("does not offer individual Resume in chat while a released pause finishes", async () => {
  const { press } = await openStoppedThread();
  await press("company.emergency_resumed", []);
  expect(individualResume()).toBeNull();
  expect(host.textContent).toContain(finishing);
  expect(host.textContent).not.toContain(stopped);
});

it("restores a manual Resume even when the roster still includes the company hold", async () => {
  const { press, resume } = await openStoppedThread(undefined, true);
  await press("company.emergency_resumed", ["manual", "company_paused"]);
  expect(individualResume()?.textContent).toBe("Resume agent");
  act(() => individualResume()!.click());
  expect(resume).toHaveBeenCalledOnce();
  await press("company.emergency_stopped", ["manual"]);
  expect(host.textContent).toContain(stopped);
  expect(individualResume()).toBeNull();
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
