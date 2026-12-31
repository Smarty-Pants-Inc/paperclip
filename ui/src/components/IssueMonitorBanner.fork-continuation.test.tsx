// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { Issue, IssueQueuedCommentQueue, IssueScheduledRetry, TaskInterruptionPresentation } from "@paperclipai/shared";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { CompanyProvider } from "../context/CompanyContext";
import { SidebarProvider } from "../context/SidebarContext";
import { ThemeProvider } from "../context/ThemeContext";
import { TooltipProvider } from "./ui/tooltip";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
import { IssueMonitorBanner, IssueMonitorComposerStrip } from "./IssueMonitorBanner";
import { TaskChatThread } from "./TaskChatThread";
import { TaskChatStatusProvider } from "./task-chat/TaskChatStatusContext";
import { formatTaskChatTimestamp } from "./task-chat/task-chat-adapter";

const limit = "pi_tool_call_limit_reached";
const planned = "The agent will continue.";
const due = "2099-02-03T12:00:00Z";
const previous = { runId: "before", agentId: "agent", status: "succeeded", startedAt: "2099-02-03T11:50:00Z",
  createdAt: "2099-02-03T11:49:00Z", finishedAt: "2099-02-03T11:58:00Z" };
const schedule: IssueScheduledRetry = { runId: "next", agentId: "agent", agentName: "Garden", status: "scheduled_retry",
  scheduledRetryAt: due, scheduledRetryAttempt: 1, retryOfRunId: previous.runId, scheduledRetryReason: limit };
const interruption: TaskInterruptionPresentation = { intentId: null, state: "retry_scheduled", responsibility: "system",
  observedRunId: schedule.runId, observedRunStatus: schedule.status, nextRetryAt: due, sourceRunIds: [schedule.runId],
  userAction: null, canRetry: false };
const comment = { id: "input", companyId: "company", issueId: "task", authorUserId: "viewer", authorAgentId: null,
  authorType: "user" as const, body: "Yellow", metadata: null, presentation: null,
  createdAt: new Date(previous.finishedAt), updatedAt: new Date(previous.finishedAt) };
const check = vi.fn();
let root: Root, container: HTMLElement, client: QueryClient;
beforeEach(() => {
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"], now: new Date("2099-02-03T11:59:50Z") });
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener() {}, removeEventListener() {} }));
  vi.stubGlobal("fetch", async (url: string) => Response.json(String(url).includes("/log") ? { content: "" }
    : String(url).includes("/companies") ? [] : String(url).includes("/session") ? { user: { id: "viewer" } } : {}));
  container = document.createElement("div");
  document.body.append(container);
  root = createRoot(container);
  client = new QueryClient({ defaultOptions: { queries: { retry: false, enabled: false } } });
  check.mockClear();
});
afterEach(async () => {
  await act(async () => root.unmount());
  client.clear();
  container.remove();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

async function show({ reason = limit, parent = "succeeded", receipt, paused, stopped, compact, standalone, loading }: {
  reason?: string | null; parent?: string; receipt?: "answer" | "message";
  paused?: boolean; stopped?: boolean; compact?: boolean; standalone?: boolean; loading?: boolean;
} = {}) {
  const scheduledRetry = { ...schedule, scheduledRetryReason: reason };
  const presentation = { ...interruption, observedRunPersonStopped: stopped };
  const issue = { id: "task", status: "in_progress", scheduledRetry, interruption: presentation } as Issue;
  const queue: IssueQueuedCommentQueue | undefined = receipt && {
    issueId: issue.id, queueId: "saved", revision: "rev", state: "deferred", targetRunId: previous.runId,
    protocol: "paperclip_runner_v1", steeringDisposition: "available",
    entries: [{ comment, position: 0, canEdit: true, canDiscard: true, source: receipt === "answer"
      ? { kind: "interaction", interactionKind: "ask_user_questions", interactionId: "question" } : undefined }],
  };
  const next = { ...scheduledRetry, agentName: "Garden", scheduledRetryAt: due, createdAt: previous.finishedAt, startedAt: null,
    execution: { phase: "retry_scheduled" as const, label: "Retry scheduled", cause: reason, retryAt: due, attempt: 1,
      maxAttempts: 3, recoveryOwner: null, nextAction: null, permittedActions: [], lastConfirmedActivityAt: null,
      predecessorRunId: previous.runId, successorRunId: null } };
  await act(async () => root.render(<MemoryRouter><QueryClientProvider client={client}>
    <CompanyProvider><ThemeProvider><SidebarProvider><TooltipProvider><TaskChatStatusProvider taskId={issue.id} canRetry={false}>
      <section>
        <ExecutionBlockerNotice {...{ scheduledRetry, presentation }} observedStatus={next.status} canRetry={false} onRetry={() => {}} />
        <IssueMonitorBanner issue={issue} onCheckNow={check} />
        <IssueMonitorComposerStrip issue={issue} onCheckNow={check} />
      </section>
      {!standalone && <TaskChatThread comments={[]} onAdd={async () => {}} showComposer={loading !== undefined} preferImmediateReveal currentUserId="viewer"
        initialHistoryPending={loading}
        issueStatus="in_progress" scheduledRetry={scheduledRetry} interruption={presentation} queuedCommentQueue={queue}
        composerPause={paused ? { scope: "leaf", onResume: () => {} } : null}
        linkedRuns={compact ? [] : [{ ...previous, status: parent }, next]} />}
    </TaskChatStatusProvider></TooltipProvider></SidebarProvider></ThemeProvider></CompanyProvider>
  </QueryClientProvider></MemoryRouter>));
}

function expectOnly(label: string) {
  expect(container.querySelector("section")?.textContent).toBe("");
  expect(container.querySelector("section")?.querySelector("button")).toBeNull();
  expect(container.textContent?.split(planned)).toHaveLength(label ? 2 : 1);
  if (label) {
    const line = container.querySelector('[data-testid="task-chat-status-line"] [role="status"]');
    expect(line?.textContent).toBe(label);
    expect(line?.classList.contains("truncate")).toBe(false);
  }
  expect(container.textContent).not.toMatch(/Retry scheduled|Trying again at|Attempt 1|Checking momentarily|Fires on next tick|Check now/i);
}

it("shows the plan on the loading screen, not just inside the hidden composer", async () => {
  await show({ loading: true, compact: true });
  const screen = () => container.querySelector('[data-testid="task-chat-history-loading"]');
  expect(container.querySelector('[data-testid="task-chat-composer-dock"]')?.getAttribute("aria-hidden")).toBe("true");
  expect(screen()?.textContent).toContain(planned);
  await show({ loading: true, compact: true, paused: true });
  expect(screen()?.textContent).not.toContain(planned);
  await show({ loading: true, compact: true, stopped: true });
  expect(screen()?.textContent).not.toContain(planned);
  await show({ loading: false, compact: true });
  expect(screen()).toBeNull();
  expectOnly(planned);
});

it("keeps just the chat line before, at and well past the scheduling time", async () => {
  await show();
  expectOnly(planned);
  await act(async () => { vi.advanceTimersByTime(10_000); });
  expectOnly(planned);
  await act(async () => { vi.advanceTimersByTime(300_000); });
  expectOnly(planned);
});

it("keeps the viewer's receipt with the plan, then makes no promise during Pause or after Stop", async () => {
  await show({ receipt: "answer", reason: null });
  expectOnly(`Your answer is in. ${planned}`);
  await show({ receipt: "message", compact: true });
  expectOnly(`Your message is in. ${planned}`);
  await show({ paused: true });
  expectOnly("");
  await show({ stopped: true });
  expectOnly("");
});

it("leaves just the strip when an overdue continuation opens without a chat line", async () => {
  vi.setSystemTime(new Date("2099-02-03T12:05:00Z"));
  await show({ standalone: true });
  expect(container.querySelector('[data-testid="issue-monitor-composer-strip"]')?.textContent).toBe(planned);
  expect(container.textContent).toBe(planned);
  expect(container.querySelector("button")).toBeNull();
  await show({ standalone: true, stopped: true });
  expect(container.textContent).toBe("");
});

it.each([["transient_failure", "failed"], [limit, "failed"], ["provider_limit_wait", "succeeded"]])(
  "keeps the clock and check action for %s after %s", async (reason, parent) => {
    await show({ reason, parent });
    const notices = container.querySelector("section")!;
    expect(container.textContent).not.toContain(planned);
    expect(notices.textContent).toContain(`Trying again at ${formatTaskChatTimestamp(due)}`);
    expect(notices.textContent).toContain(reason === "provider_limit_wait" ? "Provider usage limit" : "Attempt 1");
    const button = notices.querySelector("button")!;
    expect(button.textContent).toBe("Check now");
    button.click();
    expect(check).toHaveBeenCalledWith("scheduled-retry");
  },
);
