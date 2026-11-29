// @vitest-environment jsdom

import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MemoryRouter } from "@/lib/router";
import { ThemeProvider } from "@/context/ThemeContext";
import { TaskChatRunnerHeader, TaskChatRunnerTurn } from "./TaskChatRunnerTurn";
import { TaskChatLiveRunPill } from "./TaskChatLiveRunPill";
import { TaskChatBubble } from "./TaskChatBubble";
import { TaskChatStatusContext, TaskChatStatusLine, taskChatLineState, taskChatRunStartedAt } from "./TaskChatStatusLine";
import { TaskChatSessionLogContext, TaskChatRunStatusScope, taskChatRunHasContent } from "./TaskChatSessionLog";
import { pendingAskUserQuestionsInteraction, pendingRequestConfirmationInteraction } from "@/fixtures/issueThreadInteractionFixtures";
import { TaskChatStatusNotice } from "./TaskChatStatusNotice";
import { TaskChatToolCard } from "./TaskChatToolCard";
import { TaskChatRunnerActivityGroup } from "./TaskChatRunnerActivityGroup";
import { TaskChatToolProgress } from "./tool-call-progress";
import { TaskChatProtocolCard } from "./TaskChatProtocolCard";
import type { TaskChatItem, TaskChatProviderActivityItem } from "./task-chat-model";
import type { IssueChatComment } from "@/lib/issue-chat-messages";

vi.mock("@/context/CompanyContext", async (importOriginal) => ({
  ...await importOriginal<typeof import("@/context/CompanyContext")>(),
  useCompany: () => ({ selectedCompany: null }),
}));

// Keep reason: the production renderers must never repeat the current run's
// status/clock in the transcript or draw an identity before authored content.
describe("one current-run status surface", () => {
  let container: HTMLDivElement;
  let root: Root;
  let client: QueryClient;
  const start = Date.parse("2026-11-25T10:00:00Z");
  const thinking: TaskChatItem = { id: "reason", kind: "thinking", lines: ["Checking the release notes before answering."], streaming: true };
  const tool: TaskChatItem = { id: "command", kind: "tool", name: "Bash", rawName: "bash", target: "git status --short", status: "in_progress" };
  const writing: TaskChatItem = { id: "answer", kind: "message", author: "agent", text: "The release is ready for review.", channel: "final", streaming: true };
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(start + 9_000);
    container = document.createElement("div"); document.body.appendChild(container);
    const reactRoot = createRoot(container);
    // These status-surface cases do not load identity; its dedicated suite
    // exercises the real dependent queries. Supply the app's query boundary.
    client = new QueryClient({ defaultOptions: { queries: { retry: false, enabled: false } } });
    root = {
      render: (children) => reactRoot.render(<QueryClientProvider client={client}>{children}</QueryClientProvider>),
      unmount: () => reactRoot.unmount(),
    };
  });
  afterEach(() => { act(() => root.unmount()); client.clear(); container.remove(); vi.useRealTimers(); });

  function render(items: TaskChatItem[], label?: string, legacy = false) {
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatStatusContext.Provider value="run-1"><TaskChatSessionLogContext.Provider value="run-1">
      {legacy ? <TaskChatRunnerHeader runId="run-1" status="running" agentName="Assistant" startedAtMs={start}
        statusContent={<TaskChatLiveRunPill runId="run-1" status="running" startedAtMs={start} toolSummary={null} />} /> : null}
      <TaskChatRunnerTurn runId="run-1" agentName="Assistant" items={items} status="running" startedAtMs={start} preparationLabel={label} />
      <TaskChatStatusLine clockKey="run-1" startedAtMs={start} state={taskChatLineState({ status: "running", activityLabel: label, items, stopping: false, reconnecting: false })} />
    </TaskChatSessionLogContext.Provider></TaskChatStatusContext.Provider></ThemeProvider></MemoryRouter>));
  }

  it.each([
    { phase: "preparing", items: [], input: "Preparing run…", label: "Preparing the workspace", header: false },
    { phase: "thinking", items: [thinking], label: "Thinking", header: true },
    { phase: "tool", items: [tool], label: "Running a command", header: true },
    { phase: "writing", items: [writing], label: "Writing the answer", header: true },
  ])("renders one status text during $phase and identity only for content", ({ items, input, label, header }) => {
    render(items, input);
    const line = container.querySelector('[data-testid="task-chat-status-line"]')!;
    expect(line.textContent).toBe(`${label}9s`);
    expect(container.textContent?.split(label)).toHaveLength(2);
    expect(container.querySelectorAll('[aria-label="Elapsed run time"]')).toHaveLength(1);
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-current-activity"]')).toBeNull();
    expect(Boolean(container.querySelector('[data-testid="task-chat-runner-identity-row"]'))).toBe(header);
    expect(container.querySelectorAll('.shimmer-text,[data-conversation-tool-running="true"]')).toHaveLength(0);
  });

  it.each([{ position: 1, ahead: 0 }, { position: 2, ahead: 1 }, { position: 3, ahead: 2 }])(
    "shows the 1-based queue position $position as $ahead ahead only in the dock",
    ({ position, ahead }) => {
      const execution = { phase: "queued" as const, label: "Queued", cause: "agent_at_capacity",
        lastConfirmedActivityAt: null, retryAt: null, attempt: 1, maxAttempts: 1, recoveryOwner: null,
        nextAction: null, permittedActions: [], predecessorRunId: null, successorRunId: null,
        agentQueue: { agentId: "agent-1", agentName: "Assistant", maxConcurrentRuns: 1, runningCount: 1, position, queuedCount: 4 } };
      act(() => root.render(<MemoryRouter><TaskChatSessionLogContext.Provider value="run-1">
        <TaskChatRunnerHeader runId="run-1" status="queued" execution={execution} startedAtMs={start} />
        <TaskChatStatusLine clockKey="run-1" startedAtMs={start} state={taskChatLineState({
          status: "queued", execution, items: [], stopping: false, reconnecting: false,
        })} />
      </TaskChatSessionLogContext.Provider></MemoryRouter>));
      expect(container.querySelector('[data-testid="task-chat-status-line"]')?.textContent).toBe(`Waiting in line · ${ahead} ahead·Configure9s`);
      expect(container.textContent?.match(new RegExp(`${ahead} ahead`, "g"))).toHaveLength(1);
      expect(container.querySelector('[data-testid="agent-queue-wait"]')).toBeNull();
    },
  );

  it.each(["optimistic startup", "pending request"])("keeps the runless %s header empty until content while the pinned line owns status", phase => {
    const paint = (hasContent: boolean) => act(() => root.render(<MemoryRouter><TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatRunnerHeader status="queued" agentName="Assistant" startedAtMs={start} hasContent={hasContent}
        preparationLabel={phase === "optimistic startup" ? "Starting…" : undefined} />
    </TaskChatSessionLogContext.Provider></MemoryRouter>));
    paint(false);
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(container.textContent).toBe("");
    paint(true);
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
  });

  it.each(["user_input", "permission_approval"] as const)("shows the owner of a runtime %s request before any prose", requestKind => {
    render([{ id: "request", kind: "protocol", surface: "runtime_request", runId: "run-1", requestId: "request",
      requestKind, turnId: "turn", requestType: requestKind === "permission_approval" ? "permission" : "input", status: "pending",
      prompt: "May I continue?", choices: [], fields: [] }]);
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')?.textContent).toContain("Assistant");
  });

  it.each([pendingAskUserQuestionsInteraction, pendingRequestConfirmationInteraction])("counts a saved $kind as reply content", interaction => {
    const item: TaskChatItem = { id: interaction.id, kind: "interaction", interaction };
    expect(taskChatRunHasContent([item])).toBe(true);
  });

  it.each(["run-1", "past", null, undefined])("only hides reconnect feedback owned by the dock (%s)", dock => {
    act(() => root.render(<MemoryRouter><TaskChatSessionLogContext.Provider value={dock}>
      <TaskChatRunnerTurn runId="run-1" agentName="Assistant" items={[]} status="running" startedAtMs={start} activityUnavailable />
    </TaskChatSessionLogContext.Provider></MemoryRouter>));
    expect(Boolean(container.querySelector('[data-testid="task-chat-activity-unavailable"]'))).toBe(dock !== "run-1");
  });

  it("folds the legacy live badge into the dock too", () => {
    render([tool], undefined, true);
    expect(container.querySelector('[data-testid="task-chat-live-run-pill"]')).toBeNull();
    expect(container.textContent).not.toContain("Working");
  });

  it("does not turn an empty reasoning delta into an agent header", () => {
    render([{ ...thinking, lines: [] }]);
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBeNull();
    expect(container.textContent?.split("Thinking")).toHaveLength(2);
  });

  it("does not draw a direct streaming bubble or its identity before message content", () => {
    const bubble = (text: string) => <MemoryRouter><ThemeProvider><TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatBubble item={{ ...writing, authorName: "Assistant", sourceRunId: "run-1", text }} />
    </TaskChatSessionLogContext.Provider></ThemeProvider></MemoryRouter>;
    act(() => root.render(bubble("")));
    expect(container.querySelector('[data-conversation-message="agent"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBeNull();
    act(() => root.render(bubble("The release is ready for review.")));
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="task-chat-agent-bubble"]')?.textContent).toBe("The release is ready for review.");
  });

  it("keeps an empty current message when its attached turn has a tool", () => {
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatBubble item={{ ...writing, authorName: "Assistant", sourceRunId: "run-1", text: "" }} attachedTurn={<TaskChatToolCard item={tool} />} />
    </TaskChatSessionLogContext.Provider></ThemeProvider></MemoryRouter>));
    expect(container.querySelector('[data-conversation-message="agent"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="task-chat-tool-card"]')?.textContent).toContain("git status --short");
  });

  it("preserves a saved empty-body reply carrying a document card during another run", () => {
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatBubble item={{ id: "saved-card-reply", kind: "message", author: "agent", authorName: "Assistant", text: "", createdAtIso: new Date(start).toISOString() }}
        beforeTurn={<TaskChatProtocolCard item={{ id: "saved-document", kind: "protocol", surface: "resource", resourceKind: "document", title: "Release notes", subtitle: "Saved document", href: "/documents/release-notes" }} />} />
    </TaskChatSessionLogContext.Provider></ThemeProvider></MemoryRouter>));
    expect(container.querySelector('[data-conversation-message="agent"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="task-chat-resource-document"]')?.textContent).toContain("Release notes");
    expect(container.querySelector('a[href="/documents/release-notes"]')).not.toBeNull();
  });

  it.each(["past", undefined])("preserves an empty bubble without current-run provenance (%s)", sourceRunId => {
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatBubble item={{ ...writing, authorName: "Assistant", sourceRunId, text: "" }} />
    </TaskChatSessionLogContext.Provider></ThemeProvider></MemoryRouter>));
    expect(container.querySelector('[data-conversation-message="agent"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).not.toBeNull();
  });

  it.each(["past", undefined])("preserves an empty live header without current-run provenance (%s)", runId => {
    act(() => root.render(<MemoryRouter><TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatRunnerHeader runId={runId} agentName="Assistant" status="running" startedAtMs={start} />
    </TaskChatSessionLogContext.Provider></MemoryRouter>));
    expect(Boolean(container.querySelector('[data-testid="task-chat-agent-identity"]'))).toBe(Boolean(runId));
    expect(Boolean(container.querySelector('[data-testid="task-chat-turn-status-header"]'))).toBe(Boolean(runId));
  });

  it("keeps the current tool's action and subject in the running activity row", () => {
    act(() => root.render(<TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatRunnerActivityGroup item={{ id: "phase", kind: "activity_phase", active: true, summary: "Running a command", items: [tool] }} />
    </TaskChatSessionLogContext.Provider>));
    expect(container.querySelector('[data-activity-row="command"]')?.textContent).not.toMatch(/Running|Reading/);
    expect(container.querySelector('[data-activity-row="command"] [data-activity-icon] svg')).not.toBeNull();
    expect(container.textContent).toContain("git status --short");
    expect(container.querySelector('.animate-spin,.shimmer-text,[data-conversation-tool-running="true"]')).toBeNull();
  });

  it.each([5, null])("keeps current tool progress with total %s, without motion or another clock", total => {
    const progress = { invocationId: "call", runId: "run-1", toolName: "bash", startedAt: new Date(start).toISOString(),
      updatedAt: new Date(start + 9_000).toISOString(), progress: 2, total, message: "Checking changed files", done: false };
    act(() => root.render(<TaskChatStatusContext.Provider value="run-1"><TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatToolCard item={tool} progress={progress} />
      <TaskChatStatusLine clockKey="run-1" startedAtMs={start} state={taskChatLineState({ status: "running", items: [tool], stopping: false, reconnecting: false })} />
    </TaskChatSessionLogContext.Provider></TaskChatStatusContext.Provider>));
    expect(container.querySelector('[data-testid="task-chat-tool-card"]')?.textContent).toContain("Bash");
    expect(container.textContent).toContain("git status --short");
    expect(container.querySelector('[data-testid="task-chat-tool-progress-message"]')?.textContent).toBe("Checking changed files");
    const track = container.querySelector('[role="progressbar"]');
    expect(track).not.toBeNull();
    if (total === null) expect(track?.childElementCount).toBe(0);
    else expect((track?.firstElementChild as HTMLElement)?.style.width).toBe("40%");
    expect(container.querySelector('.animate-spin,.shimmer-text,.tool-call-progress-sweep,.tool-call-progress-fill,[data-conversation-tool-running="true"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-tool-progress-elapsed"]')).toBeNull();
    expect(container.querySelectorAll('[aria-label="Elapsed run time"]')).toHaveLength(1);
  });

  it("leaves a past running tool's progress, motion and clock unchanged", () => {
    const progress = { invocationId: "call", runId: "past", toolName: "bash", startedAt: new Date(start).toISOString(),
      updatedAt: new Date(start + 9_000).toISOString(), progress: 2, total: null, message: "Checking changed files", done: false };
    const content = <><TaskChatToolCard item={tool} progress={progress} /><TaskChatToolProgress progress={progress} nowMs={start + 9_000} /></>;
    act(() => root.render(<TaskChatSessionLogContext.Provider value={null}>{content}</TaskChatSessionLogContext.Provider>));
    const history = container.innerHTML;
    act(() => root.render(<TaskChatSessionLogContext.Provider value="run-1"><TaskChatRunStatusScope runId="past">{content}</TaskChatRunStatusScope></TaskChatSessionLogContext.Provider>));
    expect(container.innerHTML).toBe(history);
    expect(container.querySelector('.animate-spin')).not.toBeNull();
    expect(container.querySelector('.tool-call-progress-sweep')).not.toBeNull();
    expect(container.querySelector('[data-testid="task-chat-tool-progress-elapsed"]')).not.toBeNull();
  });

  it("keeps one elapsed clock through preparation, reasoning, tools, writing and a steer", () => {
    for (const [index, items] of [[], [thinking], [tool], [writing], [tool]].entries()) {
      vi.setSystemTime(start + (index + 1) * 10_000);
      render(items, index === 0 ? "Preparing run…" : undefined);
      expect(container.querySelector('[aria-label="Elapsed run time"]')?.textContent).toBe(`${(index + 1) * 10}s`);
      expect(container.querySelectorAll('[data-clock-key]')).toHaveLength(1);
      expect(container.querySelector('[data-clock-key]')?.getAttribute("data-clock-key")).toBe("run-1");
    }
    const run = { id: "run-1", createdAt: new Date(start + 1_000), startedAt: new Date(start + 3_000) };
    const comments = [
      { id: "send", authorType: "user", consumedByRunId: run.id, createdAt: new Date(start) },
      { id: "steer", authorType: "user", steeredIntoRunId: run.id, createdAt: new Date(start + 40_000) },
    ] as IssueChatComment[];
    expect(taskChatRunStartedAt(run, comments, "steer")).toBe(start);
  });

  it("retains provider explanations and tool/checklist content without active log indicators", () => {
    const plan: TaskChatProviderActivityItem = {
      id: "plan", kind: "protocol", surface: "provider_activity", family: "plan", eventType: "plan.updated",
      title: "Release checklist", status: "running", details: [], links: [], children: [],
      steps: [{ id: "check", label: "Check changes", status: "in_progress" }],
    };
    const notice: TaskChatProviderActivityItem = { ...plan, id: "retry", family: "provider_notice", steps: [], status: "informational",
      details: [{ label: "Category", value: "provider_retry" }, { label: "Recoverable", value: "true" }, { label: "Reason", value: "serverOverloaded" }], summary: "High demand" };
    act(() => root.render(<TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatProtocolCard item={plan} /><TaskChatProtocolCard item={{ ...plan, id: "proposal", family: "plan_proposal", output: "# Release approach\nReview the changelog." }} /><TaskChatStatusNotice item={notice} />
    </TaskChatSessionLogContext.Provider>));
    expect(container.textContent).toContain("Release checklist");
    expect(container.textContent).toContain("Check changes");
    expect(container.textContent).toContain("High demand");
    expect(container.textContent).toContain("Release approach");
    expect(container.textContent).toContain("Review the changelog.");
    expect(container.textContent).not.toMatch(/running|Writing plan|Retrying after overload/);
    expect(container.querySelector('.animate-spin,.shimmer-text')).toBeNull();
  });

  it.each(["succeeded", "failed", "cancelled"])("leaves %s history byte-identical while another run is live", status => {
    const header = <TaskChatRunnerTurn items={[]} runId="past" agentName="Assistant" status={status} personStopped={status === "cancelled"} startedAtMs={start} finishedAtMs={start + 21_000} />;
    const notice: TaskChatProviderActivityItem = {
      id: "stopped", kind: "protocol", surface: "provider_activity", family: "provider_notice", eventType: "provider.notice.recorded",
      title: "Provider notice", status: "interrupted", details: [{ label: "Category", value: "context_compaction" }, { label: "Phase", value: "running" }], steps: [], links: [], children: [],
    };
    const content = <>{header}<TaskChatStatusNotice item={notice} /></>;
    act(() => root.render(<MemoryRouter><TaskChatSessionLogContext.Provider value={null}>{content}</TaskChatSessionLogContext.Provider></MemoryRouter>));
    const history = container.innerHTML;
    act(() => root.render(<MemoryRouter><TaskChatSessionLogContext.Provider value="new-run"><TaskChatRunStatusScope runId="past">{content}</TaskChatRunStatusScope></TaskChatSessionLogContext.Provider></MemoryRouter>));
    expect(container.innerHTML).toBe(history);
    expect(container.textContent).toContain("Compaction stopped");
    expect(container.textContent).toContain(status === "succeeded" ? "Worked for 21s" : status === "cancelled" ? "Stopped after 21s" : "Couldn't finish after 21s");
  });

  it.each(["failed", "cancelled"])("keeps a %s notice before the active-run cache catches up", status => {
    act(() => root.render(<MemoryRouter><TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatRunnerTurn items={[]} runId="run-1" status={status} personStopped={status === "cancelled"} agentName="Assistant" startedAtMs={start} finishedAtMs={start + 21_000} />
    </TaskChatSessionLogContext.Provider></MemoryRouter>));
    expect(container.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent).toBe(status === "cancelled" ? "Stopped after 21s" : "Couldn't finish after 21s");
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
  });

  it("leaves finished-run headers and their frozen duration intact", () => {
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatStatusContext.Provider value={null}><TaskChatSessionLogContext.Provider value={null}>
      <TaskChatRunnerTurn runId="past" agentName="Assistant" items={[{ ...writing, streaming: false }]} status="succeeded" startedAtMs={start} finishedAtMs={start + 21_000} />
    </TaskChatSessionLogContext.Provider></TaskChatStatusContext.Provider></ThemeProvider></MemoryRouter>));
    expect(container.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent).toBe("Worked for 21s");
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
  });
});
