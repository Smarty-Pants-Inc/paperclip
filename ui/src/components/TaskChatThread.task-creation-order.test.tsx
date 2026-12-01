// @vitest-environment jsdom
import { act, forwardRef, useImperativeHandle, type ForwardedRef } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ActivityEvent, ConversationTaskHandoff, Issue, IssueDocument, IssueThreadInteraction } from "@paperclipai/shared";
import { TaskChatThread } from "./TaskChatThread";
import { CoordinatorPresentation } from "./coordinator/CoordinatorPresentation";
import { ThemeProvider } from "@/context/ThemeContext";
import { pendingSuggestedTasksInteraction, pendingRequestConfirmationInteraction, pendingAskUserQuestionsInteraction } from "@/fixtures/issueThreadInteractionFixtures";
import type { TranscriptEntry } from "@/adapters";
import type { LiveRunForIssue } from "@/api/heartbeats";
import type { IssueChatLinkedRun } from "@/lib/issue-chat-messages";

const state = vi.hoisted(() => ({
  coordinator: true,
  transcripts: new Map<string, TranscriptEntry[]>(),
  handoffs: [] as ConversationTaskHandoff[],
  plan: null as IssueDocument | null,
  deleted: [] as string[],
  handoffsFetching: false,
  handoffsSuccess: true,
  handoffsHasNextPage: false,
}));
const activityList = vi.hoisted(() => vi.fn());
vi.mock("@/api/activity", () => ({ activityApi: { list: activityList } }));
vi.mock("@/components/transcript/useLiveRunTranscripts", () => ({
  useLiveRunTranscripts: () => ({ transcriptByRun: new Map(), hydratedRunIds: new Set(state.transcripts.keys()),
    errorsByRun: new Map(), truncatedRunIds: new Set(), isInitialHydrating: false }),
}));
vi.mock("@/components/transcript/useNativeRunTranscripts", () => ({
  useNativeRunTranscripts: () => ({ transcriptByRun: new Map(state.transcripts), errorsByRun: new Map(),
    terminalHydratedRunIds: new Set(state.transcripts.keys()), hydratedRunIds: new Set(state.transcripts.keys()),
    activityLabelByRun: new Map() }),
}));
vi.mock("@/hooks/useIssuePlanDocument", () => ({ useIssuePlanDocument: () => ({ data: state.plan }) }));
vi.mock("@/context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false }) }));
vi.mock("@/hooks/useStreamlinedUiEnabled", () => ({ useStreamlinedUiEnabled: () => ({ enabled: true, loaded: true }) }));
vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({
  useCoordinatorWorkspaceEnabled: () => ({ enabled: state.coordinator, loaded: true, userId: "viewer" }),
}));
vi.mock("@/components/coordinator/CoordinatorChatTaskHandoffs", async importOriginal => ({
  ...await importOriginal<typeof import("@/components/coordinator/CoordinatorChatTaskHandoffs")>(),
  useCoordinatorChatTaskHandoffs: () => ({ handoffs: state.coordinator ? state.handoffs : [], isSuccess: state.handoffsSuccess,
    isFetching: state.handoffsFetching, hasNextPage: state.handoffsHasNextPage, enabled: state.coordinator }),
}));
vi.mock("@/components/coordinator/CoordinatorChatDecisionReceipts", async importOriginal => ({
  ...await importOriginal<typeof import("@/components/coordinator/CoordinatorChatDecisionReceipts")>(),
  useCoordinatorChatDecisionReceipts: () => ({ receipts: [], enabled: false }),
}));
vi.mock("@/components/coordinator/CoordinatorChatPendingQuestions", () => ({
  useCoordinatorChatPendingQuestions: () => ({ questions: [], enabled: false }),
  CoordinatorChatQuestionStatus: () => null,
}));
vi.mock("@/api/issues", async importOriginal => ({
  ...await importOriginal<typeof import("@/api/issues")>(),
  issuesApi: { summaries: vi.fn(async () => []) },
}));
vi.mock("@/lib/router", () => ({
  useLocation: () => ({ pathname: "/issues/chat", hash: "", search: "", key: "test", state: null }),
  Link: ({ to, children, ...props }: { to: string; children: React.ReactNode }) => <a href={to} {...props}>{children}</a>,
}));
vi.mock("@/components/MarkdownEditor", () => ({
  MarkdownEditor: forwardRef(function MockMarkdownEditor({ value }: { value: string }, ref: ForwardedRef<unknown>) {
    useImperativeHandle(ref, () => ({ insertMarkdown: () => {}, focus: () => {} }));
    return <div>{value}</div>;
  }),
}));

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
let host: HTMLDivElement;
let root: Root;
let client: QueryClient;
const at = (second: number) => `2026-10-26T12:00:${String(second).padStart(2, "0")}Z`;
const sourceRun: IssueChatLinkedRun = {
  runId: "source-run", status: "succeeded", runtimeMode: "native", adapterType: "paperclip_runner",
  agentId: "agent", agentName: "Assistant", createdAt: at(0), startedAt: at(0), finishedAt: at(10),
};
const comment = (id: string, body: string, second: number, runId?: string) => ({
  id, body, companyId: "company", issueId: "chat", authorType: runId ? "agent" as const : "user" as const,
  authorAgentId: runId ? "agent" : null, authorUserId: runId ? null : "viewer", runId,
  createdByRunId: runId ?? null, presentation: null, metadata: null,
  // This fixture's completion is a native response, not a tool-posted comment.
  ...(id === "final" && runId ? { clientRequestId: `native-final:${runId}:answer` } : {}),
  createdAt: new Date(at(second)), updatedAt: new Date(at(second)),
});
const handoff = (id = "task", sourceRunId: string | null = "source-run", second = 3): ConversationTaskHandoff => ({
  id: `chat_handoff:${id}`, issueId: id, identifier: `PAPER-${id}`, title: `Created ${id}`, status: "todo",
  createdAt: at(second), sourceRunId, suggestionInteractionId: null,
});
const createdTask = (overrides: Partial<Issue> = {}): Issue => ({
  id: "child", companyId: "company", parentId: "chat", identifier: "PAPER-102", title: "Verify the repair",
  status: "todo", createdByAgentId: "agent", createdAt: new Date(at(5)), ...overrides,
} as Issue);
const suggestion = (status: "pending" | "accepted"): IssueThreadInteraction => ({
  ...pendingSuggestedTasksInteraction, id: "suggestion", companyId: "company", issueId: "chat", sourceRunId: "source-run",
  status, createdAt: new Date(at(3)), updatedAt: new Date(at(3)),
  result: status === "accepted" ? { version: 1, createdTasks: [{ clientKey: "post", issueId: "suggested-task", identifier: "PAPER-101", title: "Suggested task" }] } : null,
});
beforeEach(() => {
  state.coordinator = true;
  state.handoffs = [];
  state.deleted = [];
  state.handoffsFetching = false;
  state.handoffsSuccess = true;
  state.handoffsHasNextPage = false;
  activityList.mockClear();
  activityList.mockImplementation(async (_companyId: string, filters: { entityId: string }) => state.deleted.includes(filters.entityId)
    ? [{ action: "issue.deleted", entityType: "issue", entityId: filters.entityId }] : []);
  state.plan = null;
  state.transcripts.clear();
  state.transcripts.set("source-run", [
    { kind: "assistant", channel: "progress", text: "Preparing the task.", ts: at(2) },
    { kind: "thinking", text: "Check the requested scope.", ts: at(4) },
    { kind: "assistant", channel: "final", text: "Your task is ready.", ts: at(9) },
  ]);
  localStorage.clear();
  host = document.createElement("div"); document.body.append(host); root = createRoot(host);
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  window.matchMedia = vi.fn().mockReturnValue({ matches: false, addEventListener: vi.fn(), removeEventListener: vi.fn() });
});
afterEach(async () => { await act(() => root.unmount()); host.remove(); client.clear(); vi.restoreAllMocks(); });
async function paint(overrides: Partial<React.ComponentProps<typeof TaskChatThread>> = {}) {
  await act(() => root.render(<QueryClientProvider client={client}><ThemeProvider>
    <CoordinatorPresentation value={state.coordinator}>
      <TaskChatThread issueId="chat" conversationMode currentUserId="viewer" comments={[
        comment("final", "Your task is ready.", 9, "source-run"), comment("next", "A later question.", 20),
      ]} linkedRuns={[sourceRun]} onAdd={async () => {}} {...overrides} />
    </CoordinatorPresentation>
  </ThemeProvider></QueryClientProvider>));
}
const anchor = (id: string) => id === "final"
  ? host.querySelector('[data-testid="task-chat-final-response"]') ?? host.querySelector('[data-thread-anchor="final"]')!
  : host.querySelector(`[data-thread-anchor="${id}"]`)!;
const before = (earlier: Element, later: Element) => expect(earlier.compareDocumentPosition(later) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

describe("Coordinator task creation ordering", () => {
  it.each(["running", "succeeded"] as const)("places a task inside a generic script by its creation time while %s", async status => {
    state.handoffs = [handoff()];
    state.transcripts.set("source-run", [
      { kind: "tool_call", ts: at(1), toolUseId: "script", name: "run_script", input: {} },
      { kind: "tool_result", ts: at(4), toolUseId: "script", content: "Script complete", isError: false },
      { kind: "tool_call", ts: at(6), toolUseId: "later", name: "read", input: {} },
      { kind: "tool_result", ts: at(7), toolUseId: "later", content: "Read complete", isError: false },
      { kind: "assistant", channel: "final", text: "Your task is ready.", ts: at(9) },
    ]);
    const live: LiveRunForIssue = { id: "source-run", agentId: "agent", agentName: "Assistant",
      adapterType: "paperclip_runner", runModel: null, runtimeMode: "native", status: "running",
      invocationSource: "on_demand", triggerDetail: null, createdAt: at(0), startedAt: at(0), finishedAt: null };
    await paint({ ...(status === "running" ? { comments: [], liveRuns: [live],
      linkedRuns: [{ ...sourceRun, status, finishedAt: null }] } : {}) });
    expect([...host.querySelectorAll('[data-testid="task-chat-turn-timeline-row"]')]
      .map(row => row.querySelector(".coordinator-created-task") ? "card" : "tool")).toEqual(["tool", "card", "tool"]);
    expect(host.querySelectorAll('[data-thread-anchor="chat_handoff:task"]')).toHaveLength(1);
  });

  it("keeps two cards between three tool groups while live, settling, and settled", async () => {
    state.handoffs = [handoff("first"), handoff("second")];
    state.transcripts.set("source-run", [
      { kind: "tool_call", ts: at(1), toolUseId: "create-first", name: "mcp__paperclip__create_task", input: { title: "Created first" } },
      { kind: "tool_result", ts: at(2), toolUseId: "create-first", content: JSON.stringify({ id: "first" }), isError: false },
      { kind: "tool_call", ts: at(3), toolUseId: "create-second", name: "create_task", input: { title: "Created second" } },
      { kind: "tool_result", ts: at(4), toolUseId: "create-second", content: JSON.stringify({ id: "second" }), isError: false },
      { kind: "tool_call", ts: at(6), toolUseId: "last", name: "read", input: {} },
      { kind: "tool_result", ts: at(7), toolUseId: "last", content: "Read complete", isError: false },
      { kind: "assistant", channel: "final", text: "Your task is ready.", ts: at(9) },
    ]);
    const check = () => {
      const rows = [...host.querySelectorAll('[data-testid="task-chat-turn-timeline-row"]')];
      expect(rows.map(row => row.querySelector(".coordinator-created-task") ? "card" : "tool"))
        .toEqual(["tool", "card", "tool", "card", "tool"]);
      for (const id of ["first", "second"]) {
        expect(host.querySelectorAll(`[data-thread-anchor="chat_handoff:${id}"]`)).toHaveLength(1);
        expect(anchor(`chat_handoff:${id}`).closest('[data-testid="task-chat-runner-turn"]')).not.toBeNull();
      }
    };
    const live: LiveRunForIssue = { id: "source-run", agentId: "agent", agentName: "Assistant",
      adapterType: "paperclip_runner", runModel: null, runtimeMode: "native", status: "running",
      invocationSource: "on_demand", triggerDetail: null, createdAt: at(0), startedAt: at(0), finishedAt: null };
    await paint({ companyId: "company", comments: [], linkedRuns: [{ ...sourceRun, status: "running", finishedAt: null }], liveRuns: [live] });
    check();
    await paint({ companyId: "company", comments: [], linkedRuns: [{ ...sourceRun, status: "running", finishedAt: null }] });
    check();
    await paint({ companyId: "company" });
    check();
    expect(activityList).not.toHaveBeenCalled(); // Readable tasks need no deletion read.
    // The chat's newest 60 rows no longer contain either delete. Only each
    // target task's durable receipt can reconstruct deletion on a cold mount.
    state.deleted = ["first", "second"];
    state.handoffs = [];
    const recent = Array.from({ length: 60 }, (_, index) => ({ id: `newer-${index}`, action: "issue.updated", entityType: "issue", entityId: "chat" }) as ActivityEvent);
    await paint({ companyId: "company", creationActivity: recent });
    expect([...host.querySelectorAll(".coordinator-created-task")].every(card => card.textContent?.includes("Deleted"))).toBe(true);
    await act(() => root.render(null));
    client.clear();
    activityList.mockClear();
    state.handoffsFetching = true;
    await paint({ companyId: "company", creationActivity: recent });
    expect(activityList).not.toHaveBeenCalled(); // An unsettled read cannot establish absence.
    state.handoffsFetching = false;
    state.handoffsHasNextPage = true;
    await paint({ companyId: "company", creationActivity: recent });
    expect(activityList).not.toHaveBeenCalled(); // A later page could still contain the task.
    state.handoffsHasNextPage = false;
    state.handoffsSuccess = false;
    await paint({ companyId: "company", creationActivity: recent });
    expect(activityList).not.toHaveBeenCalled(); // A failed read cannot establish absence.
    state.handoffsSuccess = true;
    await paint({ companyId: "company", creationActivity: recent, createdTasks: [createdTask({ id: "first" })] });
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 30)); });
    expect(activityList).toHaveBeenCalledTimes(1);
    expect(activityList.mock.calls[0][1].entityId).toBe("second");
    await paint({ companyId: "company", creationActivity: recent });
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 30)); });
    expect(activityList).toHaveBeenCalledTimes(2); // Exactly once per gone task.
    await act(async () => { await client.invalidateQueries({ queryKey: ["activity", "company"] }); });
    await act(() => root.render(null));
    await paint({ companyId: "company", creationActivity: recent });
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 30)); });
    expect(activityList).toHaveBeenCalledTimes(2); // Neither activity invalidation nor remount refetches.
    expect(host.querySelectorAll(".coordinator-created-task")).toHaveLength(2);
    expect([...host.querySelectorAll(".coordinator-created-task")].every(card => card.textContent?.includes("Deleted"))).toBe(true);
    for (const entityId of state.deleted) expect(activityList).toHaveBeenCalledWith("company", { entityType: "issue", entityId, limit: 500 }, expect.objectContaining({ signal: expect.any(AbortSignal), cache: "no-store" }));
    // A denied read cannot be mistaken for a deletion receipt.
    await act(() => root.render(null));
    client.clear();
    activityList.mockClear();
    activityList.mockRejectedValue(new Error("Forbidden"));
    await paint({ companyId: "company", creationActivity: recent });
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 30)); });
    expect([...host.querySelectorAll(".coordinator-created-task")].every(card => card.textContent?.includes("Deleted"))).toBe(false);
    expect(activityList).toHaveBeenCalledTimes(2);
    state.handoffsFetching = true;
    await paint({ companyId: "company", creationActivity: recent });
    state.handoffsFetching = false;
    await paint({ companyId: "company", creationActivity: recent });
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 30)); });
    expect(activityList).toHaveBeenCalledTimes(2); // An activity refresh must not retry denied receipts either.
  });

  it("shows agent-created subtasks in ordinary task feeds at creation time and refreshes their status", async () => {
    state.coordinator = false;
    await paint({ conversationMode: false, companyId: "company", createdTasks: [createdTask(), createdTask()] });
    const card = host.querySelector<HTMLAnchorElement>('[data-testid="task-chat-created-task"]')!;
    expect(card.textContent).toContain("Subtask created");
    expect(card.textContent).toContain("Verify the repair");
    expect(card.textContent).toContain("Todo");
    expect(card.getAttribute("href")).toBe("/issues/PAPER-102");
    before(anchor("final"), card);
    before(card, anchor("next"));
    expect(host.querySelectorAll('[data-testid="task-chat-created-task"]')).toHaveLength(1);
    await paint({ conversationMode: false, companyId: "company", createdTasks: [createdTask({ status: "done" })] });
    expect(host.querySelector('[data-testid="task-chat-created-task"]')).toBe(card);
    expect(card.textContent).toContain("Done");
  });

  it("keeps an ordinary saved reply after the subtask created before it", async () => {
    state.coordinator = false;
    const reply = { ...comment("final", "The saved task update.", 9, "source-run"), clientRequestId: null };
    state.transcripts.clear();
    state.transcripts.set("source-run", []);
    await paint({ conversationMode: false, companyId: "company", comments: [reply], createdTasks: [createdTask()] });
    const card = host.querySelector('[data-testid="task-chat-created-task"]')!;
    before(card, anchor("final"));
    expect(host.textContent!.split(reply.body)).toHaveLength(2);
  });

  it("filters human and foreign-company tasks and links standalone follow-ups by ID", async () => {
    state.coordinator = false;
    await paint({ conversationMode: false, companyId: "company", createdTasks: [
      createdTask({ id: "human", createdByAgentId: null }),
      createdTask({ id: "foreign", companyId: "other" }),
      createdTask({ id: "chat" }),
      createdTask({ parentId: null, identifier: null }),
    ] });
    const cards = host.querySelectorAll<HTMLAnchorElement>('[data-testid="task-chat-created-task"]');
    expect(cards).toHaveLength(1);
    expect(cards[0].textContent).toContain("Task created");
    expect(cards[0].getAttribute("href")).toBe("/issues/child");
  });

  it("does not duplicate tasks already shown by chat handoffs or accepted suggestions", async () => {
    state.handoffs = [handoff("direct")];
    await paint({ companyId: "company", interactions: [suggestion("accepted")], createdTasks: [
      createdTask({ id: "direct" }), createdTask({ id: "suggested-task" }), createdTask(),
    ] });
    expect(host.querySelectorAll('[data-testid="task-chat-created-task"]')).toHaveLength(1);
    expect(anchor("chat_handoff:direct")).toBeTruthy();
    expect(anchor("interaction:suggestion").querySelector(".coordinator-created-task")).toBeTruthy();
  });

  it("keeps the saved plan before its resulting document even when both belong to one native run", async () => {
    state.plan = { id: "plan", issueId: "chat", companyId: "company", key: "plan", title: "Plan", body: "Draft the concepts.",
      format: "markdown", latestRevisionId: "plan-rev", latestRevisionNumber: 1,
      createdAt: new Date(at(2)), updatedAt: new Date(at(2)), updatedByAgentId: "agent" } as IssueDocument;
    const result = { ...state.plan, id: "concepts", key: "concepts", title: "Concept document", body: "The concepts.",
      createdAt: new Date(at(5)), updatedAt: new Date(at(5)) };
    await paint({ documents: [state.plan, result], conversationMode: false });
    const plan = host.querySelector('[data-testid="task-chat-plan-preview"]')!;
    const output = host.querySelector('a[href="#document-concepts"]')!;
    expect(plan).toBeTruthy();
    expect(output).toBeTruthy();
    before(plan, output);
    expect(host.querySelectorAll('[data-testid="task-chat-plan-preview"]')).toHaveLength(1);
  });
  it("falls back inside the source turn and preserves an older card without provenance", async () => {
    state.handoffs = [handoff(), handoff("unknown", null, 5)];
    await paint();
    expect(anchor("source-run:turn:0").contains(anchor("chat_handoff:task"))).toBe(true);
    before(anchor("chat_handoff:task"), anchor("final"));
    before(anchor("chat_handoff:task"), anchor("next"));
    before(anchor("final"), anchor("chat_handoff:unknown"));
    before(anchor("chat_handoff:unknown"), anchor("next"));
    expect(host.querySelectorAll('[data-thread-anchor="chat_handoff:task"]')).toHaveLength(1);
  });

  it("keeps a fallback in the last segment of a steered turn", async () => {
    state.transcripts.set("source-run", [
      { kind: "system", text: "", ts: at(0), steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", channel: "progress", text: "Earlier work.", ts: at(2) },
      { kind: "system", text: "", ts: at(5), steeringEvent: { kind: "ack", turnId: "turn", commentId: "steer" } },
      { kind: "system", text: "", ts: at(5), steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", channel: "progress", text: "Later work.", ts: at(6) },
      { kind: "assistant", channel: "final", text: "Your task is ready.", ts: at(9) },
    ]);
    // No visible tool or earlier timestamp: the final segment owns fallback.
    state.handoffs = [handoff("task", "source-run", 1)];
    await paint({ comments: [
      { ...comment("steer", "Keep the task small.", 5), steeredIntoRunId: "source-run", conversationAnchorAt: at(5) },
      comment("next", "A later question.", 20),
    ] });
    expect(anchor("source-run:turn:question:steer").contains(anchor("chat_handoff:task"))).toBe(true);
    before(anchor("chat_handoff:task"), anchor("next"));
    expect(anchor("source-run:turn:question:steer").textContent).toContain("Your task is ready.");
  });

  it("keeps a suggestion in the same end-of-turn slot when acceptance creates its task", async () => {
    await paint({ interactions: [suggestion("pending")] });
    const card = anchor("interaction:suggestion");
    before(anchor("final"), card);
    before(card, anchor("next"));
    state.handoffs = [{ ...handoff("suggested-task"), suggestionInteractionId: "suggestion" }];
    await paint({ interactions: [suggestion("accepted")] });
    expect(anchor("interaction:suggestion")).toBe(card);
    expect(card.querySelector(".coordinator-created-task")).not.toBeNull();
    expect(host.querySelector('[data-thread-anchor="chat_handoff:suggested-task"]')).toBeNull();
    before(anchor("final"), card);
    before(card, anchor("next"));
  });

  it("stays inside its turn through live, settling, and settled fallback", async () => {
    state.handoffs = [handoff()];
    const live: LiveRunForIssue = { id: "source-run", agentId: "agent", agentName: "Assistant", adapterType: "paperclip_runner",
      runModel: null, runtimeMode: "native", status: "running", invocationSource: "on_demand", triggerDetail: null,
      createdAt: at(0), startedAt: at(0), finishedAt: null };
    await paint({ comments: [], linkedRuns: [{ ...sourceRun, status: "running", finishedAt: null }], liveRuns: [live] });
    expect(anchor("chat_handoff:task").closest('[data-testid="task-chat-runner-turn"]')).not.toBeNull();
    await paint({ comments: [], linkedRuns: [{ ...sourceRun, status: "running", finishedAt: null }] });
    expect(host.querySelectorAll('[data-thread-anchor="chat_handoff:task"]')).toHaveLength(1);
    expect(anchor("chat_handoff:task").closest('[data-testid="task-chat-runner-turn"]')).not.toBeNull();
    await paint();
    before(anchor("chat_handoff:task"), anchor("final"));
    before(anchor("chat_handoff:task"), anchor("next"));
    expect(host.querySelectorAll('[data-thread-anchor="chat_handoff:task"]')).toHaveLength(1);
  });

  it.each(["done", "cancelled"] as const)("retains %s handoffs and their accepted suggestion in the live tail and settled history", async status => {
    state.handoffs = [{ ...handoff(), status }, { ...handoff("suggested-task"), status, suggestionInteractionId: "suggestion" }];
    const live: LiveRunForIssue = { id: "source-run", agentId: "agent", agentName: "Assistant", adapterType: "paperclip_runner",
      runtimeMode: "native", status: "running", invocationSource: "on_demand", triggerDetail: null,
      createdAt: at(0), startedAt: at(0), finishedAt: null, runModel: null };
    await paint({ comments: [], interactions: [suggestion("accepted")],
      linkedRuns: [{ ...sourceRun, status: "running", finishedAt: null }], liveRuns: [live] });
    expect(host.querySelectorAll('[data-thread-anchor="chat_handoff:task"]')).toHaveLength(1);
    expect(host.querySelectorAll('[data-thread-anchor="interaction:suggestion"]')).toHaveLength(1);
    await paint({ interactions: [suggestion("accepted")] });
    expect(host.querySelectorAll('[data-thread-anchor="chat_handoff:task"]')).toHaveLength(1);
    expect(host.querySelectorAll('[data-thread-anchor="interaction:suggestion"]')).toHaveLength(1);
    expect(host.querySelector('[data-thread-anchor="chat_handoff:suggested-task"]')).toBeNull();
  });

  it("retains an accepted suggestion without handoff records", async () => {
    const live: LiveRunForIssue = { id: "source-run", agentId: "agent", agentName: "Assistant", adapterType: "paperclip_runner",
      runtimeMode: "native", status: "running", invocationSource: "on_demand", triggerDetail: null,
      createdAt: at(0), startedAt: at(0), finishedAt: null, runModel: null };
    await paint({ comments: [], interactions: [suggestion("accepted")],
      linkedRuns: [{ ...sourceRun, status: "running", finishedAt: null }], liveRuns: [live] });
    expect(host.querySelectorAll('[data-thread-anchor="interaction:suggestion"]')).toHaveLength(1);
  });

  it("retains accepted suggestions in an ordinary Coordinator task's live tail", async () => {
    const live: LiveRunForIssue = { id: "source-run", agentId: "agent", agentName: "Assistant", adapterType: "paperclip_runner",
      runtimeMode: "native", status: "running", invocationSource: "on_demand", triggerDetail: null,
      createdAt: at(0), startedAt: at(0), finishedAt: null, runModel: null };
    await paint({ conversationMode: false, comments: [], linkedRuns: [{ ...sourceRun, status: "running", finishedAt: null }],
      liveRuns: [live], interactions: [suggestion("accepted")] });
    expect(anchor("interaction:suggestion")).not.toBeNull();
    before(host.querySelector('[data-testid="task-chat-live-transcript"]')!, anchor("interaction:suggestion"));
  });

  it("keeps pending suggestions and consent forms actionable while a reply runs", async () => {
    const live: LiveRunForIssue = { id: "source-run", agentId: "agent", agentName: "Assistant", adapterType: "paperclip_runner",
      runtimeMode: "native", status: "running", invocationSource: "on_demand", triggerDetail: null,
      createdAt: at(0), startedAt: at(0), finishedAt: null, runModel: null };
    await paint({ comments: [], linkedRuns: [{ ...sourceRun, status: "running", finishedAt: null }], liveRuns: [live],
      interactions: [suggestion("pending"), { ...pendingRequestConfirmationInteraction, id: "consent", sourceRunId: "source-run", issueId: "chat" },
        { ...pendingAskUserQuestionsInteraction, id: "questions", sourceRunId: "source-run", issueId: "chat" }] });
    expect(anchor("interaction:suggestion")).not.toBeNull();
    expect(host.textContent).toContain(pendingRequestConfirmationInteraction.title);
    expect(anchor("interaction:questions")).not.toBeNull();
    before(host.querySelector('[data-testid="task-chat-live-transcript"]')!, anchor("interaction:suggestion"));
  });

  it("keeps classic suggestion chronology when Coordinator is disabled", async () => {
    state.coordinator = false;
    await paint({ interactions: [suggestion("accepted")] });
    before(anchor("final"), anchor("interaction:suggestion"));
  });

  it("shows an embedded handoff once when Coordinator presentation is disabled", async () => {
    state.coordinator = true;
    state.handoffs = [handoff()];
    await act(() => root.render(<QueryClientProvider client={client}><ThemeProvider>
      <CoordinatorPresentation value={false}>
        <TaskChatThread issueId="chat" conversationMode currentUserId="viewer" comments={[
          comment("final", "Your task is ready.", 9, "source-run"), comment("next", "A later question.", 20),
        ]} linkedRuns={[sourceRun]} onAdd={async () => {}} />
      </CoordinatorPresentation>
    </ThemeProvider></QueryClientProvider>));
    expect(host.querySelectorAll('[data-thread-anchor="chat_handoff:task"]')).toHaveLength(1);
    expect(anchor("source-run:turn:0").contains(anchor("chat_handoff:task"))).toBe(true);
  });

  it("keeps a task created before a steer in the first segment while live, settling, and settled", async () => {
    state.handoffs = [handoff()];
    state.transcripts.set("source-run", [
      { kind: "system", text: "", ts: at(0), steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "tool_call", ts: at(1), toolUseId: "create", name: "create_task", input: {} },
      { kind: "tool_result", ts: at(2), toolUseId: "create", content: JSON.stringify({ id: "task" }), isError: false },
      { kind: "system", text: "", ts: at(5), steeringEvent: { kind: "ack", turnId: "turn", commentId: "steer" } },
      { kind: "system", text: "", ts: at(5), steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "tool_call", ts: at(6), toolUseId: "later", name: "read", input: {} },
      { kind: "tool_result", ts: at(7), toolUseId: "later", content: "Read complete", isError: false },
      { kind: "assistant", channel: "final", text: "Your task is ready.", ts: at(9) },
    ]);
    const steer = { ...comment("steer", "Keep the task small.", 5),
      steeredIntoRunId: "source-run", conversationAnchorAt: at(5) };
    const check = () => {
      expect(host.querySelectorAll('[data-thread-anchor="chat_handoff:task"]')).toHaveLength(1);
      const firstSegment = anchor("source-run:turn:0");
      const laterSegment = anchor("source-run:turn:question:steer");
      expect(firstSegment.contains(anchor("chat_handoff:task"))).toBe(true);
      expect(laterSegment.contains(anchor("chat_handoff:task"))).toBe(false);
      before(anchor("chat_handoff:task"), anchor("steer"));
      before(anchor("steer"), laterSegment);
      const rows = [...firstSegment.querySelectorAll('[data-testid="task-chat-turn-timeline-row"]')];
      expect(rows.map(row => row.querySelector(".coordinator-created-task") ? "card" : "tool"))
        .toEqual(["tool", "card"]);
    };
    const live: LiveRunForIssue = { id: "source-run", agentId: "agent", agentName: "Assistant",
      adapterType: "paperclip_runner", runModel: null, runtimeMode: "native", status: "running",
      invocationSource: "on_demand", triggerDetail: null, createdAt: at(0), startedAt: at(0), finishedAt: null };
    await paint({ comments: [steer], linkedRuns: [{ ...sourceRun, status: "running", finishedAt: null }], liveRuns: [live] });
    check();
    await paint({ comments: [steer], linkedRuns: [{ ...sourceRun, status: "running", finishedAt: null }] });
    check();
    await paint({ comments: [steer, comment("final", "Your task is ready.", 9, "source-run"),
      comment("next", "A later question.", 20)] });
    check();
  });
});
