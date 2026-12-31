// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ThemeProvider } from "@/context/ThemeContext";
import { TooltipProvider } from "@/components/ui/tooltip";
import { TaskChatThread, type TaskChatThreadProps } from "./TaskChatThread";

vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({ useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true }) }));
vi.mock("@/context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false }) }));
vi.mock("@/hooks/useIssuePlanDocument", () => ({ useIssuePlanDocument: () => ({ data: null, isError: false }) }));
vi.mock("@/hooks/useStreamlinedUiEnabled", () => ({ useStreamlinedUiEnabled: () => ({ enabled: true, loaded: true }) }));
vi.mock("@/lib/router", () => ({ useLocation: () => ({ pathname: "/chats/worker", hash: "", search: "", key: "test", state: null }),
  Link: ({ children }: React.PropsWithChildren) => <a>{children}</a> }));
const answer = { kind: "assistant", ts: "2026-01-01T10:00:02Z", channel: "final", text: "The cover is ready.", itemId: "a1" };
const story = vi.hoisted(() => ({ first: [] as unknown[], next: [] as unknown[] }));
vi.mock("./transcript/useNativeRunTranscripts", () => ({ useNativeRunTranscripts: () => ({
  transcriptByRun: new Map([["first", story.first], ["next", story.next]]),
  activityLabelByRun: new Map(), errorsByRun: new Map(), catchingUpRunIds: new Set(), isInitialHydrating: false,
  hydratedRunIds: new Set(["first", "next"]), terminalHydratedRunIds: new Set(), retry() {},
}) }));

const at = "2026-01-01T10:00:01Z";
const first = { id: "first", runId: "first", runtimeMode: "native" as const, status: "running", agentId: "worker", agentName: "Robin",
  invocationSource: "issue", triggerDetail: null, adapterType: "paperclip_runner", startedAt: at, createdAt: at, finishedAt: null };
const message = { id: "ink", companyId: "shop", issueId: "chat", authorType: "user" as const, authorUserId: "viewer", authorAgentId: null,
  body: "Use two colours.", presentation: null, metadata: null, createdAt: new Date(at), updatedAt: new Date(at) };

beforeEach(() => {
  story.first = [answer];
  story.next = [{ kind: "assistant", ts: "2026-01-01T10:00:05Z", channel: "progress", text: "Checking the insert." }];
});
afterEach(() => { vi.useRealTimers(); });
const ending = () => document.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent;
const stop = () => document.querySelector('button[aria-label^="Stop"]');

async function withChat(check: (paint: (props: Partial<TaskChatThreadProps>) => Promise<HTMLElement | null>) => Promise<void>) {
  const host = document.createElement("div");
  document.body.append(host);
  const root = createRoot(host);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  try {
    await check(async props => {
      await act(async () => root.render(<QueryClientProvider client={client}><ThemeProvider><TooltipProvider>
        <TaskChatThread issueId="chat" issueStatus="in_progress" currentUserId="viewer" conversationMode compactHistory
          issueAssigneeAgentId="worker" comments={[message]} onAdd={async () => {}} {...props} />
      </TooltipProvider></ThemeProvider></QueryClientProvider>));
      await act(async () => { await vi.dynamicImportSettled(); });
      const lines = host.querySelectorAll<HTMLElement>('[data-testid="task-chat-status-line"]');
      expect(lines.length).toBeLessThanOrEqual(1);
      return lines.item(0);
    });
  } finally { await act(async () => root.unmount()); client.clear(); host.remove(); }
}

it("ends with the answer while it is only being saved", () => withChat(async paint => {
  expect(await paint({ activeRun: first, linkedRuns: [first], onCancelRun: async () => {} })).toBeNull();
  expect(stop()).toBeNull();
}));

it.each([
  ["words", { kind: "assistant", ts: "2026-01-01T10:00:03Z", channel: "progress", text: "Checking the insert.", itemId: "a2" }, "Working"],
  ["a command", { kind: "tool_call", ts: "2026-01-01T10:00:03Z", name: "bash", toolUseId: "t1", input: { command: "make proof" } }, "Running a command"],
] as const)("comes back with Stop when %s follow the answer, and goes with the next one", (_what, step, words) => withChat(async paint => {
  await paint({ activeRun: first, linkedRuns: [first], onCancelRun: async () => {} });
  story.first = [answer, step];
  const line = await paint({ activeRun: { ...first }, linkedRuns: [first], onCancelRun: async () => {} });
  expect(line?.textContent).toContain(words);
  expect(line?.dataset.clockKey).toMatch(/^first:/);
  expect(stop()).not.toBeNull();
  // Never "Worked for" above a line that says that the agent works.
  expect(ending() ?? "").not.toContain("Worked for");
  story.first = [answer, step, { ...answer, ts: "2026-01-01T10:00:04Z", text: "The insert is ready.", itemId: "a3" }];
  expect(await paint({ activeRun: { ...first }, linkedRuns: [first], onCancelRun: async () => {} })).toBeNull();
}));

it("does not take the agent's own report for new work", () => withChat(async paint => {
  story.first = [answer, { kind: "tool_call", ts: "2026-01-01T10:00:03Z", name: "paperclip_finish", toolUseId: "t1", input: {} }];
  expect(await paint({ activeRun: first, linkedRuns: [first] })).toBeNull();
}));

it("never passes a terminal run read", () => withChat(async paint => {
  story.first = [answer, { kind: "assistant", ts: "2026-01-01T10:00:03Z", channel: "progress", text: "Checking the insert.", itemId: "a2" }];
  expect(await paint({ activeRun: first, linkedRuns: [{ ...first, status: "succeeded", finishedAt: "2026-01-01T10:00:03Z" }] })).toBeNull();
}));

it("counts the wait after Interrupt from the press, once it has lasted five seconds, and calls the reply stopped", () => withChat(async paint => {
  vi.useFakeTimers({ toFake: ["Date"], now: new Date("2026-01-01T10:00:06Z") });
  story.first = [{ kind: "assistant", ts: "2026-01-01T10:00:02Z", channel: "progress", text: "Drawing the cover.", itemId: "a1" }];
  const cancelled = { ...first, status: "cancelled", finishedAt: "2026-01-01T10:00:04Z", errorCode: "operator_interrupted",
    resultJson: { executionCancellation: { state: "requested", requestedAt: "2026-01-01T10:00:03Z" } } };
  const queue = { issueId: "chat", state: "deferred" as const, revision: "revision", queueId: "queue", targetRunId: null, protocol: "paperclip_runner_v1" as const,
    steeringDisposition: "temporarily_unavailable" as const, entries: [], executionWait: { reason: "interrupt_handoff", message: "Sending your messages." } };
  const props = { linkedRuns: [cancelled], waitingInLogCommentIds: new Set([message.id]), queuedCommentQueue: queue };
  expect((await paint(props))?.textContent).toBe("Waiting for the next reply");
  vi.setSystemTime(new Date("2026-01-01T10:00:10Z"));
  expect((await paint({ ...props, linkedRuns: [{ ...cancelled }] }))?.textContent).toBe("Waiting for the next reply7s");
  expect(document.body.textContent).toContain("Stopped after");
  expect(document.body.textContent).not.toContain("Run cancelled");
}));

it("bridges a late queue read only for the saved Interrupt that names the last run", () => withChat(async paint => {
  const intent = { mode: "interrupt" as const, runId: first.id, revision: "one", state: "pending" as const,
    submission: { status: "handled" as const } };
  const input = { ...message, chatDeliveryIntent: intent };
  const linkedRuns = [first];
  expect((await paint({ linkedRuns, comments: [input] }))?.dataset.state).toBe("waiting");
  expect(await paint({ linkedRuns, comments: [{ ...input, consumedByRunId: "next" }] })).toBeNull();
  expect(await paint({ linkedRuns, comments: [{ ...message, chatDeliveryIntent: { ...intent, runId: "older" } }] })).toBeNull();
  expect(await paint({ linkedRuns, comments: [{ ...message, chatDeliveryIntent: { ...intent, state: "withdrawn" } }] })).toBeNull();
}));

it("waits between replies only for a live Interrupt receipt, not a plain Stop or an ordinary hold", () => withChat(async paint => {
  const cancelled = { ...first, status: "cancelled", finishedAt: "2026-01-01T10:00:03Z" };
  const queue = { issueId: "chat", state: "deferred" as const, revision: "revision", queueId: "queue", targetRunId: null,
    protocol: "paperclip_runner_v1" as const, steeringDisposition: "temporarily_unavailable" as const,
    // The saved message already stands in the log. No tray entry remains.
    entries: [],
    executionWait: { reason: "interrupt_handoff", message: "Sending your messages." } };
  const stopped = { linkedRuns: [cancelled], waitingInLogCommentIds: new Set([message.id]) };
  expect(await paint(stopped)).toBeNull();
  const line = await paint({ ...stopped, queuedCommentQueue: queue });
  expect(line?.textContent).toContain("Waiting for the next reply");
  expect(line?.dataset.state).toBe("waiting");
  const next = { ...first, id: "next", runId: "next", createdAt: "2026-01-01T10:00:04Z", startedAt: "2026-01-01T10:00:04Z" };
  const successor = await paint({ activeRun: next, linkedRuns: [next, cancelled], queuedCommentQueue: queue });
  expect(successor?.dataset.clockKey).toMatch(/^next:/);
  const hold = { ...queue, entries: [{ comment: message, position: 0, canDiscard: false, canEdit: false }],
    executionWait: { reason: "decision_pending", message: "Waiting for approval." } };
  expect(await paint({ ...stopped, queuedCommentQueue: hold })).toBeNull();
  expect(await paint(stopped)).toBeNull();
}));
