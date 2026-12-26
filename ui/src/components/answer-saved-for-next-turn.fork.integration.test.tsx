// @vitest-environment jsdom
// Fork: a person answers a card in a chat. While a reply of this chat is under way, the page says that the agent goes on with the answer once that
// reply is finished. When no reply is under way, and the agent is busy with something else, "this reply" doesn't exist: the page says that the
// answer is saved for the agent's next turn. The page's own thread draws the states that the server answers with.
import { act } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ThemeProvider } from "@/context/ThemeContext";
import { TooltipProvider } from "@/components/ui/tooltip";
import { normalizeIssueQueuedCommentQueue } from "@/lib/issue-queued-comment-queue";
import { loadTaskChatQueuedMessages, TaskChatThread, type TaskChatThreadProps } from "./TaskChatThread";

vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({ useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true }) }));
vi.mock("@/context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false }) }));
vi.mock("@/hooks/useIssuePlanDocument", () => ({ useIssuePlanDocument: () => ({ data: null, isError: false }) }));
vi.mock("@/hooks/useStreamlinedUiEnabled", () => ({ useStreamlinedUiEnabled: () => ({ enabled: true, loaded: true }) }));
vi.mock("@/lib/router", () => ({ useLocation: () => ({ pathname: "/chats/worker", hash: "", search: "", key: "test", state: null }),
  Link: ({ children }: React.PropsWithChildren) => <a>{children}</a> }));
const story = vi.hoisted(() => ({ first: [] as unknown[] }));
vi.mock("./transcript/useNativeRunTranscripts", () => ({ useNativeRunTranscripts: () => ({ transcriptByRun: new Map([["first", story.first]]), activityLabelByRun: new Map(),
  errorsByRun: new Map(), catchingUpRunIds: new Set(), isInitialHydrating: false, hydratedRunIds: new Set(["first", "next"]), terminalHydratedRunIds: new Set(["first"]), retry() {} }) }));

const at = (second: number) => new Date(Date.UTC(2026, 11, 24, 12, 0, second));
const person = { companyId: "company", issueId: "chat", authorType: "user" as const, authorUserId: "viewer", authorAgentId: null, presentation: null, metadata: null };
const opening = { ...person, id: "opening", body: "Where do beans go?", createdAt: at(0), updatedAt: at(0) };
const answer = { ...person, id: "card", body: "Answered: Which colour?", createdAt: at(30), updatedAt: at(30) };
const first = { runId: "first", runtimeMode: "native" as const, adapterType: "paperclip_runner", status: "running", agentId: "worker", agentName: "Robin", createdAt: at(1).toISOString(),
  startedAt: at(1).toISOString(), finishedAt: null as string | null, contextIssueId: "chat", firstTurnCommentIds: ["opening"], wakeCommentIds: ["opening"] };
const finished = { ...first, status: "succeeded", finishedAt: at(20).toISOString() };
/** The turn for the answer. The agent has no hand free: it works on another task. */
const next = { ...first, runId: "next", status: "queued", createdAt: at(30).toISOString(), startedAt: null, wakeupRequestId: "queue", firstTurnCommentIds: [], wakeCommentIds: [] };
const queueOf = (state: "deferred" | "queued", targetRunId: string | null) => normalizeIssueQueuedCommentQueue({ issueId: "chat", queueId: "queue", revision: "1", state, targetRunId,
  protocol: "paperclip_runner_v1", steeringDisposition: "temporarily_unavailable", entries: [{ comment: answer, position: 0, canEdit: false, canDiscard: false,
    source: { kind: "interaction", interactionId: "card", interactionKind: "ask_user_questions", requiresFreshSession: false, summary: "Answered: Which colour?" } }] }, "chat");

const agents = new Map([["worker", { id: "worker", name: "Robin", status: "running" }]]);
beforeEach(() => { story.first = [{ kind: "assistant", ts: at(2).toISOString(), channel: "progress", text: "Let me look at the beds.", itemId: "a1" }]; });
afterEach(() => { document.body.innerHTML = ""; });

async function said(props: Partial<TaskChatThreadProps>) {
  await loadTaskChatQueuedMessages();
  const host = document.body.appendChild(document.createElement("div")), root = createRoot(host), client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  try {
    await act(async () => root.render(<QueryClientProvider client={client}><ThemeProvider><TooltipProvider>
      <TaskChatThread issueId="chat" issueStatus="in_progress" currentUserId="viewer" conversationMode issueAssigneeAgentId="worker" agentMap={agents as never}
        comments={[opening]} onAdd={async () => {}} {...props} />
    </TooltipProvider></ThemeProvider></QueryClientProvider>));
    await act(async () => { await vi.dynamicImportSettled(); });
    return host.querySelector('[data-testid="task-chat-queued-message-card"]')?.textContent ?? null;
  } finally { await act(async () => root.unmount()); client.clear(); host.remove(); }
}
const NEXT_TURN = /^Your answer is saved for Robin[’']s next turn\.$/;

it.each([
  ["its turn waits because the agent works on something else", { linkedRuns: [finished, next], queuedCommentQueue: queueOf("queued", null) }],
  ["nothing of this chat runs, and the answer still waits", { linkedRuns: [finished], queuedCommentQueue: queueOf("deferred", null) }],
] as const)("says that the answer is saved for the agent's next turn when no reply is under way: %s", async (_when, props) => {
  story.first = [{ kind: "assistant", ts: at(2).toISOString(), channel: "final", text: "North bed.", itemId: "a1" }];
  expect(await said(props as never)).toMatch(NEXT_TURN);
});

it("says that the agent goes on with the answer after this reply while the reply is under way", async () => {
  expect(await said({ activeRun: { ...first, id: "first", invocationSource: "issue", triggerDetail: null } as never, linkedRuns: [first] as never, queuedCommentQueue: queueOf("deferred", "first") as never }))
    .toBe("Robin has your answer and goes on with it as soon as this reply is finished.");
});
