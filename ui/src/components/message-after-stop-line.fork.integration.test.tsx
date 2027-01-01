// @vitest-environment jsdom
// Fork: a person writes after a Stop, while the stopped run's sandbox is still being put away. They read at once what the message waits for,
// and nothing on the page asks them for the message that they have sent. The states are what the server answers then
// (message-after-stop-not-told-to-retry.fork.integration.test.ts); the page's own card and thread draw them.
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ThemeProvider } from "@/context/ThemeContext";
import { TooltipProvider } from "@/components/ui/tooltip";
import { normalizeIssueQueuedCommentQueue } from "@/lib/issue-queued-comment-queue";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
import { TaskChatStatusProvider } from "./task-chat/TaskChatStatusContext";
import { loadTaskChatQueuedMessages, TaskChatThread } from "./TaskChatThread";

vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({ useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true }) }));
vi.mock("@/context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false }) }));
vi.mock("@/hooks/useIssuePlanDocument", () => ({ useIssuePlanDocument: () => ({ data: null, isError: false }) }));
vi.mock("@/hooks/useStreamlinedUiEnabled", () => ({ useStreamlinedUiEnabled: () => ({ enabled: true, loaded: true }) }));
vi.mock("@/lib/router", () => ({ useLocation: () => ({ pathname: "/tasks/task", hash: "", search: "", key: "test", state: null }), Link: ({ children }: React.PropsWithChildren) => <a>{children}</a> }));
vi.mock("./transcript/useNativeRunTranscripts", () => ({ useNativeRunTranscripts: () => ({ transcriptByRun: new Map(), activityLabelByRun: new Map(), errorsByRun: new Map(),
  catchingUpRunIds: new Set(), isInitialHydrating: false, hydratedRunIds: new Set(["run"]), terminalHydratedRunIds: new Set(["run"]), retry() {} }) }));

const at = (second: number) => new Date(Date.UTC(2026, 11, 24, 12, 0, second));
const person = { companyId: "company", issueId: "task", authorType: "user" as const, authorUserId: "viewer", authorAgentId: null, presentation: null, metadata: null };
const march = { ...person, id: "march", body: "Check March.", createdAt: at(0), updatedAt: at(0) }, april = { ...person, id: "april", body: "Check April too.", createdAt: at(30), updatedAt: at(30) };
const stop = { cancellation: { source: "operator", expected: true, initiator: { type: "user", id: "viewer" }, recordedAt: at(20).toISOString() } };
const stopped = { runId: "run", runtimeMode: "native" as const, adapterType: "paperclip_runner", status: "cancelled", errorCode: "cancelled", agentId: "worker", agentName: "Assistant", createdAt: at(1).toISOString(),
  startedAt: at(1).toISOString(), finishedAt: at(20).toISOString(), firstTurnCommentIds: ["march"], wakeCommentIds: ["march"], resultJson: stop };
const interruption = { intentId: "intent", responsibility: "system" as const, state: "failed" as const, nextRetryAt: null, canRetry: false, userAction: null, sourceRunIds: ["run"], observedRunId: "run",
  observedRunStatus: "cancelled", observedRunPersonStopped: true };
const recovered = "Saved work recovered. Send a message to continue.";
const WAITS = "Waiting for the previous environment to stop. Your message will start automatically.";

async function page(sent: boolean, conversationMode: boolean) {
  await loadTaskChatQueuedMessages();
  const host = document.body.appendChild(document.createElement("div")), root = createRoot(host), client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const queue = normalizeIssueQueuedCommentQueue({ issueId: "task", queueId: sent ? "queue" : null, revision: "1", state: sent ? "deferred" : null, targetRunId: null, protocol: "paperclip_runner_v1",
    steeringDisposition: "temporarily_unavailable", entries: sent ? [{ comment: april, position: 0, canEdit: true, canDiscard: true }] : [],
    ...(sent ? { executionWait: { reason: "remote_cleanup", message: WAITS } } : {}) }, "task");
  const blocker = { recoveryActionId: "hold", runId: "run", agentId: "worker", cause: "native_continuation_requires_reconciliation", nextAction: recovered, runStatus: "cancelled", runError: "Cancelled by a board operator",
    workspaceRecovery: { status: "recovered" as const, stage: "saving_receipts" as const, canRetry: false, message: recovered }, canContinue: false, canRetry: false, workspaceRepairRequired: true, canRecordWorkspaceRepair: true, savedMessageCount: sent ? 1 : 0 };
  try {
    await act(async () => root.render(<QueryClientProvider client={client}><ThemeProvider><TooltipProvider><TaskChatStatusProvider taskId="task" canRetry={false}>
      <ExecutionBlockerNotice presentation={interruption} blocker={blocker as never} queuedMessageWait={queue.executionWait} conversationMode={conversationMode} observedStatus="cancelled" observedErrorCode="cancelled"
        observedResultJson={stop} canRetry={false} onRetry={() => undefined} issueId="task" agentName="Assistant" />
      <TaskChatThread issueId="task" currentUserId="viewer" conversationMode={conversationMode} issueStatus="in_progress" comments={sent ? [march, april] : [march]} linkedRuns={[stopped]} onAdd={async () => {}}
        queuedCommentQueue={{ ...queue, afterStopCommentIds: new Set<string>() } as never} hiddenQueuedCommentIds={new Set(sent ? ["april"] : [])} waitingInLogCommentIds={new Set(sent ? ["april"] : [])} interruption={interruption} />
    </TaskChatStatusProvider></TooltipProvider></ThemeProvider></QueryClientProvider>));
    return [...host.querySelectorAll('[role="status"]')].map(line => line.textContent).filter(Boolean);
  } finally { await act(async () => root.unmount()); client.clear(); host.remove(); }
}

it.each([["a task", false], ["a chat", true]])("%s: names at once what the message waits for, and doesn't ask for it again", async (_where, conversationMode) => {
  expect(await page(true, conversationMode)).toEqual(["Saved work recovered. Your message is saved.", WAITS]);
});

it.each([["a task", false], ["a chat", true]])("%s: asks for a message while none was sent", async (_where, conversationMode) => {
  expect(await page(false, conversationMode)).toEqual([recovered]);
});
