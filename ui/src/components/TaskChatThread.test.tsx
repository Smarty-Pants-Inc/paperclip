// @vitest-environment jsdom

import type { ComponentProps, ReactElement } from "react";
import type { TranscriptEntry } from "@/adapters/types";
import { act, forwardRef, useImperativeHandle, type ForwardedRef } from "react";
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({
  useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true }),
}));
import { ThemeProvider } from "@/context/ThemeContext";
import { TooltipProvider } from "@/components/ui/tooltip";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ConnectivityProvider, createConnectivityStore } from "@/lib/connectivity";
import { INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS, TaskChatThread } from "./TaskChatThread";
<<<<<<< 75249ccb2638a4a4f5556a49d00b2acfa172fdd1
import { TaskChatAnswerPlacementProvider, TaskChatAnswerSlot, TaskChatPlacedGroup, TaskChatQuestionGroup } from "./task-chat/TaskChatAnswerPlacement";
import { TaskChatRunnerTurn } from "./task-chat/TaskChatRunnerTurn";
=======
import { STARTUP_LABEL_SHOW_DELAY_MS, startupLabelHoldMs } from "./task-chat/run-startup-stage";
>>>>>>> 6678554a5acc0ff9a0c4b412acbab1c5586afec5
import { IssueChatThread } from "./IssueChatThread";
import { TaskChatAgentIdentity, TaskTranscriptAgents } from "./task-chat/TaskChatBubble";
import type {
  Agent,
  Issue,
  IssueDocument,
  IssueQueuedCommentQueue,
  IssueThreadInteraction,
  TaskBrowser,
} from "@paperclipai/shared";
import { heartbeatsApi } from "@/api/heartbeats";
import { nativeRunEventsToTranscript } from "./transcript/native-run-events";
import { genericPendingRequestConfirmationInteraction, pendingConnectionIntentInteraction } from "@/fixtures/issueThreadInteractionFixtures";
import { TaskChatScrollNavigation, useTaskChatScrollNavigation } from "./task-chat/scroll-navigation";
import { CoordinatorPresentation } from "./coordinator/CoordinatorPresentation";
import type { HeartbeatRunEvent } from "@paperclipai/shared";
import type { HeartbeatRun } from "@paperclipai/shared";
import { waitForStoppedRuns } from "@/lib/wait-for-stopped-runs";
<<<<<<< 75249ccb2638a4a4f5556a49d00b2acfa172fdd1
import { chatHistoryReadEvents, compactChatHistoryReadEvents, continuousChatHistoryReadEvents, historyReadAt, historyReadRunA,
  historyReadRunB, omitHistoryReads } from "../../../server/src/__tests__/fixtures/chat-history-reads";
=======
import { ApiError } from "@/api/api-error";
>>>>>>> 6678554a5acc0ff9a0c4b412acbab1c5586afec5

const transcriptState = vi.hoisted(() => ({
  transcriptByRun: new Map(),
  isInitialHydrating: false,
  hydratedRunIds: undefined as Set<string> | undefined,
  truncatedRunIds: new Set<string>(),
  catchingUpRunIds: new Set<string>(),
  incompleteRunIds: new Set<string>(),
  errorsByRun: new Map<string, Error>(),
}));
const nativeTranscriptState = vi.hoisted(() => ({
  transcriptByRun: new Map(),
  isInitialHydrating: false,
  catchingUpRunIds: new Set<string>(),
  errorsByRun: new Map(),
  hydratedRunIds: undefined as Set<string> | undefined,
  terminalHydratedRunIds: undefined as Set<string> | undefined,
}));
const transcriptHookRuns = vi.hoisted(() => ({
  legacy: [] as unknown[][],
  legacyReadLimits: [] as (number | undefined)[],
  native: [] as unknown[][],
}));
const sidebarState = vi.hoisted(() => ({ isMobile: false }));
const planState = vi.hoisted(() => ({ data: null as IssueDocument | null, isError: false }));
const DIRECT_ADAPTER_TYPES = [
  "codex_local",
  "claude_local",
  "opencode_local",
  "process",
  "http",
  "custom_plugin",
] as const;
const editorCallbacks = vi.hoisted(() => ({ change: (_value: string) => {} }));
const streamlinedState = vi.hoisted(() => ({ enabled: true }));

vi.mock("@/components/transcript/useLiveRunTranscripts", () => ({
  useLiveRunTranscripts: ({ runs, logReadLimitBytes }: { runs: { id: string }[]; logReadLimitBytes?: number }) => {
    transcriptHookRuns.legacy.push(runs);
    transcriptHookRuns.legacyReadLimits.push(logReadLimitBytes);
    return {
      transcriptByRun: new Map(transcriptState.transcriptByRun),
      isInitialHydrating: transcriptState.isInitialHydrating,
      // HIST10 reads both durable sources before selection; a completed mock read must report hydration, even for an empty log.
      hydratedRunIds: transcriptState.hydratedRunIds ?? new Set(transcriptState.isInitialHydrating ? [] : runs.map(run => run.id)),
      truncatedRunIds: transcriptState.truncatedRunIds,
      catchingUpRunIds: transcriptState.catchingUpRunIds,
      incompleteRunIds: transcriptState.incompleteRunIds,
      errorsByRun: new Map(transcriptState.errorsByRun),
      retry: () => {},
    };
  },
}));
vi.mock("@/components/transcript/useNativeRunTranscripts", () => ({
  useNativeRunTranscripts: (runs: { id: string; status: string }[]) => {
    transcriptHookRuns.native.push(runs);
    return {
      transcriptByRun: new Map(nativeTranscriptState.transcriptByRun),
      activityLabelByRun: new Map(),
      errorsByRun: new Map(nativeTranscriptState.errorsByRun),
      catchingUpRunIds: nativeTranscriptState.catchingUpRunIds,
      isInitialHydrating: nativeTranscriptState.isInitialHydrating,
      retry: () => {},
      hydratedRunIds: nativeTranscriptState.hydratedRunIds ?? new Set(),
      terminalHydratedRunIds: nativeTranscriptState.terminalHydratedRunIds ??
        new Set(runs.filter((run) => run.status !== "running" && run.status !== "queued").map((run) => run.id)),
    };
  },
}));
vi.mock("@/context/SidebarContext", () => ({
  useSidebar: () => ({ isMobile: sidebarState.isMobile }),
}));
vi.mock("@/hooks/useIssuePlanDocument", () => ({
  useIssuePlanDocument: () => planState,
}));
vi.mock("@/hooks/useStreamlinedUiEnabled", () => ({
  useStreamlinedUiEnabled: () => ({
    enabled: streamlinedState.enabled,
    loaded: true,
  }),
}));
vi.mock("@/lib/router", () => ({
  useLocation: () => ({ pathname: "/issues/issue", hash: "", search: "", key: "test", state: null }),
  Link: ({
    to,
    children,
    ...props
  }: {
    to: string;
    children: React.ReactNode;
  }) => (
    <a href={to} {...props}>
      {children}
    </a>
  ),
}));
vi.mock("@/components/MarkdownEditor", () => ({
  MarkdownEditor: forwardRef(function MockMarkdownEditor(
    { value, onChange }: { value: string; onChange: (value: string) => void },
    ref: ForwardedRef<unknown>,
  ) {
    useImperativeHandle(ref, () => ({
      insertMarkdown: () => {},
      focus: () => {},
    }));
    editorCallbacks.change = onChange;
    return <div data-testid="mock-editor">{value}</div>;
  }),
}));

let container: HTMLDivElement;
let root: Root | null = null;
let queryClient: QueryClient;

beforeEach(() => {
  localStorage.clear();
  transcriptState.transcriptByRun.clear();
  transcriptState.isInitialHydrating = false;
  transcriptState.hydratedRunIds = undefined;
  transcriptState.truncatedRunIds.clear();
  transcriptState.catchingUpRunIds.clear();
  transcriptState.incompleteRunIds.clear();
  transcriptState.errorsByRun.clear();
  nativeTranscriptState.transcriptByRun.clear();
  nativeTranscriptState.isInitialHydrating = false;
  nativeTranscriptState.catchingUpRunIds.clear();
  nativeTranscriptState.errorsByRun.clear();
  nativeTranscriptState.hydratedRunIds = undefined;
  nativeTranscriptState.terminalHydratedRunIds = undefined;
  transcriptHookRuns.legacy.length = 0;
  transcriptHookRuns.legacyReadLimits.length = 0;
  transcriptHookRuns.native.length = 0;
  sidebarState.isMobile = false;
  planState.data = null;
  planState.isError = false;
  streamlinedState.enabled = true;
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  });
});

afterEach(async () => {
  await act(async () => { root?.unmount(); });
  queryClient.clear();
  root = null;
  container.remove();
  localStorage.clear();
  vi.restoreAllMocks();
});

function render(ui: ReactElement) {
  flushSync(() =>
    root!.render(
      <QueryClientProvider client={queryClient}>
        <ThemeProvider><TooltipProvider>{ui}</TooltipProvider></ThemeProvider>
      </QueryClientProvider>,
    ),
  );
}

async function settleThreadLayout() {
  // A timed-out poll must not leave an asynchronous act scope alive. A pending
  // history read can outlive waitFor's deadline and poison the next test's
  // reveal effects if that test starts inside the abandoned scope.
  await vi.waitFor(() => {
    expect(container.querySelector('[data-testid="task-chat-thread"] > [aria-busy="false"]')).not.toBeNull();
  });
  await act(async () => {});
}

<<<<<<< 75249ccb2638a4a4f5556a49d00b2acfa172fdd1
describe("C31 standalone thread", () => {
  beforeEach(() => {
    nativeTranscriptState.hydratedRunIds = new Set(["refused"]);
    transcriptState.hydratedRunIds = new Set(["refused"]);
  });
  const refusedCode = "native_turn_prompt_exceeds_command_bound";
  const run = { runId: "refused", status: "failed", runtimeMode: "native" as const,
    adapterType: "paperclip_runner", agentId: "agent", agentName: "Assistant", errorCode: refusedCode,
    createdAt: "2026-11-26T10:00:01Z", startedAt: "2026-11-26T10:00:02Z", finishedAt: "2026-11-26T10:00:03Z",
    resultJson: { nativeTurnPromptRefusalCause: { kind: "newest_message", bytes: 123456, measure: "prompt" } } };
  const interruption = { intentId: null, responsibility: "system" as const, state: "failed" as const,
    canRetry: false, nextRetryAt: null, userAction: null, sourceRunIds: [run.runId], observedRunId: run.runId,
    failure: { code: refusedCode, title: "Newest message is too large", detail: "The newest message is 121 KB. If it is still queued, edit it in the task's message queue and send the remaining request as smaller messages. Otherwise ask the task's owner in the task's comments to split the request into smaller follow-up tasks. Saved task history remains available." } };
  const person = { id: "person", companyId: "company", issueId: "issue", authorType: "user" as const,
    authorAgentId: null, authorUserId: "board", body: "Please review this long message.", presentation: null, metadata: null,
    createdAt: new Date("2026-11-26T10:00:00Z"), updatedAt: new Date("2026-11-26T10:00:00Z") };
  const receipt = { ...person, id: "receipt", authorType: "system" as const, authorUserId: null,
    clientRequestId: "native-output-without-result:refused", createdByRunId: run.runId, runId: run.runId,
    body: "An old generic failed-run explanation.",
    presentation: { kind: "system_notice" as const, tone: "danger" as const, title: "Run failed", detailsDefaultOpen: false },
    createdAt: new Date("2026-11-26T10:00:04Z"), updatedAt: new Date("2026-11-26T10:00:04Z") };
  it.each([true, false])("keeps the receipt title/detail/bytes expanded and removes all Retry routes (chat=%s)", async conversationMode => {
    const retry = vi.fn(), retryTask = vi.fn();
    render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked" conversationMode={conversationMode}
      comments={[person, receipt]} linkedRuns={[run]} interruption={interruption} onAdd={async () => {}}
      onRetryFailedRun={retry} onTryAgainNoLiveExecutionPath={retryTask} />);
    await settleThreadLayout();
    expect(container.textContent).toContain(interruption.failure.title);
    expect(container.textContent).toContain(interruption.failure.detail);
    // v11 does not interpret a non-command's prompt label as an observed size.
    expect(container.textContent).not.toContain(`Encoded prompt: ${(123456).toLocaleString()} bytes.`);
    expect(container.textContent).not.toContain(receipt.body);
    expect([...container.querySelectorAll("button")].some(button => /^(Retry|Try again|New session|Compact)$/.test(button.textContent ?? ""))).toBe(false);
    expect(retry).not.toHaveBeenCalled(); expect(retryTask).not.toHaveBeenCalled();
  });
  // C31UI7 challenger C1: independently fetched projection/run windows can disagree.
  describe.each(["native", "legacy"] as const)("C31 same-run blocked notice (%s)", runtimeMode => {
    const observed = { ...run, runtimeMode,
      resultJson: { nativeTurnPromptRefusalCause: { kind: "command", bytes: 600000, measure: "prompt" } } };
    const projection = { ...interruption, canRetry: true, unansweredCommentId: person.id,
      failure: { code: refusedCode, title: "Observed run refused", detail: "This run's encoded prompt is 586 KB." } };
    it.each(["refused", "person_stopped", "ordinary"])("uses the projection's run, not a newer %s run, for words, bytes and Stop", async newestState => {
      const newest = { ...run, runId: "newest", runtimeMode,
        createdAt: "2026-11-26T11:00:01Z", startedAt: "2026-11-26T11:00:02Z", finishedAt: "2026-11-26T11:00:03Z",
        status: newestState === "person_stopped" ? "cancelled" : "failed",
        errorCode: newestState === "refused" ? refusedCode : newestState === "person_stopped" ? "cancelled" : "run_failed",
        resultJson: newestState === "refused"
          ? { nativeTurnPromptRefusalCause: { kind: "command", bytes: 777777, measure: "command" } }
          : newestState === "person_stopped" ? { personStop: { requestedAt: "2026-11-26T11:00:02Z" } } : null };
      // The later saved message makes the blocked-chat notice own the unanswered request.
      const followup = { ...person, createdAt: new Date("2026-11-26T12:00:00Z") };
      render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked" conversationMode
        comments={[followup]} linkedRuns={[newest, observed]} interruption={projection} onAdd={async () => {}}
        onTryAgainNoLiveExecutionPath={vi.fn()} />);
      await settleThreadLayout();
      const status = container.querySelector('[role="status"][aria-label="Task status"]');
      expect(status?.textContent).toBe(`${projection.failure.title}${projection.failure.detail}\n\nEncoded prompt: ${(600000).toLocaleString()} bytes.`);
      expect(status?.textContent).not.toContain((777777).toLocaleString());
      expect(status?.querySelector("button")).toBeNull();
    });
    it.each([null, "not-in-window"])("keeps only the projected words when its run is unavailable (%s)", async observedRunId => {
      render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked" conversationMode
        comments={[person]} linkedRuns={[observed]} interruption={{ ...projection, observedRunId }} onAdd={async () => {}} />);
      await settleThreadLayout();
      expect(container.querySelector('[role="status"][aria-label="Task status"]')?.textContent)
        .toBe(`${projection.failure.title}${projection.failure.detail}`);
    });
    it("honors Stop on the projection's run even when the newest run was refused", async () => {
      const newest = { ...observed, runId: "newest", createdAt: "2026-11-26T11:00:01Z" };
      render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked" conversationMode
        comments={[{ ...person, createdAt: new Date("2026-11-26T12:00:00Z") }]}
        linkedRuns={[newest, { ...observed, resultJson: { personStop: { requestedAt: "2026-11-26T10:00:03Z" } } }]}
        interruption={projection} onAdd={async () => {}} />);
      await settleThreadLayout();
      expect(container.querySelector('[role="status"][aria-label="Task status"]')).toBeNull();
    });
  });
  it.each([false, true])("C31 dormant plumbing adds no description wrapper (refused=%s)", async refused => {
    render(<TaskChatThread issueId="issue" companyId="company" issueStatus={refused ? "blocked" : "todo"}
      comments={[]} linkedRuns={refused ? [run] : []} interruption={refused ? interruption : undefined} onAdd={async () => {}}
      issueBrief={{ author: "agent", description: "The ordinary task description.", onSave: vi.fn() }} />);
    await settleThreadLayout();
    const description = container.querySelector('[data-testid="task-chat-description-bubble"]');
    expect(description).not.toBeNull();
    expect(description?.parentElement?.hasAttribute("data-thread-anchor")).toBe(true);
    expect(description?.parentElement?.children).toHaveLength(1);
  });
  it("suppresses a stored receipt's Retry when the run code precedes the interruption projection", async () => {
    render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked" conversationMode
      comments={[person, receipt]} linkedRuns={[run]} onAdd={async () => {}} onRetryFailedRun={vi.fn()} onTryAgainNoLiveExecutionPath={vi.fn()} />);
    await settleThreadLayout();
    expect([...container.querySelectorAll("button")].some(button => /^(Retry|Try again)$/.test(button.textContent ?? ""))).toBe(false);
  });
  it.each([true, false])("leaves another run's per-run Retry as base when an ordinary interruption forbids task Retry (chat=%s)", async conversationMode => {
    const retry = vi.fn().mockResolvedValue(undefined);
    render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked" conversationMode={conversationMode}
      comments={[person, receipt]} linkedRuns={[{ ...run, errorCode: "temporary", resultJson: null }]}
      interruption={{ ...interruption, observedRunId: "another-run", failure: { code: "temporary", title: "Temporary error", detail: "Not a C31 refusal." } }}
      onAdd={async () => {}} onRetryFailedRun={retry} />);
    await settleThreadLayout();
    const button = [...container.querySelectorAll("button")].find(button => button.textContent === "Retry");
    expect(button).toBeDefined(); expect(button?.disabled).toBe(false);
    await act(async () => button!.click());
    await vi.waitFor(() => expect(retry).toHaveBeenCalledExactlyOnceWith("refused"));
  });
  it.each(["code", "cause", "projection"])("suppresses only the C31 run's per-run Retry classified by %s, not an unrelated failed run", async source => {
    nativeTranscriptState.hydratedRunIds = new Set(["refused", "ordinary"]);
    transcriptState.hydratedRunIds = new Set(["refused", "ordinary"]);
    const retry = vi.fn().mockResolvedValue(undefined);
    const ordinary = { ...run, runId: "ordinary", errorCode: "temporary", resultJson: null, createdAt: "2026-11-26T09:00:00Z" };
    const oldReceipt = { ...receipt, id: "ordinary-receipt", runId: "ordinary", createdByRunId: "ordinary",
      clientRequestId: "native-output-without-result:ordinary", createdAt: new Date("2026-11-26T09:00:04Z") };
    render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked" conversationMode
      comments={[person, oldReceipt, receipt]} linkedRuns={[ordinary, { ...run,
        errorCode: source === "code" ? refusedCode : "temporary", resultJson: source === "cause" ? run.resultJson : null }]}
      interruption={source === "projection" ? interruption : undefined} onAdd={async () => {}} onRetryFailedRun={retry} />);
    await settleThreadLayout();
    const buttons = [...container.querySelectorAll("button")].filter(button => button.textContent === "Retry");
    expect(buttons).toHaveLength(1); expect(buttons[0].disabled).toBe(false);
    await act(async () => buttons[0].click());
    await vi.waitFor(() => expect(retry).toHaveBeenCalledExactlyOnceWith("ordinary"));
  });
  const older = { ...run, runId: "ordinary", errorCode: "temporary", resultJson: null, createdAt: "2026-11-26T09:00:00Z" };
  const olderReceipt = { ...receipt, id: "ordinary-receipt", runId: older.runId, createdByRunId: older.runId,
    clientRequestId: "native-output-without-result:ordinary", createdAt: new Date("2026-11-26T09:00:04Z") };
  const causes = ["task_description", "newest_message", "unread_message", "unread_messages", "queued_input", "human_response",
    "protected_input", "protected_inputs", "command", "unmeasured_composition", "stale_copy"];
  describe.each([false, true])("older-run Retry while C31 is current (chat=%s)", conversationMode => {
    beforeEach(() => {
      nativeTranscriptState.hydratedRunIds = new Set([run.runId, older.runId]);
      transcriptState.hydratedRunIds = new Set([run.runId, older.runId]);
    });
    it.each(causes)("keeps older Retry for %s: kind alone cannot prove the older composition refuses", async kind => {
      const retry = vi.fn().mockResolvedValue(undefined);
      // Put the newest run first: API fetch order must not decide which refusal is current.
      render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked" conversationMode={conversationMode}
        comments={[person, olderReceipt, receipt]} linkedRuns={[{ ...run,
          resultJson: { nativeTurnPromptRefusalCause: { kind, bytes: 123456 } } }, older]}
        interruption={interruption} onAdd={async () => {}} onRetryFailedRun={retry} />);
      await settleThreadLayout();
      const buttons = [...container.querySelectorAll("button")].filter(button => button.textContent === "Retry");
      // C31's cause attributes a contributor, not an individually oversized
      // input. Changing source origins can make other read history removable.
      // Agent Chat selects older request IDs; its queued join is independent.
      expect(buttons).toHaveLength(1); expect(buttons[0].disabled).toBe(false);
      await act(async () => buttons[0].click());
      await vi.waitFor(() => expect(retry).toHaveBeenCalledExactlyOnceWith(older.runId));
    });
    it("keeps older Retry as base after the current refusal clears", async () => {
      const retry = vi.fn().mockResolvedValue(undefined);
      const props = { issueId: "issue", companyId: "company", issueStatus: "blocked", conversationMode,
        comments: [person, olderReceipt, receipt], linkedRuns: [older, run], onAdd: async () => {}, onRetryFailedRun: retry };
      render(<TaskChatThread {...props} interruption={interruption} />);
      await settleThreadLayout();
      expect([...container.querySelectorAll("button")].filter(button => button.textContent === "Retry")).toHaveLength(1);
      render(<TaskChatThread {...props} interruption={{ ...interruption, state: "resolved", failure: undefined }} />);
      await settleThreadLayout();
      const button = [...container.querySelectorAll("button")].find(button => button.textContent === "Retry");
      expect(button).toBeDefined(); expect(button?.disabled).toBe(false);
      await act(async () => button!.click());
      await vi.waitFor(() => expect(retry).toHaveBeenCalledExactlyOnceWith(older.runId));
    });
  });
  it.each(["run", "projection"])("does not turn a %s-only current cause into an older task Retry ban", async source => {
    nativeTranscriptState.hydratedRunIds = new Set([run.runId, older.runId]);
    transcriptState.hydratedRunIds = new Set([run.runId, older.runId]);
    render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked"
      comments={[person, olderReceipt, receipt]} linkedRuns={[older, { ...run, resultJson: source === "run" ? run.resultJson : null }]}
      interruption={source === "projection" ? { ...interruption, failure: { ...interruption.failure,
        ...{ cause: { kind: "newest_message", bytes: 123456 } } } } : undefined}
      onAdd={async () => {}} onRetryFailedRun={vi.fn()} />);
    await settleThreadLayout();
    expect([...container.querySelectorAll("button")].filter(button => button.textContent === "Retry")).toHaveLength(1);
  });
  it.each([null, {}, { kind: "future_kind", bytes: 123456 }, { kind: "newest_message", bytes: "123456" }])(
    "keeps older task Retry as base for an unknown or malformed cause (%j)", async cause => {
      nativeTranscriptState.hydratedRunIds = new Set([run.runId, older.runId]);
      transcriptState.hydratedRunIds = new Set([run.runId, older.runId]);
      render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked"
        comments={[person, olderReceipt, receipt]} linkedRuns={[older, { ...run, resultJson: { nativeTurnPromptRefusalCause: cause } }]}
        interruption={interruption} onAdd={async () => {}} onRetryFailedRun={vi.fn()} />);
      await settleThreadLayout();
      expect([...container.querySelectorAll("button")].filter(button => button.textContent === "Retry")).toHaveLength(1);
    });
  describe.each(["native", "legacy"] as const)("ordinary %s failure stays base, not C31", runtimeMode => {
    it.each(["run_failed", "agent_machine_unreachable"])("does not replace ordinary %s receipt or marker copy", async code => {
      for (const hasReceipt of [true, false]) {
        const props = { issueId: "issue", companyId: "company", issueStatus: "blocked", conversationMode: true,
          comments: hasReceipt ? [person, receipt] : [person], linkedRuns: [{ ...run, runtimeMode, errorCode: code, resultJson: null }],
          onAdd: async () => {}, onRetryFailedRun: vi.fn() };
        const ordinary = { ...interruption, failure: undefined };
        render(<TaskChatThread {...props} interruption={ordinary} />);
        await settleThreadLayout();
        const baseText = container.textContent;
        const baseActions = [...container.querySelectorAll("button")].map(button => button.textContent);
        render(<TaskChatThread {...props} interruption={{ ...ordinary,
          failure: { code, title: "Server ordinary failure", detail: "An ordinary server explanation." } }} />);
        await settleThreadLayout();
        expect(container.textContent).toBe(baseText);
        expect([...container.querySelectorAll("button")].map(button => button.textContent)).toEqual(baseActions);
        expect(container.textContent).not.toMatch(/Server ordinary failure|An ordinary server explanation/);
      }
    });
  });
  describe.each(["native", "legacy"] as const)("non-C31 %s person Stop does not own a later saved message", runtimeMode => {
    it.each([false, true])("keeps saved-message Retry after the stop (owed projection=%s)", async owed => {
      const retryTask = vi.fn().mockResolvedValue(undefined), retryRun = vi.fn().mockResolvedValue(undefined);
      render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked" conversationMode
        comments={[person]} linkedRuns={[{ ...run, runtimeMode, status: "cancelled", errorCode: "cancelled",
          createdAt: "2026-11-26T09:00:00Z", startedAt: "2026-11-26T09:00:01Z", finishedAt: "2026-11-26T09:00:03Z",
          resultJson: { personStop: { requestedAt: "2026-11-26T09:00:02Z" } } }]}
        interruption={owed ? { ...interruption, canRetry: true, unansweredCommentId: person.id, failure: undefined } : undefined}
        onAdd={async () => {}} onRetryFailedRun={retryRun} onTryAgainNoLiveExecutionPath={retryTask} />);
      await settleThreadLayout();
      expect(container.textContent).toContain("Your message is saved.");
      const button = [...container.querySelectorAll("button")].find(button => button.textContent === "Retry");
      expect(button).toBeDefined(); expect(button?.disabled).toBe(false);
      await act(async () => button!.click());
      await vi.waitFor(() => expect(retryTask).toHaveBeenCalledOnce());
      expect(retryRun).not.toHaveBeenCalled();
    });
  });
  describe("Friday gate keeps structured remedy routes disabled", () => {
    it.each(["own_editable", "other_author", "not_editable", "not_discardable", "no_queue_id", "no_composer", "disabled_composer", "legacy_receipt", "agent_description"])(
      "does not expose or dispatch a saved remedy without authoritative cause/message binding: %s", async boundary => {
        const onAdd = vi.fn().mockResolvedValue(undefined), edit = vi.fn().mockResolvedValue(undefined), discard = vi.fn().mockResolvedValue(undefined);
        const controls = { edit_task_description: vi.fn(), new_followup_task: vi.fn(), report_defect: vi.fn(), check_versions: vi.fn() };
        const source = { ...run, runtimeMode: boundary === "legacy_receipt" ? "legacy" as const : "native" as const,
          resultJson: { nativeTurnPromptRefusalCause: { kind: "newest_message", bytes: 123456,
            remedies: ["edit_task_description", "edit_message", "delete_own_message", "new_followup_task", "report_defect", "check_versions"] } } };
        const queue: IssueQueuedCommentQueue = { issueId: "issue", queueId: boundary === "no_queue_id" ? null : "queue",
          state: "deferred", targetRunId: "refused", revision: "saved-revision", protocol: "paperclip_runner_v1", steeringDisposition: "available",
          entries: [{ comment: person, position: 0, canEdit: boundary !== "not_editable", canDiscard: boundary !== "not_discardable" }] };
        render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked"
          currentUserId={boundary === "other_author" ? "another-person" : "board"}
          comments={[person, receipt]} linkedRuns={[source]} interruption={interruption} queuedCommentQueue={queue}
          onAdd={onAdd} onEditQueuedComment={edit} onDiscardQueuedComment={discard} refusalRemedyControls={controls}
          showComposer={boundary !== "no_composer"} composerDisabledReason={boundary === "disabled_composer" ? "Unavailable" : undefined}
          issueBrief={boundary === "agent_description" ? { author: "agent", description: "Saved description.", onSave: vi.fn() } : undefined} />);
        await settleThreadLayout();
        expect(container.querySelector('[data-testid^="task-refusal-remedy-"]')).toBeNull();
        expect(container.textContent).toContain(interruption.failure.detail);
        expect(onAdd).not.toHaveBeenCalled(); expect(edit).not.toHaveBeenCalled(); expect(discard).not.toHaveBeenCalled();
        for (const callback of Object.values(controls)) expect(callback).not.toHaveBeenCalled();
      });
  });
  it("does not turn server prose into a new-session control or synthesize /new", async () => {
    const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>().mockResolvedValue(undefined);
    render(<TaskChatThread issueId="issue" companyId="company" issueStatus="blocked" conversationMode
      comments={[person, receipt]} linkedRuns={[run]} onAdd={onAdd} showComposer interruption={{ ...interruption,
        failure: { ...interruption.failure, detail: "Start a new session before sending again." } }} />);
    await settleThreadLayout();
    const button = [...container.querySelectorAll("button")].find(button => button.textContent === "New session");
    expect(button).toBeUndefined();
    expect(container.textContent).toContain("Start a new session before sending again.");
    expect(onAdd).not.toHaveBeenCalled();
  });
=======
it("opens the agent's chat from a task and settings from the direct chat", () => {
  const agent = { id: "agent-id", name: "Mira Vale", urlKey: "mira-vale-2" } as Agent;
  const identity = <TaskChatAgentIdentity agentName={agent.name} agent={agent} />;
  const link = () => container.querySelector("a")?.getAttribute("href");

  render(<TaskTranscriptAgents.Provider value={new Map([[agent.id, agent]])}>{identity}</TaskTranscriptAgents.Provider>);
  expect(link()).toBe("/chats/mira-vale-2");

  render(<TaskTranscriptAgents.Provider value={new Map()}>{identity}</TaskTranscriptAgents.Provider>);
  expect(link()).toBe("/chats/agent-id");

  render(identity);
  expect(link()).toBe("/agents/agent-id/overview");
>>>>>>> 6678554a5acc0ff9a0c4b412acbab1c5586afec5
});

describe.each(["legacy", "native"] as const)("historical %s system status", (runtimeMode) => {
  const run = (id: string, status: string, minute: number) => ({
    runModel: null, runId: id, status, runtimeMode, agentId: "agent", agentName: "Assistant",
    adapterType: runtimeMode === "native" ? "paperclip_runner" : "claude_local",
    createdAt: `2025-01-01T10:0${minute}:00Z`, startedAt: `2025-01-01T10:0${minute}:01Z`,
    finishedAt: `2025-01-01T10:0${minute}:30Z`,
  });
  const comment = (id: string, body: string, runId?: string) => ({
    id, body, runId, companyId: "company", issueId: "issue", authorType: "agent" as const,
    authorAgentId: "agent", authorUserId: null, presentation: null, metadata: null,
    createdAt: new Date("2025-01-01T10:00:20Z"), updatedAt: new Date("2025-01-01T10:00:20Z"),
  });
  const setTranscript = (id: string) => {
    const state = runtimeMode === "native" ? nativeTranscriptState : transcriptState;
    state.transcriptByRun.set(id, [
      { kind: "assistant", channel: "progress", ts: "2025-01-01T10:00:02Z", text: "Inspected the source." },
      { kind: "tool_call", ts: "2025-01-01T10:00:03Z", name: "Read", input: { path: "README.md" }, toolUseId: "read" },
      { kind: "tool_result", ts: "2025-01-01T10:00:04Z", toolUseId: "read", content: "Source content" },
      { kind: "assistant", channel: "final", ts: "2025-01-01T10:00:20Z", text: "Saved the useful response." },
    ]);
  };

  it.each([true, false].flatMap(streamlined => ["done", "cancelled"].map(issueStatus => ({ streamlined, issueStatus }))))("removes failures, stops, waits and stored notices on $issueStatus tasks (streamlined=$streamlined)", ({ streamlined, issueStatus }) => {
    streamlinedState.enabled = streamlined;
    setTranscript("failed");
    const pausedAgent = { id: "agent", name: "Assistant", status: "paused", pauseReason: "manual" } as Agent;
    const props = {
      agentMap: new Map([[pausedAgent.id, pausedAgent]]),
      currentAssigneeValue: `agent:${pausedAgent.id}`,
      onResumeAssignee: vi.fn(),
      comments: [
        comment("response", "Saved the useful response.", "failed"),
        { ...comment("notice", "The previous execution needs to be checked.", "failed"), authorType: "system" as const,
          presentation: { kind: "system_notice" as const, tone: "warning" as const, title: "Recovery pending", detailsDefaultOpen: true } },
        { ...comment("human", "Please keep this message."), authorType: "user" as const, authorAgentId: null, authorUserId: "board" },
        { ...comment("session", "/new"), conversationSessionGeneration: 1 },
      ],
      linkedRuns: [run("failed", "failed", 0), run("stopped", "cancelled", 1),
        { ...run("wait", "cancelled", 2), startedAt: null, errorCode: "execution_reconciliation_required" },
        run("empty-success", "succeeded", 3)],
      onAdd: async () => {},
    };
    render(<TaskChatThread {...props} issueStatus="blocked" />);
    expect(container.querySelector('[data-testid="issue-assignee-paused-notice"]')).not.toBeNull();
    render(<TaskChatThread {...props} issueStatus={issueStatus} />);
    expect(container.querySelector('[data-testid="issue-assignee-paused-notice"]')).toBeNull();
    expect(container.querySelector('[data-testid="issue-assignee-paused-resume"]')).toBeNull();
    expect(container.textContent).toContain("Saved the useful response.");
    expect(container.textContent).toContain("Please keep this message.");
    expect(container.textContent).toContain("New session");
    for (const status of ["Run failed", "Stopped", "Worked", "Run cancelled", "Waiting to resume", "Recovery pending", "Run completed", "previous execution needs"]) {
      expect(container.textContent).not.toContain(status);
    }
    if (runtimeMode === "legacy") {
      const activity = Array.from(container.querySelectorAll<HTMLButtonElement>('button')).find(button => button.textContent?.startsWith("Activity"));
      expect(activity).toBeDefined();
      flushSync(() => activity!.click());
      expect(container.textContent).toContain("Inspected the source.");
    } else {
      expect(container.textContent).toContain("Inspected the source.");
    }
    expect(props.linkedRuns[0].status).toBe("failed");
    expect(props.comments).toHaveLength(4);
    render(<TaskChatThread {...props} issueStatus="todo" />);
    expect(container.querySelector('[data-testid="issue-assignee-paused-notice"]')).not.toBeNull();
    expect(pausedAgent.status).toBe("paused");
    expect(props.onResumeAssignee).not.toHaveBeenCalled();
  });

  it.runIf(runtimeMode === "native")("keeps a failed MCP start on a historical settled run while hiding other notices", () => {
    const prp = (seq: number, eventType: string, payload: Record<string, unknown>) => ({
      id: seq, companyId: "company", runId: "mcp", agentId: "agent", seq, eventType, stream: "system", level: "info",
      color: null, message: null, createdAt: new Date(`2025-01-01T10:00:0${seq}Z`),
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", sourceEventId: `event-${seq}`, sourceSeq: seq,
        sourceInstanceId: "runner", sourceKind: "runner", runId: "mcp", normalizedSessionId: "session", eventType,
        schemaVersion: 1, priority: 1, emittedAt: `2025-01-01T10:00:0${seq}.000Z`, payload } },
    }) as Parameters<typeof nativeRunEventsToTranscript>[0][number];
    const notice = (seq: number, category: string, summary: string, details: unknown[] = []) => prp(seq, "provider.notice.recorded", {
      schema: "paperclip.provider.notice.v1", noticeId: `notice-${seq}`, severity: "warning", category, scope: "session",
      recoverable: true, userActionable: true, summary, details,
    });
    nativeTranscriptState.transcriptByRun.set("mcp", [
      ...nativeRunEventsToTranscript([
        notice(1, "mcp_server_startup_failed", "github MCP server failed to start: No such file or directory (os error 2)",
          [{ name: "server", value: "github" }, { name: "reason", value: "No such file or directory (os error 2)" }]),
        notice(2, "auth", "Sign in again"),
      ]),
      { kind: "assistant", channel: "progress", ts: "2025-01-01T10:00:05Z", text: "Inspected the source." },
      { kind: "assistant", channel: "final", ts: "2025-01-01T10:00:20Z", text: "I couldn't reach the GitHub MCP server." },
    ]);
    render(<TaskChatThread comments={[comment("response", "I couldn't reach the GitHub MCP server.", "mcp")]}
      linkedRuns={[run("mcp", "succeeded", 0)]} onAdd={async () => {}} issueStatus="done" />);
    const banners = container.querySelectorAll('[data-testid="task-chat-run-health-banner"]');
    expect([...banners].map((banner) => banner.textContent)).toEqual([
      "github MCP server failed to start: No such file or directory (os error 2)",
    ]);
    expect(container.textContent).not.toContain("Sign in again");
    expect(container.textContent).toContain("I couldn't reach the GitHub MCP server.");
  });

  it("replaces old failure and wait notices when a new attempt succeeds, regardless of fetch order", () => {
    setTranscript("old");
    const notice = { ...comment("notice", "Old recovery details."), authorType: "system" as const,
      metadata: { version: 1 as const, sourceRunId: "old", sections: [] } };
    const wait = { ...run("wait", "cancelled", 1), startedAt: null, errorCode: "execution_reconciliation_required" };
    const props = { comments: [notice, comment("response", "Saved the useful response.", "old")], onAdd: async () => {}, issueStatus: "in_progress" };
    render(<TaskChatThread {...props} linkedRuns={[run("old", "failed", 0), wait]} />);
    expect(container.textContent).toContain("Run failed");
    expect(container.textContent).toContain("Waiting to resume");
    for (const linkedRuns of [[run("new", "succeeded", 2), wait, run("old", "failed", 0)], [run("old", "failed", 0), wait, run("new", "succeeded", 2)]]) {
      render(<TaskChatThread {...props} linkedRuns={linkedRuns} />);
      expect(container.textContent).not.toContain("Run failed");
      expect(container.textContent).not.toContain("Waiting to resume");
      expect(container.textContent).not.toContain("Stopped");
      expect(container.querySelector('[data-testid="task-chat-system-notice"]')).toBeNull();
      expect(container.textContent).toContain("Saved the useful response.");
    }
  });

  it.each(["blocked", "in_progress"])("attaches authoritative owed-input Retry beneath the saved message (%s)", async issueStatus => {
    const retry = vi.fn();
    nativeTranscriptState.hydratedRunIds = new Set(["latest"]);
    transcriptState.hydratedRunIds = new Set(["latest"]);
    const person = { ...comment("owed-person", "Please continue my saved work"), authorType: "user" as const,
      authorAgentId: null, authorUserId: "board" };
    const interruption = { intentId: null, responsibility: "system" as const, state: "failed" as const,
      canRetry: true, nextRetryAt: null, userAction: null, sourceRunIds: ["latest"], observedRunId: "latest",
      unansweredCommentId: person.id };
    const props = { comments: [person], conversationMode: true, issueStatus, onAdd: async () => {},
      linkedRuns: [{ ...run("latest", "failed", 2), execution: { phase: "recovery_needed" as const,
        label: "Saved work recovered", cause: "native_predecessor_retirement_unproven", lastConfirmedActivityAt: null,
        retryAt: null, attempt: 2, maxAttempts: 2, recoveryOwner: null, nextAction: null, permittedActions: [],
        predecessorRunId: null, successorRunId: null } }],
      onRetryFailedRun: vi.fn(), onTryAgainNoLiveExecutionPath: retry };
    render(<TaskChatThread {...props} interruption={interruption} />);
    const button = container.querySelector<HTMLButtonElement>('[data-testid="task-execution-retry"]');
    expect(button).not.toBeNull();
    expect(container.textContent).toContain("Your message is saved.");
    await act(async () => { button!.click(); });
    expect(retry).toHaveBeenCalledTimes(1);
    render(<TaskChatThread {...props} interruption={{ ...interruption, state: "working", canRetry: false,
      unansweredCommentId: undefined }} />);
    expect(container.querySelector('[data-testid="task-execution-retry"]')).toBeNull();
  });

  it("keeps the latest failure actionable after hiding earlier errors", async () => {
    const retry = vi.fn();
    const linkedRuns = [run("new-failure", "failed", 2), run("old-failure", "failed", 0)];
    render(<TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="blocked" linkedRuns={linkedRuns} onRetryFailedRun={retry} />);
    expect(container.textContent?.match(/Run failed/g)).toHaveLength(1);
    const button = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-run-failed-try-again"]');
    expect(button).not.toBeNull();
    flushSync(() => button!.click());
    await Promise.resolve();
    expect(retry).toHaveBeenCalledExactlyOnceWith("new-failure");
  });

  it.each(["in_progress", "done"])("preserves a child's stop relay after parent work (%s)", (issueStatus) => {
    const relay = { ...comment("child-relay", "System relay: [Child task](/issues/child) transitioned to `blocked`."),
      authorType: "system" as const, authorAgentId: null };
    render(<TaskChatThread comments={[relay]} onAdd={async () => {}} issueStatus={issueStatus}
      linkedRuns={[run("parent-follow-up", "succeeded", 1)]} />);
    expect(container.querySelector('[data-thread-anchor="child-relay"]')).not.toBeNull();
    expect(container.textContent).toContain("Child task");
  });

  it("clears old notices as soon as a successor is live, before history refreshes", () => {
    const old = run("old", "failed", 0);
    const live = { ...run("live", "running", 1), id: "live", finishedAt: null,
      invocationSource: "on_demand", triggerDetail: null };
    render(<TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="in_progress"
      linkedRuns={[old]} activeRun={live} liveRuns={[live]} />);
    expect(container.textContent).not.toContain("Run failed");
    expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).toBeNull();
  });

  it("does not carry an old failure into a successful same-agent activity summary", () => {
    setTranscript("old");
    setTranscript("new");
    const response = comment("new-response", "The follow-up succeeded.", "new");
    response.createdAt = new Date("2025-01-01T10:01:20Z");
    render(<TaskChatThread comments={[comment("old-response", "Saved the useful response.", "old"), response]}
      onAdd={async () => {}} issueStatus="in_progress" linkedRuns={[run("old", "failed", 0), run("new", "succeeded", 1)]} />);
    expect(container.textContent).toContain("The follow-up succeeded.");
    expect(container.textContent).toContain("Worked");
    expect(container.textContent).not.toContain("Stopped");
    expect(container.textContent).not.toContain("Run failed");
  });
});

it.each([true, false])("interleaves browser sessions with their requests and preserves position on status updates (streamlined=%s)", (streamlined) => {
  streamlinedState.enabled = streamlined;
  const onOpenBrowser = vi.fn();
  const comments = [0, 2, 4].map((minute) => ({
    id: `comment-${minute}`, companyId: "company", issueId: "issue",
    authorType: "user" as const, authorAgentId: null, authorUserId: "board",
    body: `Request at minute ${minute}`, presentation: null, metadata: null,
    createdAt: new Date(`2026-09-29T12:0${minute}:00Z`), updatedAt: new Date(`2026-09-29T12:0${minute}:00Z`),
  }));
  const browsers: TaskBrowser[] = [1, 3].map((minute) => ({
    id: `browser-${minute}`, sessionId: `session-${minute}`, issueId: "issue",
    status: "idle" as const, runStatus: "completed" as const, progress: null,
    costCents: 0, error: null, idleDeadline: null, expiresAt: null,
    createdAt: `2026-09-29T12:0${minute}:00Z`,
  }));
  const show = (next = browsers) => render(<TaskChatThread comments={comments} browsers={next} onOpenBrowser={onOpenBrowser} threadHeader={<div>Task title</div>} onAdd={async () => {}} />);
  show();
  const anchors = () => Array.from(container.querySelectorAll('[data-thread-anchor]')).map(el => el.getAttribute('data-thread-anchor'));
  const expected = ['comment-0', 'browser:session-1', 'comment-2', 'browser:session-3', 'comment-4'];
  expect(anchors()).toEqual(expected);
  expect(container.querySelector('[data-testid="task-chat-thread-header"]')?.textContent).toBe("Task title");
  const row = container.querySelector('[data-thread-anchor="browser:session-1"]');
  act(() => row?.querySelector<HTMLButtonElement>('button')?.click());
  expect(onOpenBrowser).toHaveBeenCalledWith('browser-1');
  // Provider IDs can become available after startup; session identity stays put.
  show([{ ...browsers[0], id: 'provider-browser-1', status: 'closed' }, browsers[1]]);
  expect(anchors()).toEqual(expected);
  expect(container.querySelector('[data-thread-anchor="browser:session-1"]')).toBe(row);
  expect(row?.textContent).toContain("View session");
  act(() => row?.querySelector<HTMLButtonElement>('button')?.click());
  expect(onOpenBrowser).toHaveBeenLastCalledWith('provider-browser-1');
  render(<TaskChatThread comments={comments.slice(1)} browsers={browsers} hasOlderComments onAdd={async () => {}} />);
  expect(anchors()).toEqual(['comment-2', 'browser:session-3', 'comment-4']);
  show();
  expect(anchors()).toEqual(expected);
});

it.each([true, false])("defers hidden content until history is ready and keeps it mounted through refresh (mobile=%s)", async (mobile) => {
  sidebarState.isMobile = mobile;
  const props = {
    issueId: "coordinated-issue",
    comments: [],
    onAdd: async () => {},
  };
  render(<TaskChatThread {...props} initialHistoryPending />);
  expect(container.querySelector('[data-testid="mock-editor"]')).toBeNull();
  expect(container.querySelector('[aria-busy="true"]')).not.toBeNull();
  expect(Boolean(container.querySelector('.task-chat-history-pending'))).toBe(mobile);
  expect(container.querySelector('[data-testid="task-chat-composer-dock"]')?.hasAttribute("inert")).toBe(true);
  render(<TaskChatThread {...props} initialHistoryPending={false} />);
  const composer = container.querySelector('[data-testid="mock-editor"]');
  expect(composer).not.toBeNull();
  await settleThreadLayout();
  expect(container.querySelector('[aria-busy="false"]')).not.toBeNull();
  expect(container.querySelector('.task-chat-history-pending')).toBeNull();
  expect(container.querySelector('[data-testid="task-chat-composer-dock"]')?.hasAttribute("inert")).toBe(false);
  expect(container.querySelector('[data-testid="mock-editor"]')).toBe(composer);
  render(<TaskChatThread {...props} initialHistoryPending />);
  expect(
    container.querySelector('[data-testid="task-chat-history-loading"]'),
  ).toBeNull();
  expect(container.querySelector('[data-testid="mock-editor"]')).toBe(composer);
  expect(container.querySelector('.task-chat-history-pending')).toBeNull();
});

it.each([true, false])("coordinates compact cards before first reveal and retains content during refresh (mobile=%s)", async (mobile) => {
  sidebarState.isMobile = mobile;
  const props = { issueId: "cold-issue", compactHistory: true, comments: createLongThreadComments(), threadHeader: <h2>Saved task title</h2>, historyControl: <button>More messages</button>, onAdd: async () => {} };
  render(<TaskChatThread {...props} initialHistoryPending />);
  expect(container.querySelector('[data-testid="task-chat-history-loading"]')).not.toBeNull();
  expect(container.querySelector('[data-testid="task-chat-history-loading"]')?.textContent).not.toContain("Saved task title");
  render(<TaskChatThread {...props} initialHistoryPending={false} />);
  await settleThreadLayout();
  expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
  expect(container.textContent).toContain("Thread message 1");
  expect(container.textContent).toContain("Saved task title");
  expect(container.textContent).toContain("More messages");
  const editor = container.querySelector('[data-testid="mock-editor"]');
  expect(editor).not.toBeNull();
  render(<TaskChatThread {...props} initialHistoryPending />);
  expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
  expect(container.querySelector('[data-testid="mock-editor"]')).toBe(editor);
});

it.each([false, true])("waits for fonts but bounds a stalled request (stalled=%s)", async (stalled) => {
  const original = Object.getOwnPropertyDescriptor(document, "fonts");
  const fonts = { status: "loading" };
  Object.defineProperty(document, "fonts", { configurable: true, value: fonts });
  vi.useFakeTimers();
  try {
    render(<TaskChatThread issueId="font-readiness" comments={createLongThreadComments()} onAdd={async () => {}} />);
    await act(async () => { await vi.advanceTimersByTimeAsync(200); });
    expect(container.querySelector('[data-testid="task-chat-history-loading"]')).not.toBeNull();
    if (!stalled) fonts.status = "loaded";
    await act(async () => { await vi.advanceTimersByTimeAsync(stalled ? 3100 : 100); });
    expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-thread"] > [aria-busy="false"]')).not.toBeNull();
  } finally {
    if (original) Object.defineProperty(document, "fonts", original);
    else Reflect.deleteProperty(document, "fonts");
    vi.useRealTimers();
  }
});

it("keeps revealed history scrollable while metadata for another page is pending", async () => {
  function Readiness() { return <span data-testid="history-scroll-ready">{String(useTaskChatScrollNavigation().ready)}</span>; }
  const props = { issueId: "paged-chat", compactHistory: true, comments: createLongThreadComments(), onAdd: async () => {}, threadHeader: <Readiness /> };
  render(<TaskChatThread {...props} />);
  await settleThreadLayout();
  expect(container.querySelector('[data-testid="history-scroll-ready"]')?.textContent).toBe("true");
  render(<TaskChatThread {...props} initialHistoryPending />);
  expect(container.querySelector('[data-testid="history-scroll-ready"]')?.textContent).toBe("true");
});

it("waits for a same-task comment target before applying its scroll position without hiding the thread", async () => {
  function Readiness() { return <span data-testid="target-scroll-ready">{String(useTaskChatScrollNavigation().ready)}</span>; }
  const props = { issueId: "linked-task", compactHistory: true, comments: createLongThreadComments(), onAdd: async () => {}, threadHeader: <Readiness /> };
  const show = (hash: string, pending: boolean) => render(
    <TaskChatScrollNavigation.Provider value={{ key: hash || "initial", hash, restore: false }}>
      <TaskChatThread {...props} initialHistoryPending={pending} />
    </TaskChatScrollNavigation.Provider>,
  );
  show("", false);
  await settleThreadLayout();
  const editor = container.querySelector('[data-testid="mock-editor"]');
  show("#comment-older", true);
  expect(container.querySelector('[data-testid="target-scroll-ready"]')?.textContent).toBe("false");
  expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
  expect(container.querySelector('[data-testid="mock-editor"]')).toBe(editor);
  show("#comment-older", false);
  expect(container.querySelector('[data-testid="target-scroll-ready"]')?.textContent).toBe("true");
});

it("positions an available comment after the reveal deadline even if unrelated metadata is stalled", async () => {
  vi.useFakeTimers();
  try {
    function Readiness() { return <span data-testid="target-scroll-ready">{String(useTaskChatScrollNavigation().ready)}</span>; }
    render(<TaskChatScrollNavigation.Provider value={{ key: "available-target", hash: "#comment-comment-1", restore: false }}>
      <TaskChatThread issueId="available-target" comments={createLongThreadComments()} onAdd={async () => {}} initialHistoryPending threadHeader={<Readiness />} />
    </TaskChatScrollNavigation.Provider>);
    await act(async () => { await vi.advanceTimersByTimeAsync(15_000); });
    expect(container.querySelector('[data-testid="target-scroll-ready"]')?.textContent).toBe("true");
    expect(container.querySelector('[data-testid="mock-editor"]')).not.toBeNull();
  } finally { vi.useRealTimers(); }
});

it("bounds the scroll wait for a same-task target that never arrives", async () => {
  const props = { issueId: "stalled-target", comments: createLongThreadComments(), onAdd: async () => {} };
  function Readiness() { return <span data-testid="target-scroll-ready">{String(useTaskChatScrollNavigation().ready)}</span>; }
  const show = (hash: string, pending: boolean) => render(<TaskChatScrollNavigation.Provider value={{ key: hash || "initial", hash, restore: false }}>
    <TaskChatThread {...props} initialHistoryPending={pending} threadHeader={<Readiness />} />
  </TaskChatScrollNavigation.Provider>);
  show("", false);
  await settleThreadLayout();
  vi.useFakeTimers();
  try {
    show("#comment-unavailable", true);
    expect(container.querySelector('[data-testid="target-scroll-ready"]')?.textContent).toBe("false");
    await act(async () => { await vi.advanceTimersByTimeAsync(15_000); });
    expect(container.querySelector('[data-testid="target-scroll-ready"]')?.textContent).toBe("true");
    expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
  } finally { vi.useRealTimers(); }
});

it.each([0, 32_000, 100_000])("offers earlier output only when a single legacy run exceeds the compact window (%s bytes)", (logBytes) => {
  const onExpandHistory = vi.fn();
  if (logBytes > 32_000) transcriptState.truncatedRunIds.add("legacy-run");
  const props = {
    issueId: "single-legacy-run", comments: [], onAdd: async () => {}, onExpandHistory,
    linkedRuns: [{ runId: "legacy-run", agentId: "agent", status: "succeeded", adapterType: "claude_local", runtimeMode: "legacy" as const, createdAt: "2025-01-01T10:00:00Z", startedAt: "2025-01-01T10:00:00Z", logBytes }],
  };
  render(<TaskChatThread {...props} compactHistory />);
  expect(container.textContent).not.toContain("More messages");
  const outputControl = [...container.querySelectorAll("button")].find((button) => button.textContent === "More run output");
  expect(Boolean(outputControl)).toBe(logBytes > 32_000);
  expect(transcriptHookRuns.legacyReadLimits.at(-1)).toBe(32_000);
  if (outputControl) {
    act(() => outputControl.click());
    expect(onExpandHistory).toHaveBeenCalledOnce();
    render(<TaskChatThread {...props} compactHistory={false} />);
    expect(container.textContent).not.toContain("More run output");
    expect(transcriptHookRuns.legacyReadLimits.at(-1)).toBeUndefined();
  }
});

it("defers initial history for a saved conversation with its own draft key", () => {
  render(<TaskChatThread comments={[]} onAdd={async () => {}} issueId="saved-chat"
    conversationMode draftKey="agent-chat:company:saved-agent" initialHistoryPending />);
  expect(container.querySelector('[data-testid="mock-editor"]')).toBeNull();
  expect(container.querySelector('[data-testid="task-chat-composer-dock"]')?.hasAttribute("inert")).toBe(true);
});

it.each([true, false].flatMap(mobile => [false, true].map(firstMessage => ({ mobile, firstMessage }))))("keeps an upload attached when a conversation draft becomes a saved task (mobile=$mobile, firstMessage=$firstMessage)", async ({ mobile, firstMessage }) => {
  sidebarState.isMobile = mobile;
  let acknowledge!: () => void;
  const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>(() => firstMessage
    ? new Promise<void>(resolve => { acknowledge = resolve; }) : Promise.resolve());
  let resolveUpload!: (receipt: { id: string; contentPath: string; originalFilename: string }) => void;
  const onAttachImage = vi.fn().mockReturnValue(new Promise(resolve => { resolveUpload = resolve; }));
  const props = { comments: [], onAdd, onAttachImage, conversationMode: true, draftKey: "agent-chat:company:agent",
    issueAssigneeAgentId: "agent", agentMap: new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]]) };
  render(<TaskChatThread {...props} issueId="" />);
  await settleThreadLayout();
  if (firstMessage) {
    await act(async () => { editorCallbacks.change("Please check these notes."); });
    await act(async () => { container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click(); });
    expect(container.textContent).toContain("Starting");
  }
  const composer = container.querySelector('[data-testid="mock-editor"]');
  const input = container.querySelector<HTMLInputElement>('input[type="file"]')!;
  const file = new File(["notes"], "chat-notes.txt", { type: "text/plain" });
  Object.defineProperty(input, "files", { configurable: true, value: [file] });
  await act(async () => { input.dispatchEvent(new Event("change", { bubbles: true })); });
  expect(onAttachImage).toHaveBeenCalledExactlyOnceWith(file);
  expect(container.querySelector('[data-testid="task-chat-composer-attachments"]')?.textContent).toContain("chat-notes.txt");

  render(<TaskChatThread {...props} issueId="persisted-chat" initialHistoryPending />);
  expect(container.querySelector('[data-testid="mock-editor"]')).toBe(composer);
  expect(container.querySelector('[data-testid="task-chat-composer-attachments"]')?.textContent).toContain("chat-notes.txt");
  if (firstMessage) expect(container.textContent).toContain("Starting");
  else expect(onAdd).not.toHaveBeenCalled();
  const id = "9af8228f-0be7-45ae-a104-6fbe0af6f1d3";
  await act(async () => { resolveUpload({ id, contentPath: `/api/attachments/${id}/content`, originalFilename: file.name }); });
  render(<TaskChatThread {...props} issueId="persisted-chat" initialHistoryPending={false} />);
  await settleThreadLayout();
  const chip = container.querySelector('[data-testid="task-chat-composer-attachments"] [data-slot="attachment"]');
  expect(chip?.getAttribute("data-state")).toBe("done");
  if (firstMessage) {
    await act(async () => { acknowledge(); });
    expect(onAdd).toHaveBeenCalledTimes(1);
    return;
  }
  const send = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!;
  expect(send.disabled).toBe(false);
  await act(async () => { send.click(); });
  expect(onAdd).toHaveBeenCalledTimes(1);
  expect(onAdd.mock.calls[0]?.[0]).toBe(`[chat-notes.txt](/api/attachments/${id}/content)`);
  expect(onAdd.mock.calls[0]?.[3]).toEqual([id]);
});

it("does not let an older interruption hide a different live run's responder", () => {
  render(<TaskChatThread issueId="issue" issueStatus="in_progress" comments={[]} onAdd={async () => {}} onCancelRun={async () => {}}
    issueAssigneeAgentId="agent" agentMap={new Map([["agent", { id: "agent", name: "Current worker" } as Agent]])}
    activeRun={{ ...nativeRunningRun(), id: "current-run", runtimeMode: "legacy", adapterType: "codex_local",
      agentId: "agent", agentName: "Current worker" }}
    interruption={{ intentId: "old-intent", responsibility: "system", state: "failed", nextRetryAt: null,
      canRetry: true, userAction: null, sourceRunIds: ["previous-run"], observedRunId: "previous-run" }} />);
  expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBeNull();
  expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
});

it("shows activity during admission and clears it when the saved follow-up enters backoff", async () => {
  const pending = { id: "optimistic-recovery", companyId: "company", issueId: "issue", authorType: "user" as const,
    authorAgentId: null, authorUserId: "board", body: "Confirm the existing result.", presentation: null, metadata: null,
    createdAt: new Date(), updatedAt: new Date(), clientStatus: "pending" as const };
  const show = (accepted: boolean) => render(<TaskChatThread issueId="issue" issueStatus="blocked" executionBlocked
    comments={[{ ...pending, clientStatus: accepted ? "queued" : "pending" }]}
    interruption={accepted ? { intentId: "saved-input", responsibility: "system", state: "retry_scheduled",
      nextRetryAt: new Date(Date.now() + 30_000).toISOString(), canRetry: true, userAction: null,
      sourceRunIds: ["failed-run"], observedRunId: "failed-run" } : null}
    onAdd={async () => {}} issueAssigneeAgentId="agent"
    agentMap={new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]])} />);
  show(false);
  expect(container.textContent).toContain("Confirm the existing result.");
  expect(container.textContent).toContain("Working");
  expect(container.textContent).toContain("Getting ready");
  expect(container.textContent).not.toContain("Queued");
  show(true);
  expect(container.textContent).not.toContain("Thinking");
  expect(container.textContent).not.toContain("Getting ready");
  expect(container.textContent).not.toContain("Working");
});

it.each(["blocked", "todo"])("lets a server-held sent message replace startup optimism (%s)", async issueStatus => {
  streamlinedState.enabled = false;
  const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>().mockResolvedValue(undefined);
  const props = { issueId: "issue", companyId: "company", issueStatus, conversationMode: true,
    currentUserId: "board", issueAssigneeAgentId: "agent", onAdd, comments: [], onCancelRun: vi.fn().mockResolvedValue(undefined),
    agentMap: new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]]) };
  render(<TaskChatThread {...props} />);
  await act(async () => { editorCallbacks.change("Please check again."); });
  await act(async () => { container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click(); });
  expect(container.textContent).toContain("Starting");
  const saved = { id: "held-message", companyId: "company", issueId: "issue", authorType: "user" as const,
    authorUserId: "board", authorAgentId: null, body: "Please check again.", presentation: null, metadata: null,
    clientRequestId: onAdd.mock.calls[0]?.[4], createdAt: new Date(), updatedAt: new Date() };
  const message = "Paperclip can't confirm that the previous attempt stopped before it started work, so Retry can't continue from it. Your message is saved.";
  const queue: IssueQueuedCommentQueue = { issueId: "issue", queueId: "held-wake", state: "deferred", targetRunId: null,
    revision: "held-revision", protocol: "paperclip_runner_v1", steeringDisposition: "unsupported",
    entries: [{ comment: saved, position: 0, canEdit: true, canDiscard: true }],
    executionWait: { reason: "previous_execution_unverified", message } };
  const held = { ...props, comments: [saved], sentCommentIds: new Set([saved.id]), hiddenQueuedCommentIds: new Set([saved.id]), queuedCommentQueue: queue };
  render(<TaskChatThread {...held} />);
  expect(container.textContent).not.toMatch(/Starting|Preparing your reply/);
  expect(container.textContent?.split(message)).toHaveLength(2);
  const run = { ...nativeRunningRun(), agentId: "agent", agentName: "Worker",
    createdAt: new Date(Date.now() + 1000).toISOString(), startedAt: new Date(Date.now() + 1000).toISOString() };
  render(<TaskChatThread {...held} issueStatus="in_progress" activeRun={run} />);
  await settleThreadLayout();
  const liveStatus = container.querySelector('[data-testid="task-chat-status-line"]')?.textContent;
  expect(liveStatus).toMatch(/Starting|Working/);
  render(<TaskChatThread {...props} comments={[saved]} issueStatus="in_progress" activeRun={run} />);
  await settleThreadLayout();
  expect(container.querySelector('[data-testid="task-chat-status-line"]')?.textContent).toBe(liveStatus);
});

it.each((["task", "legacy"] as const).flatMap(surface =>
  ([null, "failed", "resolved"] as const).map(previousState => ({ surface, previousState })),
))("keeps $surface admission identity through an old $previousState projection and comment acknowledgement", async ({ surface, previousState }) => {
  let acknowledge!: () => void;
  const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>(() => new Promise<void>(resolve => { acknowledge = resolve; }));
  const refresh = vi.fn();
  const Component = surface === "task" ? TaskChatThread : IssueChatThread;
  const props = { comments: [], issueId: "issue", issueAssigneeAgentId: "agent", issueStatus: "todo", onAdd,
    onRefreshLatestComments: refresh,
    agentMap: new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]]) };
  render(<Component {...props}
    interruption={previousState ? { intentId: "previous-intent", responsibility: "system", state: previousState,
      nextRetryAt: null, canRetry: previousState === "failed", userAction: null,
      sourceRunIds: ["previous-run"], observedRunId: "previous-run" } : null}
    />);
  await act(async () => { editorCallbacks.change("Save this note."); });
  const send = surface === "task"
    ? container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')
    : [...container.querySelectorAll("button")].find(button => button.textContent === "Send");
  expect(send).toBeDefined();
  vi.useFakeTimers();
  try {
    await act(async () => { send!.click(); });
    expect(onAdd).toHaveBeenCalledTimes(1);
    expect(container.textContent).toContain("Working");
    expect(container.textContent).toContain("Getting ready");
    expect(container.textContent).not.toContain("Queued");
    const identity = container.querySelector('[data-testid="task-chat-agent-identity"]');
    render(<Component {...props} composerDisabledReason="Could not load task pause state." />);
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
    await act(async () => { await vi.advanceTimersByTimeAsync(10_000); });
    expect(container.textContent).toContain("Taking longer than usual");
    expect(refresh).toHaveBeenCalledTimes(1);
    await act(async () => { acknowledge(); });
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
    expect(container.textContent).toContain("Taking longer than usual");
    render(<Component {...props} interruption={{ intentId: "new-intent", responsibility: "system", state: "retry_scheduled",
      nextRetryAt: new Date(Date.now() + 30_000).toISOString(), canRetry: true, userAction: null,
      sourceRunIds: [], observedRunId: null }} />);
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBeNull();
  } finally {
    vi.useRealTimers();
  }
});

it("marks a message the server recorded as a /swarm request, and no other", () => {
  const comment = (id: string, body: string, nativeCommand?: "swarm") => ({ id, companyId: "company", issueId: "issue", authorType: "user" as const,
    authorAgentId: null, authorUserId: "board", body, presentation: null, metadata: null, ...(nativeCommand ? { nativeCommand } : {}),
    createdAt: new Date("2026-11-25T05:51:00Z"), updatedAt: new Date("2026-11-25T05:51:00Z") });
  render(<TaskChatThread comments={[comment("swarm", "Create u1.txt and u2.txt", "swarm"), comment("plain", "/swarm pasted as text")]}
    issueId="issue" issueStatus="done" onAdd={async () => {}} />);
  const markers = [...container.querySelectorAll('[data-testid="task-chat-swarm-marker"]')];
  expect(markers.map(marker => marker.textContent)).toEqual(["Swarm"]);
  expect(markers[0]!.closest("[data-conversation-message]")?.textContent).toContain("Create u1.txt and u2.txt");
});

it("explains a refused send under the composer until dismissed, and clears the optimistic Working row", async () => {
  let refuse!: (error: unknown) => void;
  const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>(() => new Promise<void>((_, reject) => { refuse = reject; }));
  const message = "Swarm is not available while the task is in Plan mode: helpers change files. Approve the plan first, then send /swarm.";
  render(<TaskChatThread comments={[]} issueId="issue" issueAssigneeAgentId="agent" currentAssigneeValue="agent:agent" issueStatus="todo" onAdd={onAdd}
    agentMap={new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]])} />);
  await act(async () => { editorCallbacks.change("do something"); });
  await act(async () => { container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click(); });
  // Sends stay instant: the Working row appears before the server answers.
  expect(container.textContent).toContain("Working");
  await act(async () => { refuse(new ApiError(message, 422, { error: message })); });
  expect(container.textContent).not.toContain("Working");
  const error = () => container.querySelector('[data-testid="task-chat-goal-error"]');
  expect(error()?.textContent).toBe(message);
  await act(async () => { container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-error-dismiss"]')!.click(); });
  expect(error()).toBeNull();
});

it.each((["task", "legacy"] as const).flatMap(surface =>
  ["done", "cancelled", "old-intent"].map(previous => ({ surface, previous })),
))("keeps $surface follow-up identity while $previous state catches up", async ({ surface, previous }) => {
  const Component = surface === "task" ? TaskChatThread : IssueChatThread;
  const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>().mockResolvedValue(undefined);
  const interruption = { intentId: "old-intent", responsibility: "system" as const, state: "working" as const,
    nextRetryAt: null, canRetry: false, userAction: null, sourceRunIds: ["old-run"], observedRunId: "old-run" };
  const props = { issueId: "issue", issueStatus: previous === "old-intent" ? "blocked" : previous,
    issueAssigneeAgentId: "agent", currentAssigneeValue: "agent:agent", onAdd, comments: [],
    interruption: previous === "old-intent" ? interruption : null,
    agentMap: new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]]) };
  render(<Component {...props} />);
  await act(async () => { editorCallbacks.change("Please check again."); });
  const send = surface === "task" ? container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')
    : [...container.querySelectorAll<HTMLButtonElement>('[data-testid="issue-chat-composer"] button')].find(button => button.textContent === "Send");
  await act(async () => { send!.click(); });
  expect(onAdd).toHaveBeenCalledTimes(1);
  const identity = container.querySelector('[data-testid="task-chat-agent-identity"]');
  expect(identity?.textContent).toBe("Worker");
  const saved = { id: "saved-message", companyId: "company", issueId: "issue", authorType: "user" as const,
    authorUserId: "board", authorAgentId: null, body: "Please check again.", presentation: null, metadata: null,
    clientRequestId: onAdd.mock.calls[0]?.[4], createdAt: new Date(), updatedAt: new Date() };
  render(<Component {...props} comments={[saved]}
    interruption={previous === "old-intent" ? { ...interruption, state: "resolved" } : null} />);
  expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
  render(<Component {...props} comments={[saved]} issueStatus="in_progress" interruption={null} />);
  expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
  if (surface === "task") {
    const run = { ...nativeRunningRun(), agentId: "agent", agentName: "Worker" };
    render(<Component {...props} comments={[saved]} issueStatus="in_progress" interruption={null} activeRun={run} />);
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
  }
});

it.each((["task", "legacy"] as const).flatMap(surface =>
  [-300_000, 0, 300_000].map(clockOffset => ({ surface, clockOffset })),
))("keeps an existing $surface thread's responder mounted with clock offset $clockOffset", async ({ surface, clockOffset }) => {
  const serverTime = new Date("2026-01-02T00:00:00Z").getTime();
  vi.spyOn(Date, "now").mockReturnValue(serverTime + clockOffset);
  const Component = surface === "task" ? TaskChatThread : IssueChatThread;
  let acknowledge!: () => void;
  const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>(() => new Promise<void>(resolve => { acknowledge = resolve; }));
  const prior = { id: "prior-reply", companyId: "company", issueId: "issue", authorType: "agent" as const,
    authorAgentId: "agent", authorUserId: null, body: "Here is the previous answer.", presentation: null, metadata: null,
    createdAt: new Date("2026-01-01"), updatedAt: new Date("2026-01-01") };
  const props = { issueId: "issue", issueStatus: "in_progress", currentUserId: "board", issueAssigneeAgentId: "agent", onAdd,
    comments: [prior], agentMap: new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]]) };
  render(<Component {...props} />);
  await act(async () => { editorCallbacks.change("Please check again."); });
  const send = surface === "task" ? container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')
    : [...container.querySelectorAll<HTMLButtonElement>('[data-testid="issue-chat-composer"] button')].find(button => button.textContent === "Send");
  await act(async () => { send!.click(); });
  expect(onAdd).toHaveBeenCalledTimes(1);
  if (surface === "task") {
    // The prior response stays mounted; submission adds no empty agent header.
    const priorIdentity = container.querySelector('[data-testid="task-chat-agent-identity"]');
    expect(priorIdentity?.textContent).toBe("Worker");
    expect(container.querySelectorAll('[data-testid="task-chat-agent-identity"]')).toHaveLength(1);
    const saved = { ...prior, id: "saved-message", authorType: "user" as const, authorAgentId: null, authorUserId: "board",
      body: "Please check again.", clientRequestId: onAdd.mock.calls[0]?.[4], createdAt: new Date(serverTime), updatedAt: new Date(serverTime) };
    render(<Component {...props} comments={[prior, saved]} />);
    await act(async () => { acknowledge(); });
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(priorIdentity);
    expect(container.querySelectorAll('[data-testid="task-chat-agent-identity"]')).toHaveLength(1);
    render(<Component {...props} comments={[prior, saved]} linkedRuns={[{
      runId: "new-run", agentId: "agent", status: "succeeded", createdAt: new Date(serverTime + 1), startedAt: new Date(serverTime + 1),
    }]} />);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
    return;
  }
  const identity = container.querySelectorAll('[data-testid="task-chat-agent-identity"]');
  const responder = identity[identity.length - 1];
  const avatar = responder?.querySelector("img");
  expect(responder?.textContent).toBe("Worker");
  expect(avatar).not.toBeNull();
  const saved = { ...prior, id: "saved-message", authorType: "user" as const, authorAgentId: null, authorUserId: "board",
    body: "Please check again.", clientRequestId: onAdd.mock.calls[0]?.[4], createdAt: new Date(serverTime), updatedAt: new Date(serverTime) };
  render(<Component {...props} comments={[prior, saved]} />);
  await act(async () => { acknowledge(); });
  expect(container.contains(responder)).toBe(true);
  expect(responder.querySelector("img")).toBe(avatar);
  render(<Component {...props} comments={[prior, saved]} linkedRuns={[{
    runId: "older-run", agentId: "agent", status: "succeeded", createdAt: "2026-01-01", startedAt: "2026-01-01",
  }]} />);
  expect(container.contains(responder)).toBe(true);
  render(<Component {...props} comments={[prior, saved]} linkedRuns={[{
    runId: "new-run", agentId: "agent", status: "succeeded", createdAt: new Date(serverTime + 1), startedAt: new Date(serverTime + 1),
  }]} />);
  expect(container.contains(responder)).toBe(false);
});

it.each((["task", "legacy"] as const).flatMap(surface => [
  ...(["paused", "pending_approval", "terminated"] as const).map(status => ({ surface, reason: status, status, orgChainHealth: undefined })),
  ...(["missing_manager", "terminated_ancestor", "cycle"] as const).map(reason => ({ surface, reason, status: "idle" as const,
    orgChainHealth: { status: "invalid_org_chain", reason } as Agent["orgChainHealth"] })),
]))("does not show startup work with $reason in $surface chat", async ({ surface, status, orgChainHealth }) => {
  const Component = surface === "task" ? TaskChatThread : IssueChatThread;
  const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>().mockResolvedValue(undefined);
  const agentMap = new Map([["agent", { id: "agent", name: "Worker", status, orgChainHealth, adapterType: "paperclip_runner" } as Agent]]);
  const props = { issueId: "issue", comments: [], issueStatus: "todo", issueAssigneeAgentId: "agent", agentMap, onAdd };
  render(<Component {...props} />);
  await act(async () => { editorCallbacks.change("Save a note for later."); });
  const send = surface === "task" ? container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')
    : [...container.querySelectorAll<HTMLButtonElement>('[data-testid="issue-chat-composer"] button')].find(button => button.textContent === "Send");
  await act(async () => { send!.click(); });
  expect(onAdd).toHaveBeenCalledTimes(1);
  expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBeNull();
  expect(container.textContent).not.toContain("Thinking");
  expect(container.textContent).not.toContain("Getting ready");
  expect(container.textContent).not.toContain("Taking longer than usual");
});

it.each([null, "previous-agent"].flatMap(previousAgentId => ["paperclip_runner", "process"].map(adapterType => ({ previousAgentId, adapterType }))))("keeps the selected responder mounted across reassignment, acknowledgement and $adapterType startup (previous=$previousAgentId)", async ({ previousAgentId, adapterType }) => {
  let acknowledge!: () => void;
  const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>(() => new Promise<void>(resolve => { acknowledge = resolve; }));
  const props = {
    issueId: "issue", issueStatus: "in_review", currentUserId: "board", comments: [], onAdd, enableReassign: true,
    suggestedAssigneeValue: "agent:next-agent",
    reassignOptions: [{ id: "agent:next-agent", label: "Next worker" }, { id: "agent:previous-agent", label: "Previous worker" }],
    agentMap: new Map([
      ["previous-agent", { id: "previous-agent", name: "Previous worker", adapterType: "paperclip_runner" } as Agent],
      ["next-agent", { id: "next-agent", name: "Next worker", adapterType } as Agent],
    ]),
  };
  render(<TaskChatThread {...props} issueAssigneeAgentId={previousAgentId} currentAssigneeValue={previousAgentId ? `agent:${previousAgentId}` : "user:board"} />);
  if (previousAgentId) {
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-assignee"]')!.click());
    await act(async () => document.querySelector('[data-assignee-identity="agent:next-agent"]')!.closest("button")!.click());
  }
  await act(async () => editorCallbacks.change("Please check this."));
  await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
  expect(onAdd.mock.calls[0]?.[2]).toEqual({ assigneeAgentId: "next-agent", assigneeUserId: null });
  const identity = container.querySelector('[data-testid="task-chat-agent-identity"]');
  expect(identity?.textContent).toBe("Next worker");
  const saved = { id: "saved-message", companyId: "company", issueId: "issue", authorType: "user" as const,
    authorAgentId: null, authorUserId: "board", body: "Please check this.", presentation: null, metadata: null,
    clientRequestId: onAdd.mock.calls[0]?.[4], createdAt: new Date(), updatedAt: new Date() };
  render(<TaskChatThread {...props} comments={[saved]} issueAssigneeAgentId="next-agent" currentAssigneeValue="agent:next-agent" />);
  await act(async () => acknowledge());
  expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
  expect(container.textContent).toContain("Working");
  expect(container.textContent).toContain("Getting ready");
  expect(container.textContent).not.toContain("Queued");
  // Choosing a recipient for the next draft does not change the sent request.
  await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-assignee"]')!.click());
  await act(async () => document.querySelector('[data-assignee-identity="agent:previous-agent"]')!.closest("button")!.click());
  expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
  const live = { ...nativeRunningRun(), runtimeMode: adapterType === "paperclip_runner" ? "native" as const : "legacy" as const, adapterType, agentId: "next-agent", agentName: "Next worker" };
  render(<TaskChatThread {...props} comments={[saved]} issueStatus="in_progress" issueAssigneeAgentId="next-agent" currentAssigneeValue="agent:next-agent" activeRun={live} liveRuns={[live]} />);
  expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
});

it("prepares comment-link history and its composer before reveal", async () => {
  const props = {
    issueId: "linked-issue",
    comments: createLongThreadComments(),
    onAdd: async () => {},
  };
  const show = (pending: boolean) => render(
    <TaskChatScrollNavigation.Provider value={{ key: "linked-entry", hash: "#comment-comment-1", restore: false }}>
      <TaskChatThread {...props} initialHistoryPending={pending} />
    </TaskChatScrollNavigation.Provider>,
  );
  show(true);
  const composer = container.querySelector('[data-testid="mock-editor"]');
  const row = container.querySelector('[data-thread-anchor="comment-1"]');
  expect(composer).not.toBeNull();
  expect(row).not.toBeNull();
  expect(row?.closest('[inert]')).not.toBeNull();
  show(false);
  await settleThreadLayout();
  expect(container.querySelector('[aria-busy="false"]')).not.toBeNull();
  expect(container.querySelector('[data-testid="mock-editor"]')).toBe(composer);
  expect(container.querySelector('[data-thread-anchor="comment-1"]')).toBe(row);
});

it.each(["offline", "reconnecting"] as const)("reveals a cached task header while history waits through %s and keeps it after recovery", async status => {
  const store = createConnectivityStore({ probe: () => new Promise(() => {}) });
  store.setBrowserOnline(false);
  if (status === "reconnecting") store.setBrowserOnline(true);
  const show = (pending: boolean) => render(<ConnectivityProvider store={store}>
    <TaskChatThread issueId="cached-task" comments={[]} onAdd={async () => {}} initialHistoryPending={pending}
      threadHeader={<h2>Cached task title</h2>} emptyMessage="No comments yet" />
  </ConnectivityProvider>);
  try {
    show(true);
    const header = container.querySelector('[data-testid="task-chat-thread-header"]');
    expect(header?.textContent).toContain("Cached task title");
    expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
    expect(container.textContent).toContain("Loading task history…");
    expect(container.textContent).not.toContain("No comments yet");
    await act(async () => { store.setBrowserOnline(true); store.reportSuccess(); });
    expect(container.querySelector('[data-testid="task-chat-thread-header"]')).toBe(header);
    expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
    show(false);
    await settleThreadLayout();
    expect(container.textContent).not.toContain("Loading task history…");
    expect(container.textContent).toContain("No comments yet");
  } finally { store.dispose(); }
});

it.each([true, false])("reveals saved conversation when initial history stalls (mobile=%s)", async (mobile) => {
  vi.useFakeTimers();
  try {
    sidebarState.isMobile = mobile;
    const props = {
      issueId: "stalled-issue",
      comments: [{
        id: "saved-comment", body: "An already saved reply.", runId: null,
        companyId: "company", issueId: "stalled-issue", authorType: "agent" as const,
        authorAgentId: "agent", authorUserId: null, presentation: null, metadata: null,
        createdAt: new Date("2025-01-01T10:00:20Z"), updatedAt: new Date("2025-01-01T10:00:20Z"),
      }],
      onAdd: async () => {},
    };
    render(<TaskChatThread {...props} initialHistoryPending />);
    expect(container.querySelector('[data-testid="mock-editor"]')).toBeNull();
    await act(async () => { await vi.advanceTimersByTimeAsync(14_999); });
    expect(container.querySelector('[data-testid="task-chat-history-loading"]')).not.toBeNull();
    await act(async () => { await vi.advanceTimersByTimeAsync(1); });
    const composer = container.querySelector('[data-testid="mock-editor"]');
    expect(composer).not.toBeNull();
    expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-history-content"]')?.hasAttribute("inert")).toBe(false);
    expect(container.querySelector('[data-testid="task-chat-composer-dock"]')?.hasAttribute("inert")).toBe(false);
    expect(container.textContent).toContain("An already saved reply.");
    expect(container.textContent).toContain("Some task history is still loading.");
    expect(container.querySelector('[data-testid="mock-editor"]')).toBe(composer);
    render(<TaskChatThread {...props} initialHistoryPending={false} />);
    expect(container.textContent).not.toContain("Some task history is still loading.");
    expect(container.querySelector('[data-testid="mock-editor"]')).toBe(composer);

    // A timeout on one task must not bypass coordination on the next task.
    render(<TaskChatThread {...props} issueId="next-issue" initialHistoryPending />);
    expect(container.querySelector('[data-testid="task-chat-history-loading"]')).not.toBeNull();
    await act(async () => { await vi.advanceTimersByTimeAsync(15_000); });
    expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
  } finally {
    vi.useRealTimers();
  }
});

describe.each(["legacy", "native"] as const)("%s task history readiness", (runtimeMode) => {
  const retryRun = {
    runId: "scheduled-run",
    runtimeMode,
    status: "scheduled_retry",
    agentId: "agent-1",
    adapterType: runtimeMode === "native" ? "paperclip_runner" : "codex_local",
    createdAt: "2026-08-25T18:00:00.000Z",
    startedAt: null,
  };

  beforeEach(() => {
    transcriptState.hydratedRunIds = new Set();
    nativeTranscriptState.hydratedRunIds = new Set();
  });

  it("opens saved compact replies without fetching their completed run and loads output on expansion", async () => {
    const props = {
      issueId: "saved-compact-task", compactHistory: true, onAdd: async () => {}, onExpandHistory: vi.fn(),
      linkedRuns: [{ ...retryRun, runId: "saved-run", status: "succeeded", startedAt: retryRun.createdAt }],
      comments: [{ ...createLongThreadComments()[3], id: "saved-answer", authorType: "agent" as const,
        authorAgentId: "agent-1", body: "Saved investigation result", runId: "saved-run" }],
    };
    render(<TaskChatThread {...props} initialHistoryPending />);
    expect(transcriptHookRuns.native.at(-1)).toEqual([]);
    expect(transcriptHookRuns.legacy.at(-1)).toEqual([]);
    render(<TaskChatThread {...props} initialHistoryPending={false} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Saved investigation result");
    expect(transcriptHookRuns.native.at(-1)).toEqual([]);
    expect(transcriptHookRuns.legacy.at(-1)).toEqual([]);
    const editor = container.querySelector('[data-testid="mock-editor"]');
    act(() => editorCallbacks.change("Keep this draft"));
    const output = [...container.querySelectorAll("button")].find(button => button.textContent === "More run output");
    expect(output).toBeDefined();
    act(() => output!.click());
    expect(props.onExpandHistory).toHaveBeenCalledOnce();
    render(<TaskChatThread {...props} compactHistory={false} />);
    expect((runtimeMode === "native" ? transcriptHookRuns.native : transcriptHookRuns.legacy).at(-1)).toMatchObject([{ id: "saved-run" }]);
    expect(container.querySelector('[data-testid="mock-editor"]')).toBe(editor);
    expect(editor?.textContent).toBe("Keep this draft");
  });

  it.each(["running", "failed", "no-reply", "placeholder", "chat", "yielded", "no-presentation", "progress"])("hydrates compact output when it is required (%s)", (scenario) => {
    const props = {
      issueId: "required-output", compactHistory: true, onAdd: async () => {}, onExpandHistory: vi.fn(),
      conversationMode: scenario === "chat",
      linkedRuns: [{ ...retryRun, runId: "saved-run", status: ["running", "failed"].includes(scenario) ? scenario : "succeeded", startedAt: retryRun.createdAt,
        resultJson: scenario === "yielded" ? { nativeResult: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded" } }
          : scenario === "no-presentation" ? { presentationDecision: { schema: "paperclip.run_presentation_decision.v1", commentId: null } }
          : scenario === "progress" ? { semanticToolReceipts: { progress: { operationId: "report_progress", result: { commentId: "saved-answer" } } } } : {} }],
      comments: scenario === "no-reply" ? [] : [{ ...createLongThreadComments()[3], id: "saved-answer", authorType: "agent" as const,
        authorAgentId: "agent-1", body: scenario === "placeholder" ? "Run completed. Agent did not post a summary comment this run (transcript withheld — see run log)." : "Saved investigation result", runId: "saved-run" }],
    };
    render(<TaskChatThread {...props} />);
    expect((runtimeMode === "native" ? transcriptHookRuns.native : transcriptHookRuns.legacy).at(-1)).toMatchObject([{ id: "saved-run" }]);
  });

  const transcriptHookCalls = () => runtimeMode === "native" ? transcriptHookRuns.native : transcriptHookRuns.legacy;
  const historyLoading = () => container.querySelector('[data-testid="task-chat-history-loading"]') !== null;
  // React commits the budget's state update when act() exits; the reveal then
  // needs a few more (fake) animation frames to confirm stable geometry.
  const passTranscriptBudget = async () => {
    await act(async () => { await vi.advanceTimersByTimeAsync(1); });
    for (let frame = 0; frame < 3; frame++) await act(async () => { await vi.advanceTimersByTimeAsync(50); });
  };

  it("reveals saved messages after the transcript budget and keeps a slow settled run behind a fixed control", async () => {
    vi.useFakeTimers();
    try {
      const props = {
        issueId: "slow-failed-run", compactHistory: true, onAdd: async () => {}, onExpandHistory: vi.fn(),
        linkedRuns: [{ ...retryRun, runId: "failed-run", status: "failed", startedAt: retryRun.createdAt }],
        comments: createLongThreadComments(),
      };
      render(<TaskChatThread {...props} />);
      expect(transcriptHookCalls().at(-1)).toMatchObject([{ id: "failed-run" }]);
      await act(async () => { await vi.advanceTimersByTimeAsync(INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS - 1); });
      expect(historyLoading()).toBe(true);
      await passTranscriptBudget();
      expect(historyLoading()).toBe(false);
      expect(container.textContent).toContain("Thread message 1");
      expect(container.querySelector('[data-testid="mock-editor"]')).not.toBeNull();
      expect(container.textContent).not.toContain("Some task history is still loading.");
      // The late transcript is no longer requested, so it cannot insert rows
      // above the reader; the output stays one click away.
      expect(transcriptHookCalls().at(-1)).toEqual([]);
      const output = [...container.querySelectorAll("button")].find(button => button.textContent === "More run output");
      expect(output).toBeDefined();
      act(() => output!.click());
      expect(props.onExpandHistory).toHaveBeenCalledOnce();
      render(<TaskChatThread {...props} compactHistory={false} />);
      expect(transcriptHookCalls().at(-1)).toMatchObject([{ id: "failed-run" }]);
    } finally { vi.useRealTimers(); }
  });

  it("reveals saved messages after the transcript budget while a live run keeps streaming", async () => {
    vi.useFakeTimers();
    try {
      const props = {
        issueId: "slow-live-run", compactHistory: true, onAdd: async () => {}, onExpandHistory: vi.fn(),
        linkedRuns: [{ ...retryRun, runId: "live-run", status: "running", startedAt: retryRun.createdAt }],
        comments: createLongThreadComments(),
      };
      render(<TaskChatThread {...props} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS - 1); });
      expect(historyLoading()).toBe(true);
      await passTranscriptBudget();
      expect(historyLoading()).toBe(false);
      expect(container.textContent).toContain("Thread message 1");
      expect(transcriptHookCalls().at(-1)).toMatchObject([{ id: "live-run" }]);
      // Finishing after the reveal keeps the visible transcript in place.
      render(<TaskChatThread {...props} linkedRuns={[{ ...props.linkedRuns[0], status: "succeeded" }]} />);
      expect(transcriptHookCalls().at(-1)).toMatchObject([{ id: "live-run" }]);
      expect(container.textContent).not.toContain("More run output");
    } finally { vi.useRealTimers(); }
  });

  it("keeps waiting for a settled transcript that would insert output when no compact control exists", async () => {
    vi.useFakeTimers();
    try {
      render(<TaskChatThread issueId="settled-full-history" onAdd={async () => {}} comments={createLongThreadComments()}
        linkedRuns={[{ ...retryRun, runId: "failed-run", status: "failed", startedAt: retryRun.createdAt }]} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS - 1); });
      await passTranscriptBudget();
      expect(historyLoading()).toBe(true);
      expect(transcriptHookCalls().at(-1)).toMatchObject([{ id: "failed-run" }]);
    } finally { vi.useRealTimers(); }
  });

  it("defers every slow settled run of a large compact task at the budget", async () => {
    vi.useFakeTimers();
    try {
      const linkedRuns = Array.from({ length: 300 }, (_, index) => ({
        ...retryRun, runId: `failed-run-${index}`, status: "failed",
        createdAt: new Date(Date.parse(retryRun.createdAt) + index * 60_000).toISOString(),
        startedAt: new Date(Date.parse(retryRun.createdAt) + index * 60_000).toISOString(),
      }));
      render(<TaskChatThread issueId="large-slow-task" compactHistory onAdd={async () => {}} onExpandHistory={vi.fn()}
        comments={createLongThreadComments()} linkedRuns={linkedRuns} />);
      expect(transcriptHookCalls().at(-1)?.length).toBeGreaterThan(0);
      await act(async () => { await vi.advanceTimersByTimeAsync(INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS - 1); });
      expect(historyLoading()).toBe(true);
      await passTranscriptBudget();
      expect(historyLoading()).toBe(false);
      expect(transcriptHookCalls().at(-1)).toEqual([]);
    } finally { vi.useRealTimers(); }
  });

  it("keeps the transcript budget when another transcript hydrates first", async () => {
    vi.useFakeTimers();
    try {
      const props = {
        issueId: "two-live-runs", compactHistory: true, onAdd: async () => {}, onExpandHistory: vi.fn(),
        linkedRuns: [
          { ...retryRun, runId: "fast-run", status: "running", startedAt: retryRun.createdAt },
          { ...retryRun, runId: "slow-run", status: "running", startedAt: retryRun.createdAt },
        ],
        comments: createLongThreadComments(),
      };
      render(<TaskChatThread {...props} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS - 100); });
      transcriptState.hydratedRunIds = new Set(["fast-run"]);
      nativeTranscriptState.hydratedRunIds = new Set(["fast-run"]);
      render(<TaskChatThread {...props} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(99); });
      expect(historyLoading()).toBe(true);
      // The budget still ends at its first deadline. It does not restart
      // because the fast transcript finished.
      await passTranscriptBudget();
      expect(historyLoading()).toBe(false);
      expect(transcriptHookCalls().at(-1)).toMatchObject([{ id: "fast-run" }, { id: "slow-run" }]);
    } finally { vi.useRealTimers(); }
  });

  it("keeps waiting for a live transcript that splits around a steering message", async () => {
    vi.useFakeTimers();
    try {
      const steering = {
        ...createLongThreadComments()[0], id: "steering-comment", body: "Change course now.",
        steeredIntoRunId: "live-run", conversationAnchorAt: new Date("2026-08-25T18:00:02.000Z"),
        createdAt: new Date("2026-08-25T18:00:02.000Z"), updatedAt: new Date("2026-08-25T18:00:02.000Z"),
      };
      render(<TaskChatThread issueId="steered-live-run" compactHistory onAdd={async () => {}} onExpandHistory={vi.fn()}
        comments={[...createLongThreadComments(), steering]}
        linkedRuns={[{ ...retryRun, runId: "live-run", status: "running", startedAt: retryRun.createdAt }]} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS - 1); });
      await passTranscriptBudget();
      // Its pre-steer output enters the main chronology above the steering
      // message, so revealing before it loads would move visible messages.
      expect(historyLoading()).toBe(true);
      expect(transcriptHookCalls().at(-1)).toMatchObject([{ id: "live-run" }]);
    } finally { vi.useRealTimers(); }
  });

  it("does not start the transcript budget while saved history is still loading", async () => {
    vi.useFakeTimers();
    try {
      const props = {
        issueId: "saved-history-first", compactHistory: true, onAdd: async () => {}, onExpandHistory: vi.fn(),
        linkedRuns: [{ ...retryRun, runId: "live-run", status: "running", startedAt: retryRun.createdAt }],
        comments: createLongThreadComments(),
      };
      render(<TaskChatThread {...props} initialHistoryPending />);
      await act(async () => { await vi.advanceTimersByTimeAsync(INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS * 3); });
      expect(historyLoading()).toBe(true);
      render(<TaskChatThread {...props} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(INITIAL_TRANSCRIPT_REVEAL_BUDGET_MS - 1); });
      expect(historyLoading()).toBe(true);
      await passTranscriptBudget();
      expect(historyLoading()).toBe(false);
    } finally { vi.useRealTimers(); }
  });

  it("retains a live transcript after the saved reply arrives", () => {
    const props = { issueId: "live-to-saved", compactHistory: true, onAdd: async () => {}, onExpandHistory: vi.fn(),
      linkedRuns: [{ ...retryRun, runId: "live-run", status: "running", startedAt: retryRun.createdAt }], comments: createLongThreadComments() };
    render(<TaskChatThread {...props} />);
    render(<TaskChatThread {...props} linkedRuns={[{ ...props.linkedRuns[0], status: "succeeded" }]}
      comments={[...props.comments, { ...props.comments[3], authorType: "agent", authorAgentId: "agent-1", runId: "live-run", body: "Just saved" }]} />);
    expect((runtimeMode === "native" ? transcriptHookRuns.native : transcriptHookRuns.legacy).at(-1)).toMatchObject([{ id: "live-run" }]);
  });

  it("reveals comments while a scheduled retry has no transcript to hydrate", async () => {
    renderThread({
      issueId: "issue-1",
      comments: createLongThreadComments(),
      onAdd: async () => {},
      linkedRuns: [retryRun],
    });
    await settleThreadLayout();

    expect(container.querySelector('[aria-busy="false"]')).not.toBeNull();
    expect(
      container.querySelector('[data-testid="task-chat-history-loading"]'),
    ).toBeNull();
    expect(
      container.querySelector('[data-thread-anchor="comment-1"]')?.closest("[inert]"),
    ).toBeNull();
    expect(container.textContent).toContain("Thread message 1");
  });

  it("does not delay the first reveal for an older run outside the loaded comment window", () => {
    renderThread({
      issueId: "issue-1",
      comments: createLongThreadComments(),
      onAdd: async () => {},
      linkedRuns: [{
        ...retryRun,
        runId: "older-run",
        status: "succeeded",
        createdAt: "2026-08-01T12:00:00.000Z",
        startedAt: "2026-08-01T12:00:00.000Z",
        finishedAt: "2026-08-01T12:01:00.000Z",
      }],
    });
    expect(container.querySelector('[aria-busy="false"]')).not.toBeNull();
  });

  it.each(["running", "succeeded"])(
    "reveals durable comments together with a %s run's initial history",
    async (status) => {
      const props = {
        issueId: "issue-1",
        comments: [...createLongThreadComments(), {
          ...createLongThreadComments()[3],
          id: "agent-answer",
          authorType: "agent" as const,
          authorAgentId: "agent-1",
          body: "Final saved reply",
          runId: "started-run",
          createdAt: new Date("2026-08-25T18:00:02.000Z"),
        }],
        onAdd: async () => {},
        linkedRuns: [
          retryRun,
          {
            ...retryRun,
            runId: "started-run",
            status,
            startedAt: "2026-08-25T18:00:00.000Z",
          },
        ],
      };
      render(<TaskChatThread {...props} />);
      expect(container.querySelector('[aria-busy="true"]')).not.toBeNull();
      expect(
        container.querySelector('[data-testid="task-chat-history-loading"]'),
      ).not.toBeNull();
      expect(container.textContent).not.toContain("Thread message 1");
      expect(container.querySelector('[data-thread-anchor="comment-1"]')).toBeNull();
      transcriptState.hydratedRunIds = new Set(["started-run"]);
      nativeTranscriptState.hydratedRunIds = new Set(["started-run"]);
      transcriptState.transcriptByRun.set("started-run", [{
        kind: "thinking", text: "Reasoning before the reply",
        ts: "2026-08-25T18:00:01.000Z",
      }]);
      nativeTranscriptState.transcriptByRun.set("started-run", [{
        kind: "assistant", text: "Reasoning before the reply", channel: "progress",
        ts: "2026-08-25T18:00:01.000Z",
      }]);
      render(<TaskChatThread {...props} />);
      await settleThreadLayout();

      expect(container.querySelector('[aria-busy="false"]')).not.toBeNull();
      expect(
        container.querySelector('[data-testid="task-chat-history-loading"]'),
      ).toBeNull();
      expect(container.querySelector('[data-thread-anchor="comment-1"]')?.closest('[inert]')).toBeNull();
      expect(container.textContent).toContain("Thread message 1");
      if (status === "succeeded" && runtimeMode === "native") {
        expect(container.textContent).toContain("Reasoning before the reply");
        expect(container.textContent).toContain("Final saved reply");
        expect(container.textContent!.indexOf("Reasoning before the reply")).toBeLessThan(
          container.textContent!.indexOf("Final saved reply"),
        );
      }
    },
  );
});

it("preserves the typed disposition notice through the task-chat adapter", () => {
  renderThread({
    comments: [{
      id: "typed-recovery", companyId: "company", issueId: "issue", authorType: "system", authorAgentId: null, authorUserId: null,
      body: "Unrelated prose", createdAt: new Date(), updatedAt: new Date(),
      presentation: { kind: "system_notice", title: "Different wording", tone: "warning", detailsDefaultOpen: false, density: "compact" },
      metadata: { version: 1, sections: [], recovery: { kind: "disposition_repair_escalated", actionId: "action", assigneeAgentId: "agent", attemptCount: 2, maxAttempts: 2, reason: "unchanged_source_state_exhausted" } },
    }],
    onAdd: async () => {},
    issueStatus: "blocked",
  });
  expect(container.querySelector('[data-testid="disposition-recovery-notice"]')).not.toBeNull();
  expect(container.textContent).toContain("Two automatic attempts");
  expect(container.textContent).not.toContain("Unrelated prose");
});

it("keeps an acknowledged optimistic bubble mounted with its canonical comment target", () => {
  const comment = {
    companyId: "company",
    issueId: "issue",
    authorAgentId: null,
    presentation: null,
    metadata: null,
    updatedAt: new Date("2026-09-09T12:00:00Z"),
    id: "optimistic-one",
    clientId: "optimistic-one",
    body: "Keep this message in place",
    authorType: "user" as const,
    authorUserId: "board",
    createdAt: new Date("2026-09-09T12:00:00Z"),
  };
  render(<TaskChatThread comments={[comment]} onAdd={async () => {}} />);
  const row = container.querySelector('[data-thread-anchor="optimistic-one"]');
  expect(row).not.toBeNull();
  renderThread({
    comments: [{ ...comment, id: "canonical-one" }],
    onAdd: async () => {},
  });
  expect(container.querySelector('[data-thread-anchor="optimistic-one"]')).toBe(
    row,
  );
  expect(row?.id).toBe("comment-canonical-one");
  expect(
    container.textContent?.match(/Keep this message in place/g),
  ).toHaveLength(1);
});

function fakeScrollGeometry(
  element: HTMLElement,
  { scrollHeight = 1000, clientHeight = 400, scrollTop = 600 } = {},
) {
  let currentScrollTop = scrollTop;
  Object.defineProperty(element, "scrollHeight", {
    value: scrollHeight,
    configurable: true,
  });
  Object.defineProperty(element, "clientHeight", {
    value: clientHeight,
    configurable: true,
  });
  Object.defineProperty(element, "scrollTop", {
    get: () => currentScrollTop,
    set: (value: number) => {
      currentScrollTop = value;
    },
    configurable: true,
  });
}

function planDocument(overrides: Partial<IssueDocument> = {}): IssueDocument {
  return {
    id: "document-plan",
    companyId: "company-1",
    issueId: "issue-1",
    key: "plan",
    title: "Plan",
    format: "markdown",
    body: "# Preview the Plan\n- Reuse the review card.\n- Stream live steps.\n- Reconcile the revision.",
    latestRevisionId: "revision-3",
    latestRevisionNumber: 3,
    createdByAgentId: "agent-1",
    createdByUserId: null,
    updatedByAgentId: "agent-1",
    updatedByUserId: null,
    lockedAt: null,
    lockedByAgentId: null,
    lockedByUserId: null,
    createdAt: new Date("2026-08-23T10:00:00.000Z"),
    updatedAt: new Date("2026-08-23T10:01:00.000Z"),
    ...overrides,
  };
}

function planReviewInteraction(
  status: "pending" | "accepted" | "expired" = "pending",
  revisionId = "revision-3",
  sourceRunId: string | null = "run-plan",
): IssueThreadInteraction {
  const isResolved = status !== "pending";
  return {
    id: "plan-review",
    companyId: "company-1",
    issueId: "issue-1",
    kind: "request_confirmation",
    title: "Review the Plan",
    summary: null,
    status,
    continuationPolicy: "wake_assignee",
    resolverPolicy: "anyone",
    requestedResolverPolicy: "anyone",
    effectiveResolverPolicy: "anyone",
    resolverPolicyProvenance: "inherited",
    effectiveResolverPolicySource: "requested",
    legacyResolverPolicyAliases: {
      requested: "board_or_agents",
      effective: "board_or_agents",
    },
    createdByAgentId: "agent-1",
    createdByUserId: null,
    sourceRunId,
    resolvedByAgentId: null,
    resolvedByUserId: isResolved ? "user-1" : null,
    createdAt: new Date("2026-08-23T10:01:01.000Z"),
    updatedAt: new Date("2026-08-23T10:01:01.000Z"),
    resolvedAt: isResolved ? new Date("2026-08-23T10:02:00.000Z") : null,
    payload: {
      version: 1,
      prompt: "Approve this Plan?",
      target: {
        type: "issue_document",
        issueId: "issue-1",
        documentId: "document-plan",
        key: "plan",
        revisionId,
        revisionNumber: 3,
        label: "Plan revision 3",
      },
    },
    result:
      status === "accepted"
        ? { outcome: "accepted" }
        : status === "expired"
          ? {
              outcome: "superseded_by_comment",
              commentId: "follow-up-comment",
            }
          : null,
  } as IssueThreadInteraction;
}

function questionInteraction(
  id: string,
  prompt: string,
  createdAt: string,
): IssueThreadInteraction {
  return {
    id,
    companyId: "company-1",
    issueId: "issue-1",
    kind: "ask_user_questions",
    title: prompt,
    status: "pending",
    continuationPolicy: "wake_assignee",
    resolverPolicy: "anyone",
    requestedResolverPolicy: "anyone",
    effectiveResolverPolicy: "anyone",
    resolverPolicyProvenance: "inherited",
    effectiveResolverPolicySource: "requested",
    legacyResolverPolicyAliases: {
      requested: "board_or_agents",
      effective: "board_or_agents",
    },
    createdByAgentId: "agent-1",
    createdByUserId: null,
    resolvedByAgentId: null,
    resolvedByUserId: null,
    createdAt: new Date(createdAt),
    updatedAt: new Date(createdAt),
    resolvedAt: null,
    payload: {
      version: 1,
      questions: [
        {
          id: `${id}-question`,
          prompt,
          selectionMode: "single",
          required: true,
          options: [
            { id: "yes", label: "Yes" },
            { id: "no", label: "No" },
          ],
        },
      ],
    },
    result: null,
  } as IssueThreadInteraction;
}

function createLongThreadComments() {
  return Array.from({ length: 4 }, (_, index) => ({
    id: `comment-${index + 1}`,
    companyId: "company-1",
    issueId: "issue-1",
    authorType: "user" as const,
    authorAgentId: null,
    authorUserId: "user-1",
    body: `Thread message ${index + 1}`,
    presentation: null,
    metadata: null,
    createdAt: new Date(`2026-08-15T12:0${index}:00.000Z`),
    updatedAt: new Date(`2026-08-15T12:0${index}:00.000Z`),
  }));
}

function assistantEntry(ts: string, text: string, channel: string) {
  return {
    kind: "assistant",
    ts: ts,
    text: text,
    channel: channel,
  };
}

function nativeRunningRun() {
  return {
    runModel: null,
    id: "native-run",
    runtimeMode: "native" as const,
    status: "running" as const,
    invocationSource: "issue" as const,
    triggerDetail: null,
    startedAt: "2026-08-25T18:00:00.000Z",
    finishedAt: null,
    createdAt: "2026-08-25T18:00:00.000Z",
    agentId: "agent-1",
    agentName: "Runner",
    adapterType: "paperclip_runner",
  };
}

function nativePlanRun(id: string): NonNullable<ComponentProps<typeof TaskChatThread>["activeRun"]> {
  return {
    id: id,
    status: "running",
    runModel: null,
    invocationSource: "issue",
    triggerDetail: null,
    startedAt: "2026-08-25T18:00:00.000Z",
    finishedAt: null,
    createdAt: "2026-08-25T18:00:00.000Z",
    agentId: "agent-1",
    agentName: "Runner",
    adapterType: "paperclip_runner",
    runtimeMode: "native",
  };
}

function renderThread(props: ComponentProps<typeof TaskChatThread>) {
  render(<TaskChatThread {...props} />);
}

describe("answer footer end-state ownership", () => {
  it("moves the blocked saved-message notice and its Retry into the failure footer once", async () => {
    const runId = "blocked-answer";
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, [
      { kind: "tool_call", ts: "2026-11-28T10:00:01Z", name: "Bash", toolUseId: "command", input: { command: "git status" } },
      { kind: "run_terminal", ts: "2026-11-28T10:03:38Z", runState: "failed", turnState: "failed", disposition: "blocked" },
    ]);
    const retry = vi.fn();
    renderThread({ issueId: "issue", companyId: "company", conversationMode: true, issueStatus: "blocked", onAdd: async () => {}, onTryAgainNoLiveExecutionPath: retry, onRetryFailedRun: retry,
      comments: [{ id: "request", companyId: "company", issueId: "issue", authorType: "user", authorUserId: "person", authorAgentId: null,
        body: "Check the release notes.", presentation: null, metadata: null, createdAt: new Date("2026-11-28T10:00:00Z"), updatedAt: new Date("2026-11-28T10:00:00Z") }],
      linkedRuns: [{ runId, runtimeMode: "native", adapterType: "paperclip_runner", status: "failed", agentId: "agent-1", agentName: "Assistant",
        createdAt: "2026-11-28T10:00:00Z", startedAt: "2026-11-28T10:00:00Z", finishedAt: "2026-11-28T10:03:38Z" }] });
    await settleThreadLayout();
    const footer = container.querySelector('[data-testid="task-chat-answer-footer"]');
    const wording = "Couldn’t finish this attempt. Your message is saved.";
    expect(footer?.textContent).toContain(wording);
    expect(container.textContent?.split(wording)).toHaveLength(2);
    expect(container.textContent).not.toContain("Couldn't finish after");
    expect(container.textContent).not.toContain("Run failed");
    await act(async () => (footer?.querySelector('[data-testid="task-execution-retry"]') as HTMLButtonElement).click());
    expect(retry).toHaveBeenCalledOnce();
  });

  it("retains a stopped-before-anything answer exactly once after reload", async () => {
    const runId = "early-person-stop";
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.terminalHydratedRunIds = new Set([runId]);
    transcriptState.hydratedRunIds = new Set([runId]);
    renderThread({ issueId: "issue", companyId: "company", conversationMode: true, comments: [], onAdd: async () => {}, issueStatus: "in_progress",
      linkedRuns: [{ runId, runtimeMode: "native", adapterType: "paperclip_runner", status: "cancelled", agentId: "agent-1", agentName: "Assistant",
        createdAt: "2026-11-28T10:00:00Z", startedAt: "2026-11-28T10:00:00Z", finishedAt: "2026-11-28T10:00:09Z",
        resultJson: { personStop: { returned: [] } } }] });
    await settleThreadLayout();
    expect(container.querySelectorAll('[data-testid="task-chat-answer-footer"]')).toHaveLength(1);
    expect(container.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent).toBe("Stopped after 9s");
    expect(container.textContent?.match(/Stopped/g)).toHaveLength(1);
    expect(container.querySelector('[aria-label="Copy message"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
  });
});

describe("sent message before run creation", () => {
  it("shows Starting from the Retry press until its run exists, without a runless header", async () => {
    sidebarState.isMobile = true;
    const pressedAt = Date.parse("2026-11-28T10:00:00Z");
    vi.spyOn(Date, "now").mockReturnValue(pressedAt);
    const props: ComponentProps<typeof TaskChatThread> = { issueId: "issue", companyId: "company",
      comments: [{ id: "request", companyId: "company", issueId: "issue", authorType: "user", authorAgentId: null,
        authorUserId: "person", body: "Review the release notes.", presentation: null, metadata: null,
        createdAt: new Date(pressedAt - 60_000), updatedAt: new Date(pressedAt - 60_000) }],
      onAdd: async () => {}, issueStatus: "blocked", conversationMode: true, currentUserId: "person",
      issueAssigneeAgentId: "agent", agentMap: new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]]),
      interruption: { intentId: "retry", responsibility: "system", state: "failed", canRetry: true, unansweredCommentId: "request",
        nextRetryAt: null, userAction: null, sourceRunIds: [], observedRunId: null } };
    const retry = vi.fn(() => render(<TaskChatThread {...props} retryPreparing onTryAgainNoLiveExecutionPath={retry} />));
    render(<TaskChatThread {...props} onTryAgainNoLiveExecutionPath={retry} />);
    await settleThreadLayout();
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-execution-retry"]')!.click());
    expect(retry).toHaveBeenCalledOnce();
    const line = container.querySelector('[data-testid="task-chat-status-line"]');
    expect(line?.textContent).toBe("Starting0s");
    expect(line?.querySelector('[role="img"]')?.getAttribute("aria-label")).toBe("Worker");
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBeNull();
    vi.spyOn(Date, "now").mockReturnValue(pressedAt + 4_000);
    render(<TaskChatThread {...props} retryPreparing onTryAgainNoLiveExecutionPath={retry} />);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBe(line);
    expect(line?.textContent).toBe("Starting4s");
    render(<TaskChatThread {...props} issueStatus="in_progress" interruption={{ ...props.interruption!, state: "retry_scheduled" }} />);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBe(line);
    expect(line?.textContent).toBe("Starting4s");
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBeNull();
    const run = { ...nativeRunningRun(), agentId: "agent" };
    render(<TaskChatThread {...props} issueStatus="in_progress" activeRun={run} retryPreparing onCancelRun={async () => {}} />);
    await settleThreadLayout();
    expect(container.querySelectorAll('[data-testid="task-chat-status-line"]')).toHaveLength(1);
    const runLine = container.querySelector('[data-testid="task-chat-status-line"]');
    expect(runLine?.getAttribute("data-clock-key")).toContain(run.id);
    const runText = runLine?.textContent;
    render(<TaskChatThread {...props} issueStatus="in_progress" activeRun={run} onCancelRun={async () => {}} />);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBe(runLine);
    expect(runLine?.textContent).toBe(runText);
  });

  it("replaces Retry startup with the failed attempt's red footer and Retry, leaving no Starting", async () => {
    sidebarState.isMobile = true;
    const pressedAt = Date.parse("2026-11-28T10:00:00Z");
    vi.spyOn(Date, "now").mockReturnValue(pressedAt);
    const question = { id: "request", companyId: "company", issueId: "issue", authorType: "user" as const,
      authorAgentId: null, authorUserId: "person", body: "Review the release notes.", presentation: null, metadata: null,
      createdAt: new Date(pressedAt - 60_000), updatedAt: new Date(pressedAt - 60_000) };
    const props: ComponentProps<typeof TaskChatThread> = { issueId: "issue", companyId: "company", comments: [question],
      onAdd: async () => {}, issueStatus: "blocked", conversationMode: true, currentUserId: "person",
      issueAssigneeAgentId: "agent", agentMap: new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]]),
      interruption: { intentId: "retry", responsibility: "system", state: "failed", canRetry: true, unansweredCommentId: question.id,
        nextRetryAt: null, userAction: null, sourceRunIds: [], observedRunId: null } };
    const retry = vi.fn(() => render(<TaskChatThread {...props} retryPreparing onTryAgainNoLiveExecutionPath={retry} />));
    render(<TaskChatThread {...props} onTryAgainNoLiveExecutionPath={retry} />);
    await settleThreadLayout();
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-execution-retry"]')!.click());
    expect(container.querySelector('[data-testid="task-chat-status-line"]')?.textContent).toBe("Starting0s");
    expect(container.querySelector('[data-testid="task-chat-status-avatar"] [role="img"]')?.getAttribute("aria-label")).toBe("Worker");
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBeNull();
    const run = { ...nativeRunningRun(), id: "retry-attempt", agentId: "agent", agentName: "Worker",
      createdAt: new Date(pressedAt + 1_000).toISOString(), startedAt: new Date(pressedAt + 1_000).toISOString() };
    const tool = { kind: "tool_call", ts: new Date(pressedAt + 2_000).toISOString(), name: "Bash", toolUseId: "command", input: { command: "git status" } };
    nativeTranscriptState.hydratedRunIds = new Set([run.id]);
    nativeTranscriptState.transcriptByRun.set(run.id, [tool]);
    const comments = [{ ...question, consumedByRunId: run.id }];
    render(<TaskChatThread {...props} comments={comments} issueStatus="in_progress" activeRun={run} onCancelRun={async () => {}} />);
    await settleThreadLayout();
    nativeTranscriptState.transcriptByRun.set(run.id, [tool,
      { kind: "run_terminal", ts: new Date(pressedAt + 6_000).toISOString(), runState: "failed", turnState: "failed", disposition: "blocked" }]);
    nativeTranscriptState.terminalHydratedRunIds = new Set([run.id]);
    vi.spyOn(Date, "now").mockReturnValue(pressedAt + 6_000);
    render(<TaskChatThread {...props} comments={comments} activeRun={null}
      linkedRuns={[{ ...run, runId: run.id, status: "failed", runtimeMode: "native", finishedAt: new Date(pressedAt + 6_000).toISOString() }]}
      interruption={{ ...props.interruption!, observedRunId: run.id, sourceRunIds: [run.id] }}
      onRetryFailedRun={retry} onTryAgainNoLiveExecutionPath={retry} />);
    await settleThreadLayout();
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
    expect(container.textContent).not.toContain("Starting");
    const footer = container.querySelector('[data-testid="task-chat-answer-footer"]');
    expect(footer?.textContent).toContain("Couldn’t finish this attempt. Your message is saved.");
    expect(footer?.querySelector('.text-destructive')).not.toBeNull();
    expect(footer?.querySelector<HTMLButtonElement>('[data-testid="task-execution-retry"]')?.disabled).toBe(false);
  });

  it.each(["working", "retry_scheduled"] as const)("shows Starting for a runless %s interruption without a header", async state => {
    const startedAt = Date.parse("2026-11-28T10:00:00Z");
    vi.spyOn(Date, "now").mockReturnValue(startedAt);
    const props: ComponentProps<typeof TaskChatThread> = { comments: [], onAdd: async () => {}, issueStatus: "in_progress",
      issueAssigneeAgentId: "agent", agentMap: new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]]),
      interruption: { intentId: "retry", responsibility: "system", state, canRetry: false,
        nextRetryAt: null, userAction: null, sourceRunIds: [], observedRunId: null } };
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    const line = container.querySelector('[data-testid="task-chat-status-line"]');
    expect(line?.textContent).toBe("Starting0s");
    expect(line?.querySelector('[role="img"]')?.getAttribute("aria-label")).toBe("Worker");
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBeNull();
    vi.spyOn(Date, "now").mockReturnValue(startedAt + 7_000);
    render(<TaskChatThread {...props} />);
    expect(line?.textContent).toBe("Starting7s");
    render(<TaskChatThread {...props} interruption={{ ...props.interruption!, state: "resolved" }} />);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
  });

  it.each(["working", "retry_scheduled"] as const)("keeps a newer send clock when an old %s interruption arrives", async state => {
    const sentAt = Date.parse("2026-11-28T10:00:00Z");
    vi.spyOn(Date, "now").mockReturnValue(sentAt);
    const old = { id: "old-send", companyId: "company", issueId: "issue", authorType: "user" as const,
      authorAgentId: null, authorUserId: "board", body: "Previous request.", consumedByRunId: "old-run", presentation: null, metadata: null,
      createdAt: new Date(sentAt - 60_000), updatedAt: new Date(sentAt - 60_000) };
    const props: ComponentProps<typeof TaskChatThread> = { comments: [old], onAdd: async () => {}, issueStatus: "in_progress", conversationMode: true,
      issueAssigneeAgentId: "agent", agentMap: new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]]),
      linkedRuns: [{ runId: "old-run", agentId: "agent", status: "succeeded", createdAt: old.createdAt, startedAt: old.createdAt }],
      interruption: { intentId: "old-recovery", responsibility: "system", state: "resolved", canRetry: false,
        nextRetryAt: null, userAction: null, sourceRunIds: ["old-run"], observedRunId: "old-run" } };
    render(<TaskChatThread {...props} />);
    await act(async () => editorCallbacks.change("Next request."));
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
    const line = container.querySelector('[data-testid="task-chat-status-line"]');
    expect(line?.textContent).toBe("Starting0s");
    vi.spyOn(Date, "now").mockReturnValue(sentAt + 4_000);
    render(<TaskChatThread {...props} interruption={{ ...props.interruption!, state }} />);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBe(line);
    expect(line?.textContent).toBe("Starting4s");
    expect(line?.getAttribute("data-clock-key")).toBe(`send:${sentAt}`);
  });

  it("starts the next send before its optimistic comment replaces the previous request", async () => {
    const sentAt = Date.parse("2026-11-28T10:00:00Z");
    vi.spyOn(Date, "now").mockReturnValue(sentAt);
    const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>().mockResolvedValue(undefined);
    const old = { id: "old-send", companyId: "company", issueId: "issue", authorType: "user" as const,
      authorAgentId: null, authorUserId: "board", body: "Previous request.", consumedByRunId: "old-run", presentation: null, metadata: null,
      createdAt: new Date(sentAt - 60_000), updatedAt: new Date(sentAt - 60_000) };
    render(<TaskChatThread comments={[old]} onAdd={onAdd} issueStatus="in_progress" conversationMode
      issueAssigneeAgentId="agent" agentMap={new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]])}
      linkedRuns={[{ runId: "old-run", agentId: "agent", status: "succeeded", createdAt: old.createdAt, startedAt: old.createdAt }]} />);
    await act(async () => editorCallbacks.change("Next request."));
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
    expect(onAdd).toHaveBeenCalledOnce();
    expect(container.querySelector('[data-testid="task-chat-status-line"]')?.textContent).toBe("Starting0s");
  });

  it.each([true, false])("uses the saved send clock only while a runless message is pending (%s)", async pending => {
    const sentAt = Date.parse("2026-11-28T10:00:00Z");
    vi.spyOn(Date, "now").mockReturnValue(sentAt + 7_000);
    const comment = { id: "pending-send", companyId: "company", issueId: "issue", authorType: "user" as const,
      authorAgentId: null, authorUserId: "board", body: "Review the release notes.", presentation: null, metadata: null,
      clientStatus: pending ? "pending" as const : undefined, createdAt: new Date(sentAt), updatedAt: new Date(sentAt) };
    render(<TaskChatThread comments={[comment]} onAdd={async () => {}} issueStatus="in_progress"
      issueAssigneeAgentId="agent" agentMap={new Map([["agent", { id: "agent", name: "Worker", adapterType: "paperclip_runner" } as Agent]])} />);
    await settleThreadLayout();
    const line = container.querySelector('[data-testid="task-chat-status-line"]');
    expect(line?.textContent ?? null).toBe(pending ? "Starting7s" : null);
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBeNull();
  });

  it.each([false, true])("shows Starting with the addressed avatar, but no runless header (reassigned=%s)", async reassigned => {
    let acknowledge!: () => void;
    const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>(() => new Promise<void>(resolve => { acknowledge = resolve; }));
    const sentAt = Date.parse("2026-11-28T10:00:00Z");
    vi.spyOn(Date, "now").mockReturnValue(sentAt);
    const recipient = reassigned ? "next-agent" : "agent";
    const agentMap = new Map(["agent", "next-agent"].map(id => [id, {
      id, name: id === "agent" ? "Worker" : "Next worker", adapterType: "paperclip_runner",
    } as Agent]));
    const props: ComponentProps<typeof TaskChatThread> = { issueId: "issue", comments: [], onAdd,
      issueStatus: "in_progress", conversationMode: !reassigned, currentUserId: "board", issueAssigneeAgentId: "agent", agentMap,
      currentAssigneeValue: "agent:agent", enableReassign: reassigned,
      reassignOptions: [{ id: "agent:agent", label: "Worker" }, { id: "agent:next-agent", label: "Next worker" }],
      onCancelRun: async () => {} };
    render(<TaskChatThread {...props} />);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
    if (reassigned) {
      await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-assignee"]')!.click());
      await act(async () => document.querySelector('[data-assignee-identity="agent:next-agent"]')!.closest("button")!.click());
    }
    await act(async () => editorCallbacks.change("Review the release notes."));
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
    const line = container.querySelector('[data-testid="task-chat-status-line"]');
    expect(line?.textContent).toBe("Starting0s");
    const avatar = line?.querySelector('[data-testid="task-chat-status-avatar"]');
    expect(avatar?.querySelector('[role="img"]')?.getAttribute("aria-label")).toBe(agentMap.get(recipient)?.name);
    expect(avatar?.querySelector("img")).not.toBeNull();
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBeNull();
    const saved = { id: "saved-send", companyId: "company", issueId: "issue", authorType: "user" as const,
      authorAgentId: null, authorUserId: "board", body: "Review the release notes.", presentation: null, metadata: null,
      clientRequestId: onAdd.mock.calls[0]?.[4], createdAt: new Date(sentAt), updatedAt: new Date(sentAt) };
    vi.spyOn(Date, "now").mockReturnValue(sentAt + 4_000);
    render(<TaskChatThread {...props} comments={[saved]} issueAssigneeAgentId={recipient} currentAssigneeValue={`agent:${recipient}`} />);
    await act(async () => acknowledge());
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBe(line);
    expect(line?.textContent).toBe("Starting4s");
    expect(line?.querySelector('[data-testid="task-chat-status-avatar"]')).toBe(avatar);
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBeNull();
    if (reassigned) {
      await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-assignee"]')!.click());
      await act(async () => document.querySelector('[data-assignee-identity="agent:agent"]')!.closest("button")!.click());
      expect(line?.querySelector('[data-testid="task-chat-status-avatar"]')).toBe(avatar);
    }
    const run = { ...nativeRunningRun(), agentId: recipient, agentName: agentMap.get(recipient)!.name,
      createdAt: new Date(sentAt + 2_000).toISOString(), startedAt: new Date(sentAt + 2_000).toISOString() };
    render(<TaskChatThread {...props} comments={[{ ...saved, consumedByRunId: run.id }]} activeRun={run} />);
    await settleThreadLayout();
    expect(container.querySelectorAll('[data-testid="task-chat-status-line"]')).toHaveLength(1);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')?.textContent).toBe("Starting4s");
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBeNull();
  });
});

describe("one dock status through the current-run lifecycle", () => {
  const run = nativeRunningRun();
  const sentAt = Date.parse(run.createdAt) - 2_000;
  const send = { id: "first-send", companyId: "company", issueId: "issue", authorType: "user" as const,
    authorUserId: "board", authorAgentId: null, body: "Review the release notes.", consumedByRunId: run.id,
    presentation: null, metadata: null, createdAt: new Date(sentAt), updatedAt: new Date(sentAt) };
  const reason = { kind: "thinking", ts: new Date(sentAt + 3_000).toISOString(), text: "Checking the release notes before answering.", delta: true };
  const tool = { kind: "tool_call", ts: new Date(sentAt + 4_000).toISOString(), name: "Bash", toolUseId: "command", input: { command: "git status --short" } };
  const answer = { kind: "assistant", ts: new Date(sentAt + 6_000).toISOString(), channel: "final", text: "The release is ready for review.", delta: true };
  const props: ComponentProps<typeof TaskChatThread> = { issueId: "issue", companyId: "company", conversationMode: true,
    issueStatus: "in_progress", currentUserId: "board", comments: [send], activeRun: run,
    onAdd: async () => {}, onCancelRun: async () => {} };

  it.each([
    { phase: "preparing", entries: [], label: "Starting", header: false },
    { phase: "thinking", entries: [reason], label: "Thinking", header: true },
    { phase: "tool", entries: [tool], label: "Running a command", header: true },
    { phase: "writing", entries: [answer], label: "Writing the answer", header: true },
  ])("uses one status line and a content-gated header during $phase", async ({ entries, label, header }) => {
    vi.spyOn(Date, "now").mockReturnValue(sentAt + 9_000);
    nativeTranscriptState.transcriptByRun.set(run.id, entries);
    nativeTranscriptState.hydratedRunIds = new Set([run.id]);
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    const line = container.querySelector('[data-testid="task-chat-status-line"]');
    expect(line?.textContent).toBe(`${label}9s`);
    expect(container.textContent?.split(label)).toHaveLength(2);
    expect(container.querySelectorAll('[data-testid="task-chat-status-line"]')).toHaveLength(1);
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-current-activity"]')).toBeNull();
    expect(Boolean(container.querySelector('[data-testid="task-chat-runner-identity-row"]'))).toBe(header);
    expect(container.querySelectorAll('.task-chat-status-shimmer')).toHaveLength(1);
  });

  it("keeps the send clock and dock node across steps and an accepted steer, then removes it on finish", async () => {
    vi.spyOn(Date, "now").mockReturnValue(sentAt + 9_000);
    nativeTranscriptState.hydratedRunIds = new Set([run.id]);
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    const line = container.querySelector('[data-testid="task-chat-status-line"]');
    for (const [index, entries] of [[reason], [tool], [answer]].entries()) {
      nativeTranscriptState.transcriptByRun.set(run.id, entries);
      vi.spyOn(Date, "now").mockReturnValue(sentAt + 10_000 + index * 10_000);
      render(<TaskChatThread {...props} />);
      expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBe(line);
      expect(line?.querySelector('[aria-label="Elapsed run time"]')?.textContent).toBe(`${10 + index * 10}s`);
    }
    const steer = { ...send, id: "steer", consumedByRunId: null, steeredIntoRunId: run.id,
      body: "Also check the changelog.", createdAt: new Date(sentAt + 35_000) };
    vi.spyOn(Date, "now").mockReturnValue(sentAt + 40_000);
    nativeTranscriptState.transcriptByRun.set(run.id, [tool]);
    render(<TaskChatThread {...props} comments={[send, steer]} />);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBe(line);
    expect(line?.querySelector('[aria-label="Elapsed run time"]')?.textContent).toBe("40s");
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    render(<TaskChatThread {...props} activeRun={null} issueStatus="done" linkedRuns={[{ ...run, runId: run.id, status: "succeeded", finishedAt: new Date(sentAt + 45_000) }]} />);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
  });

});

describe("TaskChatThread draft pass-through", () => {
  it.each(["original", "changed"])("groups PAP-2525 native image uploads with %s receipt wording", async (wording) => {
    const comment = (id: string, body: string, runId?: string) => ({
      id, body, companyId: "company", issueId: "issue", authorType: "agent" as const, authorAgentId: "agent", authorUserId: null,
      createdByRunId: runId ?? null, createdAt: new Date("2026-11-06T13:32:00Z"), updatedAt: new Date("2026-11-06T13:32:00Z"),
      metadata: null, presentation: null,
    });
    type Props = ComponentProps<typeof TaskChatThread>;
    const workProducts = [1, 2].map(n => ({
      id: `image-${n}`, type: "artifact", provider: "paperclip", title: `Screen ${n}`, status: "active", reviewState: "none", healthStatus: "unknown",
      createdByRunId: "images-run", createdAt: new Date(`2026-11-06T13:31:0${n}Z`), updatedAt: new Date(`2026-11-06T13:31:0${n}Z`),
      metadata: { attachmentId: `00000000-0000-4000-8000-00000000000${n}`, originalFilename: `screen-${n}.png`, contentType: "image/png", byteSize: 2048, contentPath: `/api/attachments/00000000-0000-4000-8000-00000000000${n}/content`, openPath: `/api/attachments/00000000-0000-4000-8000-00000000000${n}/content`, downloadPath: `/api/attachments/00000000-0000-4000-8000-00000000000${n}/content?download=1` },
    })) as unknown as NonNullable<Props["workProducts"]>;
    const attachments = workProducts.map((w, n) => ({ id: w.metadata!.attachmentId, issueCommentId: `receipt-${n}`, originatingRunId: "images-run", createdByAgentId: "agent",
      originalFilename: `screen-${n}.png`, contentType: "image/png", contentPath: w.metadata!.contentPath,
      createdAt: w.createdAt, updatedAt: w.updatedAt, byteSize: 2048,
    })) as unknown as NonNullable<Props["attachments"]>;
    const comments = workProducts.map((w, n) => ({ ...comment(`receipt-${n}`, wording === "original" ? `Prepared ${w.title} for this response.` : `Image ready: ${w.title}`, "images-run"),
      createdAt: new Date(new Date(w.createdAt).getTime() + 100),
      metadata: { version: 1 as const, sections: [], authorizationReason: "paperclip_runner_protocol",
        ...(wording === "changed" ? { attachmentPreparation: { attachmentId: String(w.metadata!.attachmentId) } } : {}),
      },
    }));
    const props: Props = { comments, workProducts, attachments, onAdd: async () => {}, issueStatus: "done" };
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    for (const receipt of comments) expect(container.textContent).not.toContain(receipt.body);
    expect(container.querySelectorAll('[data-testid="task-chat-image-grid"]')).toHaveLength(1);
    expect(container.querySelectorAll('button[aria-label^="Open gallery:"]')).toHaveLength(2);
    // The same words written by a person are conversation and must remain.
    render(<TaskChatThread {...props} comments={[...comments, { ...comment("human-receipt-words", "Prepared Screen 1 for this response."), authorAgentId: null, authorType: "user", authorUserId: "viewer" }]} />);
    expect(container.textContent).toContain("Prepared Screen 1 for this response.");
    // Native progress messages share the protocol marker and can have attachments.
    render(<TaskChatThread {...props} comments={[{ ...comments[0], body: "Keep this image context", metadata: { ...comments[0].metadata, attachmentPreparation: undefined } }, comments[1]]} />);
    expect(container.textContent).toContain("Keep this image context");
  });

  it("shows a run's prepared text file once, as its file card, without the generated receipt", async () => {
    type Props = ComponentProps<typeof TaskChatThread>;
    const attachmentId = "00000000-0000-4000-8000-000000000011";
    const at = new Date("2026-11-25T05:51:50Z");
    const workProducts = [{
      id: "file-1", type: "artifact", provider: "paperclip", title: "u1.txt", status: "active", reviewState: "none", healthStatus: "unknown",
      createdByRunId: "swarm-run", createdAt: at, updatedAt: at,
      metadata: { attachmentId, originalFilename: "u1.txt", contentType: "text/plain", byteSize: 3, contentPath: `/api/attachments/${attachmentId}/content`, openPath: `/api/attachments/${attachmentId}/content`, downloadPath: `/api/attachments/${attachmentId}/content?download=1` },
    }] as unknown as NonNullable<Props["workProducts"]>;
    const attachments = [{ id: attachmentId, issueCommentId: "receipt-1", originatingRunId: "swarm-run", createdByAgentId: "agent",
      originalFilename: "u1.txt", contentType: "text/plain", contentPath: `/api/attachments/${attachmentId}/content`, createdAt: at, updatedAt: at, byteSize: 3,
    }] as unknown as NonNullable<Props["attachments"]>;
    const receipt = {
      id: "receipt-1", body: "Prepared u1.txt for this response.", companyId: "company", issueId: "issue", authorType: "agent" as const,
      authorAgentId: "agent", authorUserId: null, createdByRunId: "swarm-run", createdAt: new Date(at.getTime() + 100), updatedAt: at, presentation: null,
      metadata: { version: 1 as const, sections: [], authorizationReason: "paperclip_runner_protocol", attachmentPreparation: { attachmentId } },
    };
    render(<TaskChatThread comments={[receipt]} workProducts={workProducts} attachments={attachments} onAdd={async () => {}} issueStatus="done" />);
    await settleThreadLayout();
    expect(container.textContent).not.toContain("Prepared u1.txt for this response.");
    expect(container.textContent).toContain("u1.txt");
  });

  it("does not repeat a run's file card under that run's reply when the reply links the file", async () => {
    type Props = ComponentProps<typeof TaskChatThread>;
    const fileId = "00000000-0000-4000-8000-000000000021";
    const at = new Date("2026-11-25T07:49:27Z");
    const workProducts = [{
      id: "file-v1", type: "artifact", provider: "paperclip", title: "v1.txt deliverable", status: "active", reviewState: "none", healthStatus: "unknown",
      createdByRunId: "swarm-run", createdAt: at, updatedAt: at,
      metadata: { attachmentId: fileId, originalFilename: "v1.txt", contentType: "text/plain", byteSize: 3, contentPath: `/api/attachments/${fileId}/content`, openPath: `/api/attachments/${fileId}/content`, downloadPath: `/api/attachments/${fileId}/content?download=1` },
    }] as unknown as NonNullable<Props["workProducts"]>;
    const attachments = [{ id: fileId, issueCommentId: null, originatingRunId: "swarm-run", createdByAgentId: "agent",
      originalFilename: "v1.txt", contentType: "text/plain", contentPath: `/api/attachments/${fileId}/content`, createdAt: at, updatedAt: at, byteSize: 3,
    }] as unknown as NonNullable<Props["attachments"]>;
    const reply = (id: string, runId: string) => ({
      id, companyId: "company", issueId: "issue", authorType: "agent" as const, authorAgentId: "agent", authorUserId: null,
      createdByRunId: runId, runId, presentation: null, metadata: null, createdAt: new Date(at.getTime() + 9_000), updatedAt: at,
      body: `Created v1.txt.\n\n**Download**: [v1.txt](/api/attachments/${fileId}/content)`,
    });
    const chips = () => container.querySelectorAll('[data-testid="task-chat-bubble-attachments"], [data-testid="task-chat-bubble-artifacts-v1"]').length;

    render(<TaskChatThread comments={[reply("reply-1", "swarm-run")]} workProducts={workProducts} attachments={attachments} onAdd={async () => {}} issueStatus="done" />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Created v1.txt.");
    expect(chips()).toBe(0);

    render(<TaskChatThread comments={[reply("reply-2", "later-run")]} workProducts={workProducts} attachments={attachments} onAdd={async () => {}} issueStatus="done" />);
    await settleThreadLayout();
    expect(chips()).toBe(1);
  });

  it("aligns the desktop thread header with the side-panel tab row", () => {
    renderThread({
      comments: [
        {
          id: "comment-1",
          companyId: "company-1",
          issueId: "issue-1",
          authorType: "user",
          authorAgentId: null,
          authorUserId: "user-1",
          body: "Header alignment fixture.",
          presentation: null,
          metadata: null,
          createdAt: new Date("2026-08-15T12:00:00.000Z"),
          updatedAt: new Date("2026-08-15T12:00:00.000Z"),
        },
      ],
      onAdd: async () => {},
    });

    const scroller = container.querySelector(
      '[data-testid="task-chat-scroller"]',
    );
    expect(scroller?.firstElementChild?.classList).toContain("pt-3");
  });

  it("lets the mobile composer dock use the full thread width", () => {
    renderThread({
      comments: [
        {
          id: "comment-1",
          companyId: "company-1",
          issueId: "issue-1",
          authorType: "user",
          authorAgentId: null,
          authorUserId: "user-1",
          body: "Waiting for the dependency.",
          presentation: null,
          metadata: null,
          createdAt: new Date("2026-08-15T12:00:00.000Z"),
          updatedAt: new Date("2026-08-15T12:00:00.000Z"),
        },
      ],
      onAdd: async () => {},
    });

    const dock = container.querySelector(
      '[data-testid="task-chat-composer-dock"]',
    );
    const thread = container.querySelector('[data-testid="task-chat-thread"]');
    expect(thread?.classList).not.toContain("h-(--tc-thread-max-h)");
    expect(thread?.classList).toContain("flex-1");
    expect(dock?.classList).toContain("px-1");
    expect(dock?.classList).toContain("md:px-0");
    expect(dock?.classList).not.toContain("px-2");
    expect(dock?.classList).not.toContain("-mt-(--radius-task-composer)");
    expect(dock?.classList).not.toContain("pt-1");
    expect(dock?.classList).toContain("md:pb-0");
    expect(dock?.classList).not.toContain("md:pb-4");
    expect(dock?.classList).not.toContain("bg-background/80");
    expect(dock?.classList).not.toContain("backdrop-blur");
  });

  it("forwards draftKey so the composer restores a task's saved draft", () => {
    localStorage.setItem("task-chat-draft:issue-1", "half-written thought");

    renderThread({
      comments: createLongThreadComments(),
      onAdd: async () => {},
      draftKey: "task-chat-draft:issue-1",
    });

    expect(
      container.querySelector('[data-testid="mock-editor"]')?.textContent,
    ).toBe("half-written thought");
  });

  it("forwards human profiles to the selected composer assignee", () => {
    renderThread({
      comments: [],
      onAdd: async () => {},
      enableReassign: true,
      reassignOptions: [{ id: "user:user-1", label: "Riley Board" }],
      currentAssigneeValue: "user:user-1",
      userProfileMap: new Map([
        ["user-1", { label: "Riley Board", image: "/riley-avatar.png" }],
      ]),
    });

    expect(
      container.querySelector('[data-assignee-trigger-avatar="user-1"]'),
    ).not.toBeNull();
  });
});

// Keep reason: a newer log poll must not erase native read cursors and move a sent message.
describe("native read source stability", () => {
  const at = (second: number) => new Date(Date.UTC(2026, 0, 1, 12, 0, second)).toISOString();
  const message = (ts: string, text: string, channel: "progress" | "final") => ({ kind: "assistant" as const, ts, text, channel });
  const fixture = (id = "stable", offset = 0) => {
    const run = { ...nativePlanRun(id), createdAt: at(offset), startedAt: at(offset) };
    const comment = (suffix: string, body: string, second: number) => ({
      id: `${id}-${suffix}`, body, companyId: "company", issueId: "issue", authorType: "user" as const,
      authorUserId: "viewer", authorAgentId: null, presentation: null, metadata: null,
      createdAt: new Date(at(offset + second)), updatedAt: new Date(at(offset + second)), consumedByRunId: id,
    });
    const request = comment("request", `Start ${id} turn.`, 0);
    const steer = { ...comment("steer", `Mid-turn ${id} input.`, 4), steeredIntoRunId: id,
      conversationAnchorAt: new Date(at(offset + 5)) };
    const entries: ReturnType<typeof nativeRunEventsToTranscript> = [
      { kind: "system", text: "", ts: at(offset + 1), eventSeq: 1, steeringEvent: { kind: "input", turnId: id } },
      { ...message(at(offset + 2), `${id} before read.`, "progress"), itemId: `${id}-before`, eventSeq: 2 },
      { kind: "system", text: "", ts: at(offset + 5), eventSeq: 3, steeringEvent: { kind: "ack", turnId: id, commentId: steer.id } },
      { kind: "system", text: "", ts: at(offset + 6), eventSeq: 4, steeringEvent: { kind: "input", turnId: id } },
      { ...message(at(offset + 7), `${id} after read.`, "progress"), itemId: `${id}-after`, eventSeq: 5 },
      { ...message(at(offset + 8), `${id} final answer.`, "final"), itemId: `${id}-final`, eventSeq: 10 },
    ];
    const props = { issueId: "issue", currentUserId: "viewer", conversationMode: true, onAdd: async () => {},
      comments: [request, steer], activeRun: run, linkedRuns: [{ ...run, runId: id, wakeCommentId: request.id }] };
    return { id, offset, run, request, steer, entries, props };
  };
  // The log has the same words, but no input reads and a later content watermark.
  const log = (data: ReturnType<typeof fixture>, poll: number) => data.entries.filter(row => !row.steeringEvent).map(row => ({
    ...row, eventSeq: undefined, contentVersion: { at: at(data.offset + 10 + poll), completed: true },
  }));
  const load = (data: ReturnType<typeof fixture>, poll = 0) => {
    nativeTranscriptState.hydratedRunIds = new Set([...(nativeTranscriptState.hydratedRunIds ?? []), data.id]);
    transcriptState.hydratedRunIds = new Set([...(transcriptState.hydratedRunIds ?? []), data.id]);
    nativeTranscriptState.transcriptByRun.set(data.id, data.entries);
    transcriptState.transcriptByRun.set(data.id, log(data, poll));
  };
  const assertPlaced = async (data: ReturnType<typeof fixture>) => {
    await settleThreadLayout();
    for (let pass = 0; pass < 3; pass++) flushSync(() => {
      for (const button of container.querySelectorAll<HTMLButtonElement>(
        '[data-testid="task-chat-turn-summary"][aria-expanded="false"], [data-testid="task-chat-activity-phase-toggle"][aria-expanded="false"]')) button.click();
    });
    const text = container.textContent ?? "";
    for (const body of [data.request.body, `${data.id} before read.`, data.steer.body, `${data.id} after read.`, `${data.id} final answer.`]) {
      expect(text.split(body), `${body} appears once`).toHaveLength(2);
    }
    expect(text.indexOf(`${data.id} before read.`)).toBeLessThan(text.indexOf(data.steer.body));
    expect(text.indexOf(data.steer.body)).toBeLessThan(text.indexOf(`${data.id} after read.`));
    expect(text.indexOf(`${data.id} after read.`)).toBeLessThan(text.indexOf(`${data.id} final answer.`));
  };
  it("keeps a live read placed across newer log polls and native catch-up", async () => {
    const data = fixture();
    for (let poll = 0; poll < 4; poll++) {
      // Native history grows independently while each log response is newer.
      if (poll) data.entries.splice(-1, 0, {
        ...message(at(7 + poll / 10), `Native update ${poll}.`, "progress"),
        itemId: `native-update-${poll}`, eventSeq: 5 + poll,
      });
      load(data, poll);
      render(<TaskChatThread {...data.props} />);
      await assertPlaced(data);
    }
  });
  it("keeps native layout while the same progress item grows", async () => {
    const data = fixture();
    load(data);
    render(<TaskChatThread {...data.props} />);
    await assertPlaced(data);
    const growing = data.entries[4]!;
    if (growing.kind !== "assistant") throw new Error("Expected progress fixture");
    data.entries[4] = { ...growing, text: "stable after read. More words from the same item." };
    load(data, 1);
    render(<TaskChatThread {...data.props} />);
    await assertPlaced(data);
    expect(container.textContent).toContain("More words from the same item.");
  });
  it.each([false, true])("keeps the read placed after settlement and a cold reload (compact=%s)", async compactHistory => {
    const data = fixture();
    load(data);
    render(<TaskChatThread {...data.props} compactHistory={compactHistory} />);
    await assertPlaced(data);
    const settled = { ...data.props, activeRun: undefined, linkedRuns: [{ ...data.props.linkedRuns[0]!, status: "succeeded", finishedAt: at(9) }] };
    for (let reload = 0; reload < 2; reload++) {
      if (reload) render(<div />);
      load(data, reload + 1);
      render(<TaskChatThread {...settled} compactHistory={compactHistory} />);
      await assertPlaced(data);
    }
  });
  it("does not move the first answer when the next turn starts within a minute", async () => {
    const first = fixture("first"), second = fixture("second", 30);
    load(first); load(second);
    const props = { ...second.props, comments: [...first.props.comments, ...second.props.comments], linkedRuns: [
      { ...first.props.linkedRuns[0]!, status: "succeeded", finishedAt: at(9) }, ...second.props.linkedRuns,
    ] };
    for (let reload = 0; reload < 2; reload++) {
      if (reload) render(<div />);
      render(<TaskChatThread {...props} />);
      await assertPlaced(first); await assertPlaced(second);
      expect(container.textContent!.indexOf("first final answer.")).toBeLessThan(container.textContent!.indexOf(second.request.body));
    }
  });
  it("does not rewind log words when a native read recovers behind the fallback", async () => {
    const data = fixture();
    load(data);
    nativeTranscriptState.errorsByRun.set(data.id, { message: "Native read unavailable" });
    transcriptState.transcriptByRun.set(data.id, [...log(data, 1),
      { ...message(at(12), "Visible fallback continuation.", "progress"), itemId: "log-tail" },
    ]);
    render(<TaskChatThread {...data.props} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Visible fallback continuation.");
    nativeTranscriptState.errorsByRun.clear();
    data.entries = data.entries.map(row => row.kind === "assistant"
      ? { ...row, contentVersion: { at: at(20), completed: true } } : row);
    nativeTranscriptState.transcriptByRun.set(data.id, data.entries);
    render(<TaskChatThread {...data.props} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Visible fallback continuation.");
    // Once native covers the fallback, the source can regain its read layout.
    data.entries.push({ ...message(at(12), "Visible fallback continuation.", "progress"), itemId: "log-tail", eventSeq: 11 });
    load(data, 2);
    render(<TaskChatThread {...data.props} />);
    await assertPlaced(data);
    expect(container.textContent).toContain("Visible fallback continuation.");
  });
  it.each([false, true])("keeps the read placed through settlement with the log behind, ahead and caught up (compact=%s)", async compactHistory => {
    const data = fixture();
    load(data);
    render(<TaskChatThread {...data.props} compactHistory={compactHistory} />);
    await assertPlaced(data);
    const settled = { ...data.props, activeRun: undefined,
      linkedRuns: [{ ...data.props.linkedRuns[0]!, status: "succeeded", finishedAt: at(13) }] };
    const completeLog = log(data, 1);
    // The settled status can arrive before the log's final content update.
    transcriptState.transcriptByRun.set(data.id, completeLog.map(row => row.kind === "assistant" && row.channel === "final"
      ? { ...row, text: "stable final" } : row));
    render(<TaskChatThread {...settled} compactHistory={compactHistory} />);
    await assertPlaced(data);
    // Or the log can contain the next cumulative update before native sees it.
    const result = { kind: "tool_result" as const, ts: at(12), toolUseId: "settled-result", content: "Completed tool output.", isError: false };
    transcriptState.transcriptByRun.set(data.id, [...completeLog.map(row => row.kind === "assistant" && row.channel === "final"
      ? { ...row, text: `${row.text} Completed continuation.` } : row), result]);
    render(<TaskChatThread {...settled} compactHistory={compactHistory} />);
    await assertPlaced(data);
    data.entries = [...data.entries.map(row => row.kind === "assistant" && row.channel === "final"
      ? { ...row, text: `${row.text} Completed continuation.` } : row), { ...result, eventSeq: 11 }];
    load(data, 2);
    render(<TaskChatThread {...settled} compactHistory={compactHistory} />);
    await assertPlaced(data);
    expect(container.textContent!.split("Completed continuation.")).toHaveLength(2);
  });
  it.each(["assistant", "thinking"] as const)("recovers native read placement from a streamed %s prefix", async kind => {
    const data = fixture();
    const completed = { kind, ts: at(7.1), text: "Streaming prefix, now completed.", itemId: "streamed", eventSeq: 6,
      ...(kind === "assistant" ? { channel: "progress" as const } : {}) } as Extract<TranscriptEntry, { kind: "assistant" | "thinking" }>;
    data.entries.splice(-1, 0, completed);
    load(data);
    transcriptState.transcriptByRun.set(data.id, log(data, 1).map(row => "itemId" in row && row.itemId === "streamed"
      ? { ...row, text: "Streaming prefix" } : row));
    nativeTranscriptState.errorsByRun.set(data.id, { message: "Native read unavailable" });
    render(<TaskChatThread {...data.props} />);
    await settleThreadLayout();
    expect(container.textContent!.indexOf(data.steer.body)).toBeGreaterThan(container.textContent!.indexOf("stable after read."));
    nativeTranscriptState.errorsByRun.clear();
    render(<TaskChatThread {...data.props} />);
    await assertPlaced(data);
    expect(container.textContent).toContain(completed.text);
  });
  it("recovers native read placement when the same tool result has different output text", async () => {
    const data = fixture();
    data.entries.splice(-1, 0,
      { kind: "tool_call", ts: at(7.1), name: "bash", toolUseId: "execution-1", input: { command: "echo proof" }, eventSeq: 6 },
      { kind: "tool_result", ts: at(7.2), toolUseId: "execution-1", content: "Native tool output.", isError: false, eventSeq: 7 },
    );
    load(data);
    transcriptState.transcriptByRun.set(data.id, log(data, 1).map(row => row.kind === "tool_result"
      ? { ...row, content: "Differently formatted log tool output." } : row));
    nativeTranscriptState.errorsByRun.set(data.id, { message: "Native read unavailable" });
    render(<TaskChatThread {...data.props} />);
    await settleThreadLayout();
    expect(container.textContent!.indexOf(data.steer.body)).toBeGreaterThan(container.textContent!.indexOf("stable after read."));
    nativeTranscriptState.errorsByRun.clear();
    nativeTranscriptState.transcriptByRun.set(data.id, data.entries.map(row => row.kind === "assistant"
      ? { ...row, contentVersion: { at: at(20), completed: true } } : row));
    render(<TaskChatThread {...data.props} />);
    await assertPlaced(data);
  });
  it("waits for a drawn tool result id before recovering native read placement", async () => {
    const data = fixture();
    load(data);
    transcriptState.transcriptByRun.set(data.id, [...log(data, 1),
      { kind: "tool_result", ts: at(12), toolUseId: "log-only-result", content: "Saved tool result.", isError: false },
    ]);
    nativeTranscriptState.errorsByRun.set(data.id, { message: "Native read unavailable" });
    render(<TaskChatThread {...data.props} />);
    await settleThreadLayout();
    nativeTranscriptState.errorsByRun.clear();
    nativeTranscriptState.transcriptByRun.set(data.id, data.entries.map(row => row.kind === "assistant"
      ? { ...row, contentVersion: { at: at(20), completed: true } } : row));
    render(<TaskChatThread {...data.props} />);
    await settleThreadLayout();
    expect(container.textContent!.indexOf(data.steer.body)).toBeGreaterThan(container.textContent!.indexOf("stable after read."));
    data.entries.push({ kind: "tool_result", ts: at(12), toolUseId: "log-only-result",
      content: "Same execution with native formatting.", isError: false, eventSeq: 11 });
    load(data, 2);
    render(<TaskChatThread {...data.props} />);
    await assertPlaced(data);
  });
  it("falls back to newer log words when the native read fails", async () => {
    const data = fixture();
    load(data);
    render(<TaskChatThread {...data.props} />);
    await settleThreadLayout();
    nativeTranscriptState.errorsByRun.set(data.id, { message: "Native read unavailable" });
    transcriptState.transcriptByRun.set(data.id, [...log(data, 1),
      { ...message(at(12), "New words available only in the log.", "progress"), itemId: "log-tail" },
    ]);
    render(<TaskChatThread {...data.props} />);
    await settleThreadLayout();
    const text = container.textContent ?? "";
    for (const body of ["New words available only in the log.", "stable before read.", "stable after read.", data.steer.body]) {
      expect(text.split(body), `${body} appears once`).toHaveLength(2);
    }
  });
});

// Keep reason: ordinary saved replies must not jump to their native run's opening slot.
describe("saved task chronology", () => {
  const at = (time: string) => `2026-11-27T${time}Z`;
  const comment = (id: string, body: string, time: string, runId?: string) => ({
    id, body, companyId: "company", issueId: "issue", authorType: runId ? "agent" as const : "user" as const,
    authorUserId: runId ? null : "board", authorAgentId: runId ? "lead" : null,
    runId: runId ?? null, createdByRunId: runId ?? null, presentation: null, metadata: null,
    createdAt: new Date(at(time)), updatedAt: new Date(at(time)),
  });
  const update = { ...comment("update", "Update from the assistant: keep each commit separate.", "10:32:56.622", "updater"),
    consumedByRunId: "step1", steeredIntoRunId: "step1", conversationAnchorAt: new Date(at("10:33:26.550")) };
  const note = { ...comment("note", "Note from the person: no change to the work. Reply ACK-NOTE.", "10:33:34.036"), consumedByRunId: "ack" };
  const part1 = comment("part1", "PART1 PAPER-102", "10:36:52.787", "step1");
  const finished1 = comment("finished1", "I've finished step 1. Waiting for the first subtask.", "10:37:10.222", "step1");
  const ackUpdate = comment("ack-update", "ACK-UPDATE Both commit messages already follow the request.", "10:37:16.838", "step1");
  const ack = comment("ack-note", "ACK-NOTE Your note doesn't change the work.", "10:37:55.121", "ack");
  const part2 = comment("part2", "PART2 PAPER-103", "10:41:12.882", "step2");
  const finished2 = comment("finished2", "I've finished step 2. Waiting for the second subtask.", "10:41:24.607", "step2");
  const landed = comment("landed", "LANDED The two commits are ready.", "10:51:20.063", "landed-run");
  const comments = [update, note, part1, finished1, ackUpdate, ack, part2, finished2, landed];
  const createdTasks = [
    { id: "child1", identifier: "PAPER-102", title: "First subtask", createdAt: new Date(at("10:36:40.000")) },
    { id: "child2", identifier: "PAPER-103", title: "Second subtask", createdAt: new Date(at("10:41:00.000")) },
  ].map(task => ({ ...task, companyId: "company", parentId: "issue", status: "done", createdByAgentId: "lead" } as Issue));
  const linkedRuns = [
    { runId: "step1", createdAt: at("10:32:29.386"), startedAt: at("10:32:29.616"), finishedAt: at("10:37:21.261") },
    { runId: "ack", createdAt: at("10:37:24.210"), startedAt: at("10:37:25.676"), finishedAt: at("10:38:01.645"), wakeCommentId: note.id },
    { runId: "step2", createdAt: at("10:40:35.615"), startedAt: at("10:40:36.346"), finishedAt: at("10:41:28.612") },
    { runId: "landed-run", createdAt: at("10:50:40.509"), startedAt: at("10:50:40.700"), finishedAt: at("10:52:42.711") },
  ].map(run => ({ ...run, status: "succeeded", runtimeMode: "native" as const, adapterType: "paperclip_runner", agentId: "lead", agentName: "Lead" }));
  it.each(["empty", "per-run", "retained-read"])("keeps the person's note before ACK and later saved replies in send order (%s)", async history => {
    nativeTranscriptState.hydratedRunIds = new Set(linkedRuns.map(run => run.runId));
    for (const run of linkedRuns) {
      const replies = comments.filter(row => row.runId === run.runId);
      nativeTranscriptState.transcriptByRun.set(run.runId, [
        ...(history === "retained-read" ? [{ kind: "system", text: "", ts: at("10:32:30.000"), steeringEvent: { kind: "input", turnId: "session-turn" } }] : []),
        ...(history === "empty" ? [] : replies.map((row, index) => row.id === replies.at(-1)?.id
          ? { kind: "assistant", channel: "final", text: row.body, ts: row.createdAt.toISOString(), itemId: row.id }
          : { kind: "tool_call", name: "add_comment", toolUseId: `${run.runId}-${index}`, input: {}, ts: row.createdAt.toISOString() })),

      ]);
    }
    const props = { issueId: "issue", companyId: "company", comments, linkedRuns, createdTasks, onAdd: async () => {} };
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    const text = container.textContent ?? "";
    for (const row of comments) expect(text.split(row.body)).toHaveLength(2);
    const assertOrder = () => {
      const text = container.textContent ?? "";
      for (let index = 1; index < comments.length; index++) {
        expect(text.indexOf(comments[index - 1]!.body), `${comments[index - 1]!.id} before ${comments[index]!.id}`)
          .toBeLessThan(text.indexOf(comments[index]!.body));
      }
      expect(text.indexOf("First subtask")).toBeLessThan(text.indexOf(part1.body));
      expect(text.indexOf("Second subtask")).toBeLessThan(text.indexOf(part2.body));
      expect(text.indexOf("Second subtask")).toBeGreaterThan(text.indexOf(ack.body));
    };
    assertOrder();
    // Loading older messages must not select a different run-opening request.
    render(<div />);
    render(<TaskChatThread {...props} comments={comments.slice(5)} hasOlderComments
      historyControl={<button>More messages</button>} />);
    await settleThreadLayout();
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    assertOrder();
    // A fresh mount through the other durable transport keeps the same order.
    render(<div />);
    for (const [id, entries] of nativeTranscriptState.transcriptByRun) transcriptState.transcriptByRun.set(id, entries);
    nativeTranscriptState.transcriptByRun.clear();
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    assertOrder();
  });
});

// Keep reason: saved task updates and retained-session work must follow the input they answer.
describe("saved task update shapes", () => {
  const at = (time: string) => `2026-11-27T${time}Z`;
  const comment = (id: string, body: string, time: string, runId: string, agentId: string) => ({
    id, body, companyId: "company", issueId: "issue", authorType: "agent" as const,
    authorUserId: null, authorAgentId: agentId, runId, createdByRunId: runId,
    clientRequestId: null, presentation: null, metadata: null,
    createdAt: new Date(at(time)), updatedAt: new Date(at(time)),
  });
  const run = (runId: string, agentId: string, created: string, started: string, finished: string) => ({
    runId, agentId, agentName: agentId, status: "succeeded", runtimeMode: "native" as const,
    adapterType: "paperclip_runner", createdAt: at(created), startedAt: at(started), finishedAt: at(finished),
  });
  const check = (rows: { id: string; body: string }[]) => {
    const text = container.textContent ?? "";
    for (const row of rows) expect(text.split(row.body), `${row.id} appears once`).toHaveLength(2);
    for (let index = 1; index < rows.length; index++) {
      expect(text.indexOf(rows[index - 1]!.body), `${rows[index - 1]!.id} before ${rows[index]!.id}`)
        .toBeLessThan(text.indexOf(rows[index]!.body));
    }
  };
  const paint = async (props: ComponentProps<typeof TaskChatThread>, entries: Map<string, unknown[]>) => {
    // Reload through both durable readers; neither has a reply-placement receipt.
    for (const transport of ["native", "log"]) {
      render(<div />);
      nativeTranscriptState.transcriptByRun.clear();
      transcriptState.transcriptByRun.clear();
      nativeTranscriptState.hydratedRunIds = new Set(entries.keys());
      const target = transport === "native" ? nativeTranscriptState : transcriptState;
      for (const [id, transcript] of entries) target.transcriptByRun.set(id, transcript);
      render(<TaskChatThread {...props} />);
      await settleThreadLayout();
      check(props.comments);
      const update = container.querySelector('[data-thread-anchor="update"]')!;
      const work = container.querySelector('[data-testid="task-chat-runner-turn"]')!;
      expect(update).not.toBeNull();
      expect(work).not.toBeNull();
      expect(update.compareDocumentPosition(work) & Node.DOCUMENT_POSITION_FOLLOWING,
        "the writer's work group follows the update").not.toBe(0);
    }
  };

  it("keeps the lead's completion and acknowledgement below the update and subtask announcement", async () => {
    const update = { ...comment("update", "Update from the assistant: keep commit messages short.", "11:08:25.367", "updater", "Assistant"),
      consumedByRunId: "lead-run", steeredIntoRunId: "lead-run", conversationAnchorAt: new Date(at("11:08:49.212")) };
    const part = comment("part", "PART1 PAPER-202", "11:12:21.583", "lead-run", "Lead");
    const finished = comment("finished", "Step 1 is finished. Waiting for the first worker.", "11:12:34.574", "lead-run", "Lead");
    const ack = comment("ack", "ACK-UPDATE Both planned messages fit the limit.", "11:12:46.066", "lead-run", "Lead");
    const rows = [update, part, finished, ack];
    const linkedRuns = [run("lead-run", "Lead", "11:07:51.191", "11:07:51.317", "11:12:49.866")];
    const entries = new Map([["lead-run", [
      // Older packs have no session-input receipt for the queued update.
      { kind: "tool_call", name: "add_comment", toolUseId: "part", input: {}, ts: at("11:12:21.583") },
      { kind: "assistant", channel: "final", itemId: finished.id, text: finished.body, ts: at("11:12:34.574") },
      { kind: "assistant", channel: "final", itemId: ack.id, text: ack.body, ts: at("11:12:46.066") },
    ]]]);
    await paint({ issueId: "issue", companyId: "company", comments: rows, linkedRuns, onAdd: async () => {} }, entries);
  });

  it("keeps retained writer work and its saved replies below the lead's later-sent update", async () => {
    const update = { ...comment("update", "Update from the lead: keep the required message below the limit.", "11:12:42.793", "lead-run", "Lead"),
      consumedByRunId: "writer-run" };
    const detailed = comment("detailed", "Part 1 is ready. The message meets the limit the lead set.", "11:15:18.212", "writer-run", "Writer");
    const final = comment("final", "PART 1 ready at the saved revision.", "11:15:28.778", "writer-run", "Writer");
    const rows = [update, detailed, final];
    const linkedRuns = [
      { ...run("cancelled", "Writer", "11:12:12.429", "11:12:12.666", "11:12:13.621"), status: "cancelled" },
      { ...run("writer-run", "Writer", "11:12:13.853", "11:13:29.734", "11:15:34.488"), wakeCommentId: update.id },
    ];
    const entries = new Map<string, unknown[]>([["cancelled", []], ["writer-run", [
      // The resumed session can retain an input clock from before this send.
      { kind: "system", text: "", ts: at("11:12:12.666"), steeringEvent: { kind: "input", turnId: "retained-turn" } },
      { kind: "tool_call", name: "add_comment", toolUseId: "detailed", input: {}, ts: at("11:15:18.212") },
      { kind: "assistant", channel: "final", itemId: final.id, text: final.body, ts: at("11:15:28.778") },
    ]]]);
    await paint({ issueId: "issue", companyId: "company", comments: rows, linkedRuns, onAdd: async () => {} }, entries);
  });
});

describe("request-comment anchor", () => {
  const runId = "long-task-opening";
  const at = (second: number) => `2026-11-27T06:39:${String(second).padStart(2, "0")}.000Z`;
  const comment = (id: string, body: string, second: number) => ({
    id, body, companyId: "company", issueId: "issue", authorType: "user" as const,
    authorUserId: "board", authorAgentId: null, presentation: null, metadata: null,
    createdAt: new Date(at(second)), updatedAt: new Date(at(second)),
  });
  const request = comment("request", "/new", 10);
  const next = comment("next", "Reply with the single word HERON and nothing else.", 30);
  const reply = { ...comment("reply", "Ready for your next request.", 20), authorType: "agent" as const,
    authorUserId: null, authorAgentId: "agent", runId, createdByRunId: runId,
    clientRequestId: `native-final:${runId}:answer` };
  const run = { runId, runtimeMode: "native" as const, adapterType: "paperclip_runner", status: "succeeded",
    agentId: "agent", agentName: "Agent", createdAt: at(0), startedAt: at(0), finishedAt: at(20),
    resultJson: { continuousReplies: { answer: { commentId: reply.id, questionCommentIds: [request.id] } } } };
  const requestedRun = { ...run, ...({ wakeCommentId: request.id } as object) };
  const entries = (readAt: number, source: string, versionAt = 20) => [
    { kind: "system", text: "", ts: at(readAt), steeringEvent: { kind: "input", turnId: "turn" } },
    { kind: "assistant", text: `${source} activity.`, channel: "progress", ts: at(15), itemId: "progress" },
    { kind: "assistant", text: reply.body, channel: "final", ts: at(20), itemId: "answer",
      contentVersion: { at: at(versionAt), completed: true } },
  ];
  const assertOrder = () => {
    const text = container.textContent ?? "";
    expect(text.split(reply.body)).toHaveLength(2);
    expect(text.indexOf(reply.body)).toBeGreaterThan(text.indexOf(request.body));
    expect(text.indexOf(reply.body)).toBeLessThan(text.indexOf(next.body));
  };
  // Keep reason: a reply is drawn after the request it answered, after a full-history first turn.
  it.each(["wake", "context", "first-turn", "consumed"] as const)(
    "keeps opening output after its loaded %s comment across a native-to-log reload", async provenance => {
      const linked = { ...run, ...(provenance === "wake" ? { wakeCommentId: request.id }
        : provenance === "context" ? { contextCommentId: request.id }
        : provenance === "first-turn" ? { firstTurnCommentIds: [request.id] } : {}) };
      const props = { issueId: "issue", currentUserId: "board", onAdd: async () => {}, linkedRuns: [linked],
        comments: [{ ...request, ...(provenance === "consumed" ? { consumedByRunId: runId } : {}) }, reply, next] };
      nativeTranscriptState.hydratedRunIds = new Set([runId]);
      nativeTranscriptState.transcriptByRun.set(runId, entries(1, "Native"));
      render(<TaskChatThread {...props} />);
      await settleThreadLayout();
      expect(container.textContent).toContain("Native activity.");
      assertOrder();

      // A fresh mount must use the fresher other durable source, not retained paint.
      render(<div />);
      transcriptState.transcriptByRun.set(runId, entries(2, "Log", 21));
      render(<TaskChatThread {...props} />);
      await settleThreadLayout();
      expect(container.textContent).toContain("Log activity.");
      expect(container.textContent).not.toContain("Native activity.");
      assertOrder();
    },
  );
  it.each([false, true])("keeps a saved opening reply after its request without authored output (read=%s)", async hasRead => {
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, hasRead ? entries(1, "Native").slice(0, 1) : []);
    render(<TaskChatThread issueId="issue" onAdd={async () => {}} comments={[request, reply, next]}
      linkedRuns={[requestedRun]} />);
    await settleThreadLayout();
    assertOrder();
  });
  it.each([undefined, 0])("keeps a standalone saved reply after its request at an equal slot time (sequence=%s)", async sequence => {
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.terminalHydratedRunIds = new Set();
    render(<TaskChatThread issueId="issue" onAdd={async () => {}}
      comments={[request, { ...reply, conversationAnchorSequence: sequence }, next]} linkedRuns={[requestedRun]} />);
    await settleThreadLayout();
    expect(container.querySelector('[data-thread-anchor="reply"]')).not.toBeNull();
    assertOrder();
  });
  it("uses the latest loaded starting input, not the order of its first-turn IDs", async () => {
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, entries(1, "Native"));
    const folded = comment("folded", "Include this in the starting request.", 12);
    render(<TaskChatThread issueId="issue" onAdd={async () => {}} comments={[request, folded, reply, next]}
      linkedRuns={[{ ...requestedRun, firstTurnCommentIds: [folded.id, request.id] }]} />);
    await settleThreadLayout();
    assertOrder();
    expect(container.textContent!.indexOf(reply.body)).toBeGreaterThan(container.textContent!.indexOf(folded.body));
  });
  it.each([false, true])("retains a later real opening-read slot (request loaded=%s)", async loaded => {
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, entries(15, "Native"));
    const intervening = comment("intervening", "An unrelated message before the actual read.", 12);
    render(<TaskChatThread issueId="issue" onAdd={async () => {}}
      comments={[...(loaded ? [request] : []), intervening, reply, next]}
      linkedRuns={[requestedRun]} />);
    await settleThreadLayout();
    expect(container.textContent!.indexOf(reply.body)).toBeGreaterThan(container.textContent!.indexOf(intervening.body));
    expect(container.textContent!.indexOf(reply.body)).toBeLessThan(container.textContent!.indexOf(next.body));
  });
});

describe("HISTFAIL durable-source failures", () => {
  function historyFixture() {
    const linkedRuns = Array.from({ length: 12 }, (_, index) => ({
      runId: `history-${index}`, runtimeMode: "native" as const, status: "succeeded",
      agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
      createdAt: new Date(Date.UTC(2026, 7, 25, 18, index)).toISOString(),
      startedAt: new Date(Date.UTC(2026, 7, 25, 18, index)).toISOString(),
      finishedAt: new Date(Date.UTC(2026, 7, 25, 18, index, 10)).toISOString(),
    }));
    const ids = linkedRuns.map(run => run.runId);
    nativeTranscriptState.hydratedRunIds = new Set(ids);
    transcriptState.hydratedRunIds = new Set(ids);
    for (const run of linkedRuns) nativeTranscriptState.transcriptByRun.set(run.runId, [
      assistantEntry(run.createdAt, `Saved activity ${run.runId}.`, "progress"),
      assistantEntry(run.finishedAt, `Saved response ${run.runId}.`, "final"),
    ]);
    return { issueId: "long-history", comments: [], onAdd: async () => {}, linkedRuns };
  }

  // Keep reason: invalid reply attribution must not look like a failed history
  // read, while real transport failures must retain the actionable error bar.
  it.each([404, 410, 503, "network"] as const)("handles a reply-question read failure (%s) without hiding real history errors", async failure => {
    const props = historyFixture();
    const questionId = "00000000-0000-4000-8000-000000000001";
    const fetchQuestion = vi.spyOn(globalThis, "fetch").mockImplementation(async () => {
      if (failure === "network") throw new TypeError("Failed to fetch");
      return new Response(JSON.stringify({ error: failure === 503 ? "Service unavailable" : "Comment not found" }), {
        status: failure, headers: { "Content-Type": "application/json" },
      });
    });
    const linkedRuns = props.linkedRuns.map((run, index) => index === 0 ? { ...run,
      resultJson: { continuousReplies: { answer: { commentId: "saved-answer", questionCommentIds: [questionId] } } },
    } : run);
    render(<TaskChatThread {...props} linkedRuns={linkedRuns} />);
    await settleThreadLayout();
    await vi.waitFor(() => expect(queryClient.getQueryState(["issues", props.issueId, "reply-question", questionId])?.fetchStatus).toBe("idle"), { timeout: 5_000 });
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)); });
    expect(fetchQuestion).toHaveBeenCalledWith(`/api/issues/${props.issueId}/comments/${questionId}`, expect.anything());
    expect(container.textContent).toContain("Saved response history-11.");
    expect(container.textContent?.includes("Some task history could not be loaded.")).toBe(failure === 503 || failure === "network");
  });

  it("keeps the history error after a reply-question read times out", async () => {
    vi.useFakeTimers();
    try {
      const props = historyFixture();
      const questionId = "00000000-0000-4000-8000-000000000003";
      vi.spyOn(globalThis, "fetch").mockImplementation(() => new Promise<Response>(() => {}));
      const linkedRuns = props.linkedRuns.map((run, index) => index === 0 ? { ...run,
        resultJson: { continuousReplies: { answer: { commentId: "saved-answer", questionCommentIds: [questionId] } } },
      } : run);
      render(<TaskChatThread {...props} linkedRuns={linkedRuns} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(14_999); });
      expect(container.textContent).not.toContain("Some task history could not be loaded.");
      await act(async () => { await vi.advanceTimersByTimeAsync(1); });
      expect(queryClient.getQueryState(["issues", props.issueId, "reply-question", questionId])?.status).toBe("error");
      await act(async () => { await vi.advanceTimersByTimeAsync(1); });
      expect(container.textContent).toContain("Some task history could not be loaded.");
    } finally {
      vi.useRealTimers();
    }
  });

  it.each(["long-history", "another-task"])("only joins a reply question belonging to this task (%s)", async questionIssueId => {
    const props = historyFixture();
    const questionId = "00000000-0000-4000-8000-000000000002";
    const questionBody = "Synthetic question from the comment endpoint.";
    vi.spyOn(globalThis, "fetch").mockImplementation(async input => {
      if (input !== `/api/issues/${props.issueId}/comments/${questionId}`) {
        return new Response(JSON.stringify({ error: "Not found" }), { status: 404 });
      }
      return new Response(JSON.stringify({
        id: questionId, issueId: questionIssueId, companyId: "fixture-company", authorType: "user",
        authorUserId: "fixture-user", authorAgentId: null, body: questionBody,
        createdAt: "2026-08-25T17:59:00.000Z", updatedAt: "2026-08-25T17:59:00.000Z",
      }), { headers: { "Content-Type": "application/json" } });
    });
    const linkedRuns = props.linkedRuns.map((run, index) => index === 0 ? { ...run,
      resultJson: { continuousReplies: { answer: { commentId: "saved-answer", questionCommentIds: [questionId] } } },
    } : run);
    render(<TaskChatThread {...props} linkedRuns={linkedRuns} />);
    await settleThreadLayout();
    await vi.waitFor(() => expect(queryClient.getQueryState(["issues", props.issueId, "reply-question", questionId])?.fetchStatus).toBe("idle"));
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)); });
    expect(queryClient.getQueryState(["issues", props.issueId, "reply-question", questionId])?.error).toBeNull();
    expect(queryClient.getQueryData(["issues", props.issueId, "reply-question", questionId])).toEqual(
      questionIssueId === props.issueId ? expect.objectContaining({ id: questionId, issueId: questionIssueId }) : null,
    );
    await vi.waitFor(() => expect(container.textContent?.includes(questionBody)).toBe(questionIssueId === props.issueId));
    expect(container.textContent).not.toContain("Some task history could not be loaded.");
  });

  it.each([false, true])("reveals the native thread when one settled log read fails (compact=%s)", async compactHistory => {
    const props = historyFixture();
    const failed = "history-5";
    // A failed read settles hydration too (the real hook's finally path).
    transcriptState.errorsByRun.set(failed, new Error("Run history took too long to load. Retry to load it."));
    render(<TaskChatThread {...props} compactHistory={compactHistory} />);
    await settleThreadLayout();
    expect(container.textContent).toContain(`Saved response ${failed}.`);
    expect(container.textContent).toContain("Saved response history-11.");
    expect(container.textContent).not.toContain("Some task history could not be loaded.");
  });

  it.each(["failed", "bounded"])("keeps newest words and distinguishes a %s settled log from a failed history read", async state => {
    const props = historyFixture();
    const failed = "history-5";
    transcriptState.transcriptByRun.set(failed, [
      assistantEntry("2026-08-25T18:05:11.000Z", "Newest words from the saved log.", "final"),
    ]);
    if (state === "failed") transcriptState.errorsByRun.set(failed, new Error("HTTP 500"));
    else transcriptState.truncatedRunIds.add(failed); // A successful bounded 200, not an HTTP error.
    render(<TaskChatThread {...props} compactHistory />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Newest words from the saved log.");
    expect(container.textContent).toContain("Saved response history-11.");
    expect(container.textContent?.includes("Some task history could not be loaded.")).toBe(state === "failed");
  });

  it.each([false, true])("keeps the 417337-byte settled run's readable tail on cold open and reload (compact=%s)", async compactHistory => {
    const props = historyFixture();
    const runId = "history-5";
    nativeTranscriptState.transcriptByRun.delete(runId);
    transcriptState.transcriptByRun.set(runId, [
      assistantEntry("2026-08-25T18:05:10.000Z", "Latest part of the long saved log.", "final"),
    ]);
    transcriptState.truncatedRunIds.add(runId);
    const linkedRuns = props.linkedRuns.map(run => run.runId === runId ? { ...run, logBytes: 417_337 } : run);
    const expand = vi.fn();
    for (const key of ["open", "reload"]) {
      render(<TaskChatThread key={key} {...props} linkedRuns={linkedRuns} compactHistory={compactHistory} onExpandHistory={expand} />);
      await settleThreadLayout();
      expect(container.textContent).toContain("Latest part of the long saved log.");
      expect(container.textContent).not.toContain("Some task history could not be loaded.");
      if (compactHistory) {
        const earlier = [...container.querySelectorAll("button")].find(button => button.textContent === "More run output");
        expect(earlier).toBeDefined();
        flushSync(() => earlier!.click());
      }
    }
    expect(expand).toHaveBeenCalledTimes(compactHistory ? 2 : 0);
  });

  it.each(["native", "log", "both"])("keeps a long task pending, not failed, 2.5 seconds after open (%s)", async source => {
    vi.useFakeTimers();
    try {
      const props = historyFixture();
      // A real pending hook reports its initial read in flight, not just a
      // missing hydration receipt left after a cancelled read.
      nativeTranscriptState.isInitialHydrating = source !== "log";
      transcriptState.isInitialHydrating = source !== "native";
      if (source !== "log") nativeTranscriptState.hydratedRunIds!.delete("history-5");
      if (source !== "native") transcriptState.hydratedRunIds!.delete("history-5");
      render(<TaskChatThread {...props} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(2_500); });
      expect(container.querySelector('[data-testid="task-chat-history-loading"]')).not.toBeNull();
      expect(container.textContent).not.toContain("Some task history could not be loaded.");
      expect(container.textContent).not.toContain("Some task history is still loading.");
      await act(async () => { await vi.advanceTimersByTimeAsync(12_500); });
      expect(container.textContent).toContain("Some task history is still loading.");
      expect(container.textContent).not.toContain("Some task history could not be loaded.");
      expect([...container.querySelectorAll("button")].some(button => button.textContent === "Retry")).toBe(false);
      nativeTranscriptState.hydratedRunIds!.add("history-5");
      transcriptState.hydratedRunIds!.add("history-5");
      nativeTranscriptState.isInitialHydrating = false;
      transcriptState.isInitialHydrating = false;
      render(<TaskChatThread {...props} />);
      expect(container.textContent).toContain("Saved response history-5.");
      expect(container.textContent).not.toContain("Some task history is still loading.");
      expect(container.textContent).not.toContain("Some task history could not be loaded.");
    } finally { vi.useRealTimers(); }
  });

  it("shows a real HTTP 500 after a pending read and clears it on a successful re-read", async () => {
    const props = historyFixture();
    nativeTranscriptState.transcriptByRun.delete("history-5");
    nativeTranscriptState.hydratedRunIds!.delete("history-5");
    transcriptState.hydratedRunIds!.delete("history-5");
    render(<TaskChatThread {...props} />);
    expect(container.textContent).not.toContain("Some task history could not be loaded.");
    nativeTranscriptState.errorsByRun.set("history-5", { message: "HTTP 500" });
    transcriptState.errorsByRun.set("history-5", new Error("HTTP 500"));
    nativeTranscriptState.hydratedRunIds!.add("history-5");
    transcriptState.hydratedRunIds!.add("history-5");
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Some task history could not be loaded.");
    expect([...container.querySelectorAll("button")].some(button => button.textContent === "Retry")).toBe(true);
    nativeTranscriptState.errorsByRun.clear();
    transcriptState.errorsByRun.clear();
    nativeTranscriptState.transcriptByRun.set("history-5", [
      assistantEntry("2026-08-25T18:05:10.000Z", "Recovered response after Retry.", "final"),
    ]);
    render(<TaskChatThread {...props} />);
    expect(container.textContent).toContain("Recovered response after Retry.");
    expect(container.textContent).not.toContain("Some task history could not be loaded.");
  });

  it("does not call an unhydrated replacement read a failure after a cancelled open", async () => {
    const props = historyFixture();
    nativeTranscriptState.hydratedRunIds!.delete("history-5");
    transcriptState.hydratedRunIds!.delete("history-5");
    render(<TaskChatThread {...props} />);
    expect(container.textContent).not.toContain("Some task history could not be loaded.");
    nativeTranscriptState.hydratedRunIds!.add("history-5");
    transcriptState.hydratedRunIds!.add("history-5");
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Saved response history-5.");
    expect(container.textContent).not.toContain("Some task history could not be loaded.");
  });

  it("reveals saved logs when one settled native-event read fails", async () => {
    const props = historyFixture();
    const failed = "history-5";
    nativeTranscriptState.transcriptByRun.delete(failed);
    nativeTranscriptState.errorsByRun.set(failed, { message: "HTTP 503", failedAt: "2026-08-25T18:05:12.000Z" });
    transcriptState.transcriptByRun.set(failed, [
      assistantEntry("2026-08-25T18:05:10.000Z", "Recovered from the saved log.", "final"),
    ]);
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Recovered from the saved log.");
    expect(container.textContent).toContain("Saved response history-11.");
    expect(container.textContent).not.toContain("Some task history could not be loaded.");
  });

  it.each(["plan", "initial history", "both transcripts", "empty alternate"])("keeps other turns readable and a real %s failure actionable", async source => {
    const props = historyFixture();
    if (source === "plan") planState.isError = true;
    if (source === "both transcripts" || source === "empty alternate") {
      nativeTranscriptState.transcriptByRun.delete("history-5");
      transcriptState.errorsByRun.set("history-5", new Error("HTTP 500"));
      if (source === "both transcripts") nativeTranscriptState.errorsByRun.set("history-5", { message: "HTTP 500" });
    }
    render(<TaskChatThread {...props} initialHistoryError={source === "initial history"} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Saved response history-11.");
    expect(container.textContent).toContain("Some task history could not be loaded.");
    expect([...container.querySelectorAll("button")].some(button => button.textContent === "Retry")).toBe(true);
  });
});

describe("bounded run output notes", () => {
  const note = "Earlier output from this run isn't shown: it's longer than the page loads.";
  function fixture(runtimeMode: "native" | "legacy" = "native") {
    const linkedRuns = ["first", "long", "last"].map((runId, index) => ({
      runId, runtimeMode, status: "succeeded", agentId: "agent-1", agentName: "Assistant",
      adapterType: runtimeMode === "native" ? "paperclip_runner" : "claude_local",
      createdAt: new Date(Date.UTC(2026, 7, 25, 18, index)).toISOString(),
      startedAt: new Date(Date.UTC(2026, 7, 25, 18, index)).toISOString(),
      finishedAt: new Date(Date.UTC(2026, 7, 25, 18, index, 10)).toISOString(),
    }));
    const ids = linkedRuns.map(run => run.runId);
    nativeTranscriptState.hydratedRunIds = new Set(ids);
    transcriptState.hydratedRunIds = new Set(ids);
    for (const run of linkedRuns) transcriptState.transcriptByRun.set(run.runId, [
      assistantEntry(run.startedAt, `Visible work from ${run.runId}.`, "progress"),
      assistantEntry(run.finishedAt, `Response from ${run.runId}.`, "final"),
    ]);
    const comments = runtimeMode === "native" ? [] : linkedRuns.filter(run => run.runId !== "long").map(run => ({
      id: `${run.runId}:reply`, body: `Response from ${run.runId}.`, runId: run.runId,
      companyId: "company", issueId: "bounded-output", authorType: "agent" as const,
      authorAgentId: "agent-1", authorUserId: null, presentation: null, metadata: null,
      createdAt: new Date(run.finishedAt), updatedAt: new Date(run.finishedAt),
    }));
    return { issueId: "bounded-output", comments, onAdd: async () => {}, linkedRuns };
  }

  it.each((["native", "legacy"] as const).flatMap(runtimeMode => [false, true].map(compactHistory => ({ runtimeMode, compactHistory }))))(
    "marks only the cut log's first drawn work on open and reload ($runtimeMode, compact=$compactHistory)",
    async ({ runtimeMode, compactHistory }) => {
      const props = fixture(runtimeMode);
      transcriptState.truncatedRunIds.add("long");
      const expand = vi.fn();
      for (const key of ["open", "reload"]) {
        render(<TaskChatThread key={key} {...props} compactHistory={compactHistory} onExpandHistory={expand} />);
        await settleThreadLayout();
        const marker = container.querySelector('[data-thread-anchor="long:history-cut"]');
        expect(marker?.textContent).toBe(note);
        expect(container.textContent?.split(note)).toHaveLength(2);
        const anchors = [...container.querySelectorAll("[data-thread-anchor]")];
        expect(anchors.indexOf(marker!)).toBeLessThan(anchors.findIndex(node => /^long:(turn|reply)/.test(node.getAttribute("data-thread-anchor") ?? "")));
        expect(container.querySelector('[data-thread-anchor="first:history-cut"]')).toBeNull();
        expect(container.querySelector('[data-thread-anchor="last:history-cut"]')).toBeNull();
        expect(container.textContent).toContain("Response from last.");
        expect(container.textContent).not.toContain("Some task history could not be loaded.");
        if (compactHistory) {
          const button = [...container.querySelectorAll("button")].find(button => button.textContent === "More run output");
          expect(button).toBeDefined();
          flushSync(() => button!.click());
        }
      }
      expect(expand).toHaveBeenCalledTimes(compactHistory ? 2 : 0);
    },
  );

  it.each(["log", "native"] as const)("keeps compact cut history and a live follow-up readable while its %s sequence gap is loading", async source => {
    vi.useFakeTimers();
    try {
      const props = fixture();
      props.linkedRuns = props.linkedRuns.filter(run => run.runId === "long");
      transcriptState.truncatedRunIds.add("long");
      const catchingUp = source === "native" ? nativeTranscriptState.catchingUpRunIds : transcriptState.catchingUpRunIds;
      const errors = source === "native" ? nativeTranscriptState.errorsByRun : transcriptState.errorsByRun;
      catchingUp.add("follow-up");
      transcriptState.hydratedRunIds!.add("follow-up");
      nativeTranscriptState.hydratedRunIds!.add("follow-up");
      (source === "native" ? nativeTranscriptState : transcriptState).transcriptByRun.set("follow-up", [assistantEntry("2026-08-25T18:03:01Z", "Working on the follow-up.", "progress")]);
      const followUp = { ...nativeRunningRun(), id: "follow-up", createdAt: "2026-08-25T18:03:00Z", startedAt: "2026-08-25T18:03:00Z" };
      const page = () => <TaskChatThread {...props} companyId="company" compactHistory onExpandHistory={() => {}}
        activeRun={followUp} issueStatus="in_progress" />;
      render(page());
      await act(async () => vi.advanceTimersByTimeAsync(15_000));
      expect(container.textContent).toContain("Response from long.");
      expect(container.textContent).toContain(note);
      expect(container.textContent).toContain("More run output");
      expect(container.textContent).toContain("Some task history is still loading.");
      expect(container.textContent).not.toContain("Some task history could not be loaded.");
      errors.set("follow-up", new Error("HTTP 503"));
      render(page());
      expect(container.textContent).toContain("Some task history could not be loaded.");
      expect([...container.querySelectorAll("button")].some(button => button.textContent === "Retry")).toBe(true);
      errors.clear();
      catchingUp.clear();
      render(page());
      expect(container.textContent).not.toContain("Some task history is still loading.");
      expect(container.textContent).not.toContain("Some task history could not be loaded.");
      expect(container.textContent).toContain("Response from long.");
      expect(container.textContent).toContain(note);
    } finally { vi.useRealTimers(); }
  });

  it.each((["native", "legacy"] as const).flatMap(runtimeMode => [false, true].map(compactHistory => ({ runtimeMode, compactHistory }))))(
    "reveals a terminal gap beside only its own run, without a loading or failure bar ($runtimeMode, compact=$compactHistory)",
    async ({ runtimeMode, compactHistory }) => {
      vi.useFakeTimers();
      try {
        const props = fixture(runtimeMode);
        if (runtimeMode === "legacy") props.comments.push({ ...props.comments[0]!,
          id: "long:reply", runId: "long", body: "Response from long.",
          createdAt: new Date("2026-08-25T18:01:10Z"), updatedAt: new Date("2026-08-25T18:01:10Z"),
        });
        transcriptState.incompleteRunIds.add("long");
        for (const key of ["open", "reload"]) {
          render(<TaskChatThread key={key} {...props} issueStatus="done" compactHistory={compactHistory} />);
          await act(async () => vi.advanceTimersByTimeAsync(60_000));
          const marker = container.querySelector('[data-thread-anchor="long:history-missing"]');
          expect(marker?.textContent).toBe("Part of this run's output is missing.");
          expect(marker?.querySelector("svg.lucide-info")).not.toBeNull();
          const anchors = [...container.querySelectorAll("[data-thread-anchor]")];
          expect(anchors.indexOf(marker!)).toBeLessThan(anchors.findIndex(node => /^long:(turn|reply)/.test(node.getAttribute("data-thread-anchor") ?? "")));
          expect(container.textContent?.split("Part of this run's output is missing.")).toHaveLength(2);
          expect(container.querySelector('[data-thread-anchor="first:history-missing"]')).toBeNull();
          expect(container.querySelector('[data-thread-anchor="last:history-missing"]')).toBeNull();
          expect(container.textContent).toContain("Response from long.");
          expect(container.textContent).toContain("Response from last.");
          expect(container.textContent).not.toContain("Some task history is still loading.");
          expect(container.textContent).not.toContain("Some task history could not be loaded.");
          expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
        }
        // Complete native events can cover a lost alternate log, just as they
        // cover a bounded alternate log. The note follows the selected source.
        if (runtimeMode === "native") nativeTranscriptState.transcriptByRun.set("long", transcriptState.transcriptByRun.get("long"));
        else transcriptState.incompleteRunIds.clear();
        render(<TaskChatThread {...props} issueStatus="done" compactHistory={compactHistory} />);
        await act(async () => vi.advanceTimersByTimeAsync(60_000));
        expect(container.textContent).not.toContain("Part of this run's output is missing.");
        expect(container.textContent).toContain("Response from long.");
      } finally { vi.useRealTimers(); }
    },
  );

  it.each([false, true])("does not mark complete native output even when its alternate log is cut (compact=%s)", async compactHistory => {
    const props = fixture();
    nativeTranscriptState.transcriptByRun.set("long", transcriptState.transcriptByRun.get("long"));
    transcriptState.truncatedRunIds.add("long");
    render(<TaskChatThread {...props} compactHistory={compactHistory} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Visible work from long.");
    expect(container.textContent).not.toContain(note);
  });

  it("does not mark a whole selected log", async () => {
    render(<TaskChatThread {...fixture()} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Response from long.");
    expect(container.textContent).not.toContain(note);
  });

  it.each(["native complete", "selected cut log", "no source", "empty alternate", "log after cancelled native", "in flight"] as const)(
    "settles a done task's history after 60 seconds: %s",
    async shape => {
      vi.useFakeTimers();
      try {
        const props = fixture();
        const runId = "long";
        if (shape === "native complete") {
          nativeTranscriptState.transcriptByRun.set(runId, transcriptState.transcriptByRun.get(runId));
          transcriptState.transcriptByRun.delete(runId);
          transcriptState.hydratedRunIds!.delete(runId);
        } else if (shape === "selected cut log") {
          transcriptState.truncatedRunIds.add(runId);
          props.linkedRuns = props.linkedRuns.map(run => run.runId === runId ? { ...run, logBytes: 417_337 } : run);
        } else if (shape === "log after cancelled native") {
          nativeTranscriptState.hydratedRunIds!.delete(runId);
        } else {
          transcriptState.transcriptByRun.delete(runId);
          if (shape !== "empty alternate") transcriptState.hydratedRunIds!.delete(runId);
          nativeTranscriptState.hydratedRunIds!.delete(runId);
          nativeTranscriptState.isInitialHydrating = shape === "in flight";
          transcriptState.isInitialHydrating = shape === "in flight";
        }
        render(<TaskChatThread {...props} issueStatus="done" />);
        await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
        expect(container.querySelector('[data-testid="task-chat-history-loading"]')).toBeNull();
        expect(container.textContent).not.toContain("Some task history could not be loaded.");
        expect(container.textContent?.includes(note)).toBe(shape === "selected cut log");
        expect(container.textContent?.includes("This run's output couldn't be loaded.")).toBe(shape === "no source" || shape === "empty alternate");
        expect(container.textContent?.includes("Some task history is still loading.")).toBe(shape === "in flight");
        if (shape === "native complete" || shape === "log after cancelled native") expect(container.textContent).toContain("Response from long.");
        if (shape === "no source") {
          expect(container.querySelector('[data-thread-anchor="long:history-unavailable"]')?.textContent).toBe("This run's output couldn't be loaded.");
          transcriptState.hydratedRunIds!.add(runId);
          transcriptState.transcriptByRun.set(runId, [assistantEntry("2026-08-25T18:01:10.000Z", "Recovered run output.", "final")]);
          nativeTranscriptState.hydratedRunIds!.add(runId);
          render(<TaskChatThread {...props} issueStatus="done" />);
          expect(container.textContent).toContain("Recovered run output.");
          expect(container.textContent).not.toContain("This run's output couldn't be loaded.");
        }
      } finally { vi.useRealTimers(); }
    },
  );

  it.each([
    { runtimeMode: "native", status: "failed", label: "Run failed" },
    { runtimeMode: "native", status: "timed_out", label: "Run timed out" },
    { runtimeMode: "native", status: "interrupted", label: "Run interrupted" },
    { runtimeMode: "legacy", status: "failed", label: "Couldn't finish" },
    { runtimeMode: "legacy", status: "timed_out", label: "Couldn't finish" },
  ] as const)("keeps the empty-output failure and retry when output is unavailable ($runtimeMode, $status)", async ({ runtimeMode, status, label }) => {
    vi.useFakeTimers();
    try {
      const props = fixture(runtimeMode);
      props.linkedRuns = props.linkedRuns.filter(run => run.runId === "long").map(run => ({ ...run, status }));
      transcriptState.transcriptByRun.clear();
      const retry = vi.fn();
      render(<TaskChatThread {...props} issueStatus="blocked" onRetryFailedRun={retry} />);
      expect(container.querySelector(runtimeMode === "native" ? '[data-testid="task-chat-answer-footer"]' : '[data-thread-anchor="long:failure"]')?.textContent).toContain(label);
      expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).not.toBeNull();
      transcriptState.hydratedRunIds!.clear();
      nativeTranscriptState.hydratedRunIds!.clear();
      render(<TaskChatThread {...props} issueStatus="blocked" onRetryFailedRun={retry} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(container.querySelector('[data-thread-anchor="long:history-unavailable"]')?.textContent).toBe("This run's output couldn't be loaded.");
      expect(container.querySelector(runtimeMode === "native" ? '[data-testid="task-chat-answer-footer"]' : '[data-thread-anchor="long:failure"]')?.textContent).toContain(label);
      const button = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-run-failed-try-again"]');
      expect(button).not.toBeNull();
      await act(async () => { button!.click(); await Promise.resolve(); });
      expect(retry).toHaveBeenCalledWith("long");
    } finally { vi.useRealTimers(); }
  });

  it.each(["native", "legacy"] as const)("keeps the %s credential notice after unavailable output without bypassing its access gate", async runtimeMode => {
    vi.useFakeTimers();
    try {
      const props = fixture(runtimeMode);
      const linkedRuns = props.linkedRuns.filter(run => run.runId === "long").map(run => ({
        ...run, status: "failed", errorCode: "configuration_incomplete", responsibleUserId: "board",
        resultJson: { configurationIncomplete: { selectionFailure: "ai_connection_credential_not_shared",
          credentialAccess: { connectionName: "Selected AI connection" } } },
      }));
      transcriptState.transcriptByRun.clear();
      transcriptState.hydratedRunIds!.clear();
      nativeTranscriptState.hydratedRunIds!.clear();
      render(<TaskChatThread {...props} linkedRuns={linkedRuns} issueStatus="blocked" currentUserId="board" onRetryFailedRun={vi.fn()} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      const note = container.querySelector('[data-thread-anchor="long:history-unavailable"]');
      expect(note?.textContent).toBe("This run's output couldn't be loaded.");
      const notice = container.querySelector('[data-testid="task-chat-credential-access-notice"]');
      expect(notice?.textContent).toContain("Selected AI connection");
      expect(notice?.textContent).toContain("you don’t");
      expect(notice?.querySelector('a[href="/agents/agent-1/runtime"]')).not.toBeNull();
      expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).toBeNull();
      const anchors = [...container.querySelectorAll("[data-thread-anchor]")];
      expect(anchors.indexOf(note!)).toBeLessThan(anchors.findIndex(node => node.contains(notice)));
    } finally { vi.useRealTimers(); }
  });

  it("keeps an accepted response fallback after the unavailable-output note", async () => {
    vi.useFakeTimers();
    try {
      const props = fixture();
      const linkedRuns = props.linkedRuns.filter(run => run.runId === "long").map(run => ({ ...run,
        resultJson: { acceptedResult: { schema: "paperclip.run_result.v1", summary: "Saved response without a readable transcript." } },
      }));
      transcriptState.transcriptByRun.clear();
      transcriptState.hydratedRunIds!.clear();
      nativeTranscriptState.hydratedRunIds!.clear();
      render(<TaskChatThread {...props} linkedRuns={linkedRuns} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(container.querySelector('[data-thread-anchor="long:history-unavailable"]')?.textContent).toBe("This run's output couldn't be loaded.");
      expect(container.textContent).toContain("Saved response without a readable transcript.");
    } finally { vi.useRealTimers(); }
  });

  it("keeps a completed native reply visible through warm hold, terminal transition, and cancelled log refresh", async () => {
    vi.useFakeTimers();
    try {
      const props = fixture();
      nativeTranscriptState.transcriptByRun.set("long", transcriptState.transcriptByRun.get("long"));
      transcriptState.transcriptByRun.delete("long");
      transcriptState.hydratedRunIds!.delete("long");
      for (const phase of ["open after reply", "ended", "cancelled read"] as const) {
        const linkedRuns = props.linkedRuns.filter(run => run.runId === "long").map(run => ({
          ...run, status: phase === "open after reply" ? "running" : "succeeded", logBytes: phase === "open after reply" ? 0 : 217_299,
        }));
        render(<TaskChatThread {...props} linkedRuns={linkedRuns}
          comments={[{ id: "saved-final", body: "Response from long.", runId: "long", companyId: "company", issueId: props.issueId,
            authorType: "agent", authorAgentId: "agent-1", authorUserId: null, presentation: null, metadata: null,
            createdAt: new Date("2026-08-25T18:01:10Z"), updatedAt: new Date("2026-08-25T18:01:10Z") }]}
          activeRun={phase === "open after reply" ? { ...nativeRunningRun(), id: "long" } : undefined}
          issueStatus="done" />);
        await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
        expect(container.textContent, phase).toContain("Response from long.");
        expect(container.textContent, phase).not.toContain("Some task history is still loading.");
        expect(container.textContent, phase).not.toContain("Some task history could not be loaded.");
        expect(container.textContent, phase).not.toContain("This run's output couldn't be loaded.");
        expect(container.textContent, phase).not.toContain(note);
      }
    } finally { vi.useRealTimers(); }
  });

  it("marks a fresher selected log and removes the note when native events cover it", async () => {
    const props = fixture();
    nativeTranscriptState.transcriptByRun.set("long", [assistantEntry("2026-08-25T18:01:01.000Z", "Older native activity.", "progress")]);
    transcriptState.truncatedRunIds.add("long");
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    expect(container.textContent?.split(note)).toHaveLength(2);
    nativeTranscriptState.transcriptByRun.set("long", transcriptState.transcriptByRun.get("long"));
    render(<TaskChatThread {...props} />);
    expect(container.textContent).not.toContain(note);
  });

  it("keeps the note paired with retained log output through a failed refresh", async () => {
    const props = fixture();
    transcriptState.truncatedRunIds.add("long");
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    transcriptState.transcriptByRun.delete("long");
    transcriptState.truncatedRunIds.clear();
    transcriptState.errorsByRun.set("long", new Error("HTTP 500"));
    render(<TaskChatThread {...props} />);
    expect(container.textContent).toContain("Response from long.");
    expect(container.textContent?.split(note)).toHaveLength(2);
  });

  it("does not mislabel retained native output while a cut log read fails", async () => {
    const props = fixture();
    nativeTranscriptState.transcriptByRun.set("long", transcriptState.transcriptByRun.get("long"));
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    transcriptState.transcriptByRun.set("long", [assistantEntry("2026-08-25T18:01:11.000Z", "Newer failed-read tail.", "final")]);
    transcriptState.truncatedRunIds.add("long");
    transcriptState.errorsByRun.set("long", new Error("HTTP 500"));
    render(<TaskChatThread {...props} />);
    expect(container.textContent).toContain("Response from long.");
    expect(container.textContent).not.toContain(note);
  });
});

describe("TaskChatThread runtime transcript selection", () => {
  it.each(["queued", "running"])("retains the live log transport for a %s native run with event history", (status) => {
    nativeTranscriptState.hydratedRunIds = new Set(["native-run"]);
    nativeTranscriptState.transcriptByRun.set("native-run", [
      { kind: "assistant", text: "Native progress", ts: "2026-08-25T18:00:01.000Z", channel: "progress" },
    ]);
    const props = {
      issueId: "native-live", comments: [], onAdd: async () => {},
      linkedRuns: [{ runId: "native-run", runtimeMode: "native" as const,
        status, agentId: "agent-1", adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z" }],
    };
    render(<TaskChatThread {...props} />);
    expect(transcriptHookRuns.legacy.at(-1)).toMatchObject([{ id: "native-run", status }]);

    render(<TaskChatThread {...props} linkedRuns={[{ ...props.linkedRuns[0], status: "succeeded" }]} />);
    // HIST10: read both durable sources on settled runs too; native history can be older than the saved log.
    expect(transcriptHookRuns.legacy.at(-1)).toMatchObject([{ id: "native-run", status: "succeeded" }]);
  });

  it("does not download fallback logs until native events are empty or fail", () => {
    const props = {
      issueId: "native-history", comments: [], onAdd: async () => {},
      linkedRuns: [{ runId: "native-run", runtimeMode: "native" as const,
        status: "succeeded", agentId: "agent-1", adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z" }],
    };
    nativeTranscriptState.hydratedRunIds = new Set();
    render(<TaskChatThread {...props} />);
    expect(transcriptHookRuns.legacy.at(-1)).toEqual([]);
    expect(container.querySelector('[aria-busy="true"]')).not.toBeNull();

    nativeTranscriptState.hydratedRunIds = new Set(["native-run"]);
    nativeTranscriptState.transcriptByRun.set("native-run", [{ kind: "assistant", text: "Native response", ts: "2026-08-25T18:00:01.000Z", channel: "final" }]);
    render(<TaskChatThread {...props} />);
    expect(transcriptHookRuns.legacy.at(-1)).toEqual([]);

    nativeTranscriptState.transcriptByRun.clear();
    render(<TaskChatThread {...props} />);
    expect(transcriptHookRuns.legacy.at(-1)).toMatchObject([{ id: "native-run" }]);

    nativeTranscriptState.hydratedRunIds = new Set();
    nativeTranscriptState.errorsByRun.set("native-run", { message: "Unavailable" });
    render(<TaskChatThread {...props} />);
    expect(transcriptHookRuns.legacy.at(-1)).toMatchObject([{ id: "native-run" }]);
  });

  it("selects persisted runtime facts while retaining the log parser as native fallback", () => {
    nativeTranscriptState.hydratedRunIds = new Set(["native-run"]);
    renderThread({
      comments: [],
      onAdd: async () => {},
      linkedRuns: [
          {
            runId: "native-run",
            runtimeMode: "native",
            status: "succeeded",
            agentId: "agent-1",
            adapterType: "paperclip_runner",
            createdAt: "2026-08-25T18:00:00.000Z",
            startedAt: "2026-08-25T18:00:00.000Z",
          },
          ...DIRECT_ADAPTER_TYPES.map((adapterType, index) => ({
            runId: `legacy-run-${index}`,
            runtimeMode: "legacy" as const,
            status: "succeeded",
            agentId: `agent-${index + 2}`,
            adapterType,
            createdAt: `2026-08-25T18:0${index + 1}:00.000Z`,
            startedAt: `2026-08-25T18:0${index + 1}:00.000Z`,
          })),
        ],
    });

    const legacyRuns = transcriptHookRuns.legacy.at(-1) as Array<{
      id: string;
    }>;
    const nativeRuns = transcriptHookRuns.native.at(-1) as Array<{
      id: string;
    }>;
    expect(legacyRuns.map((run) => run.id)).toEqual([
      "native-run",
      ...DIRECT_ADAPTER_TYPES.map((_, index) => `legacy-run-${index}`),
    ]);
    expect(nativeRuns.map((run) => run.id)).toEqual(["native-run"]);
  });

  it.each([false, true])("keeps the runner identity and activity mounted through startup (mobile=%s)", async (mobile) => {
    sidebarState.isMobile = mobile;
    const run = nativeRunningRun();
    const comment = {
      id: "startup-message", companyId: "company", issueId: "issue",
      authorType: "user" as const, authorUserId: "board", authorAgentId: null,
      body: "Check the sandbox configuration.",
      presentation: null, metadata: null,
      createdAt: new Date(), updatedAt: new Date(),
    };
    const props = {
      comments: [comment], onAdd: async () => {}, issueStatus: "in_progress",
      currentUserId: "board", issueAssigneeAgentId: "agent-1",
      agentMap: new Map([["agent-1", { id: "agent-1", name: "Runner", adapterType: "paperclip_runner", icon: "code" } as Agent]]),
    };
    renderThread({ ...props, comments: [] });
    await act(async () => { editorCallbacks.change(comment.body); });
    await act(async () => {
      container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click();
    });
    renderThread({ ...props, comments: [{ ...comment, clientStatus: "pending" }] });
    const identity = container.querySelector('[data-testid="task-chat-agent-identity"]');
    const header = container.querySelector('[data-testid="task-chat-runner-identity-row"]');
    const activity = container.querySelector('[data-testid="task-chat-current-activity-label"]');
    expect(identity?.textContent).toBe("Runner");
    expect(identity?.querySelector("svg, img")).not.toBeNull();
    expect(activity?.textContent).toBe("Getting ready");

    renderThread(props);
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBe(header);
    expect(container.querySelector('[data-testid="task-chat-current-activity-label"]')).toBe(activity);

    // The server's first stage after the claim is getting_ready, so the line does not change.
    for (const startup of [
      { ...run, runtimeMode: undefined, status: "queued", startedAt: null },
      { ...run, runtimeMode: "legacy" as const, currentStatusMessage: "run started", startupStage: "getting_ready" as const },
      { ...run, startupStage: "getting_ready" as const },
    ]) {
      renderThread({ ...props, activeRun: startup });
      expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
      expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBe(header);
      expect(container.querySelector('[data-testid="task-chat-current-activity-label"]')).toBe(activity);
      expect(activity?.textContent).toBe("Getting ready");
      expect(header?.textContent).toContain("Working");
      expect(container.textContent).not.toContain("Queued");
      expect(container.querySelector('[data-testid="task-chat-live-run-pill"]')).toBeNull();
      expect(container.textContent).not.toContain("run started");
    }

    nativeTranscriptState.transcriptByRun.set(run.id, [
      { kind: "thinking", ts: "2026-08-25T18:00:01.000Z", text: "", lifecycle: "started", itemId: "reasoning-1" },
    ]);
    renderThread({ ...props, activeRun: run });
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
    expect(container.querySelector('[data-testid="task-chat-runner-identity-row"]')).toBe(header);
    expect(container.textContent).toContain("Thinking");
  });

  it("names a claimed run's startup stage in the activity slot until agent activity arrives", async () => {
    const run = nativeRunningRun();
    const props = {
      comments: [], onAdd: async () => {}, issueStatus: "in_progress",
      currentUserId: "board", issueAssigneeAgentId: "agent-1",
      agentMap: new Map([["agent-1", { id: "agent-1", name: "Runner", adapterType: "paperclip_runner", icon: "code" } as Agent]]),
    };
    const activity = () => container.querySelector('[data-testid="task-chat-current-activity-label"]');
    renderThread({ ...props, activeRun: { ...run, startupStage: "connecting_tools" } });
    expect(activity()?.textContent).toBe("Connecting tools");
    // The stage is the activity line; the header keeps its usual Working status.
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent).toContain("Working");

    // A shown stage stays up long enough to read; the next one shows once it has stayed current for the show delay.
    await act(async () => { await new Promise(resolve => setTimeout(resolve, startupLabelHoldMs("Connecting tools"))); });
    renderThread({ ...props, activeRun: { ...run, startupStage: "starting_agent", startupSessionResumed: true } });
    expect(activity()?.textContent).toBe("Connecting tools");
    await act(async () => { await new Promise(resolve => setTimeout(resolve, STARTUP_LABEL_SHOW_DELAY_MS + 50)); });
    expect(activity()?.textContent).toBe("Resuming session");

    nativeTranscriptState.transcriptByRun.set(run.id, [
      { kind: "thinking", ts: "2026-08-25T18:00:01.000Z", text: "", lifecycle: "started", itemId: "reasoning-1" },
    ]);
    renderThread({ ...props, activeRun: { ...run, startupStage: "starting_agent" } });
    expect(container.textContent).not.toContain("Starting agent");
    expect(container.textContent).not.toContain("Resuming session");
  });

  it("does not name a startup stage for a queued run", () => {
    const run = nativeRunningRun();
    renderThread({
      comments: [], onAdd: async () => {}, issueStatus: "in_progress",
      currentUserId: "board", issueAssigneeAgentId: "agent-1",
      agentMap: new Map([["agent-1", { id: "agent-1", name: "Runner", adapterType: "paperclip_runner", icon: "code" } as Agent]]),
      activeRun: { ...run, status: "queued", startedAt: null, startupStage: "connecting_tools" },
    });
    expect(container.textContent).not.toContain("Connecting tools");
  });

  it.each([false, true].flatMap(mobile => ["streamed", "late", "absent"].map(reply => ({ mobile, reply }))))(
    "keeps report fallbacks behind complete terminal history ($reply, mobile=$mobile)",
    ({ mobile, reply }) => {
      sidebarState.isMobile = mobile;
      const run = nativeRunningRun();
      const summary = "The report contains a longer account of the completed work.";
      const finalText = "The final reply is complete.";
      const result = {
        schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary,
        completionClaim: { objectiveSatisfied: true, remainingWork: [] },
      };
      const events: HeartbeatRunEvent[] = [];
      const append = (eventType: string, payload: Record<string, unknown>) => {
        const seq = events.length + 1;
        events.push({
          id: seq, runId: run.id, seq, eventType,
          companyId: "company", agentId: run.agentId, stream: "system", level: "info", color: null, message: null,
          createdAt: new Date(`2026-08-25T18:00:0${seq}.000Z`),
          payload: { prpEvent: {
            schema: "paperclip.prp.event.v1", schemaVersion: 1,
            runId: run.id, eventType, sourceEventId: `event-${seq}`,
            itemId: "final-reply", payload,
          } },
        });
        nativeTranscriptState.transcriptByRun.set(run.id, nativeRunEventsToTranscript(events));
      };
      const props = { comments: [], onAdd: async () => {}, issueStatus: "in_progress" };
      nativeTranscriptState.terminalHydratedRunIds = new Set();
      append("run.result.proposed", result);
      renderThread({ ...props, activeRun: run });
      const identity = container.querySelector('[data-testid="task-chat-agent-identity"]');
      expect(container.textContent).not.toContain(summary);

      if (reply === "streamed") {
        append("item.delta", { kind: "agentMessage", channel: "final", text: "The final reply" });
        renderThread({ ...props, activeRun: run });
        expect(container.textContent).toContain("The final reply");
        expect(container.textContent).not.toContain(summary);
        expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBe(identity);
        append("item.completed", { kind: "agentMessage", channel: "final", text: finalText });
        renderThread({ ...props, activeRun: run });
        expect(container.textContent?.split(finalText)).toHaveLength(2);
      }

      const linkedRun = {
        ...run, runId: run.id, status: "succeeded", finishedAt: "2026-08-25T18:00:10.000Z",
        resultJson: { nativeResult: result },
      };
      renderThread({ ...props, linkedRuns: [linkedRun] });
      expect(container.textContent).not.toContain(summary);

      if (reply === "late") {
        append("item.completed", { kind: "agentMessage", channel: "final", text: finalText });
      }
      nativeTranscriptState.terminalHydratedRunIds = new Set([run.id]);
      renderThread({ ...props, linkedRuns: [linkedRun] });
      const displayed = reply === "absent" ? summary : finalText;
      expect(container.textContent?.split(displayed)).toHaveLength(2);
      if (reply !== "absent") expect(container.textContent).not.toContain(summary);

      renderThread({
        ...props, linkedRuns: [linkedRun], comments: [{
          id: "saved-response", companyId: "company", issueId: "issue", runId: run.id,
          authorType: "agent", authorAgentId: run.agentId, authorUserId: null,
          body: displayed, presentation: null, metadata: null,
          createdAt: new Date("2026-08-25T18:00:10.000Z"), updatedAt: new Date("2026-08-25T18:00:10.000Z"),
        }],
      });
      expect(container.textContent?.split(displayed)).toHaveLength(2);
      if (reply !== "absent") expect(container.textContent).not.toContain(summary);
    },
  );

  it.each(["summary", "provider", "empty"])("keeps empty terminal history pending before resolving its %s response", (response) => {
    const run = nativeRunningRun();
    const summary = "The accepted report is ready.";
    const finalText = "The provider's actual final reply.";
    const props = { comments: [], onAdd: async () => {}, issueStatus: "in_progress" };
    nativeTranscriptState.terminalHydratedRunIds = new Set();
    nativeTranscriptState.transcriptByRun.set(run.id, []);
    renderThread({ ...props, activeRun: run });
    const linkedRun = {
      ...run, runId: run.id, status: "succeeded", finishedAt: "2026-08-25T18:00:10.000Z",
      resultJson: response === "empty" ? null : {
        nativeResult: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary },
      },
    };
    renderThread({ ...props, linkedRuns: [linkedRun] });
    expect(container.textContent).not.toContain(summary);
    expect(container.textContent).not.toContain("The runner returned no user-facing response.");

    if (response === "provider") {
      nativeTranscriptState.transcriptByRun.set(run.id, [assistantEntry("2026-08-25T18:00:05.000Z", finalText, "final")]);
    }
    nativeTranscriptState.terminalHydratedRunIds = new Set([run.id]);
    renderThread({ ...props, linkedRuns: [linkedRun] });
    if (response === "empty") {
      expect(container.textContent).toContain("The runner returned no user-facing response.");
    } else {
      expect(container.textContent?.split(response === "summary" ? summary : finalText)).toHaveLength(2);
      expect(container.textContent).not.toContain("The runner returned no user-facing response.");
      if (response === "provider") expect(container.textContent).not.toContain(summary);
    }
  });

  it("keeps runner layout during admission and native transcripts scoped to native runs", () => {
    nativeTranscriptState.transcriptByRun.set("native-run", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Checking the task.", "progress"),
      assistantEntry("2026-08-25T18:00:02.000Z", "The task is ready.", "final"),
    ]);

    const run = nativeRunningRun();

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: run,
    });

    expect(
      container.querySelector('[data-testid="task-chat-runner-turn"]'),
    ).not.toBeNull();
    expect(container.textContent).toContain("Checking the task.");
    expect(container.textContent).toContain("The task is ready.");

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: { ...run, runtimeMode: "legacy" },
    });

    expect(
      container.querySelector('[data-testid="task-chat-runner-turn"]'),
    ).not.toBeNull();
    expect(transcriptHookRuns.native.at(-1)).toEqual([]);

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: { ...run, adapterType: "codex_local" },
    });

    expect(
      container.querySelector('[data-testid="task-chat-runner-turn"]'),
    ).toBeNull();
  });


  it.each((["matching", "document_only", "absent", "other_revision"] as const).flatMap(evidence =>
    ["restore_unsafe_archive", "restore_invalid_metadata"].map(code => [evidence, code] as const)))("reports %s saved-plan evidence for %s without offering another provider turn", (evidence, code) => {
    if (evidence !== "absent") planState.data = planDocument();
    renderThread({
      issueId: "issue-1",
      comments: [],
      onAdd: async () => {},
      issueStatus: "blocked",
      interactions: evidence === "absent" || evidence === "document_only" ? [] : [planReviewInteraction("accepted", evidence === "matching" ? "revision-3" : "revision-2", "restore-run")],
      onRetryFailedRun: vi.fn(),
      linkedRuns: [{
        runId: "restore-run", runtimeMode: "legacy", status: "failed", errorCode: "workspace_restore_failed",
        agentId: "agent-1", agentName: "Runner", adapterType: "grok_local",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z", finishedAt: "2026-08-25T18:00:02.000Z",
        resultJson: { workspaceRestoreFailure: code, workspaceRestorePath: ".claude/skills/paperclip", finalResponseRecorded: false,
          ...(evidence === "document_only" ? { savedPlanRevisionId: "revision-3" } : {}),
        },
      }],
    });
    const marker = container.querySelector('[data-testid="task-chat-collapsible-marker"]');
    expect(marker?.textContent).toContain("Workspace restore failed");
    flushSync(() => marker!.querySelector<HTMLButtonElement>('button[aria-expanded]')!.click());
    expect(marker?.textContent).toContain("Workspace files need recovery");
    expect(marker?.textContent).toContain("No final response was recorded");
    expect(marker?.textContent).toContain(".claude/skills/paperclip");
    expect(marker?.querySelector('a[href*="/runs/restore-run"]')).not.toBeNull();
    expect(marker?.textContent.includes("after the plan was saved")).toBe(evidence === "matching" || evidence === "document_only");
    expect(Boolean(marker?.querySelector('a[href*="document-plan"]'))).toBe(evidence === "matching" || evidence === "document_only");
    expect(marker?.querySelector('[data-testid="task-chat-run-failed-try-again"]')).toBeNull();
  });

  it("uses neutral wording for an unclassified historical legacy failure", () => {
    renderThread({
      comments: [],
      onAdd: async () => {},
      linkedRuns: [{
        runId: "old-run", runtimeMode: "legacy", status: "failed", errorCode: "adapter_failed",
        agentId: "agent-1", agentName: "Runner", adapterType: "grok_local",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: null, finishedAt: "2026-08-25T18:00:02.000Z",
      }],
    });
    expect(container.textContent).toContain("The run failed");
    expect(container.textContent).not.toContain("before returning an answer");
    expect(container.textContent).not.toContain("Workspace restore failed");
  });

  it("directs a missing starting branch to repair instead of offering an unchanged retry", () => {
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "blocked",
      onRetryFailedRun: vi.fn(),
      linkedRuns: [{
        runId: "missing-branch-run", runtimeMode: "legacy", status: "failed", errorCode: "configuration_incomplete",
        agentId: "agent-1", agentName: "Worker", adapterType: "claude_local",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: null, finishedAt: "2026-08-25T18:00:02.000Z",
        resultJson: { configurationIncomplete: { reason: "workspace_base_ref_unresolved", requestedRef: "main" } },
      }],
    });
    expect(container.textContent).toContain("Starting branch unavailable");
    expect(container.textContent).toContain("Repair the starting branch below before retrying.");
    expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).toBeNull();
  });

  it.each(["legacy", "native"] as const)("keeps a %s credential denial expanded and replaces it after a successful attempt", (runtimeMode) => {
    const denied = {
      runId: "credential-run", runtimeMode, status: "failed", errorCode: "configuration_incomplete",
      agentId: "agent-1", agentName: "Codie", adapterType: runtimeMode === "native" ? "paperclip_runner" : "codex_local",
      responsibleUserId: "nicky", createdAt: "2026-08-25T18:00:00Z", startedAt: null, finishedAt: "2026-08-25T18:00:02Z",
      resultJson: { configurationIncomplete: { selectionFailure: "ai_connection_credential_not_shared", credentialAccess: { connectionName: "Dotta’s API Key" } } },
    };
    const props = { comments: [], onAdd: async () => {}, issueStatus: "blocked", currentUserId: "nicky", onRetryFailedRun: vi.fn() };
    render(<TaskChatThread {...props} linkedRuns={[denied]} />);
    const alert = container.querySelector('[data-testid="task-chat-credential-access-notice"]');
    expect(alert?.getAttribute("role")).toBe("alert");
    expect(alert?.textContent).toContain("Codie is configured to use Dotta’s API Key, but you don’t have access");
    expect(alert?.querySelector('a[href="/agents/agent-1/runtime"]')).not.toBeNull();
    expect(alert?.querySelector('a[href*="/runs/credential-run"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).toBeNull();
    render(<TaskChatThread {...props} linkedRuns={[denied, { ...denied, runId: "new-run", status: "succeeded",
      resultJson: null, errorCode: null, createdAt: "2026-08-25T18:01:00Z", startedAt: "2026-08-25T18:01:00Z", finishedAt: "2026-08-25T18:01:02Z" }]} />);
    expect(container.querySelector('[data-testid="task-chat-credential-access-notice"]')).toBeNull();
  });

  it("directs a missing personal AI credential to its card without offering a premature retry", () => {
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "blocked",
      onRetryFailedRun: vi.fn(),
      interactions: [{
        ...pendingConnectionIntentInteraction, sourceRunId: "missing-ai-run",
        payload: { ...pendingConnectionIntentInteraction.payload, purpose: "ai" },
      }],
      linkedRuns: [{
        runId: "missing-ai-run", runtimeMode: "legacy", status: "failed", errorCode: "configuration_incomplete",
        agentId: "agent-1", agentName: "Chief of Staff", adapterType: "claude_local",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: null, finishedAt: "2026-08-25T18:00:02.000Z",
      }],
    });
    expect(container.textContent).toContain("AI connection needed");
    expect(container.textContent).toContain("Use the connection card below to continue.");
    expect(container.textContent).not.toContain("The selected AI account is unavailable");
    expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).toBeNull();
  });

  it.each(["timestamp", "resolved-review"].flatMap(owner => [false, true].map(coordinator => ({ owner, coordinator }))))("keeps a saved Plan visible while its completed output is deferred ($owner, Coordinator=$coordinator)", async ({ owner, coordinator }) => {
    const runId = "saved-plan-run";
    planState.data = planDocument({ updatedAt: new Date("2026-08-25T18:00:02.000Z") });
    nativeTranscriptState.hydratedRunIds = new Set();
    nativeTranscriptState.terminalHydratedRunIds = new Set();
    const props = {
      issueId: "issue-1", compactHistory: true, onAdd: async () => {}, onExpandHistory: vi.fn(),
      comments: [{ ...createLongThreadComments()[3], id: "saved-plan-reply", authorType: "agent" as const,
        authorAgentId: "agent-1", body: "The saved Plan is ready.", runId }],
      interactions: owner === "resolved-review" ? [planReviewInteraction("accepted", "revision-3", runId)] : [],
      linkedRuns: [{ runId, runtimeMode: "native" as const, status: "succeeded", agentId: "agent-1", adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z", finishedAt: "2026-08-25T18:00:03.000Z" }],
    };
    const show = (compactHistory: boolean) => render(<CoordinatorPresentation.Provider value={coordinator}>
      <TaskChatThread {...props} compactHistory={compactHistory} />
    </CoordinatorPresentation.Provider>);
    show(true);
    await settleThreadLayout();
    expect(transcriptHookRuns.native.at(-1)).toEqual([]);
    expect(container.querySelectorAll('[data-testid="task-chat-plan-preview"]')).toHaveLength(1);
    expect(container.textContent).toContain("Preview the Plan");
    const editor = container.querySelector('[data-testid="mock-editor"]');
    show(false);
    expect(container.querySelectorAll('[data-testid="task-chat-plan-preview"]')).toHaveLength(1);
    expect(container.querySelector('[data-testid="mock-editor"]')).toBe(editor);
  });

  it("projects the saved Plan inline at its native write_document boundary", () => {
    planState.data = planDocument({
      updatedAt: new Date("2026-08-25T18:00:02.000Z"),
    });
    nativeTranscriptState.transcriptByRun.set("native-plan", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Preparing the Plan.", "progress"),
      {
        kind: "tool_call",
        ts: "2026-08-25T18:00:02.000Z",
        name: "write_document",
        toolUseId: "write-plan",
        input: { key: "plan" },
      },
      {
        kind: "tool_result",
        ts: "2026-08-25T18:00:02.100Z",
        toolUseId: "write-plan",
        toolName: "write_document",
        content: "revision-3",
      },
      assistantEntry("2026-08-25T18:00:03.000Z", "Plan revision is ready for review.", "progress"),
    ]);

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: nativePlanRun("native-plan"),
    });

    const preview = container.querySelector(
      '[data-testid="task-chat-plan-preview"]',
    );
    expect(preview).not.toBeNull();
    expect(preview?.textContent).toContain("Preview the Plan");
    expect(
      preview?.closest('[data-testid="task-chat-runner-turn"]'),
    ).not.toBeNull();
    const rows = [
      ...container.querySelectorAll(
        '[data-testid="task-chat-turn-timeline-row"]',
      ),
    ];
    expect(rows.findIndex((row) => row.contains(preview))).toBeGreaterThan(0);
  });

  it.each([
    { name: "write_document", anchored: true },
    { name: "mcp__paperclip__write_document", anchored: false },
  ])("anchors a settled ACP Plan only at the normalized display name $name", ({ name, anchored }) => {
    const runId = "acpx-plan";
    planState.data = planDocument({ updatedAt: new Date("2026-08-25T18:00:02.000Z") });
    const events = ["started", "completed"].map((phase, index) => ({
      id: index + 1,
      companyId: "company-1",
      agentId: "agent-1",
      stream: "system",
      level: "info",
      color: null,
      message: null,
      runId,
      seq: index + 1,
      eventType: `tool.execution.${phase}`,
      createdAt: new Date(`2026-08-25T18:00:0${index + 1}.000Z`),
      payload: {
        prpEvent: {
          schema: "paperclip.prp.event.v1",
          schemaVersion: 1,
          runId,
          eventType: `tool.execution.${phase}`,
          sourceEventId: `acpx-write-${index + 1}`,
          sourceKind: "runner",
          sourceInstanceId: "runner-1",
          sourceSeq: index + 1,
          normalizedSessionId: "session-1",
          emittedAt: `2026-08-25T18:00:0${index + 1}.000Z`,
          payload: {
            schema: "paperclip.tool.execution.v1",
            executionId: "write-plan",
            transport: anchored ? "mcp" : "builtin",
            namespace: anchored ? "paperclip" : null,
            name,
            operation: "execute",
            readOnly: false,
            status: phase === "completed" ? "completed" : "running",
            output: null,
            outputBytes: 0,
            outputTruncated: false,
            outputDigest: null,
          },
        },
      },
    } satisfies HeartbeatRunEvent));
    // Exercise persisted ACP display events, without native raw arguments or
    // a fabricated semantic-tool receipt, through the actual transcript parser.
    nativeTranscriptState.transcriptByRun.set(runId, nativeRunEventsToTranscript(events));
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "blocked",
      linkedRuns: [{
        runId,
        runtimeMode: "native",
        status: "succeeded",
        agentId: "agent-1",
        agentName: "Runner",
        adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:00:00.000Z",
        startedAt: "2026-08-25T18:00:00.000Z",
        finishedAt: "2026-08-25T18:00:03.000Z",
      }],
    });
    const preview = container.querySelector('[data-testid="task-chat-plan-preview"]');
    const fallback = container.querySelector('[data-testid="task-chat-plan-preview-fallback"]');
    expect(Boolean(preview)).toBe(anchored);
    expect(Boolean(fallback)).toBe(!anchored);
    expect((preview ?? fallback)?.textContent).toContain("Preview the Plan");
    expect((preview ?? fallback)?.closest('[data-testid="task-chat-turn"][data-settled="true"]')).not.toBeNull();
  });

  it("retains a native Plan as a visible fallback while its write boundary is unavailable", () => {
    planState.data = planDocument({
      updatedAt: new Date("2026-08-25T18:00:02.000Z"),
    });
    nativeTranscriptState.transcriptByRun.set("native-plan-fallback", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Recovering the Plan transcript.", "progress"),
    ]);

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: nativePlanRun("native-plan-fallback"),
    });

    const fallback = container.querySelector(
      '[data-testid="task-chat-plan-preview-fallback"]',
    );
    expect(fallback?.textContent).toContain("Preview the Plan");
    expect(
      fallback?.closest('[data-testid="task-chat-runner-turn"]'),
    ).not.toBeNull();
    expect(
      container.querySelector('[data-testid="task-chat-plan-preview"]'),
    ).toBeNull();
  });

  it("suppresses early provider wait prose when its native interaction is pending", () => {
    nativeTranscriptState.transcriptByRun.set("native-wait", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Waiting for Plan approval.", "final"),
    ]);

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      interactions: [
        planReviewInteraction("pending", "revision-3", "native-wait"),
      ],
      activeRun: nativePlanRun("native-wait"),
    });

    expect(container.textContent).toContain("Review the Plan");
    expect(container.textContent).not.toContain("Waiting for Plan approval.");
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]'),
    ).toBeNull();
  });

  it("uses the live log when a native run has no persisted event transcript", () => {
    transcriptState.transcriptByRun.set("native-run", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Visible from the runner log fallback.", "progress"),
    ]);

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: nativeRunningRun(),
    });

    expect(container.textContent).toContain(
      "Visible from the runner log fallback.",
    );
  });

  it("uses a fresher live log when native event polling fails after earlier events", () => {
    nativeTranscriptState.transcriptByRun.set("native-run", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Stale native activity.", "progress"),
    ]);
    nativeTranscriptState.errorsByRun.set("native-run", {
      message: "event endpoint unavailable",
      failedAt: "2026-08-25T18:00:02.000Z",
    });
    transcriptState.transcriptByRun.set("native-run", [
      assistantEntry("2026-08-25T18:00:03.000Z", "Fresh activity from the runner log.", "progress"),
    ]);

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: nativeRunningRun(),
    });

    expect(container.textContent).toContain(
      "Fresh activity from the runner log.",
    );
    expect(container.textContent).not.toContain("Stale native activity.");
    expect(container.textContent).not.toContain("temporarily unavailable");
  });

  it("keeps legacy channel-less native messages readable across settlement", () => {
    nativeTranscriptState.transcriptByRun.set("native-run", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Persisted before message channels existed.", "unknown"),
    ]);

    const run = nativeRunningRun();

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: run,
    });

    expect(
      container.querySelector('[data-testid="task-chat-phase-interstitial"]')
        ?.textContent,
    ).toContain("Persisted before message channels existed.");
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]'),
    ).toBeNull();

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "done",
      activeRun: {
        ...run,
        status: "succeeded",
        finishedAt: "2026-08-25T18:00:02.000Z",
      },
    });

    expect(
      container.querySelector('[data-testid="task-chat-phase-interstitial"]'),
    ).toBeNull();
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]')
        ?.textContent,
    ).toContain("Persisted before message channels existed.");
  });

  it("recomputes a runner turn when only the message channel changes", () => {
    const run = nativeRunningRun();
    const renderRun = () =>
      renderThread({
        comments: [],
        onAdd: async () => {},
        issueStatus: "in_progress",
        activeRun: run,
      });

    nativeTranscriptState.transcriptByRun.set("native-run", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Same text.", "progress"),
    ]);
    renderRun();
    expect(
      container.querySelector('[data-testid="task-chat-phase-interstitial"]')
        ?.textContent,
    ).toContain("Same text.");
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]'),
    ).toBeNull();

    nativeTranscriptState.transcriptByRun.set("native-run", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Same text.", "final"),
    ]);
    renderRun();
    expect(
      container.querySelector('[data-testid="task-chat-phase-interstitial"]'),
    ).toBeNull();
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]')
        ?.textContent,
    ).toContain("Same text.");
  });

  it("recomputes a runner turn when only usage totals change", () => {
    const run = nativeRunningRun();
    const usageEntry = (inputTokens: number) => ({
      kind: "result" as const,
      ts: "2026-08-25T18:00:01.000Z",
      text: "",
      inputTokens,
      outputTokens: 5,
      cachedTokens: 0,
      costUsd: 0,
      subtype: "paperclip_runner_usage",
      isError: false,
      errors: [],
    });
    const renderRun = () =>
      renderThread({
        comments: [],
        onAdd: async () => {},
        issueStatus: "in_progress",
        activeRun: run,
      });
    const revealUsage = () => {
      const summary = container.querySelector<HTMLButtonElement>(
        '[data-testid="task-chat-activity-phase-toggle"]',
      );
      expect(summary).not.toBeNull();
      if (summary?.getAttribute("aria-expanded") !== "true") {
        flushSync(() => summary!.click());
      }
    };

    nativeTranscriptState.transcriptByRun.set("native-run", [usageEntry(10)]);
    renderRun();
    revealUsage();
    expect(container.textContent).toContain("↑10");

    nativeTranscriptState.transcriptByRun.set("native-run", [usageEntry(20)]);
    renderRun();
    revealUsage();
    expect(container.textContent).toContain("↑20");
    expect(container.textContent).not.toContain("↑10");
  });

  it("keeps a failed native run actionable after progress was rendered", async () => {
    const onRetryFailedRun = vi.fn();
    nativeTranscriptState.transcriptByRun.set("native-failed", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Started the provider request.", "progress"),
    ]);

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "blocked",
      onRetryFailedRun: onRetryFailedRun,
      linkedRuns: [
        {
          runId: "native-failed",
          runtimeMode: "native",
          status: "failed",
          errorCode: "provider_transport_failed",
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00.000Z",
          startedAt: "2026-08-25T18:00:00.000Z",
          finishedAt: "2026-08-25T18:00:02.000Z",
        },
      ],
    });

    expect(container.textContent).toContain("Started the provider request.");
    const marker = container.querySelector(
      '[data-testid="task-chat-collapsible-marker"]',
    );
    expect(marker?.textContent).toContain("Run failed");
    const retry = container.querySelector<HTMLButtonElement>(
      '[data-testid="task-chat-run-failed-try-again"]',
    );
    expect(retry).not.toBeNull();
    flushSync(() => retry!.click());
    await Promise.resolve();
    expect(onRetryFailedRun).toHaveBeenCalledWith("native-failed");
  });

  it.each([false, true])("keeps a later bootstrap failure actionable only after the old recovery has a successor: %s", async (continued) => {
    const onRetryFailedRun = vi.fn();
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "blocked",
      onRetryFailedRun: onRetryFailedRun,
      linkedRuns: [
        {
          runId: "old-native", runtimeMode: "native", status: "failed", errorCode: "adapter_failed",
          agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z",
          finishedAt: "2026-08-25T18:00:02.000Z",
          execution: {
            phase: continued ? "completed" : "recovery_needed", label: continued ? "Continued in another run" : "Stopped",
            cause: "native_continuation_requires_reconciliation", lastConfirmedActivityAt: null,
            retryAt: null, attempt: 1, maxAttempts: 3, recoveryOwner: null, nextAction: null,
            permittedActions: ["inspect_run"], predecessorRunId: null, successorRunId: continued ? "failed-bootstrap" : null,
          },
        },
        {
          runId: "failed-bootstrap", runtimeMode: "legacy", status: "failed", errorCode: "setup_failed",
          agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:01:00.000Z", startedAt: "2026-08-25T18:01:00.000Z",
          finishedAt: "2026-08-25T18:01:02.000Z",
        },
      ],
    });
    const retryButtons = Array.from(container.querySelectorAll<HTMLButtonElement>('[data-testid="task-chat-run-failed-try-again"]'));
    if (!continued) {
      expect(retryButtons).toHaveLength(0);
      return;
    }
    expect(retryButtons.length).toBeGreaterThan(0);
    flushSync(() => retryButtons.at(-1)!.click());
    await Promise.resolve();
    expect(onRetryFailedRun).toHaveBeenCalledExactlyOnceWith("failed-bootstrap");
  });

  it.each([false, true])("never offers the old quarantined run as Try again after continuation: %s", continued => {
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      onRetryFailedRun: vi.fn(),
      linkedRuns: [{
        runId: "quarantined", runtimeMode: "native", status: "failed", errorCode: "native_session_cleanup_quarantined",
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z", finishedAt: "2026-08-25T18:00:02.000Z",
        ...(continued ? { execution: { phase: "completed" as const, label: "Continued in another run", cause: "native_session_cleanup_quarantined",
          lastConfirmedActivityAt: null, retryAt: null, attempt: 2, maxAttempts: 3, recoveryOwner: null, nextAction: null,
          permittedActions: ["inspect_run" as const], predecessorRunId: null, successorRunId: "fresh-run" } } : {}),
      }],
    });
    expect(container.textContent?.includes("Run failed")).toBe(!continued);
    expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).toBeNull();
  });

  it("explains a full sandbox disk without exposing its error code", async () => {
    renderThread({
      comments: [], onAdd: async () => {}, issueStatus: "blocked", onRetryFailedRun: vi.fn(),
      linkedRuns: [{
        runId: "native-disk-full", runtimeMode: "native", status: "failed", errorCode: "sandbox_disk_full",
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z", finishedAt: "2026-08-25T18:00:02.000Z",
      }],
    });
    const marker = container.querySelector('[data-testid="task-chat-collapsible-marker"]');
    expect(marker?.textContent).toContain("Disk full");
    flushSync(() => marker!.querySelector<HTMLButtonElement>('button[aria-expanded="false"]')!.click());
    const details = container.querySelector('[data-testid="task-chat-collapsible-marker-details"]');
    expect(details?.textContent).toContain("Ask the agent to use less disk space");
    expect(details?.textContent).not.toContain("sandbox_disk_full");
  });

  it("explains a full sandbox disk beside the task's interruption without a second Retry", async () => {
    renderThread({
      comments: [], onAdd: async () => {}, issueStatus: "blocked", onRetryFailedRun: vi.fn(),
      interruption: { intentId: null, responsibility: "system", state: "failed", nextRetryAt: null, canRetry: true,
        userAction: null, sourceRunIds: ["native-disk-full"], observedRunId: "native-disk-full" },
      linkedRuns: [{
        runId: "native-disk-full", runtimeMode: "native", status: "failed", errorCode: "sandbox_disk_full",
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z", finishedAt: "2026-08-25T18:00:02.000Z",
      }],
    });
    const marker = container.querySelector('[data-testid="task-chat-collapsible-marker"]');
    expect(marker?.textContent).toContain("Disk full");
    flushSync(() => marker!.querySelector<HTMLButtonElement>('button[aria-expanded="false"]')!.click());
    expect(container.querySelector('[data-testid="task-chat-collapsible-marker-details"]')?.textContent)
      .toContain("Ask the agent to use less disk space");
    expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).toBeNull();
  });

  it("explains a native provider usage limit without exposing its error code", async () => {
    const onRetryFailedRun = vi.fn();
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "blocked",
      onRetryFailedRun: onRetryFailedRun,
      linkedRuns: [
        {
          runId: "native-usage-limit",
          runtimeMode: "native",
          status: "failed",
          errorCode: "native_provider_usage_limit",
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00.000Z",
          startedAt: "2026-08-25T18:00:00.000Z",
          finishedAt: "2026-08-25T18:00:02.000Z",
        },
      ],
    });

    const marker = container.querySelector(
      '[data-testid="task-chat-collapsible-marker"]',
    );
    expect(marker?.textContent).toContain("Usage limit reached");
    expect(marker?.textContent).not.toContain("Run failed");
    const disclosure = marker?.querySelector<HTMLButtonElement>(
      'button[aria-expanded="false"]',
    );
    expect(disclosure).not.toBeNull();
    flushSync(() => disclosure!.click());
    const details = container.querySelector(
      '[data-testid="task-chat-collapsible-marker-details"]',
    );
    expect(details?.textContent).toContain(
      "The model provider has reached its current usage limit. Try again after the limit resets.",
    );
    expect(details?.textContent).not.toContain("native_provider_usage_limit");
    const retry = container.querySelector<HTMLButtonElement>(
      '[data-testid="task-chat-run-failed-try-again"]',
    );
    expect(retry).not.toBeNull();
    flushSync(() => retry!.click());
    await Promise.resolve();
    expect(onRetryFailedRun).toHaveBeenCalledWith("native-usage-limit");
  });

  it("explains a legacy run prevented from starting by a reconciliation hold", () => {
    renderThread({
      comments: [],
      onAdd: async () => {},
      linkedRuns: [{
        runId: "blocked-legacy", runtimeMode: "legacy", status: "cancelled",
        errorCode: "execution_reconciliation_required", agentId: "agent-1", agentName: "Runner",
        adapterType: "claude_local", createdAt: "2026-08-25T18:00:00.000Z",
        startedAt: null, finishedAt: "2026-08-25T18:00:00.012Z",
      }],
    });
    expect(container.textContent).toContain("Waiting to resume");
    expect(container.textContent).not.toContain("No user-facing response");
    expect(container.textContent).not.toContain("Run completed");
    expect(container.querySelector(".text-destructive")).toBeNull();
  });

  it.each(["legacy", "native"] as const)("groups repeated %s pre-start holds without hiding executed work", (runtimeMode) => {
    const heldRun = (id: string, recoveryActionId: string, startedAt: string | null = null) => ({
      runId: id, runtimeMode, status: "cancelled", errorCode: "execution_reconciliation_required",
      agentId: "agent-1", adapterType: runtimeMode === "native" ? "paperclip_runner" : "claude_local",
      createdAt: "2026-09-10T18:00:00.000Z", finishedAt: "2026-09-10T18:00:01.000Z", startedAt,
      resultJson: { executionWait: { recoveryActionId } },
    });
    renderThread({
      comments: [],
      onAdd: async () => {},
      linkedRuns: [
      ...Array.from({ length: 100 }, (_, i) => heldRun(`wait-${i}`, "hold-1")),
      heldRun("ran", "hold-1", "2026-09-10T18:00:00.500Z"),
      heldRun("new-hold", "hold-2"),
      heldRun("same-new-hold", "hold-2"),
    ],
    });
    expect(container.textContent?.match(/Waiting to resume/g)).toHaveLength(2);
    expect(container.textContent).not.toContain("Couldn't start");
    expect(container.textContent).toContain(runtimeMode === "native" ? "Run cancelled" : "Stopped");
  });

  it("shows cancellation after native progress without offering a retry", () => {
    nativeTranscriptState.transcriptByRun.set("native-cancelled", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Work was in progress.", "progress"),
    ]);

    renderThread({
      comments: [],
      onAdd: async () => {},
      linkedRuns: [
        {
          runId: "native-cancelled",
          runtimeMode: "native",
          status: "cancelled",
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00.000Z",
          startedAt: "2026-08-25T18:00:00.000Z",
          finishedAt: "2026-08-25T18:00:02.000Z",
        },
      ],
    });

    expect(container.textContent).toContain("Work was in progress.");
    expect(container.querySelector('[data-testid="task-chat-collapsible-marker"] button')?.classList).toContain("text-muted-foreground");
    expect(container.querySelector('[data-testid="task-chat-collapsible-marker"] .text-destructive')).toBeNull();
    expect(
      container.querySelector('[data-testid="task-chat-collapsible-marker"]')
        ?.textContent,
    ).toContain("Run cancelled");
    expect(
      container.querySelector('[data-testid="task-chat-run-failed-try-again"]'),
    ).toBeNull();
  });

  it.each([
    ["failed", "Run failed"],
    ["timed_out", "Run timed out"],
    ["cancelled", "Run cancelled"],
    ["interrupted", "Run interrupted"],
  ] as const)(
    "does not claim a native %s run returned no answer when its final response is visible",
    (status, expectedLabel) => {
      nativeTranscriptState.transcriptByRun.set(`native-${status}`, [
        {
          kind: "assistant",
          ts: "2026-08-25T18:00:01.000Z",
          text: `Final response before ${status}.`,
          channel: "final",
        },
      ]);

      renderThread({
        comments: [],
        onAdd: async () => {},
        linkedRuns: [
            {
              runId: `native-${status}`,
              runtimeMode: "native",
              status,
              errorCode: `native_${status}`,
              agentId: "agent-1",
              agentName: "Runner",
              adapterType: "paperclip_runner",
              createdAt: "2026-08-25T18:00:00.000Z",
              startedAt: "2026-08-25T18:00:00.000Z",
              finishedAt: "2026-08-25T18:00:02.000Z",
            },
          ],
      });

      const finalResponses = container.querySelectorAll(
        '[data-testid="task-chat-final-response"]',
      );
      expect(finalResponses).toHaveLength(1);
      expect(finalResponses[0]?.textContent).toContain(
        `Final response before ${status}.`,
      );

      const marker = container.querySelector(
        '[data-testid="task-chat-collapsible-marker"]',
      );
      expect(marker?.textContent).toContain(expectedLabel);
      const markerToggle = marker?.querySelector<HTMLButtonElement>(
        'button[aria-expanded="false"]',
      );
      expect(markerToggle).not.toBeNull();
      flushSync(() => markerToggle!.click());

      const detail = container.querySelector(
        '[data-testid="task-chat-collapsible-marker-details"]',
      );
      expect(detail?.textContent).toContain("after returning a final response");
      expect(detail?.textContent).not.toContain("before returning an answer");
      expect(container.textContent).not.toContain(
        "The runner returned no user-facing response.",
      );
    },
  );

  it.each(["interim", "progress", "partial-final", "complete-final", "partial-yielded", "complete-yielded", "accepted-summary", "run-result"] as const)(
    "describes the native failure response boundary truthfully for %s output", (evidence) => {
      const runId = "native-response-boundary";
      const complete = ["complete-final", "complete-yielded", "accepted-summary", "run-result"].includes(evidence);
      nativeTranscriptState.hydratedRunIds = new Set([runId]);
      nativeTranscriptState.transcriptByRun.set(runId, evidence === "run-result" ? [{
        kind: "run_result", ts: "2026-08-25T18:00:01.000Z", summary: "Saved the useful response.",
        disposition: "needs_review", objectiveSatisfied: false, verification: [], remainingWork: [], blocker: null, artifacts: [],
      }] : evidence === "accepted-summary" ? [] : [
        { kind: "assistant", ts: "2026-08-25T18:00:01.000Z", text: "I am checking the result.",
          ...(evidence === "progress" ? { channel: "progress" } : evidence.includes("final") || evidence.includes("yielded") ? { channel: "final" } : {}),
          ...(evidence.startsWith("partial-") ? { delta: true } : {}) },
        ...(evidence.includes("yielded") ? [{ kind: "run_result", ts: "2026-08-25T18:00:01.500Z", summary: "",
          disposition: "yielded", objectiveSatisfied: false, verification: [], remainingWork: [], blocker: null, artifacts: [] }] : []),
        ...(evidence === "interim" ? [{ kind: "tool_call", ts: "2026-08-25T18:00:01.500Z",
          name: "Bash", input: { command: "check-result" }, toolUseId: "check" }] : []),
      ]);
      renderThread({ comments: [], onAdd: async () => {}, linkedRuns: [{
        runId, runtimeMode: "native", status: "failed", errorCode: "adapter_failed", agentId: "agent-1", agentName: "Runner",
        adapterType: "paperclip_runner", createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z",
        finishedAt: "2026-08-25T18:00:02.000Z", ...(evidence === "accepted-summary" ? {
          resultJson: { acceptedResult: { schema: "paperclip.run_result.v1", summary: "Saved the useful response." } },
        } : {}),
      }] });
      const marker = container.querySelector('[data-testid="task-chat-answer-footer"]');
      expect(marker).not.toBeNull();
      flushSync(() => marker!.querySelector<HTMLButtonElement>('button[aria-expanded="false"]')!.click());
      const detail = container.querySelector('[data-testid="task-chat-answer-details"]')?.textContent;
      expect(detail).toContain(complete ? "The runner stopped after returning a final response (adapter_failed)." : "The runner stopped (adapter_failed).");
      if (!complete) expect(detail).not.toContain("after returning a final response");
    },
  );

  it("keeps the historical unclassified response fallback separate from a failed run's completed-response claim", () => {
    const runId = "historical-unclassified-response";
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, [
      { kind: "assistant", ts: "2026-08-25T18:00:01.000Z", text: "Saved historical response." },
    ]);
    renderThread({ comments: [], onAdd: async () => {}, linkedRuns: [{
      runId, runtimeMode: "native", status: "succeeded", agentId: "agent-1", agentName: "Runner",
      adapterType: "paperclip_runner", createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z",
      finishedAt: "2026-08-25T18:00:02.000Z", resultJson: {
        presentationDecision: { schema: "paperclip.run_presentation_decision.v1", chosenSource: "none", commentId: null },
      },
    }] });
    expect(container.textContent).toContain("Saved historical response.");
    expect(container.textContent).not.toContain("The runner returned no user-facing response.");
  });

  it("shows an actionable approval-required reason for a stopped native run", () => {
    renderThread({
      comments: [],
      onAdd: async () => {},
      linkedRuns: [{
        runId: "approval-required", runtimeMode: "native", status: "failed",
        errorCode: "native_provider_approval_required",
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
        startedAt: "2026-09-14T15:00:00.000Z", createdAt: "2026-09-14T15:00:00.000Z",
        finishedAt: "2026-09-14T15:00:02.000Z",
      }],
    });
    const marker = container.querySelector('[data-testid="task-chat-collapsible-marker"]');
    expect(marker?.textContent).toContain("Approval required");
    flushSync(() => marker!.querySelector<HTMLButtonElement>('button[aria-expanded="false"]')!.click());
    expect(container.textContent).toContain("Review the operation and update the agent's permission setting before retrying");
    expect(container.textContent).not.toContain("The runner stopped");
  });

  it.each([
    "The 'gpt-6.1-sol' model is not supported when using Codex with a ChatGPT account.",
    "The selected model is not supported by the current ChatGPT connection. Choose a supported model or a compatible AI connection.",
  ])("promotes a rejected model above the runner's generated failure response: %s", (error) => {
    nativeTranscriptState.transcriptByRun.set("model-rejected", [{
      kind: "run_result", ts: "2026-08-25T18:00:01.000Z",
      summary: "The Codex run failed before it completed.",
      disposition: "needs_review", objectiveSatisfied: false, verification: [],
      remainingWork: [], blocker: null, artifacts: [],
    }]);
    renderThread({
      comments: [],
      onAdd: async () => {},
      interruption: { intentId: null, responsibility: "user", state: "waiting_for_user", nextRetryAt: null,
        canRetry: false, userAction: "choose_model", sourceRunIds: ["model-rejected"], observedRunId: "model-rejected" },
      linkedRuns: [{
        runId: "model-rejected", runtimeMode: "native", status: "failed",
        errorCode: "native_provider_model_rejected",
        error,
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z",
        finishedAt: "2026-08-25T18:00:02.000Z",
      }],
    });
    const marker = container.querySelector('[data-testid="task-chat-collapsible-marker"]');
    expect(marker?.textContent).toContain("Model unavailable");
    flushSync(() => marker!.querySelector<HTMLButtonElement>('button[aria-expanded="false"]')!.click());
    expect(container.textContent).toContain(error);
    expect(container.textContent).toContain("clear the task's model override, then retry");
    expect(container.textContent).not.toContain("after returning a final response");
  });

  it("offers Try again on a model-unavailable failure and retries that run", async () => {
    const onRetryFailedRun = vi.fn();
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "blocked",
      onRetryFailedRun,
      interruption: { intentId: null, responsibility: "user", state: "waiting_for_user", nextRetryAt: null,
        canRetry: false, userAction: "choose_model", rejectedModel: "openrouter/missing", sourceRunIds: ["model-rejected"], observedRunId: "model-rejected" },
      linkedRuns: [{
        runId: "model-rejected", runtimeMode: "native", status: "failed",
        errorCode: "native_provider_model_rejected",
        error: "The selected model is not available.",
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z",
        finishedAt: "2026-08-25T18:00:02.000Z",
      }],
    });
    const marker = container.querySelector('[data-testid="task-chat-collapsible-marker"]');
    expect(marker?.textContent).toContain("Model unavailable");
    const retry = marker?.querySelector<HTMLButtonElement>('[data-testid="task-chat-run-failed-try-again"]');
    expect(retry).not.toBeNull();
    flushSync(() => retry!.click());
    await Promise.resolve();
    expect(onRetryFailedRun).toHaveBeenCalledWith("model-rejected");
  });

  it("names the rejected model id that the task interruption carries", () => {
    renderThread({
      comments: [],
      onAdd: async () => {},
      interruption: { intentId: null, responsibility: "user", state: "waiting_for_user", nextRetryAt: null,
        canRetry: false, userAction: "choose_model", rejectedModel: "chaos-missing-model-1234", sourceRunIds: ["model-missing"], observedRunId: "model-missing" },
      linkedRuns: [{
        runId: "model-missing", runtimeMode: "native", status: "failed",
        errorCode: "native_provider_model_rejected",
        error: "The selected model is not available through the current AI connection. Choose a supported model or a compatible AI connection.",
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z",
        finishedAt: "2026-08-25T18:00:02.000Z",
      }],
    });
    const marker = container.querySelector('[data-testid="task-chat-collapsible-marker"]');
    expect(marker?.textContent).toContain("Model unavailable");
    flushSync(() => marker!.querySelector<HTMLButtonElement>('button[aria-expanded="false"]')!.click());
    expect(container.textContent).toContain('The provider rejected the model "chaos-missing-model-1234".');
    expect(container.textContent).toContain("Choose a supported model");
  });

  it("keeps workspace contention out of the conversation's cancellation markers", () => {
    renderThread({
      comments: [],
      onAdd: async () => {},
      linkedRuns: [{
        runId: "workspace-wait", runtimeMode: "native", status: "cancelled", errorCode: "workspace_busy",
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner", startedAt: null,
        createdAt: "2026-09-12T18:00:00.000Z", finishedAt: "2026-09-12T18:00:01.000Z",
      }],
    });
    expect(container.textContent).not.toContain("Run cancelled");
    expect(container.textContent).not.toContain("Run failed");
    expect(container.textContent).not.toContain("before returning an answer");
  });

  it("does not render an empty response notice for a conversation reset", () => {
    renderThread({
      comments: [],
      onAdd: async () => {},
      linkedRuns: [{
        runId: "chat-reset", status: "succeeded", startedAt: null, resultJson: { conversationReset: true },
        agentId: "agent-1", agentName: "Claude", adapterType: "claude_local",
        createdAt: "2026-09-11T18:00:00.000Z", finishedAt: "2026-09-11T18:00:01.000Z",
      }],
    });
    expect(container.textContent).not.toContain("The runner returned no user-facing response.");
    expect(container.textContent).not.toContain("Run completed");
  });

  it.each([
    ["legacy", "issue_not_in_progress"],
    ["native", "issue_not_in_progress"],
    ["legacy", "issue_terminal_status"],
    ["native", "issue_terminal_status"],
  ] as const)(
    "hides a redundant cancelled continuation (%s, %s)",
    (runtimeMode, errorCode) => {
      renderThread({
        comments: [],
        onAdd: async () => {},
        linkedRuns: [
          {
            runId: "connection-continuation-skipped",
            runtimeMode,
            status: "cancelled",
            errorCode,
            startedAt: null,
            agentId: "agent-1",
            agentName: "Runner",
            adapterType: "paperclip_runner",
            createdAt: "2026-09-07T18:00:00.000Z",
            finishedAt: "2026-09-07T18:00:01.000Z",
          },
        ],
      });
      expect(container.textContent).not.toContain(
        "The runner returned no user-facing response.",
      );
      expect(container.textContent).not.toContain("Run completed");
      expect(container.textContent).not.toContain("Couldn't start");
      expect(container.textContent).not.toContain("Run cancelled");
      expect(container.textContent).not.toContain("before returning an answer");
    },
  );

  it.each(["legacy", "native"] as const)(
    "keeps a cancellation visible when the %s run had already started",
    (runtimeMode) => {
      renderThread({
        comments: [],
        onAdd: async () => {},
        linkedRuns: [
          {
            runId: "started-cancellation",
            runtimeMode,
            status: "cancelled",
            errorCode: "issue_terminal_status",
            agentId: "agent-1",
            agentName: "Runner",
            adapterType: "paperclip_runner",
            createdAt: "2026-09-07T18:00:00.000Z",
            startedAt: "2026-09-07T18:00:00.500Z",
            finishedAt: "2026-09-07T18:00:01.000Z",
          },
        ],
      });
      expect(container.textContent).toContain(
        runtimeMode === "native" ? "Run cancelled" : "Stopped",
      );
    },
  );

  it("shows a refused /swarm in its own plain words, without its code or a Retry", () => {
    const plain = "Swarm is not available with Gemini 4 Neon (Low) yet, so nothing was changed: choose another model for this agent, such as Gemini 4 Argon, and send /swarm again.";
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "blocked",
      onRetryFailedRun: vi.fn(),
      linkedRuns: [{
        runId: "swarm-refused", runtimeMode: "native", status: "failed", errorCode: "antigravity_swarm_unavailable", error: plain,
        resultJson: { providerFailure: { provider: "antigravity", retryability: "requires_action" } },
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
        createdAt: "2026-11-24T18:00:00.000Z", startedAt: "2026-11-24T18:00:00.000Z", finishedAt: "2026-11-24T18:00:08.000Z",
      }],
    } as Parameters<typeof renderThread>[0]);
    const marker = container.querySelector('[data-testid="task-chat-collapsible-marker"]');
    expect(marker?.textContent).toContain("Swarm did not start");
    flushSync(() => marker!.querySelector<HTMLButtonElement>('button[aria-expanded="false"]')!.click());
    const details = container.querySelector('[data-testid="task-chat-collapsible-marker-details"]')?.textContent ?? "";
    expect(details).toContain(plain);
    expect(container.textContent).not.toMatch(/antigravity_swarm_unavailable|The runner stopped/);
    expect(container.textContent).not.toMatch(/Try again|Retry/);
  });

  it("keeps Retry for a swarm that ran and failed, as the server does", async () => {
    const plain = "The swarm ended without doing any work. Send /swarm again to retry.";
    const onRetryFailedRun = vi.fn();
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "blocked",
      onRetryFailedRun,
      linkedRuns: [{
        runId: "swarm-no-result", runtimeMode: "native", status: "failed", errorCode: "antigravity_swarm_unavailable", error: plain,
        resultJson: { providerFailure: { provider: "antigravity", retryability: "unknown" } },
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
        createdAt: "2026-11-24T18:00:00.000Z", startedAt: "2026-11-24T18:00:00.000Z", finishedAt: "2026-11-24T18:00:08.000Z",
      }],
    } as Parameters<typeof renderThread>[0]);
    expect(container.textContent).toContain("Swarm did not finish");
    const button = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-run-failed-try-again"]');
    expect(button).not.toBeNull();
    flushSync(() => button!.click());
    await Promise.resolve();
    expect(onRetryFailedRun).toHaveBeenCalledExactlyOnceWith("swarm-no-result");
  });

  it("does not treat a progress comment as the final response of a failed native run", () => {
    nativeTranscriptState.transcriptByRun.set("native-progress-failed", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Still working through the provider request.", "progress"),
    ]);

    renderThread({
      comments: [
        {
          id: "progress-comment",
          companyId: "company-1",
          issueId: "issue-1",
          authorType: "agent",
          authorAgentId: "agent-1",
          authorUserId: null,
          body: "Progress checkpoint only.",
          presentation: null,
          metadata: null,
          runId: "native-progress-failed",
          createdAt: new Date("2026-08-25T18:00:01.500Z"),
          updatedAt: new Date("2026-08-25T18:00:01.500Z"),
        },
      ],
      onAdd: async () => {},
      linkedRuns: [
        {
          runId: "native-progress-failed",
          runtimeMode: "native",
          status: "failed",
          errorCode: "provider_transport_failed",
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00.000Z",
          startedAt: "2026-08-25T18:00:00.000Z",
          finishedAt: "2026-08-25T18:00:02.000Z",
          resultJson: {
            presentationDecision: {
              schema: "paperclip.run_presentation_decision.v1",
              chosenSource: "none",
              commentId: null,
            },
          },
        },
      ],
    });

    const marker = container.querySelector(
      '[data-testid="task-chat-collapsible-marker"]',
    );
    const markerToggle = marker?.querySelector<HTMLButtonElement>(
      'button[aria-expanded="false"]',
    );
    expect(markerToggle).not.toBeNull();
    flushSync(() => markerToggle!.click());
    expect(
      container.querySelector(
        '[data-testid="task-chat-collapsible-marker-details"]',
      )?.textContent,
    ).toContain("The runner stopped (provider_transport_failed).");
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]'),
    ).toBeNull();
  });

  it("does not repeat progress when the persisted completion comment owns the same text", () => {
    const repeated = "BASELINE-DONE";
    nativeTranscriptState.transcriptByRun.set("native-repeated-final", [
      assistantEntry("2026-08-25T18:00:01.000Z", repeated, "progress"),
      assistantEntry("2026-08-25T18:00:02.000Z", repeated, "final"),
    ]);

    renderThread({
      comments: [
        {
          id: "native-repeated-final-comment",
          companyId: "company-1",
          issueId: "issue-1",
          authorType: "agent",
          authorAgentId: "agent-1",
          authorUserId: null,
          body: repeated,
          presentation: null,
          metadata: null,
          runId: "native-repeated-final",
          createdAt: new Date("2026-08-25T18:00:03.000Z"),
          updatedAt: new Date("2026-08-25T18:00:03.000Z"),
        },
      ],
      onAdd: async () => {},
      linkedRuns: [
        {
          runId: "native-repeated-final",
          runtimeMode: "native",
          status: "succeeded",
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00.000Z",
          startedAt: "2026-08-25T18:00:00.000Z",
          finishedAt: "2026-08-25T18:00:03.000Z",
          resultJson: {
            presentationDecision: {
              schema: "paperclip.run_presentation_decision.v1",
              chosenSource: "final_agent_message",
              commentId: "native-repeated-final-comment",
            },
          },
        },
      ],
    });

    expect(container.textContent?.split(repeated)).toHaveLength(2);
    expect(
      Array.from(
        container.querySelectorAll(
          '[data-testid="task-chat-phase-interstitial"]',
        ),
      ).some((element) => element.textContent?.includes(repeated)),
    ).toBe(false);
    expect(
      container.querySelector('[data-testid="task-chat-agent-bubble"]')
        ?.textContent,
    ).toContain(repeated);
  });

  it("removes only the final repeated progress across steering segments", () => {
    const repeated = "SAME-BEFORE-AND-AFTER";
    nativeTranscriptState.transcriptByRun.set("native-steered-repetition", [
      assistantEntry("2026-08-25T18:00:01.000Z", repeated, "progress"),
      assistantEntry("2026-08-25T18:00:03.000Z", repeated, "progress"),
      assistantEntry("2026-08-25T18:00:04.000Z", repeated, "final"),
    ]);

    renderThread({
      comments: [
        {
          id: "steering-comment",
          companyId: "company-1",
          issueId: "issue-1",
          authorType: "user",
          authorAgentId: null,
          authorUserId: "user-1",
          body: "Steer this run.",
          presentation: null,
          metadata: null,
          runId: null,
          followUpRequested: true,
          consumedByRunId: "native-steered-repetition",
          steeredIntoRunId: "native-steered-repetition",
          conversationAnchorAt: new Date("2026-08-25T18:00:02.000Z"),
          createdAt: new Date("2026-08-25T17:59:32.000Z"),
          updatedAt: new Date("2026-08-25T18:00:02.000Z"),
        },
        {
          id: "native-steered-repetition-final",
          companyId: "company-1",
          issueId: "issue-1",
          authorType: "agent",
          authorAgentId: "agent-1",
          authorUserId: null,
          body: repeated,
          presentation: null,
          metadata: null,
          runId: "native-steered-repetition",
          createdAt: new Date("2026-08-25T18:00:05.000Z"),
          updatedAt: new Date("2026-08-25T18:00:05.000Z"),
        },
      ],
      onAdd: async () => {},
      linkedRuns: [
        {
          runId: "native-steered-repetition",
          runtimeMode: "native",
          status: "succeeded",
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00.000Z",
          startedAt: "2026-08-25T18:00:00.000Z",
          finishedAt: "2026-08-25T18:00:05.000Z",
          resultJson: {
            presentationDecision: {
              schema: "paperclip.run_presentation_decision.v1",
              chosenSource: "final_agent_message",
              commentId: "native-steered-repetition-final",
            },
          },
        },
      ],
    });

    const matchingPhases = Array.from(
      container.querySelectorAll(
        '[data-testid="task-chat-phase-interstitial"]',
      ),
    ).filter((element) => element.textContent?.includes(repeated));
    expect(matchingPhases).toHaveLength(1);
    expect(
      container.querySelector('[data-testid="task-chat-agent-bubble"]')
        ?.textContent,
    ).toContain(repeated);
    expect(container.textContent).toContain(
      new Date("2026-08-25T17:59:32.000Z").toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }),
    );
    const turnHeaders = Array.from(
      container.querySelectorAll('[data-testid="task-chat-turn-summary"]'),
    );
    expect(turnHeaders).toHaveLength(2);
    expect(turnHeaders[0]?.textContent).not.toContain(
      "Continued after steering",
    );
    expect(turnHeaders[1]?.textContent).toContain(
      "Continued after steering · Worked for",
    );
  });

  it("keeps a pending native permission answerable after same-turn steering", async () => {
    const runId = "native-pending-steered";
    nativeTranscriptState.transcriptByRun.set(runId, [
      { kind: "runtime_request", ts: "2026-08-25T18:00:01.000Z", requestId: "permission-1",
        requestKind: "permission_approval", turnId: "provider-turn-1", requestType: "permission", status: "pending",
        prompt: "Pi write", choices: [{ key: "decline", label: "Deny" }], fields: [] },
      assistantEntry("2026-08-25T18:00:03.000Z", "Steering acknowledged.", "progress"),
    ]);
    const resolve = vi.spyOn(heartbeatsApi, "resolveRuntimeRequest").mockResolvedValue({} as never);
    renderThread({
      comments: [{
        id: "pending-steering-comment", companyId: "company-1", issueId: "issue-1", authorType: "user",
        authorAgentId: null, authorUserId: "user-1", body: "Change course.", presentation: null, metadata: null,
        runId: null, consumedByRunId: runId, steeredIntoRunId: runId,
        conversationAnchorAt: new Date("2026-08-25T18:00:02.000Z"),
        createdAt: new Date("2026-08-25T18:00:02.000Z"), updatedAt: new Date("2026-08-25T18:00:02.000Z"),
      }],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: {
        runModel: null, id: runId, runtimeMode: "native", status: "running", invocationSource: "issue", triggerDetail: null,
        startedAt: "2026-08-25T18:00:00.000Z", finishedAt: null, createdAt: "2026-08-25T18:00:00.000Z",
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner",
      },
    });
    const deny = Array.from(container.querySelectorAll<HTMLButtonElement>("button")).filter(button => button.textContent === "Deny");
    expect(deny).toHaveLength(1);
    expect(deny[0].disabled).toBe(false);
    expect(container.textContent).not.toContain("Cancelled");
    await act(async () => deny[0].click());
    expect(resolve).toHaveBeenCalledWith({ runId, requestId: "permission-1", turnId: "provider-turn-1",
      requestKind: "permission_approval", resolution: { action: "decline" } });
  });

  it("dismisses a runtime permission without resolving it and retains the feed action after reload", async () => {
    const runId = "dismissed-native-permission";
    nativeTranscriptState.transcriptByRun.set(runId, [
      { kind: "runtime_request", ts: "2026-08-25T18:00:01.000Z", requestId: "permission-1",
        requestKind: "permission_approval", turnId: "provider-turn-1", requestType: "permission", status: "pending",
        prompt: "Pi write", choices: [{ key: "decline", label: "Deny" }], fields: [] },
    ]);
    const resolve = vi.spyOn(heartbeatsApi, "resolveRuntimeRequest").mockResolvedValue({} as never);
    const show = () => renderThread({
      issueId: "issue-1", currentUserId: "user-board", comments: [], onAdd: async () => {}, issueStatus: "in_progress",
      activeRun: { runModel: null, id: runId, runtimeMode: "native", status: "running", invocationSource: "issue", triggerDetail: null,
        startedAt: "2026-08-25T18:00:00.000Z", finishedAt: null, createdAt: "2026-08-25T18:00:00.000Z",
        agentId: "agent-1", agentName: "Runner", adapterType: "paperclip_runner" },
    });
    show();
    const takeover = () => container.querySelector('[data-testid="task-chat-composer-takeover"]');
    await act(async () => takeover()!.querySelector<HTMLButtonElement>('[aria-label^="Dismiss "]')!.click());
    expect(resolve).not.toHaveBeenCalled();
    expect(takeover()).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-pending-input-indicator"]')).toBeNull();
    flushSync(() => root!.unmount());
    root = createRoot(container);
    show();
    expect(takeover()).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-pending-input-indicator"]')).toBeNull();
    await act(async () => {
      const details = container.querySelector<HTMLDetailsElement>('[data-testid="task-chat-pending-runtime-request"]')!;
      details.open = true;
      details.dispatchEvent(new Event("toggle", { bubbles: true }));
    });
    const deny = Array.from(container.querySelectorAll<HTMLButtonElement>("button")).find(button => button.textContent === "Deny");
    expect(deny).toBeDefined();
    await act(async () => deny!.click());
    expect(resolve).toHaveBeenCalledWith({ runId, requestId: "permission-1", turnId: "provider-turn-1",
      requestKind: "permission_approval", resolution: { action: "decline" } });
  });

  it("labels the live tail as a continuation after the steering bubble", () => {
    nativeTranscriptState.transcriptByRun.set("native-live-steered", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Work before steering.", "progress"),
      assistantEntry("2026-08-25T18:00:03.000Z", "Work after steering.", "progress"),
    ]);

    renderThread({
      comments: [
        {
          id: "live-steering-comment",
          companyId: "company-1",
          issueId: "issue-1",
          authorType: "user",
          authorAgentId: null,
          authorUserId: "user-1",
          body: "Change course now.",
          presentation: null,
          metadata: null,
          runId: null,
          consumedByRunId: "native-live-steered",
          steeredIntoRunId: "native-live-steered",
          conversationAnchorAt: new Date("2026-08-25T18:00:02.000Z"),
          createdAt: new Date("2026-08-25T17:59:32.000Z"),
          updatedAt: new Date("2026-08-25T18:00:02.000Z"),
        },
      ],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: {
        id: "native-live-steered",
        runtimeMode: "native",
        status: "running",
        runModel: null,
        invocationSource: "issue",
        triggerDetail: null,
        startedAt: "2026-08-25T18:00:00.000Z",
        finishedAt: null,
        createdAt: "2026-08-25T18:00:00.000Z",
        agentId: "agent-1",
        agentName: "Runner",
        adapterType: "paperclip_runner",
      },
    });

    expect(
      container.querySelector('[data-testid="task-chat-turn-summary"]')
        ?.textContent,
    ).not.toContain("Continued after steering");
    expect(
      container.querySelector('[data-testid="task-chat-turn-status-header"]')
        ?.textContent,
    ).toContain("Continued after steering · Working for");
    expect(container.textContent).toContain(
      new Date("2026-08-25T17:59:32.000Z").toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }),
    );
  });

  it.each([
    "missing_result_metadata",
    "yielded_result_metadata",
    "steered_missing_result_metadata",
    "persisted_response_comment",
    "pending_attention",
    "live",
    "failed",
    "proposed",
    "question",
    "approval",
  ])("renders only an authorized terminal response-wake answer: %s", (mode) => {
    const runId = "native-checklist-response";
    const summary =
      "**Before release**\n- Test and rehearse rollback.\n\n**During release**\n- Deploy incrementally and watch errors.\n\n**After release**\n- Verify workflows and record follow-ups.";
    const result = {
      schema: "paperclip.run_result.v1",
      reportedWorkDisposition: "yielded",
      summary,
      completionClaim: { objectiveSatisfied: true, remainingWork: [] },
      continuation: {
        kind: "response_wake",
        idempotencyKey: "next-chat-input",
      },
      attentionRequests:
        mode === "question" || mode === "approval"
          ? [
              {
                kind:
                  mode === "question"
                    ? "ask_user_questions"
                    : "request_confirmation",
              },
            ]
          : [],
      evidence: [],
      verification: [],
      artifacts: [],
    };
    const event = (
      seq: number,
      eventType: string,
      payload: Record<string, unknown>,
    ) =>
      ({
        id: seq,
        companyId: "company-1",
        agentId: "agent-1",
        stream: "system",
        level: "info",
        color: null,
        message: null,
        runId,
        seq,
        eventType,
        createdAt: new Date("2026-08-25T18:00:00Z"),
        payload: {
          prpEvent: {
            schema: "paperclip.prp.event.v1",
            schemaVersion: 1,
            runId,
            eventType,
            sourceEventId: `checklist-${seq}`,
            sourceKind:
              eventType === "run.result.accepted" ||
              eventType === "run.terminal"
                ? "control_plane"
                : "runner",
            sourceInstanceId: "runner-1",
            sourceSeq: seq,
            normalizedSessionId: "session-1",
            emittedAt: `2026-08-25T18:00:0${seq}Z`,
            payload,
          },
        },
      }) satisfies HeartbeatRunEvent;
    nativeTranscriptState.transcriptByRun.set(
      runId,
      nativeRunEventsToTranscript([
        event(1, "item.completed", {
          kind: "agentMessage",
          channel: "progress",
          item: {
            id: "preamble",
            type: "agentMessage",
            channel: "progress",
            text: "I’m providing the requested checklist and leaving the task open.",
          },
        }),
        event(2, "run.result.proposed", result),
        ...(mode === "proposed"
          ? []
          : [event(3, "run.result.accepted", { result })]),
        event(4, "run.terminal", {
          schema: "paperclip.prp.terminal.v1",
          turnTerminalState: "completed",
          runTerminalState: "succeeded",
          reportedWorkDisposition: "yielded",
        }),
      ]),
    );
    renderThread({
      comments: mode === "steered_missing_result_metadata"
      ? [
          {
            id: "response-wake-steering",
            companyId: "company-1",
            issueId: "issue-1",
            authorType: "user",
            authorAgentId: null,
            authorUserId: "user-1",
            body: "Keep the task open for follow-up.",
            presentation: null,
            metadata: null,
            runId: null,
            followUpRequested: true,
            consumedByRunId: runId,
            steeredIntoRunId: runId,
            conversationAnchorAt: new Date("2026-08-25T18:00:03.500Z"),
            createdAt: new Date("2026-08-25T18:00:03.000Z"),
            updatedAt: new Date("2026-08-25T18:00:03.500Z"),
          },
        ]
      : mode === "persisted_response_comment"
        ? [
            {
              id: "private-board-response",
              companyId: "company-1",
              issueId: "issue-1",
              authorType: "agent",
              authorAgentId: "agent-1",
              authorUserId: null,
              body: summary,
              presentation: null,
              metadata: null,
              createdByRunId: runId,
              runId,
              createdAt: new Date("2026-08-25T18:00:29.000Z"),
              updatedAt: new Date("2026-08-25T18:00:29.000Z"),
            },
          ]
        : [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      interactions: mode === "pending_attention"
      ? [planReviewInteraction("pending", "revision-3", runId)]
      : [],
      activeRun: mode === "live"
      ? {
          id: runId,
          runtimeMode: "native",
          status: "running",
          runModel: null,
          invocationSource: "issue",
          triggerDetail: null,
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00Z",
          startedAt: "2026-08-25T18:00:00Z",
          finishedAt: null,
        }
      : undefined,
      linkedRuns: [
        {
          runId,
          runtimeMode: "native",
          status:
            mode === "live"
              ? "running"
              : mode === "failed"
                ? "failed"
                : "succeeded",
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00Z",
          startedAt: "2026-08-25T18:00:00Z",
          finishedAt: mode === "live" ? null : "2026-08-25T18:00:30Z",
          resultJson: mode.endsWith("missing_result_metadata")
            ? { recoveredExecutionFailure: { errorCode: "adapter_failed" } }
            : {
                nativeResult: result,
                ...(mode === "persisted_response_comment"
                  ? {
                      presentationDecision: {
                        schema: "paperclip.run_presentation_decision.v1",
                        chosenSource: "existing_issue_comment",
                        commentId: "private-board-response",
                      },
                    }
                  : {}),
              },
        },
      ],
    });
    const responses = container.querySelectorAll(
      '[data-testid="task-chat-final-response"]',
    );
    if (mode === "persisted_response_comment") {
      expect(responses).toHaveLength(0);
      expect(container.textContent?.split("Before release")).toHaveLength(2);
      expect(
        container.querySelector('[data-testid="task-chat-agent-bubble"]')
          ?.textContent,
      ).toContain("After release");
      return;
    }
    if (
      mode !== "missing_result_metadata" &&
      mode !== "yielded_result_metadata" &&
      mode !== "steered_missing_result_metadata"
    ) {
      expect(responses).toHaveLength(0);
      return;
    }
    expect(responses).toHaveLength(1);
    expect(responses[0]?.textContent).toContain("Before release");
    expect(responses[0]?.textContent).toContain("After release");
    expect(responses[0]?.textContent).not.toContain("I’m providing");
    expect(container.textContent).not.toContain(
      "The runner returned no user-facing response.",
    );
  });

  it("keeps a streamed interview reply visible after its run yields to a question card", () => {
    // Mirrors a staging onboarding interview: the first-task agent streams a
    // user-facing reply, posts an interview question card, and settles with
    // reportedWorkDisposition "yielded". The reply must not vanish on settle.
    const runId = "interview-run";
    const reply =
      "I've posted a question card on this task that asks four things. When you answer, I'll save a written plan.";
    const event = (
      seq: number,
      eventType: string,
      payload: Record<string, unknown>,
    ) =>
      ({
        id: seq,
        companyId: "company-1",
        agentId: "agent-1",
        stream: "system",
        level: "info",
        color: null,
        message: null,
        runId,
        seq,
        eventType,
        createdAt: new Date("2026-08-25T18:00:00Z"),
        payload: {
          prpEvent: {
            schema: "paperclip.prp.event.v1",
            schemaVersion: 1,
            runId,
            eventType,
            sourceEventId: `interview-${seq}`,
            sourceKind:
              eventType === "run.result.accepted" || eventType === "run.terminal"
                ? "control_plane"
                : "runner",
            sourceInstanceId: "runner-1",
            sourceSeq: seq,
            normalizedSessionId: "session-1",
            emittedAt: `2026-08-25T18:00:${String(seq).padStart(2, "0")}Z`,
            payload,
          },
        },
      }) satisfies HeartbeatRunEvent;
    const result = {
      schema: "paperclip.run_result.v1",
      reportedWorkDisposition: "yielded",
      summary: "Waiting for user answers on the interview question card.",
      continuation: {
        kind: "response_wake",
        idempotencyKey: "first-task-interview-wait-v1",
      },
      completionClaim: { objectiveSatisfied: false, remainingWork: [] },
      attentionRequests: [],
      evidence: [],
      verification: [],
      artifacts: [],
    };
    const streamed = event(2, "item.delta", {
      kind: "agentMessage",
      channel: "final",
      text: reply,
      item: { id: "reply", type: "agentMessage", channel: "final" },
    });
    const completed = event(3, "item.completed", {
      kind: "agentMessage",
      channel: "final",
      text: reply,
      item: { id: "reply", type: "agentMessage", channel: "final", text: reply },
    });
    const question = {
      ...questionInteraction(
        "interview-questions",
        "What does your organization do?",
        "2026-08-25T18:00:04.000Z",
      ),
      sourceRunId: runId,
    } as IssueThreadInteraction;
    const linkedRun = (status: "running" | "succeeded") => ({
      runId,
      runtimeMode: "native" as const,
      status,
      agentId: "agent-1",
      agentName: "Runner",
      adapterType: "paperclip_runner",
      createdAt: "2026-08-25T18:00:00Z",
      startedAt: "2026-08-25T18:00:00Z",
      finishedAt: status === "running" ? null : "2026-08-25T18:00:30Z",
      resultJson: status === "running" ? null : { nativeResult: result },
    });

    // 1. Live: the reply streams in and is visible.
    nativeTranscriptState.transcriptByRun.set(
      runId,
      nativeRunEventsToTranscript([streamed]),
    );
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      interactions: [],
      activeRun: { ...nativeRunningRun(), id: runId },
      linkedRuns: [linkedRun("running")],
    });
    expect(container.textContent).toContain("I've posted a question card");

    // 2. Still live: the question card the reply describes lands first.
    nativeTranscriptState.transcriptByRun.set(
      runId,
      nativeRunEventsToTranscript([streamed, completed]),
    );
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      interactions: [question],
      activeRun: { ...nativeRunningRun(), id: runId },
      linkedRuns: [linkedRun("running")],
    });
    expect(container.textContent).toContain("I've posted a question card");

    // 3. Settled: the run yielded to the question card it posted.
    nativeTranscriptState.transcriptByRun.set(
      runId,
      nativeRunEventsToTranscript([
        streamed,
        completed,
        event(4, "run.result.proposed", result),
        event(5, "run.result.accepted", { result }),
        event(6, "run.terminal", {
          schema: "paperclip.prp.terminal.v1",
          turnTerminalState: "completed",
          runTerminalState: "succeeded",
          reportedWorkDisposition: "yielded",
        }),
      ]),
    );
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      interactions: [question],
      activeRun: undefined,
      linkedRuns: [linkedRun("succeeded")],
    });
    expect(container.textContent).toContain("I've posted a question card");
    expect(container.textContent).not.toContain(
      "Waiting for user answers on the interview question card.",
    );

    // 4. Answered: the card leaves pending and the turn becomes an accepted
    // response wake. The authored reply must keep its slot, not be replaced
    // by the wait summary.
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      interactions: [
        {
          ...question,
          status: "answered",
          resolvedAt: new Date("2026-08-25T18:01:00.000Z"),
          updatedAt: new Date("2026-08-25T18:01:00.000Z"),
        } as IssueThreadInteraction,
      ],
      activeRun: undefined,
      linkedRuns: [linkedRun("succeeded")],
    });
    expect(container.textContent).toContain("I've posted a question card");
    expect(container.textContent).not.toContain(
      "Waiting for user answers on the interview question card.",
    );
  });

  it("keeps a steered yielded turn's reply in the segment that wrote it", () => {
    const runId = "steered-interview";
    nativeTranscriptState.transcriptByRun.set(runId, [
      assistantEntry("2026-08-25T18:00:02.000Z", "Here is the question card I just posted for you.", "final"),
      assistantEntry("2026-08-25T18:00:10.000Z", "Folding in the steering note.", "progress"),
    ]);
    renderThread({
      comments: [
        {
          id: "steer",
          companyId: "company-1",
          issueId: "issue-1",
          authorType: "user",
          authorAgentId: null,
          authorUserId: "user-1",
          body: "Steering note from the user.",
          presentation: null,
          metadata: null,
          runId: null,
          consumedByRunId: runId,
          steeredIntoRunId: runId,
          conversationAnchorAt: new Date("2026-08-25T18:00:05.000Z"),
          createdAt: new Date("2026-08-25T18:00:05.000Z"),
          updatedAt: new Date("2026-08-25T18:00:05.000Z"),
        },
      ],
      onAdd: async () => {},
      issueStatus: "in_progress",
      interactions: [
        {
          ...questionInteraction("steered-card", "Pick one", "2026-08-25T18:00:03.000Z"),
          sourceRunId: runId,
        } as IssueThreadInteraction,
      ],
      linkedRuns: [
        {
          runId,
          runtimeMode: "native",
          status: "succeeded",
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00.000Z",
          startedAt: "2026-08-25T18:00:00.000Z",
          finishedAt: "2026-08-25T18:00:20.000Z",
          resultJson: {
            nativeResult: {
              schema: "paperclip.run_result.v1",
              reportedWorkDisposition: "yielded",
              summary: "Waiting for Pick one.",
            },
          },
        },
      ],
    });
    const text = container.textContent ?? "";
    const replyAt = text.indexOf("Here is the question card I just posted");
    const steerAt = text.indexOf("Steering note from the user.");
    expect(replyAt).toBeGreaterThanOrEqual(0);
    expect(steerAt).toBeGreaterThanOrEqual(0);
    expect(replyAt).toBeLessThan(steerAt);
    expect(text.split("Here is the question card I just posted")).toHaveLength(2);
  });

  it("keeps a yielded question turn out of the final-response slot", () => {
    nativeTranscriptState.transcriptByRun.set("native-question", [
      assistantEntry("2026-08-25T18:00:01.000Z", "Preparing the verification question.", "progress"),
      assistantEntry("2026-08-25T18:00:02.000Z", "Waiting for Choose the verification word.", "final"),
    ]);
    nativeTranscriptState.transcriptByRun.set("native-continuation", [
      assistantEntry("2026-08-25T18:01:01.000Z", "Cobalt was selected and the task is complete.", "final"),
    ]);

    renderThread({
      comments: [
        {
          id: "native-question-placeholder",
          companyId: "company-1",
          issueId: "issue-1",
          authorType: "agent",
          authorAgentId: "agent-1",
          authorUserId: null,
          body: "Run completed. Agent did not post a summary comment this run (transcript withheld — see run log).",
          presentation: null,
          metadata: null,
          runId: "native-question",
          createdAt: new Date("2026-08-25T18:00:03.000Z"),
          updatedAt: new Date("2026-08-25T18:00:03.000Z"),
        },
      ],
      onAdd: async () => {},
      linkedRuns: [
        {
          runId: "native-question",
          runtimeMode: "native",
          status: "succeeded",
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:00:00.000Z",
          startedAt: "2026-08-25T18:00:00.000Z",
          finishedAt: "2026-08-25T18:00:03.000Z",
          resultJson: {
            nativeResult: {
              schema: "paperclip.run_result.v1",
              reportedWorkDisposition: "yielded",
              summary: "Waiting for Choose the verification word.",
            },
            presentationDecision: {
              schema: "paperclip.run_presentation_decision.v1",
              chosenSource: "none",
              commentId: null,
            },
          },
        },
        {
          runId: "native-continuation",
          runtimeMode: "native",
          status: "succeeded",
          agentId: "agent-1",
          agentName: "Runner",
          adapterType: "paperclip_runner",
          createdAt: "2026-08-25T18:01:00.000Z",
          startedAt: "2026-08-25T18:01:00.000Z",
          finishedAt: "2026-08-25T18:01:02.000Z",
          resultJson: {
            nativeResult: {
              schema: "paperclip.run_result.v1",
              reportedWorkDisposition: "done",
              summary: "Cobalt was selected and the task is complete.",
            },
            presentationDecision: {
              schema: "paperclip.run_presentation_decision.v1",
              chosenSource: "none",
              commentId: null,
            },
          },
        },
      ],
    });

    const finalResponses = container.querySelectorAll(
      '[data-testid="task-chat-final-response"]',
    );
    expect(finalResponses).toHaveLength(1);
    expect(finalResponses[0]?.textContent).toContain(
      "Cobalt was selected and the task is complete.",
    );
    expect(container.textContent).toContain(
      "Preparing the verification question.",
    );
    expect(container.textContent).not.toContain(
      "Waiting for Choose the verification word.",
    );
    expect(container.textContent).not.toContain("transcript withheld");
  });

  it.each(["failed", "timed_out", "cancelled"] as const)(
    "keeps an empty legacy %s actionable without turning Stop into Retry",
    async (status) => {
      const onRetryFailedRun = vi.fn();
      renderThread({
        comments: [],
        onAdd: async () => {},
        issueStatus: "blocked",
        onRetryFailedRun: onRetryFailedRun,
        linkedRuns: [
          {
            runId: "legacy-failed",
            runtimeMode: "legacy",
            status,
            errorCode: "legacy_process_exited",
            agentId: "agent-1",
            agentName: "Direct Codex",
            adapterType: "codex_local",
            createdAt: "2026-08-25T18:00:00.000Z",
            startedAt: "2026-08-25T18:00:00.000Z",
            finishedAt: "2026-08-25T18:00:02.000Z",
          },
        ],
      });

      expect(container.textContent).toContain(status === "cancelled" ? "Stopped" : "Run failed");
      if (status !== "cancelled") {
        expect(container.textContent).toContain("You can retry this message now.");
      }
      expect(
        container.querySelector('[data-testid="task-chat-collapsible-marker"]'),
      ).toBeNull();
      const retry = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-run-failed-try-again"]');
      if (status === "cancelled") {
        expect(retry).toBeNull();
      } else {
        expect(retry).not.toBeNull();
        flushSync(() => retry!.click());
        await Promise.resolve();
        expect(onRetryFailedRun).toHaveBeenCalledExactlyOnceWith("legacy-failed");
      }
      expect(
        container.querySelector('[data-testid="task-chat-runner-turn"]'),
      ).toBeNull();
    },
  );

  it.each(["failed", "timed_out"] as const)(
    "retries the latest legacy %s attempt even when it has a transcript and final comment",
    async (status) => {
      const onRetryFailedRun = vi.fn();
      transcriptState.transcriptByRun.set("latest-attempt", [{
        kind: "assistant",
        ts: "2026-08-25T18:01:01.000Z",
        text: "Starting the requested revision.",
      }]);
      const run = {
        runtimeMode: "legacy" as const,
        adapterType: "claude_local",
        agentId: "agent-1",
        agentName: "Direct agent",
        startedAt: null,
      };
      renderThread({
        comments: [{
          id: "failure-comment",
          companyId: "company-1",
          issueId: "issue-1",
          authorAgentId: "agent-1",
          authorUserId: null,
          authorType: "agent",
          presentation: null,
          metadata: null,
          body: "The startup handshake timed out.",
          runId: "latest-attempt",
          createdAt: new Date("2026-08-25T18:01:02.000Z"),
          updatedAt: new Date("2026-08-25T18:01:02.000Z"),
        }],
        onAdd: async () => {},
        issueStatus: "todo",
        onRetryFailedRun: onRetryFailedRun,
        linkedRuns: [
          { ...run, runId: "original-failure", status: "failed",
            createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z",
            finishedAt: "2026-08-25T18:00:02.000Z" },
          { ...run, runId: "latest-attempt", status, errorCode: "acpx_handshake_timeout",
            createdAt: "2026-08-25T18:01:00.000Z", startedAt: "2026-08-25T18:01:00.000Z",
            finishedAt: "2026-08-25T18:01:02.000Z",
            resultJson: { presentationDecision: { commentId: "failure-comment" } } },
          { ...run, runId: "cancelled-automatic-retry", status: "cancelled",
            errorCode: "execution_reconciliation_required",
            createdAt: "2026-08-25T18:02:00.000Z", finishedAt: "2026-08-25T18:02:02.000Z" },
        ],
      });

      expect(container.textContent).toContain("The startup handshake timed out.");
      const buttons = container.querySelectorAll<HTMLButtonElement>('[data-testid="task-chat-run-failed-try-again"]');
      expect(buttons).toHaveLength(1);
      flushSync(() => buttons[0]!.click());
      await Promise.resolve();
      expect(onRetryFailedRun).toHaveBeenCalledExactlyOnceWith("latest-attempt");
    },
  );

  it.each(["Muse", "Dot"].flatMap(
    (provider) => [false, true].map((hasTranscript) => ({ provider, hasTranscript })),
  ))(
    "hides a previous agent's Retry while waiting for $provider acceptance (transcript: $hasTranscript)",
    async ({ provider, hasTranscript }) => {
      const onRetryFailedRun = vi.fn();
      if (hasTranscript) transcriptState.transcriptByRun.set("previous-failure", [{
        kind: "assistant", ts: "2026-08-25T18:00:01.000Z", text: "Starting the task.",
      }]);
      const failedRun = {
        runId: "previous-failure",
        runtimeMode: "legacy" as const,
        status: "failed",
        errorCode: "legacy_process_exited",
        agentId: "previous-agent",
        agentName: "Direct Codex",
        adapterType: "codex_local",
        createdAt: "2026-08-25T18:00:00.000Z",
        startedAt: "2026-08-25T18:00:00.000Z",
        finishedAt: "2026-08-25T18:00:02.000Z",
      };
      const waitingRun = {
        runId: "external-offer",
        runtimeMode: "native" as const,
        status: "queued",
        agentId: "external-agent",
        agentName: provider,
        adapterType: "paperclip_runner",
        createdAt: "2026-08-25T18:01:00.000Z",
        startedAt: null,
        finishedAt: null,
        execution: {
          phase: "waiting_for_provider" as const,
          label: `Waiting for ${provider}`,
          cause: null,
          lastConfirmedActivityAt: null,
          retryAt: null,
          attempt: 1,
          maxAttempts: 3,
          recoveryOwner: null,
          nextAction: null,
          permittedActions: [],
          predecessorRunId: null,
          successorRunId: null,
        },
      };
      const renderRun = (waiting: boolean) => render(
        <TaskChatThread
          comments={[]}
          onAdd={async () => {}}
          issueStatus="in_progress"
          onRetryFailedRun={onRetryFailedRun}
          linkedRuns={waiting ? [failedRun, waitingRun] : [failedRun]}
        />,
      );
      // The linked projection must guard Retry before active/live-run polling arrives.
      renderRun(true);
      expect(container.textContent).toContain("Your message is preserved.");
      expect(container.textContent).not.toContain("You can retry this message now.");
      expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).toBeNull();
      expect(onRetryFailedRun).not.toHaveBeenCalled();
      renderRun(false);
      expect(container.textContent).toContain("You can retry this message now.");
      const retry = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-run-failed-try-again"]');
      expect(retry).not.toBeNull();
      flushSync(() => retry!.click());
      await Promise.resolve();
      expect(onRetryFailedRun).toHaveBeenCalledExactlyOnceWith("previous-failure");
    },
  );

  it.each(["active execution", "pending decision", "recovery hold"].flatMap(
    (gate) => [false, true].map((hasTranscript) => ({ gate, hasTranscript })),
  ))(
    "does not promise legacy Retry during $gate (transcript: $hasTranscript) and restores it when the gate clears",
    ({ gate, hasTranscript }) => {
      const onRetryFailedRun = vi.fn();
      if (hasTranscript) transcriptState.transcriptByRun.set("legacy-failed", [{
        kind: "assistant", ts: "2026-08-25T18:00:01.000Z", text: "Starting the task.",
      }]);
      const failedRun = {
        runId: "legacy-failed",
        runtimeMode: "legacy" as const,
        status: "failed",
        errorCode: "legacy_process_exited",
        agentId: "agent-1",
        agentName: "Direct Codex",
        adapterType: "codex_local",
        createdAt: "2026-08-25T18:00:00.000Z",
        startedAt: "2026-08-25T18:00:00.000Z",
        finishedAt: "2026-08-25T18:00:02.000Z",
      };
      const gateProps: Partial<ComponentProps<typeof TaskChatThread>> =
        gate === "pending decision"
          ? { interactions: [planReviewInteraction()] }
          : {
              linkedRuns: [{
                ...failedRun,
                execution: {
                  phase: gate === "active execution" ? "working" : "recovery_needed",
                  label: "Waiting",
                  cause: null,
                  lastConfirmedActivityAt: null,
                  retryAt: null,
                  attempt: 1,
                  maxAttempts: 3,
                  recoveryOwner: null,
                  nextAction: null,
                  permittedActions: [],
                  predecessorRunId: null,
                  successorRunId: null,
                },
              }],
            };
      const renderRun = (held: boolean) => render(
        <TaskChatThread
          comments={[]}
          onAdd={async () => {}}
          issueStatus="blocked"
          onRetryFailedRun={onRetryFailedRun}
          linkedRuns={[failedRun]}
          {...(held ? gateProps : {})}
        />,
      );
      renderRun(true);
      expect(container.textContent).toContain("Your message is preserved.");
      expect(container.textContent).not.toContain("You can retry this message now.");
      expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).toBeNull();
      renderRun(false);
      expect(container.textContent).toContain("You can retry this message now.");
      expect(container.querySelector('[data-testid="task-chat-run-failed-try-again"]')).not.toBeNull();
    },
  );

  it.each([
    ...["claude_local", "codex_local", "cursor", "gemini_local", "opencode_local",
      "pi_local", "grok_local", "kimi_local", "hermes_local"].flatMap((adapterType) =>
      ["failed", "timed_out"].map((status) => ({ adapterType, status, runtimeMode: "legacy" as const,
        cause: "legacy_execution_requires_reconciliation", canRetry: true }))),
    { adapterType: "paperclip_runner", status: "failed", runtimeMode: "native" as const,
      cause: "legacy_execution_requires_reconciliation", canRetry: false },
    { adapterType: "process", status: "failed", runtimeMode: "legacy" as const,
      cause: "legacy_execution_requires_reconciliation", canRetry: false },
    { adapterType: "claude_local", status: "failed", runtimeMode: "legacy" as const,
      cause: "uncertain_provider_action", canRetry: false },
    { adapterType: "claude_local", status: "cancelled", runtimeMode: "legacy" as const,
      cause: "legacy_execution_requires_reconciliation", canRetry: false },
  ].flatMap(testCase => [false, true].map(withRecoveryNotice => ({ ...testCase, withRecoveryNotice }))))("offers only explicit conversation retries: $runtimeMode/$adapterType/$status/$cause (recovery notice=$withRecoveryNotice)", async (testCase) => {
    const retry = vi.fn();
    const recoveryRetry = vi.fn();
    renderThread({
      comments: testCase.withRecoveryNotice ? [{
        id: "recovery-after-stop", companyId: "company", issueId: "issue", metadata: null,
        authorType: "system", authorAgentId: null, authorUserId: null,
        body: "Paperclip retried continuation, but it still has no live execution path.",
        presentation: { kind: "system_notice", title: "No live execution path", tone: "danger", detailsDefaultOpen: false },
        createdAt: new Date("2026-08-25T18:00:03.000Z"), updatedAt: new Date("2026-08-25T18:00:03.000Z"),
      }] : [],
      onAdd: async () => {},
      issueStatus: "blocked",
      onRetryFailedRun: retry,
      onTryAgainNoLiveExecutionPath: recoveryRetry,
      linkedRuns: [{
        runId: "stopped-run",
        runtimeMode: testCase.runtimeMode,
        adapterType: testCase.adapterType,
        status: testCase.status,
        agentId: "agent-1",
        agentName: "Stopped agent",
        createdAt: "2026-08-25T18:00:00.000Z",
        startedAt: "2026-08-25T18:00:00.000Z",
        finishedAt: "2026-08-25T18:00:02.000Z",
        execution: {
          phase: "recovery_needed", label: "Stopped", cause: testCase.cause,
          lastConfirmedActivityAt: null, retryAt: null, attempt: 1, maxAttempts: 3,
          recoveryOwner: null, nextAction: null, permittedActions: [],
          predecessorRunId: null, successorRunId: null,
        },
      }],
    });
    const button = container.querySelector<HTMLButtonElement>(testCase.withRecoveryNotice
      ? '[data-testid="task-chat-no-live-path-try-again"]'
      : '[data-testid="task-chat-run-failed-try-again"]');
    expect(Boolean(button)).toBe(testCase.canRetry);
    if (testCase.withRecoveryNotice) {
      expect(container.textContent).toContain("No live execution path");
      expect(container.textContent).not.toContain("Run failed");
    } else if (testCase.canRetry) expect(container.textContent).toContain("You can retry this message now.");
    else expect(container.textContent).not.toContain("You can retry this message now.");
    if (button) {
      flushSync(() => button.click());
      await Promise.resolve();
      expect(retry).toHaveBeenCalledExactlyOnceWith("stopped-run");
    }
    expect(recoveryRetry).not.toHaveBeenCalled();
  });

  it.each(DIRECT_ADAPTER_TYPES)(
    "keeps active %s output on the legacy live-tail surface",
    (adapterType) => {
      const runId = `active-${adapterType}`;
      transcriptState.transcriptByRun.set(runId, [
        {
          kind: "assistant",
          ts: "2026-08-25T18:00:01.000Z",
          text: `Active ${adapterType} output`,
        },
      ]);

      renderThread({
        comments: [],
        onAdd: async () => {},
        onCancelRun: async () => {},
        issueStatus: "in_progress",
        activeRun: {
          id: runId,
          runtimeMode: "legacy",
          status: "running",
          runModel: null,
          invocationSource: "issue",
          triggerDetail: null,
          startedAt: "2026-08-25T18:00:00.000Z",
          finishedAt: null,
          createdAt: "2026-08-25T18:00:00.000Z",
          agentId: "agent-1",
          agentName: "Direct agent",
          adapterType,
        },
      });

      expect(
        container.querySelector('[data-testid="task-chat-live-run-pill"]'),
      ).toBeNull();
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
      expect(
        container.querySelector('[data-testid="task-chat-phase-interstitial"]')
          ?.textContent,
      ).toContain(`Active ${adapterType} output`);
      expect(
        container.querySelector('[data-testid="task-chat-runner-turn"]'),
      ).toBeNull();
      expect(
        container.querySelector('[data-testid="task-chat-queued-messages"]'),
      ).toBeNull();
    },
  );

  it.each(DIRECT_ADAPTER_TYPES)(
    "keeps settled %s activity in the shared legacy turn",
    (adapterType) => {
      const runId = `settled-${adapterType}`;
      transcriptState.transcriptByRun.set(runId, [
        {
          kind: "tool_call",
          ts: "2026-08-25T18:00:01.000Z",
          name: "Read",
          toolUseId: `${runId}-tool`,
          input: { file_path: "src/legacy.ts" },
        },
        {
          kind: "tool_result",
          ts: "2026-08-25T18:00:02.000Z",
          toolUseId: `${runId}-tool`,
          toolName: "Read",
          content: "legacy contents",
          isError: false,
        },
      ]);

      renderThread({
        comments: [],
        onAdd: async () => {},
        linkedRuns: [
          {
            runId,
            runtimeMode: "legacy",
            status: "succeeded",
            agentId: "agent-1",
            agentName: "Direct agent",
            adapterType,
            createdAt: "2026-08-25T18:00:00.000Z",
            startedAt: "2026-08-25T18:00:00.000Z",
            finishedAt: "2026-08-25T18:00:03.000Z",
          },
        ],
      });

      expect(
        container.querySelector('[data-testid="task-chat-turn"]'),
      ).not.toBeNull();
      expect(
        container.querySelector('[data-testid="task-chat-turn-summary"]')
          ?.textContent,
      ).toContain("Worked");
      expect(
        container.querySelector('[data-testid="task-chat-runner-turn"]'),
      ).toBeNull();
      expect(
        container.querySelector('[data-testid="task-chat-final-response"]'),
      ).toBeNull();
    },
  );

  it.each(DIRECT_ADAPTER_TYPES)(
    "keeps an empty active %s run on the legacy status surface",
    (adapterType) => {
      renderThread({
        comments: [],
        onAdd: async () => {},
        issueStatus: "in_progress",
        activeRun: {
            id: `empty-${adapterType}`,
            runtimeMode: "legacy",
            status: "running",
            runModel: null,
            invocationSource: "issue",
            triggerDetail: null,
            currentStatusMessage: "Preparing direct runtime",
            startedAt: "2026-08-25T18:00:00.000Z",
            finishedAt: null,
            createdAt: "2026-08-25T18:00:00.000Z",
            agentId: "agent-1",
            agentName: "Direct agent",
            adapterType,
          },
      });

      const tail = container.querySelector(
        '[data-testid="task-chat-live-transcript"]',
      );
      expect(tail?.textContent).toContain("Preparing direct runtime");
      expect(
        container.querySelector('[data-testid="task-chat-runner-turn"]'),
      ).toBeNull();
      expect(
        container.querySelector('[data-testid="task-chat-composer-takeover"]'),
      ).toBeNull();
    },
  );

  it.each(DIRECT_ADAPTER_TYPES)(
    "keeps durable questions usable for an active %s run without runner controls",
    (adapterType) => {
      renderThread({
        comments: [],
        interactions: [
            questionInteraction(
              `question-${adapterType}`,
              "Which legacy path should continue?",
              "2026-08-25T18:00:01.000Z",
            ),
          ],
        onAdd: async () => {},
        onSubmitInteractionAnswers: async () => {},
        issueStatus: "in_progress",
        activeRun: {
            id: `question-run-${adapterType}`,
            runtimeMode: "legacy",
            status: "running",
            runModel: null,
            invocationSource: "issue",
            triggerDetail: null,
            startedAt: "2026-08-25T18:00:00.000Z",
            finishedAt: null,
            createdAt: "2026-08-25T18:00:00.000Z",
            agentId: "agent-1",
            agentName: "Direct agent",
            adapterType,
          },
      });

      expect(
        container.querySelector('[data-testid="task-chat-composer-takeover"]')
          ?.textContent,
      ).toContain("Which legacy path should continue?");
      expect(
        container.querySelector('[data-testid="task-chat-runner-turn"]'),
      ).toBeNull();
      expect(
        container.querySelector('[data-testid="task-chat-queued-messages"]'),
      ).toBeNull();
    },
  );
});

describe.each([true, false])("Unanswered question history (conversationMode=%s)", conversationMode => {
  const old = questionInteraction("old", "Which color?", "2026-08-15T12:00:01Z");
  const newer = questionInteraction("new", "Which tone?", "2026-08-15T12:05:00Z");
  const movedOn = createLongThreadComments();
  const props = { conversationMode, issueId: "issue-1", currentUserId: "user-board", onAdd: async () => {}, onSubmitInteractionAnswers: vi.fn() };
  const takeover = () => container.querySelector('[data-testid="task-chat-composer-takeover"]');
  const pendingIndicator = () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-pending-input-indicator"]');
  it.each([false, true])("removes an old plan approval as soon as the newer document arrives (coordinator=%s)", coordinator => {
    const review = planReviewInteraction();
    planState.data = planDocument();
    const show = (interactions = [review]) => render(<CoordinatorPresentation.Provider value={coordinator}>
      <TaskChatThread {...props} comments={[]} interactions={interactions} onAcceptInteraction={vi.fn()} />
    </CoordinatorPresentation.Provider>);
    show();
    expect(takeover()?.textContent).toContain("Do you accept this plan?");

    planState.data = planDocument({ latestRevisionId: "revision-4", latestRevisionNumber: 4, updatedAt: new Date("2026-08-23T10:03:00Z") });
    show();
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-pending-request"]')).toBeNull();

    const replacement = { ...planReviewInteraction("pending", "revision-4"), id: "new-review", createdAt: new Date("2026-08-23T10:04:00Z") };
    show([review, replacement]);
    expect(takeover()?.textContent).toContain("Do you accept this plan?");
    expect(takeover()?.textContent).not.toContain("2 pending");
    expect(review.status).toBe("pending");
  });

  it("keeps a new approval when its document query is still on an older revision", () => {
    planState.data = planDocument({ latestRevisionId: "revision-2", latestRevisionNumber: 2 });
    render(<TaskChatThread {...props} comments={[]} interactions={[planReviewInteraction()]} />);
    expect(takeover()?.textContent).toContain("Do you accept this plan?");
  });

  it.each(["id", "number"] as const)("removes an older plan review that has only a revision %s", reference => {
    const review = {
      ...planReviewInteraction(),
      payload: {
        version: 1,
        prompt: "Approve this Plan?",
        target: { type: "issue_document", key: "plan", ...(reference === "id" ? { revisionId: "revision-3" } : { revisionNumber: 3 }) },
      },
    } as IssueThreadInteraction;
    planState.data = planDocument({ latestRevisionId: "revision-4", latestRevisionNumber: 4, updatedAt: new Date("2026-08-23T10:03:00Z") });
    render(<TaskChatThread {...props} comments={[]} interactions={[review]} />);
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
  });

  it("links a review request's own document so the person can open what it asks them to review", () => {
    const review = { ...planReviewInteraction(), id: "draft-review", title: "Review draft", payload: { version: 1, prompt: "Review the unpublished draft.",
      target: { type: "issue_document", key: "draft", revisionId: "draft-revision-1" } } } as IssueThreadInteraction;
    render(<TaskChatThread {...props} comments={[]} interactions={[review]} />);
    const link = takeover()?.querySelector<HTMLAnchorElement>('a[href="#document-draft"]');
    expect(link?.textContent).toContain("draft");
  });

  it("keeps unrelated approvals and accepted plan history when a plan changes", () => {
    planState.data = planDocument({ latestRevisionId: "revision-4", latestRevisionNumber: 4, updatedAt: new Date("2026-08-23T10:03:00Z") });
    const review = { ...planReviewInteraction(), payload: { version: 1, prompt: "Review another task", target: { type: "issue_document", issueId: "other-task", key: "plan", revisionId: "revision-3" } } } as IssueThreadInteraction;
    render(<TaskChatThread {...props} comments={[]} interactions={[review, { ...planReviewInteraction("accepted"), id: "accepted-plan" }]} />);
    expect(takeover()).not.toBeNull();
    expect(container.querySelector('#interaction-accepted-plan')).not.toBeNull();
  });
  const dismiss = async () => {
    await act(async () => takeover()!.querySelector<HTMLButtonElement>('[aria-label^="Dismiss "]')!.click());
  };
  const click = async (text: string) => {
    const button = Array.from(container.querySelectorAll<HTMLButtonElement>("button")).find(button => button.textContent?.trim() === text);
    expect(button).toBeTruthy();
    await act(async () => button!.click());
  };

  it("leaves a compact, reopenable question on reload after moving on", async () => {
    render(<TaskChatThread {...props} comments={movedOn} interactions={[old]} />);
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
    const row = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-unanswered-question"]');
    expect(row?.textContent).toContain("Which color?");
    await act(async () => row!.click());
    expect(takeover()?.textContent).toContain("Which color?");
    await click("Yes");
    await click("Submit answers");
    expect(props.onSubmitInteractionAnswers).toHaveBeenCalledWith(old, [{ questionId: "old-question", optionIds: ["yes"] }]);
  });

  it("collapses a displayed question when a new user message arrives", async () => {
    render(<TaskChatThread {...props} comments={[]} interactions={[old]} />);
    expect(takeover()).not.toBeNull();
    await act(async () => render(<TaskChatThread {...props} comments={movedOn} interactions={[old]} />));
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-unanswered-question"]')).not.toBeNull();
  });

  it.each(["request_confirmation", "request_checkbox_confirmation"] as const)("immediately closes %s while a new message is sending and keeps it reopenable", async kind => {
    const fixtures = await import("@/fixtures/issueThreadInteractionFixtures");
    const request = kind === "request_confirmation"
      ? fixtures.genericPendingRequestConfirmationInteraction
      : fixtures.pendingRequestCheckboxConfirmationInteraction;
    let finishSend!: () => void;
    const onAdd = vi.fn(() => new Promise<void>(resolve => { finishSend = resolve; }));
    const onAcceptInteraction = vi.fn();
    const onRejectInteraction = vi.fn();
    const show = () => render(<TaskChatThread {...props} comments={[]} interactions={[request]}
      onAdd={onAdd} onAcceptInteraction={onAcceptInteraction} onRejectInteraction={onRejectInteraction} />);
    show();
    expect(takeover()).not.toBeNull();
    await act(async () => editorCallbacks.change("Let's discuss something else first."));
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
    expect(onAdd).toHaveBeenCalledTimes(1);
    expect(takeover()).toBeNull();
    await act(async () => finishSend());
    expect(pendingIndicator()).toBeNull();
    flushSync(() => root!.unmount());
    root = createRoot(container);
    show();
    expect(takeover()).toBeNull();
    await act(async () => container.querySelector<HTMLButtonElement>(`[aria-label="Open request: ${request.title}"]`)!.click());
    expect(takeover()).not.toBeNull();
    expect(request.status).toBe("pending");
    expect(onAcceptInteraction).not.toHaveBeenCalled();
    expect(onRejectInteraction).not.toHaveBeenCalled();
    await act(async () => editorCallbacks.change("Keep the review for later."));
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
    expect(takeover()).toBeNull();
    await act(async () => finishSend());
    expect(takeover()).toBeNull();
  });

  it("leaves an earlier confirmation in history after a newer user message, including on reload", async () => {
    const request = { ...genericPendingRequestConfirmationInteraction, createdAt: old.createdAt };
    const show = (comments = movedOn.slice(0, 0)) => render(<TaskChatThread {...props} comments={comments} interactions={[request]} />);
    show();
    expect(takeover()).not.toBeNull();
    await act(async () => show(movedOn));
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
    flushSync(() => root!.unmount());
    root = createRoot(container);
    show(movedOn);
    expect(takeover()).toBeNull();
    await act(async () => container.querySelector<HTMLButtonElement>(`[aria-label="Open request: ${request.title}"]`)!.click());
    expect(takeover()).not.toBeNull();
  });

  it.each([true, false])("keeps a new confirmation open when an earlier message finishes sending (success=%s)", async success => {
    const request = genericPendingRequestConfirmationInteraction;
    const next = { ...request, id: "new-review", title: "New review", createdAt: new Date("2026-11-06T12:00:00Z") };
    let finishSend!: () => void;
    let rejectSend!: (error: Error) => void;
    const onAdd = vi.fn(() => new Promise<void>((resolve, reject) => { finishSend = resolve; rejectSend = reject; }));
    const show = (interactions = [request]) => render(<TaskChatThread {...props} comments={[]} interactions={interactions} onAdd={onAdd} />);
    show();
    await act(async () => editorCallbacks.change("Let's discuss something else first."));
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
    expect(takeover()).toBeNull();
    await act(async () => show([request, next]));
    expect(takeover()?.textContent).toContain("New review");
    await act(async () => {
      if (success) finishSend();
      else rejectSend(new Error("Message not sent"));
    });
    expect(takeover()?.textContent).toContain("New review");
  });

  it("restores the confirmation when sending a separate message fails", async () => {
    render(<TaskChatThread {...props} comments={[]} interactions={[genericPendingRequestConfirmationInteraction]}
      onAdd={vi.fn().mockRejectedValue(new Error("Message not sent"))} />);
    await act(async () => editorCallbacks.change("Let's discuss something else first."));
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
    expect(takeover()).not.toBeNull();
    expect(container.querySelector('[data-testid="mock-editor"]')?.textContent).toContain("Let's discuss something else first.");
  });

  it.each([false, true])("restores a reopened historical confirmation after a failed optimistic send (rollback=%s)", async rollback => {
    const request = { ...genericPendingRequestConfirmationInteraction, createdAt: old.createdAt };
    let rejectSend!: (error: Error) => void;
    const onAdd = vi.fn(() => new Promise<void>((_resolve, reject) => { rejectSend = reject; }));
    const show = (comments = movedOn) => render(<TaskChatThread {...props} comments={comments} interactions={[request]} onAdd={onAdd} />);
    show();
    await act(async () => container.querySelector<HTMLButtonElement>(`[aria-label="Open request: ${request.title}"]`)!.click());
    expect(takeover()).not.toBeNull();
    await act(async () => editorCallbacks.change("Let's discuss something else first."));
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
    const optimistic = { ...movedOn[0]!, id: "optimistic-send", createdAt: new Date("2026-08-15T12:10:00Z") };
    await act(async () => show([...movedOn, optimistic]));
    expect(takeover()).toBeNull();
    await act(async () => {
      if (rollback) show();
      rejectSend(new Error("Message not sent"));
    });
    expect(takeover()).not.toBeNull();
    expect(takeover()?.textContent).toContain(request.title);
    expect(container.querySelector('[data-testid="mock-editor"]')?.textContent).toContain("Let's discuss something else first.");
  });

  it("does not restore an earlier confirmation after the person opens and dismisses another request during a failed send", async () => {
    const first = { ...genericPendingRequestConfirmationInteraction, id: "earlier-review", title: "Earlier review", createdAt: old.createdAt };
    const second = { ...first, id: "later-review", title: "Later review" };
    let rejectSend!: (error: Error) => void;
    const onAdd = vi.fn(() => new Promise<void>((_resolve, reject) => { rejectSend = reject; }));
    render(<TaskChatThread {...props} comments={movedOn} interactions={[first, second]} onAdd={onAdd} />);
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Open request: Earlier review"]')!.click());
    await act(async () => editorCallbacks.change("Let's discuss something else first."));
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Open request: Later review"]')!.click());
    await dismiss();
    await act(async () => rejectSend(new Error("Message not sent")));
    expect(takeover()).toBeNull();
  });

  it.each(["Cancel", "dismiss"])("leaves only the history card after %s on a fresh question", async action => {
    render(<TaskChatThread {...props} comments={[]} interactions={[old]} />);
    await click("Yes");
    if (action === "Cancel") await click("Cancel");
    else await dismiss();
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Answer question: Which color?"]')!.click());
    expect(takeover()?.querySelector('[role="radio"][aria-checked="true"]')?.textContent).toContain("Yes");
  });

  it("keeps multiple historical questions out of the composer after reopening and dismissing one", async () => {
    const anotherOld = questionInteraction("another-old", "Which format?", "2026-08-15T12:00:02Z");
    render(<TaskChatThread {...props} comments={movedOn} interactions={[old, anotherOld]} />);
    expect(container.querySelectorAll('[data-testid="task-chat-unanswered-question"]')).toHaveLength(2);
    expect(pendingIndicator()).toBeNull();
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Answer question: Which color?"]')!.click());
    expect(takeover()?.textContent).toContain("Which color?");
    expect(takeover()?.textContent).not.toContain("2 pending");
    await dismiss();
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
  });

  it("counts and cycles approvals without including fresh or historical question cards", async () => {
    const approval = { ...planReviewInteraction(), id: "approval", title: "Approve the outline?", payload: { version: 1, prompt: "Approve the outline?" } } as IssueThreadInteraction;
    const nextApproval = { ...approval, id: "next-approval", title: "Approve the note?", createdAt: new Date("2026-08-23T10:02:00Z"), payload: { version: 1, prompt: "Approve the note?" } } as IssueThreadInteraction;
    render(<TaskChatThread {...props} comments={movedOn} interactions={[old, newer, approval, nextApproval]} />);
    expect(takeover()?.textContent).toContain("Approve the note?");
    await click("2 pending");
    expect(takeover()?.textContent).toContain("Approve the outline?");
    await click("2 pending");
    expect(takeover()?.textContent).toContain("Approve the note?");
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Answer question: Which color?"]')!.click());
    expect(takeover()?.textContent).toContain("Which color?");
    expect(takeover()?.textContent).toContain("2 pending");
    expect(takeover()?.textContent).not.toContain("3 pending");
    await dismiss();
    expect(pendingIndicator()?.textContent).toContain("2 pending inputs");
    await act(async () => pendingIndicator()!.click());
    expect(takeover()?.textContent).toContain("Approve the note?");
  });

  it.each(["request_confirmation", "request_checkbox_confirmation", "request_item_verdicts", "suggest_tasks"] as const)("keeps dismissed %s in the feed through reload", async kind => {
    const fixtures = await import("@/fixtures/issueThreadInteractionFixtures");
    const source = {
      request_confirmation: fixtures.genericPendingRequestConfirmationInteraction,
      request_checkbox_confirmation: fixtures.pendingRequestCheckboxConfirmationInteraction,
      request_item_verdicts: fixtures.pendingRequestItemVerdictsInteraction,
      suggest_tasks: fixtures.pendingSuggestedTasksInteraction,
    }[kind];
    const request = { ...source, id: "deferred-request", title: "Review requested" };
    const onDismissInteraction = vi.fn().mockResolvedValue(undefined);
    const show = () => render(<TaskChatThread {...props} comments={[]} interactions={[request]} onDismissInteraction={onDismissInteraction} />);
    show();
    expect(takeover()).not.toBeNull();
    await dismiss();
    expect(onDismissInteraction).toHaveBeenCalledWith(request);
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
    flushSync(() => root!.unmount());
    root = createRoot(container);
    show();
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Open request: Review requested"]')!.click());
    expect(takeover()).not.toBeNull();
  });

  it("honors a saved dismissal on another browser and surfaces save failures", async () => {
    const review = { ...planReviewInteraction(), title: "Review requested", payload: { version: 1, prompt: "Review the work?" } } as IssueThreadInteraction;
    render(<TaskChatThread {...props} comments={[]} interactions={[{ ...review, dismissedAt: new Date() }]} />);
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Open request: Review requested"]')!.click());
    const onDismissInteraction = vi.fn().mockRejectedValue(new Error("Dismissal could not be saved"));
    render(<TaskChatThread {...props} comments={[]} interactions={[review]} onDismissInteraction={onDismissInteraction} />);
    await dismiss();
    expect(takeover()).not.toBeNull();
    expect(container.querySelector('[role="alert"]')?.textContent).toContain("Dismissal could not be saved");
  });

  it("keeps the newly opened request visible when an earlier dismissal finishes saving", async () => {
    const { genericPendingRequestConfirmationInteraction } = await import("@/fixtures/issueThreadInteractionFixtures");
    const first = { ...genericPendingRequestConfirmationInteraction, id: "first-review", title: "First review" };
    const second = { ...first, id: "second-review", title: "Second review" };
    let finishDismiss!: () => void;
    const onDismissInteraction = vi.fn(() => new Promise<void>(resolve => { finishDismiss = resolve; }));
    render(<TaskChatThread {...props} comments={[]} interactions={[first, second]} onDismissInteraction={onDismissInteraction} />);
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Open request: First review"]')!.click());
    await dismiss();
    expect(onDismissInteraction).toHaveBeenCalledWith(first);
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Open request: Second review"]')!.click());
    expect(takeover()?.textContent).toContain("Second review");
    await act(async () => finishDismiss());
    expect(takeover()?.textContent).toContain("Second review");
    expect(takeover()?.textContent).not.toContain("First review");
  });

  it("keeps a reopened dismissed review visible when a delayed human comment refresh arrives", async () => {
    const { genericPendingRequestConfirmationInteraction } = await import("@/fixtures/issueThreadInteractionFixtures");
    const review = { ...genericPendingRequestConfirmationInteraction, title: "Reopened review" };
    const show = (comments = movedOn.slice(0, 0)) => render(<TaskChatThread {...props} comments={comments} interactions={[review]} />);
    show();
    await dismiss();
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Open request: Reopened review"]')!.click());
    expect(takeover()?.textContent).toContain("Reopened review");
    await act(async () => show(movedOn));
    expect(takeover()?.textContent).toContain("Reopened review");
  });

  it("opens the new question but can reopen the exact historical native question", async () => {
    const nativeOld = { ...old, sourceRunId: "old-run", payload: { ...old.payload, runtimeRequestId: "old-request" } } as IssueThreadInteraction;
    render(<TaskChatThread {...props} comments={movedOn} interactions={[nativeOld, newer]} />);
    expect(takeover()?.textContent).toContain("Which tone?");
    const oldRow = container.querySelector<HTMLButtonElement>('[aria-label="Answer question: Which color?"]');
    await act(async () => oldRow!.click());
    expect(takeover()?.textContent).toContain("Which color?");
    expect(takeover()?.textContent).not.toContain("2 pending");
    render(<TaskChatThread {...props} comments={[...movedOn]} interactions={[nativeOld, newer]} />);
    expect(takeover()?.textContent).toContain("Which color?");
    await dismiss();
    expect(pendingIndicator()).toBeNull();
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Answer question: Which tone?"]')!.click());
    expect(takeover()?.textContent).toContain("Which tone?");
  });

  it.each([true, false])("only collapses the question after a successful send (success=%s)", async success => {
    const onAdd = success ? vi.fn().mockResolvedValue(undefined) : vi.fn().mockRejectedValue(new Error("Message not sent"));
    render(<TaskChatThread {...props} comments={[]} interactions={[old]} onAdd={onAdd} />);
    await click("Yes");
    await act(async () => editorCallbacks.change("Let's talk about tasks instead."));
    const send = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]');
    expect(send?.disabled).toBe(false);
    await act(async () => send!.click());
    expect(onAdd).toHaveBeenCalledTimes(1);
    if (success) {
      expect(takeover()).toBeNull();
      expect(pendingIndicator()).toBeNull();
      await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-unanswered-question"]')!.click());
    }
    expect(takeover()).not.toBeNull();
    expect(takeover()?.querySelector('[role="radio"][aria-checked="true"]')?.textContent).toContain("Yes");
    expect(container.querySelector('[data-testid="task-chat-unanswered-question"]')).not.toBeNull();
  });

  it.each(["Cancel", "dismiss"])("keeps a fresh question dismissed after remounting (%s)", async action => {
    const show = () => render(<TaskChatThread {...props} comments={[]} interactions={[old]} />);
    show();
    await click("Yes");
    if (action === "Cancel") await click("Cancel");
    else await dismiss();
    flushSync(() => root!.unmount());
    root = createRoot(container);
    show();
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
    await act(async () => container.querySelector<HTMLButtonElement>('[aria-label="Answer question: Which color?"]')!.click());
    expect(takeover()?.querySelector('[role="radio"][aria-checked="true"]')?.textContent).toContain("Yes");
  });

  it("shows a newly asked question after dismissing an older one", async () => {
    render(<TaskChatThread {...props} comments={[]} interactions={[old]} />);
    await dismiss();
    await act(async () => render(<TaskChatThread {...props} comments={[]} interactions={[old, newer]} />));
    expect(takeover()?.textContent).toContain("Which tone?");
    expect(takeover()?.textContent).not.toContain("Which color?");
    expect(container.querySelectorAll('[data-testid="task-chat-unanswered-question"]')).toHaveLength(2);
  });

  it("preserves a question dismissal saved by another tab", async () => {
    render(<TaskChatThread {...props} comments={[]} interactions={[old]} />);
    // The other tab saves after this thread has loaded its dismissal state.
    localStorage.setItem("paperclip:task-question-dismissals:user-board:issue-1", JSON.stringify([newer.id]));
    await dismiss();
    flushSync(() => root!.unmount());
    root = createRoot(container);
    render(<TaskChatThread {...props} comments={[]} interactions={[old, newer]} />);
    expect(takeover()).toBeNull();
    expect(pendingIndicator()).toBeNull();
    expect(container.querySelectorAll('[data-testid="task-chat-unanswered-question"]')).toHaveLength(2);
  });

  it("scopes dismissal to the person and task", async () => {
    const show = (userId: string, issueId: string) => render(<TaskChatThread {...props} currentUserId={userId} issueId={issueId} comments={[]} interactions={[old]} />);
    show("user-board", "issue-1");
    await dismiss();
    flushSync(() => root!.unmount());
    root = createRoot(container);
    show("another-user", "issue-1");
    expect(takeover()).not.toBeNull();
    flushSync(() => root!.unmount());
    root = createRoot(container);
    show("user-board", "issue-2");
    expect(takeover()).not.toBeNull();
  });
});

describe("TaskChatThread composer alignment", () => {
  it("matches the thread width at every breakpoint", () => {
    render(<TaskChatThread comments={[]} onAdd={async () => {}} />);

    const dock = container
      .querySelector('[data-testid="mock-editor"]')
      ?.closest('[data-testid="task-chat-composer-dock"]') as HTMLElement | null;

    expect(dock?.className).toContain("w-full");
    expect(dock?.className).toContain("max-w-(--tc-shell-max-w)");
    expect(dock?.className).not.toContain("md:w-(--pct-80)");
  });

  it("uses master's production composer and gutters when Streamlined UI is off", () => {
    streamlinedState.enabled = false;
    render(<TaskChatThread comments={[]} onAdd={async () => {}} />);

    const dock = container.querySelector(
      '[data-testid="task-chat-composer-dock"]',
    );
    const composer = container.querySelector(".paperclip-task-chat-composer");
    const send = container.querySelector(
      '[data-testid="task-chat-composer-send"]',
    );

    expect(dock?.classList).not.toContain("md:px-0");
    expect(dock?.classList).not.toContain("md:pb-4");
    expect(dock?.classList).toContain("bg-background/80");
    expect(dock?.classList).toContain("pt-1");
    expect(dock?.classList).not.toContain("-mt-(--radius-task-composer)");
    expect(composer?.classList).not.toContain("border");
    expect(composer?.classList).toContain("bg-card");
    expect(send?.classList).toContain("rounded-full");
    expect(send?.classList).not.toContain("rounded-md");
  });
});

describe("TaskChatThread no-live-execution-path recovery", () => {
  const noLivePathComment = {
    id: "comment-no-live-path",
    companyId: "company-1",
    issueId: "issue-1",
    authorType: "system" as const,
    authorAgentId: null,
    authorUserId: null,
    body: "Paperclip retried continuation, but it still has no live execution path.",
    presentation: {
      kind: "system_notice" as const,
      tone: "danger" as const,
      title: "No live execution path",
      detailsDefaultOpen: false,
    },
    metadata: null,
    createdAt: new Date("2026-08-26T12:00:00.000Z"),
    updatedAt: new Date("2026-08-26T12:00:00.000Z"),
  };

  it.each((["native", "legacy"] as const).flatMap(runtimeMode => [true, false].flatMap(streamlined => [true, false].map(recoveryIsLatest => ({ runtimeMode, streamlined, recoveryIsLatest })))))
    ("keeps the last adjacent error for $runtimeMode (streamlined=$streamlined, recoveryIsLatest=$recoveryIsLatest)", ({ runtimeMode, streamlined, recoveryIsLatest }) => {
      streamlinedState.enabled = streamlined;
      render(<TaskChatThread
        comments={[noLivePathComment]} onAdd={async () => {}} showComposer={false} issueStatus="blocked"
        onTryAgainNoLiveExecutionPath={async () => {}}
        linkedRuns={[{
          runId: "failed-run", status: "failed", runtimeMode, agentId: "agent-1", agentName: "Coder",
          adapterType: runtimeMode === "native" ? "paperclip_runner" : "claude_local",
          createdAt: "2026-08-26T11:58:00.000Z", startedAt: "2026-08-26T11:58:01.000Z",
          finishedAt: recoveryIsLatest ? "2026-08-26T11:59:00.000Z" : "2026-08-26T12:01:00.000Z",
          errorCode: "runner_exited",
        }]}
      />);
      expect(container.textContent?.includes("Run failed")).toBe(!recoveryIsLatest);
      expect(container.textContent?.includes("No live execution path")).toBe(recoveryIsLatest);
      expect(container.querySelector(".border-dashed")).toBeNull();
      expect(container.querySelectorAll('button[data-testid$="try-again"]')).toHaveLength(1);
    });

  it("offers Try again only while the task is blocked", async () => {
    const onTryAgain = vi.fn();
    const props = {
      comments: [noLivePathComment],
      onAdd: async () => {},
      onTryAgainNoLiveExecutionPath: onTryAgain,
      showComposer: false,
    };

    render(<TaskChatThread {...props} issueStatus="blocked" />);
    const tryAgain = container.querySelector<HTMLButtonElement>(
      '[data-testid="task-chat-no-live-path-try-again"]',
    );
    expect(tryAgain).not.toBeNull();

    flushSync(() => tryAgain!.click());
    await Promise.resolve();
    expect(onTryAgain).toHaveBeenCalledTimes(1);

    render(<TaskChatThread {...props} issueStatus="todo" />);
    expect(
      container.querySelector(
        '[data-testid="task-chat-no-live-path-try-again"]',
      ),
    ).toBeNull();
  });
});

describe("TaskChatThread blocker links", () => {
  it("shows the direct and server-selected terminal blocker at the top and bottom", () => {
    const terminalBlocker = {
      id: "terminal-2",
      identifier: "PAP-777",
      title: "Actual work",
      status: "in_progress" as const,
      priority: "high" as const,
      assigneeAgentId: "agent-2",
      assigneeUserId: null,
    };
    const directBlocker = {
      id: "direct-2",
      identifier: "PAP-600",
      title: "Waiting in review",
      status: "in_review" as const,
      priority: "medium" as const,
      assigneeAgentId: "agent-1",
      assigneeUserId: null,
      terminalBlockers: [terminalBlocker],
    };

    renderThread({
      comments: createLongThreadComments(),
      onAdd: async () => {},
      issueStatus: "blocked",
      blockedBy: [
        {
          id: "direct-1",
          identifier: "PAP-500",
          title: "Different dependency",
          status: "todo",
          priority: "low",
          assigneeAgentId: null,
          assigneeUserId: null,
        },
        directBlocker,
      ],
      blockerAttention: {
        state: "needs_attention",
        reason: "attention_required",
        unresolvedBlockerCount: 2,
        coveredBlockerCount: 0,
        stalledBlockerCount: 0,
        attentionBlockerCount: 1,
        sampleBlockerIdentifier: "PAP-777",
        sampleStalledBlockerIdentifier: null,
        terminalBlockerIssueId: terminalBlocker.id,
      },
    });

    const notices = container.querySelectorAll(
      '[data-testid="task-chat-blocker-links"]',
    );
    expect(notices).toHaveLength(2);
    expect(notices[0]?.getAttribute("data-placement")).toBe("top");
    expect(notices[1]?.getAttribute("data-placement")).toBe("bottom");
    expect(notices[0]?.textContent).toContain(
      "Blocked byPAP-600Waiting in review",
    );
    expect(notices[0]?.textContent).toContain("Root blockerPAP-777Actual work");
    expect(notices[1]?.textContent).toContain(
      "Still blocked byPAP-600Waiting in review",
    );
    expect(notices[1]?.textContent).toContain(
      "Root blocker remainsPAP-777Actual work",
    );
    for (const notice of notices) {
      expect(notice.querySelector('a[href="/issues/PAP-600"]')).not.toBeNull();
      expect(notice.querySelector('a[href="/issues/PAP-777"]')).not.toBeNull();
    }
    expect(container.textContent).not.toContain("Different dependency");
    expect(container.textContent).not.toContain(
      "This task resumes automatically",
    );
  });

  it("shows the ordered live-work queue at the top and bottom", () => {
    const terminalBlocker = {
      id: "terminal-running",
      identifier: "PAP-17426",
      title: "Restore live alias projection",
      status: "in_progress" as const,
      priority: "high" as const,
      assigneeAgentId: "agent-3",
      assigneeUserId: null,
    };

    renderThread({
      comments: createLongThreadComments(),
      onAdd: async () => {},
      issueStatus: "blocked",
      liveIssueIds: new Set(["direct-running", "terminal-running"]),
      blockerAttention: {
        state: "covered",
        reason: "active_dependency",
        unresolvedBlockerCount: 2,
        coveredBlockerCount: 2,
        stalledBlockerCount: 0,
        attentionBlockerCount: 0,
        sampleBlockerIdentifier: "PAP-17426",
        sampleStalledBlockerIdentifier: null,
        blockingTreeLive: true,
        directBlockerIssueId: "direct-running",
        terminalBlockerIssueId: terminalBlocker.id,
        terminalBlocker,
      },
      blockedBy: [
        {
          id: "direct-queued",
          identifier: "PAP-17427",
          title: "Verify the completed projection",
          status: "todo",
          priority: "medium",
          assigneeAgentId: "agent-4",
          assigneeUserId: null,
        },
        {
          id: "direct-running",
          identifier: "PAP-17425",
          title: "Verify the live projection",
          status: "in_progress",
          priority: "medium",
          assigneeAgentId: "agent-2",
          assigneeUserId: null,
          terminalBlockers: [terminalBlocker],
        },
        {
          id: "direct-done",
          identifier: "PAP-17424",
          title: "Run the guarded cutover",
          status: "done",
          priority: "medium",
          assigneeAgentId: "agent-1",
          assigneeUserId: null,
        },
      ],
    });

    const notices = container.querySelectorAll(
      '[data-testid="task-chat-live-work-links"]',
    );
    expect(notices).toHaveLength(2);
    expect(notices[0]?.getAttribute("data-placement")).toBe("top");
    expect(notices[1]?.getAttribute("data-placement")).toBe("bottom");
    expect(notices[0]?.textContent).toContain("Waiting on live work");
    expect(notices[1]?.textContent).toContain("Still waiting on live work");
    for (const notice of notices) {
      const orderedLinks = [
        ...notice.querySelectorAll(
          '[data-testid="task-chat-live-work-step"] a',
        ),
      ].map((link) => link.textContent);
      // Each step leads with the shared task status glyph (its <title> is
      // the status label), the same glyph the task list draws (BUG-07).
      expect(orderedLinks).toEqual([
        "DonePAP-17424Run the guarded cutover",
        "In ProgressPAP-17425Verify the live projection",
        "TodoPAP-17427Verify the completed projection",
      ]);
      expect(notice.textContent).toContain(
        "Now runningIn ProgressPAP-17426Restore live alias projection",
      );
      expect(
        notice.querySelector('a[href="/issues/PAP-17426"]'),
      ).not.toBeNull();
      expect(
        notice.querySelector('[data-testid="task-chat-live-work-step"] > a'),
      ).not.toBeNull();
      expect(
        notice.querySelector('[data-testid="task-chat-live-work-step"] > span'),
      ).toBeNull();
    }
    expect(
      container.querySelector('[data-testid="task-chat-blocker-links"]'),
    ).toBeNull();
  });

  it("keeps the compact blocker rows when covered work is no longer live", () => {
    renderThread({
      comments: createLongThreadComments(),
      onAdd: async () => {},
      issueStatus: "blocked",
      liveIssueIds: new Set(),
      blockerAttention: {
        state: "covered",
        reason: "active_dependency",
        unresolvedBlockerCount: 1,
        coveredBlockerCount: 1,
        stalledBlockerCount: 0,
        attentionBlockerCount: 0,
        sampleBlockerIdentifier: "PAP-500",
        sampleStalledBlockerIdentifier: null,
        blockingTreeLive: false,
      },
      blockedBy: [
        {
          id: "direct-1",
          identifier: "PAP-500",
          title: "Direct dependency",
          status: "todo",
          priority: "medium",
          assigneeAgentId: "agent-1",
          assigneeUserId: null,
        },
      ],
    });

    expect(
      container.querySelector('[data-testid="task-chat-live-work-links"]'),
    ).toBeNull();
    expect(
      container.querySelectorAll('[data-testid="task-chat-blocker-links"]'),
    ).toHaveLength(2);
  });

  it("shows only the direct row when the blocker has no deeper unresolved leaf", () => {
    renderThread({
      comments: createLongThreadComments(),
      onAdd: async () => {},
      issueStatus: "blocked",
      blockedBy: [
        {
          id: "direct-1",
          identifier: "PAP-500",
          title: "Direct dependency",
          status: "in_progress",
          priority: "medium",
          assigneeAgentId: "agent-1",
          assigneeUserId: null,
        },
      ],
    });

    expect(
      container.querySelectorAll('[data-testid="task-chat-blocker-links"]'),
    ).toHaveLength(2);
    expect(container.textContent).toContain(
      "Blocked byPAP-500Direct dependency",
    );
    expect(container.textContent).not.toContain("Ultimately blocked by");
    expect(container.textContent).not.toContain("Root blocker");
  });

  it("keeps a server-selected intermediate blocker on its direct chain", () => {
    const selectedIntermediate = {
      id: "intermediate-2",
      identifier: "PAP-650",
      title: "Stalled intermediate review",
    };
    const selectedDirect = {
      id: "direct-2",
      identifier: "PAP-600",
      title: "Selected dependency",
      status: "blocked" as const,
      priority: "medium" as const,
      assigneeAgentId: "agent-1",
      assigneeUserId: null,
      terminalBlockers: [
        {
          id: "leaf-2",
          identifier: "PAP-700",
          title: "Deeper structural leaf",
          status: "todo" as const,
          priority: "medium" as const,
          assigneeAgentId: "agent-2",
          assigneeUserId: null,
        },
      ],
    };

    renderThread({
      comments: createLongThreadComments(),
      onAdd: async () => {},
      issueStatus: "blocked",
      blockedBy: [
        {
          id: "direct-1",
          identifier: "PAP-500",
          title: "Unrelated dependency",
          status: "todo",
          priority: "low",
          assigneeAgentId: null,
          assigneeUserId: null,
        },
        selectedDirect,
      ],
      blockerAttention: {
        state: "stalled",
        reason: "stalled_review",
        unresolvedBlockerCount: 2,
        coveredBlockerCount: 0,
        stalledBlockerCount: 1,
        attentionBlockerCount: 1,
        sampleBlockerIdentifier: "PAP-650",
        sampleStalledBlockerIdentifier: "PAP-650",
        directBlockerIssueId: selectedDirect.id,
        terminalBlockerIssueId: selectedIntermediate.id,
        terminalBlocker: selectedIntermediate,
      },
    });

    const notices = container.querySelectorAll(
      '[data-testid="task-chat-blocker-links"]',
    );
    expect(notices[0]?.textContent).toContain(
      "Blocked byPAP-600Selected dependency",
    );
    expect(notices[0]?.textContent).toContain(
      "Root blockerPAP-650Stalled intermediate review",
    );
    expect(notices[1]?.textContent).toContain(
      "Still blocked byPAP-600Selected dependency",
    );
    expect(notices[1]?.textContent).toContain(
      "Root blocker remainsPAP-650Stalled intermediate review",
    );
    expect(container.textContent).not.toContain("Unrelated dependency");
    expect(container.textContent).not.toContain("Deeper structural leaf");
  });

  it("auto-follows the new bottom blocker row when a pinned thread becomes blocked", () => {
    const directBlocker = {
      id: "direct-1",
      identifier: "PAP-500",
      title: "Direct dependency",
      status: "in_progress" as const,
      priority: "medium" as const,
      assigneeAgentId: "agent-1",
      assigneeUserId: null,
    };
    const baseProps = {
      comments: createLongThreadComments(),
      onAdd: async () => {},
      blockedBy: [directBlocker],
    };

    render(<TaskChatThread {...baseProps} issueStatus="in_progress" />);
    const scroller = container.querySelector<HTMLElement>(
      '[data-testid="task-chat-scroller"]',
    )!;
    fakeScrollGeometry(scroller);

    render(<TaskChatThread {...baseProps} issueStatus="blocked" />);

    expect(scroller.scrollTop).toBe(scroller.scrollHeight);
  });

  it("keeps a short blocked thread to one top affordance", () => {
    renderThread({
      comments: createLongThreadComments().slice(0, 1),
      onAdd: async () => {},
      issueStatus: "blocked",
      blockedBy: [
        {
          id: "direct-1",
          identifier: "PAP-500",
          title: "Direct dependency",
          status: "todo",
          priority: "medium",
          assigneeAgentId: null,
          assigneeUserId: null,
        },
      ],
    });

    const notices = container.querySelectorAll(
      '[data-testid="task-chat-blocker-links"]',
    );
    expect(notices).toHaveLength(1);
    expect(notices[0]?.getAttribute("data-placement")).toBe("top");
  });

  it("does not show blocker rows outside the blocked state", () => {
    renderThread({
      comments: createLongThreadComments(),
      onAdd: async () => {},
      issueStatus: "in_progress",
      blockedBy: [
        {
          id: "direct-1",
          identifier: "PAP-500",
          title: "Direct dependency",
          status: "in_progress",
          priority: "medium",
          assigneeAgentId: "agent-1",
          assigneeUserId: null,
        },
      ],
    });

    expect(
      container.querySelector('[data-testid="task-chat-blocker-links"]'),
    ).toBeNull();
  });
});

describe("TaskChatThread queued message actions", () => {
  it("interrupts the exact run that a persisted queued message is waiting behind", () => {
    const onInterruptQueued = vi.fn(async () => {});
    const queuedComment = {
      id: "comment-queued",
      companyId: "company-1",
      issueId: "issue-1",
      authorType: "user" as const,
      authorAgentId: null,
      authorUserId: "user-1",
      body: "Use the latest requirements instead.",
      presentation: null,
      metadata: null,
      queueState: "queued" as const,
      queueTargetRunId: "run-active",
      createdAt: new Date("2026-08-14T12:00:00.000Z"),
      updatedAt: new Date("2026-08-14T12:00:00.000Z"),
    };

    renderThread({
      comments: [queuedComment],
      onAdd: async () => {},
      onInterruptQueued: onInterruptQueued,
    });

    const interrupt = [...container.querySelectorAll("button")].find(
      (button) => button.textContent === "Interrupt",
    );
    expect(container.textContent).toContain("Queued");
    expect(interrupt).not.toBeUndefined();

    flushSync(() => interrupt!.click());
    expect(onInterruptQueued).toHaveBeenCalledOnce();
    expect(onInterruptQueued).toHaveBeenCalledWith("run-active");
  });

  it("disables the action while the queued run is being interrupted", () => {
    renderThread({
      comments: [
        {
          id: "comment-queued",
          companyId: "company-1",
          issueId: "issue-1",
          authorType: "user",
          authorAgentId: null,
          authorUserId: "user-1",
          body: "Use the latest requirements instead.",
          presentation: null,
          metadata: null,
          clientStatus: "queued",
          queueTargetRunId: "run-active",
          createdAt: new Date("2026-08-14T12:00:00.000Z"),
          updatedAt: new Date("2026-08-14T12:00:00.000Z"),
        },
      ],
      onAdd: async () => {},
      onInterruptQueued: async () => {},
      interruptingQueuedRunId: "run-active",
    });

    const interrupting = [...container.querySelectorAll("button")].find(
      (button) => button.textContent === "Interrupting…",
    );
    expect(interrupting).not.toBeUndefined();
    expect(interrupting?.disabled).toBe(true);
  });
});

describe("TaskChatThread Paperclip Runner queue", () => {
  const queuedComment = {
    id: "queued-prp-1",
    companyId: "company-1",
    issueId: "issue-1",
    authorType: "user" as const,
    authorAgentId: null,
    authorUserId: "user-1",
    body: "Render this queued message exactly once.",
    presentation: null,
    metadata: null,
    createdAt: new Date("2026-08-22T15:00:00.000Z"),
    updatedAt: new Date("2026-08-22T15:00:00.000Z"),
  };
  const queue: IssueQueuedCommentQueue = {
    issueId: "issue-1",
    queueId: "wake-1",
    state: "deferred",
    targetRunId: "run-1",
    revision: "revision-1",
    protocol: "paperclip_runner_v1",
    steeringDisposition: "available",
    entries: [
      { comment: queuedComment, position: 0, canEdit: true, canDiscard: true },
    ],
  };

  function occurrenceCount(text: string) {
    return container.textContent?.split(text).length! - 1;
  }

  it("hides queued actions while paused and restores the queue after resume", () => {
    const onSteerQueuedComment = vi.fn(async () => {});
    const props = {
      comments: [queuedComment],
      onAdd: async () => {},
      queuedCommentQueue: queue,
      onEditQueuedComment: async () => {},
      onReorderQueuedComments: async () => {},
      onSteerQueuedComment,
      onDiscardQueuedComment: async () => {},
    };
    render(<TaskChatThread {...props} />);
    expect(container.querySelector('[data-testid="task-chat-queued-messages"]')).not.toBeNull();

    render(<TaskChatThread {...props} composerPause={{ scope: "leaf", onResume: () => {} }} />);
    expect(container.querySelector('[data-testid="paused-composer-takeover"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="task-chat-queued-messages"]')).toBeNull();
    expect(onSteerQueuedComment).not.toHaveBeenCalled();

    render(<TaskChatThread {...props} />);
    expect(container.querySelector('[data-testid="task-chat-queued-messages"]')).not.toBeNull();
    expect(occurrenceCount(queuedComment.body)).toBe(1);
  });

  it("hides legacy transcript interrupt actions while paused", () => {
    renderThread({
      comments: [{ ...queuedComment, queueState: "queued", queueTargetRunId: "run-1" }],
      onAdd: async () => {},
      onInterruptQueued: async () => {},
      composerPause: { scope: "leaf", onResume: () => {} },
    });
    expect(container.querySelector('[data-testid="paused-composer-takeover"]')).not.toBeNull();
    expect([...container.querySelectorAll("button")].some((button) => button.textContent === "Interrupt")).toBe(false);
  });

  it("suppresses the transcript echo until the queued entry is consumed", async () => {
    const props = {
      comments: [queuedComment],
      onAdd: async () => {},
      queuedCommentQueue: queue,
      onEditQueuedComment: async () => {},
      onReorderQueuedComments: async () => {},
      onSteerQueuedComment: async () => {},
      onDiscardQueuedComment: async () => {},
    };
    render(<TaskChatThread {...props} />);

    const stack = container.querySelector(
      '[data-testid="task-chat-composer-stack"]',
    );
    const queuePane = container.querySelector(
      '[data-testid="task-chat-queued-messages"]',
    );
    expect(queuePane?.parentElement).toBe(stack);
    expect(stack?.classList).not.toContain("gap-2");
    expect(
      container.querySelector(
        '[data-testid="task-chat-queued-message-queued-prp-1"]',
      ),
    ).not.toBeNull();
    expect(occurrenceCount(queuedComment.body)).toBe(1);

    await act(async () => {
      render(
        <TaskChatThread
          {...props}
          queuedCommentQueue={{ ...queue, revision: "revision-2", entries: [] }}
        />,
      );
      await Promise.resolve();
    });

    expect(
      container.querySelector(
        '[data-testid="task-chat-queued-message-queued-prp-1"]',
      ),
    ).toBeNull();
    expect(occurrenceCount(queuedComment.body)).toBe(1);
  });

  it.each(["steer", "interrupt"] as const)("preserves inline %s errors after the optimistic last row clears", async action => {
    let rejectDelivery!: (error: Error) => void;
    const delivery = new Promise<void>((_, reject) => { rejectDelivery = reject; });
    const actionQueue = { ...queue, protocol: action === "interrupt" ? "legacy" as const : queue.protocol };
    // Exercises the explicit Steer button, so automatic steering is off here.
    const props = { comments: [queuedComment], onAdd: async () => {}, queuedCommentQueue: actionQueue,
      onSteerQueuedComment: () => delivery, onInterruptQueued: () => delivery, queuedMessageAutoSteerDelayMs: null };
    render(<TaskChatThread {...props} />);
    await act(async () => {
      container.querySelector<HTMLButtonElement>(`[data-testid="task-chat-queued-${action}-queued-prp-1"]`)!.click();
    });
    render(<TaskChatThread {...props} queuedCommentQueue={null} />);
    expect(container.querySelector('[data-testid="task-chat-queued-messages"]')).toBeNull();
    await act(async () => {
      rejectDelivery(new Error("Connection lost"));
      await delivery.catch(() => undefined);
    });
    await act(async () => { render(<TaskChatThread {...props} />); });
    expect(container.textContent).toContain(action === "steer"
      ? "Couldn’t steer. Message is still queued." : "Couldn’t interrupt. Message is still queued.");
    expect(occurrenceCount(queuedComment.body)).toBe(1);
  });

  it.each([
    { targetRunId: "run-1", protocol: "legacy", steeringDisposition: "unsupported" },
    { targetRunId: null, protocol: "legacy", steeringDisposition: "unsupported" },
    { targetRunId: "run-1", protocol: "paperclip_runner_v1", steeringDisposition: "temporarily_unavailable" },
    { targetRunId: "run-1", protocol: "paperclip_runner_v1", steeringDisposition: "unsupported" },
  ] as const)("offers Interrupt for a live $protocol queue with $steeringDisposition steering and Send for a stopped queue ($targetRunId)", ({ targetRunId, protocol, steeringDisposition }) => {
    const onInterruptQueued = vi.fn(async () => {});
    renderThread({
      comments: [
        {
          ...queuedComment,
          clientStatus: "queued",
          queueTargetRunId: "run-1",
        },
      ],
      onAdd: async () => {},
      onInterruptQueued: onInterruptQueued,
      queuedCommentQueue: {
        ...queue,
        targetRunId,
        protocol,
        steeringDisposition,
      },
      onEditQueuedComment: async () => {},
      onReorderQueuedComments: async () => {},
      onSteerQueuedComment: async () => {},
      onDiscardQueuedComment: async () => {},
    });

    expect(
      container.querySelector(
        '[data-testid="task-chat-queued-message-queued-prp-1"]',
      ),
    ).not.toBeNull();
    expect(occurrenceCount(queuedComment.body)).toBe(1);
    expect(container.textContent).not.toContain("QueuedInterrupt");

    const interrupt = container.querySelector<HTMLButtonElement>(
      '[data-testid="task-chat-queued-interrupt-queued-prp-1"]',
    );
    expect(interrupt).not.toBeNull();
    expect(interrupt!.textContent).toBe(targetRunId ? "Interrupt" : "Send");
    expect(onInterruptQueued).not.toHaveBeenCalled();
    flushSync(() => interrupt!.click());
    expect(onInterruptQueued).toHaveBeenCalledWith(targetRunId);
  });

  it("cancels an optimistic queued row locally before server acknowledgement", async () => {
    const onCancelQueued = vi.fn();
    renderThread({
      comments: [],
      onAdd: async () => {},
      onCancelQueued: onCancelQueued,
      queuedCommentQueue: {
        ...queue,
        queueId: null,
        entries: [
          {
            ...queue.entries[0],
            comment: {
              ...queuedComment,
              id: "optimistic-local-1",
              body: "Delete before acknowledgement",
            },
            canEdit: false,
          },
        ],
      },
      onEditQueuedComment: async () => {},
      onReorderQueuedComments: async () => {},
      onSteerQueuedComment: async () => {},
      onDiscardQueuedComment: async () => {},
    });

    await act(async () => {
      container
        .querySelector<HTMLButtonElement>(
          '[data-testid="task-chat-queued-discard-optimistic-local-1"]',
        )
        ?.click();
    });

    expect(onCancelQueued).toHaveBeenCalledWith("optimistic-local-1");
    expect(
      container.querySelector(
        '[data-testid="task-chat-queued-message-optimistic-local-1"]',
      ),
    ).toBeNull();
  });
});

describe("TaskChatThread mobile composer dock", () => {
  it("scrolls messages independently of the composer on mobile", () => {
    sidebarState.isMobile = true;

    renderThread({
      comments: createLongThreadComments(),
      onAdd: async () => {},
      draftKey: "task-chat-draft:issue-mobile",
    });

    const dock = container.querySelector('[data-testid="task-chat-composer-dock"]');
    const scroller = container.querySelector('[data-testid="task-chat-scroller"]');
    expect(dock).not.toBeNull();
    expect(scroller).not.toBeNull();
    expect(scroller?.textContent).toContain("Thread message 1");
    expect(scroller?.contains(dock)).toBe(false);
  });
});

describe("TaskChatThread live transcript", () => {
  it("collapses the turn plan to its header while a saved interaction opens in the composer", () => {
    nativeTranscriptState.transcriptByRun.set("run-plan-approval", [{
      kind: "provider_activity",
      ts: "2026-08-24T12:00:01.000Z",
      family: "plan",
      eventType: "plan.updated",
      status: "running",
      title: "Plan",
      payload: {
        planId: "turn-1",
        steps: [
          { stepId: "one", body: "Inspect", status: "completed" },
          { stepId: "two", body: "Build", status: "in_progress" },
        ],
      },
    }]);
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: {
        runModel: null, id: "run-plan-approval", status: "running" as const, invocationSource: "issue" as const, triggerDetail: null,
        startedAt: "2026-08-24T12:00:00.000Z", finishedAt: null, createdAt: "2026-08-24T12:00:00.000Z",
        agentId: "agent-1", agentName: "Codex", adapterType: "paperclip_runner", runtimeMode: "native" as const,
      },
      interactions: [{ ...genericPendingRequestConfirmationInteraction, sourceRunId: "run-plan-approval" }],
    });
    const island = container.querySelector('[data-testid="task-chat-turn-status-island"]')!;
    expect(island.querySelector('[data-testid="task-chat-turn-plan-headline"]')?.textContent).toBe("Build");
    expect(island.querySelector('[aria-label="Within-turn checklist"]')).toBeNull();
    expect(island.querySelector('[data-testid="task-chat-turn-plan-header"]')?.tagName).toBe("DIV");
  });

  it("places the turn status island below composer accessories and hides it when the turn is terminal", () => {
    nativeTranscriptState.transcriptByRun.set("run-status", [
      {
        kind: "provider_activity",
        ts: "2026-08-24T12:00:01.000Z",
        family: "plan",
        eventType: "plan.updated",
        status: "running",
        title: "Plan",
        payload: {
          planId: "turn-1",
          steps: [
            { stepId: "one", body: "Inspect", status: "completed" },
            { stepId: "two", body: "Build", status: "in_progress" },
          ],
        },
      },
      {
        kind: "workspace_change",
        ts: "2026-08-24T12:00:02.000Z",
        changeSetId: "turn-1:workspace",
        revision: 1,
        source: "harness_reported",
        complete: false,
        files: [
          {
            path: "ui/src/App.tsx",
            operation: "modify",
            previousPath: null,
            additions: 4,
            deletions: 1,
            binary: false,
            diff: null,
          },
        ],
        totals: { files: 1, additions: 4, deletions: 1 },
        patchArtifactRef: null,
      },
    ]);
    const activeRun = {
      id: "run-status",
      runModel: null,
      status: "running" as const,
      invocationSource: "issue" as const,
      triggerDetail: null,
      startedAt: "2026-08-24T12:00:00.000Z",
      finishedAt: null,
      createdAt: "2026-08-24T12:00:00.000Z",
      agentId: "agent-1",
      agentName: "Codex",
      adapterType: "paperclip_runner",
      runtimeMode: "native" as const,
    };

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: activeRun,
      composerAccessory: <div data-testid="composer-accessory">Monitor</div>,
    });

    const dock = container.querySelector(
      '[data-testid="task-chat-composer-dock"]',
    )!;
    const accessory = container.querySelector(
      '[data-testid="composer-accessory"]',
    )!;
    const island = container.querySelector(
      '[data-testid="task-chat-turn-status-island"]',
    )!;
    const stack = container.querySelector(
      '[data-testid="task-chat-composer-stack"]',
    )!;
    expect(
      island.querySelector('[data-testid="task-chat-turn-plan-headline"]')?.textContent,
    ).toBe("Build");
    expect(
      island.querySelector('[data-testid="task-chat-turn-plan-progress"]')?.textContent,
    ).toContain("1/2");
    expect(island.querySelector('[aria-current="step"]')?.textContent).toContain("Build");
    expect(island.textContent).toContain("1 file changed");
    expect(accessory.compareDocumentPosition(island)).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING,
    );
    expect(island.compareDocumentPosition(stack)).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING,
    );
    expect(dock.contains(island)).toBe(true);

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: {
        ...activeRun,
        status: "succeeded",
        finishedAt: "2026-08-24T12:01:00.000Z",
      },
    });
    expect(
      container.querySelector('[data-testid="task-chat-turn-status-island"]'),
    ).toBeNull();
  });

  it("keeps an unlinked persisted runner reply hidden while the live turn still owns that response", () => {
    nativeTranscriptState.transcriptByRun.set("run-runner", [
      {
        kind: "assistant",
        ts: "2026-08-21T15:44:20.000Z",
        text: "Completed the requested streaming test.",
        channel: "final",
        delta: true,
      },
    ]);
    const comment = {
      id: "comment-runner",
      companyId: "company-1",
      issueId: "issue-1",
      authorType: "agent" as const,
      authorAgentId: "agent-1",
      authorUserId: null,
      body: "Completed the requested streaming test.",
      presentation: null,
      metadata: null,
      runId: null,
      createdAt: new Date("2026-08-21T15:44:22.000Z"),
      updatedAt: new Date("2026-08-21T15:44:22.000Z"),
    };

    renderThread({
      comments: [comment],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: {
        id: "run-runner",
        runModel: null,
        status: "running",
        invocationSource: "issue",
        triggerDetail: null,
        startedAt: "2026-08-21T15:44:00.000Z",
        finishedAt: null,
        createdAt: "2026-08-21T15:44:00.000Z",
        agentId: "agent-1",
        agentName: "Runner",
        adapterType: "paperclip_runner",
        runtimeMode: "native",
      },
    });

    expect(
      container.textContent?.match(/Completed the requested streaming test\./g),
    ).toHaveLength(1);
    expect(
      container.querySelectorAll('[data-testid="task-chat-agent-bubble"]'),
    ).toHaveLength(1);
    expect(
      container.querySelector('[data-testid="task-chat-live-transcript"]'),
    ).not.toBeNull();
  });

  it("surfaces the live runtime status while no transcript has streamed yet", () => {
    // Sandbox runs spend their first minutes in preparation phases (config
    // seed, workspace sync) with zero transcript entries. The tail must show
    // the run's runtime-progress status instead of an opaque wait message.
    const baseRun = {
      id: "run-prep",
      runModel: null,
      status: "running" as const,
      invocationSource: "issue" as const,
      triggerDetail: null,
      startedAt: "2026-08-07T00:00:00.000Z",
      finishedAt: null,
      createdAt: "2026-08-07T00:00:00.000Z",
      agentId: "agent-1",
      agentName: "Coder",
      adapterType: "claude_local",
    };

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: {
        ...baseRun,
        currentStatusMessage: "Syncing workspace to environment",
      },
    });

    const tail = container.querySelector(
      '[data-testid="task-chat-live-transcript"]',
    );
    expect(tail).not.toBeNull();
    expect(tail!.textContent).toContain("Syncing workspace to environment");
    expect(tail!.textContent).not.toContain("Waiting for transcript...");

    // Without a runtime status, the working indicator remains the only visible activity.
    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: { ...baseRun, id: "run-prep-2" },
    });
    const tail2 = container.querySelector(
      '[data-testid="task-chat-live-transcript"]',
    );
    expect(tail2!.textContent).toContain("Working");
    expect(tail2!.textContent).not.toContain("Waiting for transcript...");
  });

  it("does not send a workspace bootstrap failure to connection settings", () => {
    const run = { runModel: null, id: "workspace-prep", status: "running" as const, invocationSource: "issue", triggerDetail: null,
      startedAt: "2026-09-15T10:00:00Z", finishedAt: null, createdAt: "2026-09-15T10:00:00Z",
      agentId: "agent-1", agentName: "Worker", adapterType: "process" };
    render(<TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="in_progress" activeRun={run} />);
    render(<TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="in_progress" linkedRuns={[
      { ...run, runId: run.id, status: "failed", errorCode: "workspace_git_scan_timeout", finishedAt: "2026-09-15T10:00:10Z" },
    ]} />);
    expect(container.textContent).toContain("Workspace setup failed before the agent started.");
    expect(container.textContent).not.toContain("Review the task’s connection");
  });

  it("renders in-flight output through TaskChatLiveTail, dropping the debug plumbing (PAP-463 C1)", () => {
    // Interleave the exact noise the old RunTranscriptView tail surfaced (init
    // row, stdout/stderr/system dumps) with real content. Only the streamed
    // reply markdown and the tool row may reach the thread.
    transcriptState.transcriptByRun.set("run-1", [
      {
        kind: "init",
        ts: "2026-08-07T00:00:00.000Z",
        model: "claude",
        sessionId: "sess-INITMARKER",
      },
      {
        kind: "system",
        ts: "2026-08-07T00:00:00.000Z",
        text: "SYSTEMNOISE environment hint",
      },
      {
        kind: "stdout",
        ts: "2026-08-07T00:00:00.000Z",
        text: "STDOUTNOISE raw json dump",
      },
      {
        kind: "stderr",
        ts: "2026-08-07T00:00:00.000Z",
        text: "STDERRNOISE adapter timeout note",
      },
      {
        kind: "assistant",
        ts: "2026-08-07T00:00:00.000Z",
        text: "Streaming through the shared renderer",
      },
      {
        kind: "tool_call",
        ts: "2026-08-07T00:00:00.000Z",
        name: "Read",
        toolUseId: "t1",
        input: { file_path: "src/app.ts" },
      },
    ]);

    renderThread({
      comments: [],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: {
        id: "run-1",
        runModel: null,
        status: "running",
        invocationSource: "issue",
        triggerDetail: null,
        startedAt: "2026-08-07T00:00:00.000Z",
        finishedAt: null,
        createdAt: "2026-08-07T00:00:00.000Z",
        agentId: "agent-1",
        agentName: "Coder",
        adapterType: "codex_local",
      },
    });

    const tail = container.querySelector(
      '[data-testid="task-chat-live-transcript"]',
    );
    expect(tail).not.toBeNull();
    // Clean content survives: streamed reply markdown + compact phase summary.
    expect(tail!.textContent).toContain(
      "Streaming through the shared renderer",
    );
    const phaseSummary = tail!.querySelector<HTMLButtonElement>(
      '[data-testid="task-chat-activity-phase-toggle"]',
    );
    expect(phaseSummary?.getAttribute("aria-expanded")).toBe("false");
    expect(tail!.textContent).toContain("src/app.ts");
    // None of the debug plumbing reaches the thread.
    for (const noise of [
      "INITMARKER",
      "SYSTEMNOISE",
      "STDOUTNOISE",
      "STDERRNOISE",
    ]) {
      expect(container.textContent).not.toContain(noise);
    }
  });

  // Keep reason: a terminal provider turn does not close its durable human question.
  it.each(["succeeded", "failed", "cancelled"] as const)("keeps the saved question pending after its run is %s without a contradictory cancellation", status => {
    const runId = "ended-question-run";
    transcriptState.transcriptByRun.set(runId, [{
      kind: "runtime_request", ts: "2026-08-23T20:00:00.000Z", requestId: "question-1",
      requestKind: "runtime", turnId: "turn-1", requestType: "input", status: "pending",
      prompt: "Waiting for your answer", choices: [], fields: [{ name: "answer", label: "Your answer", placeholder: null }],
      questionSet: null,
    }]);
    const saved = {
      ...questionInteraction("saved-question", "Which reconnect policy?", "2026-08-23T20:00:00.000Z"),
      sourceRunId: runId, continuationPolicy: "none", title: "Waiting for your answer",
      payload: { version: 1, runtimeRequestId: "question-1", questions: [{ id: "policy", prompt: "Which reconnect policy?", required: true, selectionMode: "single", options: [{ id: "manual", label: "Manual recovery" }] }] },
    } as IssueThreadInteraction;
    render(<TaskChatThread issueId="issue-1" interactions={[saved]} comments={[]} onAdd={async () => {}}
      onSubmitInteractionAnswers={vi.fn()} issueStatus="in_progress" linkedRuns={[{
        runId, status, agentId: "agent-1", agentName: "Runner", adapterType: "codex_local",
        startedAt: "2026-08-23T20:00:00.000Z", finishedAt: "2026-08-23T20:00:02.000Z",
        createdAt: "2026-08-23T20:00:00.000Z",
      }]} />);
    expect(container.querySelector('[data-testid="task-chat-runtime-request"]')).toBeNull();
    expect(container.textContent).toContain("Which reconnect policy?");
    expect(container.textContent).toContain("Manual recovery");
    expect(container.textContent).toContain("Waiting for your answer");
    expect(saved.status).toBe("pending");
  });

  it.each([false, true])("resolves canonical input with stale adapter metadata (saved card: %s)", async (hasSavedCard) => {
    transcriptState.transcriptByRun.set("run-input", [
      {
        kind: "runtime_request",
        ts: "2026-08-23T20:00:00.000Z",
        requestId: "question-1",
        requestKind: "runtime",
        turnId: "turn-1",
        requestType: "input",
        status: "pending",
        prompt: "Codex needs your input.",
        choices: [],
        fields: [],
        questionSet: {
          schema: "paperclip.question_set.v1",
          questions: [
            {
              id: "goal",
              prompt: "What should the server do?",
              required: true,
              answerMode: "single_select",
              options: [{ id: "api", label: "Starter API" }, { id: "worker", label: "Background worker" }],
            },
          ],
        },
      },
    ]);
    const resolveRuntimeRequest = vi
      .spyOn(heartbeatsApi, "resolveRuntimeRequest")
      .mockResolvedValue({} as never);

    const onSubmitInteractionAnswers = vi.fn().mockResolvedValue(undefined);
    const saved = {
      ...questionInteraction("saved-question", "What should the server do?", "2026-08-23T20:00:00.000Z"),
      sourceRunId: "run-input", continuationPolicy: "none",
      payload: { version: 1, runtimeRequestId: "question-1",
        questionSet: transcriptState.transcriptByRun.get("run-input")[0].questionSet,
        questions: [{ id: "goal", prompt: "What should the server do?", required: true, selectionMode: "single",
          options: [{ id: "api", label: "Starter API" }, { id: "worker", label: "Background worker" }] }] },
    } as IssueThreadInteraction;
    render(
      <TaskChatThread
        interactions={hasSavedCard ? [saved] : []}
        onSubmitInteractionAnswers={onSubmitInteractionAnswers}
        comments={[]}
        onAdd={async () => {}}
        issueStatus="in_progress"
        activeRun={{
          id: "run-input",
          runModel: null,
          status: "running",
          invocationSource: "issue",
          triggerDetail: null,
          startedAt: "2026-08-23T20:00:00.000Z",
          finishedAt: null,
          createdAt: "2026-08-23T20:00:00.000Z",
          agentId: "agent-1",
          agentName: "Runner",
          // Reproduces the lag that caused DOT-202: the transcript already has
          // a Paperclip request while the linked-run adapter classification is
          // still stale.
          adapterType: "codex_local",
        }}
      />,
    );

    const option = Array.from(container.querySelectorAll("button")).find(
      (button) => button.textContent?.includes("Starter API"),
    );
    await act(async () => option?.click());
    const submit = Array.from(container.querySelectorAll("button")).find(
      (button) => button.textContent?.trim() === "Submit answers",
    );
    await act(async () => submit?.click());

    if (hasSavedCard) {
      expect(resolveRuntimeRequest).not.toHaveBeenCalled();
      expect(onSubmitInteractionAnswers).toHaveBeenCalledWith(saved, [{ questionId: "goal", optionIds: ["api"] }]);
    } else expect(resolveRuntimeRequest).toHaveBeenCalledWith({
      runId: "run-input",
      requestId: "question-1",
      turnId: "turn-1",
      requestKind: "runtime",
      resolution: {
        action: "submit",
        response: {
          schema: "paperclip.question_response.v1",
          answers: { goal: { selectedOptionIds: ["api"] } },
        },
      },
    });
    expect(container.textContent).not.toContain("no longer attached");
  });

  it.each(["done", "yielded"])(
    "renders one native turn while its completion comment refresh is delayed: %s",
    (disposition) => {
      const runId = "native-delayed-comment";
      const summary = "DELAYED-CANONICAL-REPLY";
      nativeTranscriptState.transcriptByRun.set(runId, [
        assistantEntry("2026-08-07T00:00:01Z", "UNIQUE-PROGRESS-LINE", "progress"),
        assistantEntry("2026-08-07T00:00:02Z", summary, "final"),
        {
          kind: "run_result",
          ts: "2026-08-07T00:00:03Z",
          disposition,
          summary,
          objectiveSatisfied: true,
          verification: [],
          remainingWork: [],
          blocker: null,
          artifacts: [],
          ...(disposition === "yielded"
            ? {
                acceptedResponseWake: {
                  runId,
                  sourceEventId: "accepted-result",
                },
              }
            : {}),
        },
        {
          kind: "run_terminal",
          ts: "2026-08-07T00:00:04Z",
          turnState: "completed",
          runState: "succeeded",
          disposition,
        },
      ]);
      const activeRun = {
        id: runId,
        runtimeMode: "native" as const,
        status: "running",
        runModel: null,
        invocationSource: "issue" as const,
        triggerDetail: null,
        startedAt: "2026-08-07T00:00:00Z",
        createdAt: "2026-08-07T00:00:00Z",
        finishedAt: null,
        agentId: "agent-1",
        agentName: "Runner",
        adapterType: "paperclip_runner",
      };
      const linkedRun = {
        ...activeRun,
        runId,
        status: "succeeded",
        finishedAt: "2026-08-07T00:00:05Z",
        resultJson: {
          nativeResult: {
            schema: "paperclip.run_result.v1",
            reportedWorkDisposition: disposition,
            summary,
          },
          presentationDecision: {
            schema: "paperclip.run_presentation_decision.v1",
            chosenSource: "existing_issue_comment",
            commentId: "delayed-comment",
          },
        },
      };
      renderThread({
        comments: [],
        onAdd: async () => {},
        issueStatus: "in_progress",
        activeRun: activeRun,
      });
      // The terminal run/event query wins the race, but the canonical comment
      // request is still pending. The settled answer already owns the turn.
      renderThread({
        comments: [],
        onAdd: async () => {},
        issueStatus: "in_progress",
        linkedRuns: [linkedRun],
      });
      expect(container.textContent?.split("UNIQUE-PROGRESS-LINE")).toHaveLength(
        2,
      );
      expect(container.textContent?.split(summary)).toHaveLength(2);
      expect(
        container.querySelector('[data-testid="task-chat-live-transcript"]'),
      ).toBeNull();
      renderThread({
        comments: [
          {
            id: "delayed-comment",
            companyId: "company-1",
            issueId: "issue-1",
            authorType: "agent",
            authorAgentId: "agent-1",
            authorUserId: null,
            createdByRunId: runId,
            runId,
            body: summary,
            presentation: null,
            metadata: null,
            createdAt: new Date("2026-08-07T00:00:05Z"),
            updatedAt: new Date("2026-08-07T00:00:05Z"),
          },
        ],
        onAdd: async () => {},
        issueStatus: "in_progress",
        linkedRuns: [linkedRun],
      });
      expect(container.textContent?.split("UNIQUE-PROGRESS-LINE")).toHaveLength(
        2,
      );
      expect(container.textContent?.split(summary)).toHaveLength(2);
      expect(
        container.querySelector('[data-testid="task-chat-final-response"]'),
      ).toBeNull();
    },
  );

  it("keeps a configuration-ended native hold in the same conversation without Stop or New session rows", () => {
    const runId = "native-configuration-ended";
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, [
      assistantEntry("2026-11-06T15:14:05Z", "Retained progress.", "progress"),
      assistantEntry("2026-11-06T15:14:20Z", "Retained answer before the configuration save.", "final"),
      { kind: "run_terminal", ts: "2026-11-06T15:14:26Z", turnState: "cancelled", runState: "cancelled", disposition: "blocked" },
    ]);
    renderThread({ comments: [], onAdd: async () => {}, issueStatus: "in_progress", conversationMode: true,
      linkedRuns: [{ runId, runtimeMode: "native", status: "succeeded",
        startedAt: "2026-11-06T15:14:05Z", createdAt: "2026-11-06T15:14:05Z", finishedAt: "2026-11-06T15:14:26Z",
        agentId: "agent-1", agentName: "Researcher", adapterType: "paperclip_runner",
        resultJson: { heldNativeConfigurationEnd: true, nativeTerminal: { runTerminalState: "succeeded" } } }],
    });
    expect(container.textContent).toContain("Retained answer before the configuration save.");
    expect(container.textContent).not.toContain("Stopped");
    expect(container.textContent).not.toContain("New session");
  });

  it("renders one Stopped row when an interrupted native turn settles without a reply", () => {
    const runId = "native-interrupted";
    nativeTranscriptState.transcriptByRun.set(runId, [
      assistantEntry("2026-11-06T15:14:05Z", "INTERRUPTED-PROGRESS-LINE", "progress"),
      { kind: "run_terminal", ts: "2026-11-06T15:14:26Z", turnState: "cancelled", runState: "cancelled", disposition: "blocked" },
    ]);
    const activeRun = {
      runModel: null, id: runId, runtimeMode: "native" as const, status: "running", invocationSource: "issue" as const,
      triggerDetail: null, startedAt: "2026-11-06T15:14:05Z", createdAt: "2026-11-06T15:14:05Z", finishedAt: null,
      agentId: "agent-1", agentName: "Researcher", adapterType: "paperclip_runner",
    };
    renderThread({ comments: [], onAdd: async () => {}, issueStatus: "in_progress", activeRun });
    // Interrupt cancels the turn. A stopped turn posts no reply comment, so the
    // settled turn alone owns it; the live tail must not render a second row.
    renderThread({
      comments: [], onAdd: async () => {}, issueStatus: "in_progress",
      linkedRuns: [{ ...activeRun, runId, status: "cancelled", finishedAt: "2026-11-06T15:14:26Z",
        errorCode: "operator_interrupted", resultJson: { operatorInterrupted: true, cancelledByActorType: "user" } }],
    });
    expect(container.querySelector('[data-testid="task-chat-live-transcript"]')).toBeNull();
    expect(container.textContent?.split("INTERRUPTED-PROGRESS-LINE")).toHaveLength(2);
    expect(container.textContent?.match(/Stopped (for|after) /g)).toHaveLength(1);
  });

  it("keeps the transcript mounted through run settle until the settled turn renders (PAP-462 B4)", () => {
    transcriptState.transcriptByRun.set("run-1", [
      {
        kind: "assistant",
        ts: "2026-08-07T00:00:00.000Z",
        text: "Last words before the run stops",
      },
    ]);

    const liveProps = {
      comments: [] as never[],
      onAdd: async () => {},
      issueStatus: "in_progress",
      activeRun: {
        id: "run-1",
        runModel: null,
        status: "running",
        invocationSource: "issue" as const,
        triggerDetail: null,
        startedAt: "2026-08-07T00:00:00.000Z",
        finishedAt: null,
        createdAt: "2026-08-07T00:00:00.000Z",
        agentId: "agent-1",
        agentName: "Coder",
        adapterType: "codex_local",
      },
    };

    render(<TaskChatThread {...liveProps} />);
    expect(
      container.querySelector('[data-testid="task-chat-live-transcript"]'),
    ).not.toBeNull();

    // The run settles: the issue goes terminal and the run reports succeeded, so
    // `liveRun` flips to null — but no reply comment has landed yet. The
    // transcript must NOT vanish; it stays mounted (now as a settled tail) until
    // its settled turn/comment renders.
    render(
      <TaskChatThread
        {...liveProps}
        issueStatus="done"
        activeRun={{
          ...liveProps.activeRun,
          status: "succeeded",
          finishedAt: "2026-08-07T00:01:00.000Z",
        }}
      />,
    );

    expect(
      container.querySelector('[data-testid="task-chat-live-transcript"]'),
    ).not.toBeNull();
    expect(container.textContent).toContain("Last words before the run stops");
    // The pill has settled to its "Worked" state rather than flipping back to a
    // spinner while it waits for the reply comment.
    expect(container.textContent).toContain("Worked");
  });
});

// Keep reason: status remains readable without granting Stop, and a finished
// answer owns its end state even while its underlying run remains open.
describe("TaskChatThread open-run follow-up status", () => {
  it.each([{ restart: false, heard: false }, { restart: true, heard: false },
    { restart: false, heard: true }, { restart: true, heard: true }])(
    "shows Message on its way until the follow-up is heard or new output arrives ($restart, $heard)", async ({ restart, heard }) => {
    const run = nativeRunningRun();
    const at = (s: number) => new Date(Date.parse(run.createdAt) + s * 1_000);
    const person = (id: string, s: number) => ({ id, companyId: "company", issueId: "issue", authorType: "user" as const,
      authorUserId: "board", authorAgentId: null, body: id, presentation: null, metadata: null,
      createdAt: at(s), updatedAt: at(s), ...(id === "m1" ? { consumedByRunId: run.id } : { steeredIntoRunId: run.id }) });
    const first = { kind: "assistant", channel: "final", text: "First answer.", ts: at(5).toISOString(), itemId: "a1", delta: false };
    const saved = { ...person("saved-a1", 6), authorType: "agent" as const, authorAgentId: "agent", authorUserId: null,
      body: "First answer.", createdByRunId: run.id, clientRequestId: `native-final:${run.id}:a1:m1` };
    const props = { issueId: "issue", companyId: "company", conversationMode: true, issueStatus: "in_progress",
      currentUserId: "board", issueAssigneeAgentId: "agent", onAdd: async () => {}, onCancelRun: async () => {},
      activeRun: run, linkedRuns: [{ ...run, runId: run.id }], comments: [person("m1", 0), saved] };
    nativeTranscriptState.hydratedRunIds = new Set([run.id]);
    nativeTranscriptState.transcriptByRun.set(run.id, [first]);
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
    if (restart) {
      render(<TaskChatThread {...props} activeRun={null} />);
      nativeTranscriptState.transcriptByRun.set(run.id, []);
      render(<TaskChatThread {...props} activeRun={{ ...run }} />);
      await settleThreadLayout();
      expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
    }
    vi.spyOn(Date, "now").mockReturnValue(+at(10));
    const onAdd = vi.fn<ComponentProps<typeof TaskChatThread>["onAdd"]>().mockResolvedValue(undefined);
    render(<TaskChatThread {...props} onAdd={onAdd} />);
    await act(async () => editorCallbacks.change("Next request."));
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-send"]')!.click());
    expect(container.querySelector('[data-testid="task-chat-status-line"] [role="status"]')?.textContent).toBe("Message on its way");
    const comments = [...props.comments, { ...person("m2", 10), clientRequestId: onAdd.mock.calls[0]?.[4] }];
    render(<TaskChatThread {...props} comments={comments} />);
    await settleThreadLayout();
    const label = () => container.querySelector('[data-testid="task-chat-status-line"] [role="status"]')?.textContent ?? "";
    expect(label()).toBe("Message on its way");
    // The same provider turn remains open across the server's take-back.
    // An ACK queues the steer; the later userMessage is its heard receipt.
    const receipt = heard ? nativeRunEventsToTranscript([{
      id: 237, seq: 237, runId: run.id, eventType: "item.completed", createdAt: at(10.465),
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1,
        runId: run.id, eventType: "item.completed", turnId: "retained-turn",
        itemId: "retained-turn:steer:m2", emittedAt: at(10.465).toISOString(),
        payload: { kind: "steering_acknowledgement", status: "acknowledged" } } },
    } as unknown as HeartbeatRunEvent]) : [];
    const prefix = [...(heard ? [{ kind: "system", text: "", ts: at(0).toISOString(),
      steeringEvent: { kind: "input", turnId: "retained-turn", inputId: "retained-turn:input:opening" } }] : []), ...(restart ? [] : [first]), ...receipt];
    if (heard) {
      nativeTranscriptState.transcriptByRun.set(run.id, prefix);
      render(<TaskChatThread {...props} comments={comments} />);
      await settleThreadLayout();
      expect(label()).toBe("Message on its way");
      prefix.push(...nativeRunEventsToTranscript([{
        id: 238, seq: 238, runId: run.id, eventType: "item.completed", createdAt: at(18),
        payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1,
          runId: run.id, eventType: "item.completed", turnId: "retained-turn",
          itemId: "retained-turn:input:m2", emittedAt: at(18).toISOString(),
          payload: { kind: "userMessage", content: [] } } },
      } as unknown as HeartbeatRunEvent]));
      nativeTranscriptState.transcriptByRun.set(run.id, [...prefix]);
      render(<TaskChatThread {...props} comments={comments} />);
      await settleThreadLayout();
      expect(label()).toBe("Working");
    }
    const writing = { kind: "assistant", channel: "final", text: "Second answer.", ts: at(30).toISOString(), delta: true };
    nativeTranscriptState.transcriptByRun.set(run.id, [...prefix, writing]);
    render(<TaskChatThread {...props} comments={comments} />);
    await settleThreadLayout();
    expect(label()).toBe("Writing the answer");
    nativeTranscriptState.transcriptByRun.set(run.id, [...prefix, { ...writing, delta: false, ts: at(43).toISOString() }]);
    render(<TaskChatThread {...props} comments={comments} />);
    await settleThreadLayout();
    expect(label()).toBe("");
    render(<TaskChatThread {...props} comments={comments} activeRun={{ ...run }} />);
    expect(label()).toBe("");
  });
});

describe("TaskChatThread status surface ownership", () => {
  const run = { runModel: null, id: "status-run", status: "running", runtimeMode: "native" as const,
    invocationSource: "issue", triggerDetail: null, startedAt: "2026-11-25T10:00:00Z", finishedAt: null,
    createdAt: "2026-11-25T10:00:00Z", agentId: "agent-1", agentName: "Assistant", adapterType: "paperclip_runner" };
  const base = { comments: [], onAdd: async () => {}, issueStatus: "in_progress" };

  it("shows the pinned status for a running run without granting a Stop control", async () => {
    nativeTranscriptState.hydratedRunIds = new Set([run.id]);
    render(<TaskChatThread {...base} activeRun={run} />);
    await settleThreadLayout();
    expect(container.querySelector('[data-testid="task-chat-composer-stop"]')).toBeNull();
    expect(container.querySelectorAll('[data-testid="task-chat-status-line"]')).toHaveLength(1);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')?.textContent).toContain("Starting");
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).toBeNull();
  });

  it("hides the log status only while the status line shows that run", async () => {
    nativeTranscriptState.hydratedRunIds = new Set([run.id]);
    render(<TaskChatThread {...base} activeRun={run} onCancelRun={async () => {}} />);
    await settleThreadLayout();
    expect(container.querySelectorAll('[data-testid="task-chat-status-line"]')).toHaveLength(1);
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-current-activity"]')).toBeNull();
  });

  it.each([false, true])("keeps history failure and pins current reconnect feedback without changing Stop (Stop=%s)", async canStop => {
    nativeTranscriptState.hydratedRunIds = new Set([run.id]);
    nativeTranscriptState.errorsByRun.set(run.id, new Error("Connection interrupted"));
    render(<TaskChatThread {...base} activeRun={run} initialHistoryError onCancelRun={canStop ? async () => {} : undefined} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("Some task history could not be loaded.");
    expect(container.querySelector('[data-testid="task-chat-activity-unavailable"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-status-line"]')?.textContent).toContain("Reconnecting");
  });

  it("shows the answer footer when a final answer leaves the run open without a status line", async () => {
    nativeTranscriptState.hydratedRunIds = new Set([run.id]);
    nativeTranscriptState.transcriptByRun.set(run.id, [{ kind: "assistant", channel: "final", text: "The review is complete.",
      ts: "2026-11-25T10:00:08Z", itemId: "answer" }]);
    render(<TaskChatThread {...base} activeRun={run} onCancelRun={async () => {}} />);
    await settleThreadLayout();
    expect(container.textContent).toContain("The review is complete.");
    expect(container.querySelector('[data-testid="task-chat-status-line"]')).toBeNull();
    expect(container.querySelectorAll('[data-testid="task-chat-answer-footer"]')).toHaveLength(1);
    expect(container.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent).toContain("Worked");
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
  });

  it.each([false, true])("shows a queued run's place exactly once (Stop=%s)", async canStop => {
    const execution = { phase: "queued" as const, label: "Queued", cause: "agent_at_capacity",
      lastConfirmedActivityAt: null, retryAt: null, attempt: 1, maxAttempts: 1, recoveryOwner: null,
      nextAction: null, permittedActions: [], predecessorRunId: null, successorRunId: null,
      // The server's place is 1-based: third in line has two queued runs ahead.
      agentQueue: { agentId: run.agentId, agentName: "Assistant", maxConcurrentRuns: 1,
        runningCount: 1, position: 3, queuedCount: 4 } };
    nativeTranscriptState.hydratedRunIds = new Set([run.id]);
    render(<TaskChatThread {...base} activeRun={{ ...run, status: "queued", startedAt: null, execution }}
      onCancelRun={canStop ? async () => {} : undefined} />);
    await settleThreadLayout();
    expect(container.textContent?.match(/2 ahead/g)).toHaveLength(1);
    expect(container.querySelector('[data-testid="task-chat-status-line"]')?.textContent).toContain("Waiting in line · 2 ahead");
    expect(container.querySelector('[data-testid="agent-queue-wait"]')).toBeNull();
  });
});

describe("TaskChatThread composer execution controls", () => {
  it("reconciles a timed-out Stop from exact company-bound historical proof after its live action disappears", async () => {
    vi.useFakeTimers();
    try {
      const run = { runModel: null, id: "stopped-run", status: "running", runtimeMode: "native" as const, invocationSource: "issue", triggerDetail: null,
        startedAt: "2026-11-03T15:00:00Z", finishedAt: null, createdAt: "2026-11-03T15:00:00Z", agentId: "agent-1", agentName: "Alex", adapterType: "paperclip_runner" };
      const requested: Partial<HeartbeatRun> & { runtimeMode: "native" } = {
        id: run.id, companyId: "company", status: "cancelled", runtimeMode: "native",
        resultJson: { executionCancellation: { state: "requested" } },
      };
      const onStop = () => waitForStoppedRuns([run.id], { timeoutMs: 1000, getRun: async () => requested as HeartbeatRun });
      const base = { comments: [], onAdd: async () => {}, issueStatus: "in_progress", companyId: "company" };
      render(<TaskChatThread {...base} activeRun={run} onCancelRun={onStop} />);
      await act(async () => { container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-stop"]')!.click(); });
      await act(async () => { await vi.advanceTimersByTimeAsync(1000); });
      expect(container.querySelector('[role="alert"]')?.textContent).toContain("stop was requested");
      const historical = { runId: run.id, agentId: run.agentId, adapterType: run.adapterType, createdAt: run.createdAt,
        startedAt: run.startedAt, finishedAt: run.startedAt, status: "cancelled", runtimeMode: "native" as const,
        resultJson: { executionCancellation: { state: "acknowledged" }, nativeCancellation: {
          schema: "paperclip.native-cancellation.v1", runId: run.id, companyId: "company", dispatchState: "acknowledged" } } };
      render(<TaskChatThread {...base} linkedRuns={[{ ...historical, runtimeMode: undefined }]} />);
      await act(async () => {}); expect(container.querySelector('[role="alert"]')).not.toBeNull();
      render(<TaskChatThread {...base} linkedRuns={[{ ...historical, resultJson: { executionCancellation: { state: "acknowledged" } } }]} />);
      await act(async () => {}); expect(container.querySelector('[role="alert"]')).not.toBeNull();
      render(<TaskChatThread {...base} linkedRuns={[{ ...historical, resultJson: { ...historical.resultJson,
        nativeCancellation: { ...historical.resultJson.nativeCancellation, companyId: "foreign" } } }]} />);
      await act(async () => {}); expect(container.querySelector('[role="alert"]')).not.toBeNull();
      render(<TaskChatThread {...base} linkedRuns={[historical]} />);
      await act(async () => {}); expect(container.querySelector('[role="alert"]')).toBeNull();
    } finally { vi.useRealTimers(); }
  });
  it.each(["process", "paperclip_runner"])("passes the task's stop action through for %s execution", async (adapterType) => {
    const onStop = vi.fn(async () => {});
    const run = {
      id: "task-run", status: "running", runtimeMode: adapterType === "process" ? "legacy" as const : "native" as const,
      runModel: null, invocationSource: "issue", triggerDetail: null, startedAt: "2026-09-09T12:00:00Z", finishedAt: null,
      createdAt: "2026-09-09T12:00:00Z", agentId: "agent-1", agentName: "Alex", adapterType,
    };
    render(<TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="in_progress" activeRun={run} onCancelRun={onStop} stopScope="subtree" />);
    const button = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-stop"]')!;
    expect(button.title).toBe("Stop response");
    await act(async () => { button.click(); });
    expect(onStop).toHaveBeenCalledOnce();
    render(<TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="in_progress" activeRun={run} onCancelRun={onStop} stopPending />);
    expect(container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-stop"]')?.disabled).toBe(true);
  });
  it("offers Stop where a running task's Stop lives while its run is still waiting in line", async () => {
    const onStop = vi.fn(async () => {});
    const waiting = { runModel: null, id: "waiting-run", status: "queued", invocationSource: "assignment", triggerDetail: null, startedAt: null,
      finishedAt: null, createdAt: "2026-11-13T12:00:00Z", agentId: "agent-1", agentName: "Codie", adapterType: "codex_local" };
    render(<TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="todo" liveRuns={[waiting]} onCancelRun={onStop} />);
    const button = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-composer-stop"]');
    expect(button).not.toBeNull();
    await act(async () => { button!.click(); });
    expect(onStop).toHaveBeenCalledOnce();
  });
  it("does not offer Stop for settled work even when a callback is available", () => {
    render(<TaskChatThread comments={[]} onAdd={async () => {}} issueStatus="todo" onCancelRun={vi.fn()} />);
    expect(container.querySelector('[data-testid="task-chat-composer-stop"]')).toBeNull();
  });
});

it("explains a missing provider runtime with an installation repair", () => {
  renderThread({
    comments: [],
    onAdd: async () => {},
    linkedRuns: [{
      runId: "missing-runtime", runtimeMode: "native", status: "failed", errorCode: "native_provider_runtime_missing",
      agentId: "agent-1", agentName: "Content Strategist", adapterType: "paperclip_runner",
      createdAt: "2026-10-11T11:19:08Z", startedAt: "2026-10-11T11:19:08Z", finishedAt: "2026-10-11T11:19:14Z",
    }],
  });
  expect(container.textContent).toContain("Runtime missing");
  const toggle = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-collapsible-marker"] button[aria-expanded]')!;
  flushSync(() => toggle.click());
  expect(container.textContent).toContain("Reinstall or rebuild Paperclip");
  expect(container.textContent).toContain("test the agent's runtime");
});

describe("native opening placement and segment order", () => {
  const runId = "native-turn";
  const at = (second: number) => new Date(Date.UTC(2026, 0, 1, 12, 0, second)).toISOString();
  const comment = (id: string, body: string, second: number) => ({
    id, body, companyId: "company", issueId: "issue", authorType: "user" as const,
    authorUserId: "viewer", authorAgentId: null, presentation: null, metadata: null,
    createdAt: new Date(at(second)), updatedAt: new Date(at(second)),
  });
  const reply = (id: string, body: string, second: number) => ({
    ...comment(id, body, second), authorType: "agent" as const, authorUserId: null,
    authorAgentId: "assistant", runId, createdByRunId: runId,
    clientRequestId: `native-final:${runId}:${id}`,
  });
  const run = { runId, runtimeMode: "native" as const, adapterType: "paperclip_runner", status: "succeeded",
    agentId: "assistant", agentName: "Assistant", createdAt: at(0), startedAt: at(0), finishedAt: at(50) };
  const assertBefore = (first: string, second: string) => {
    const text = container.textContent ?? "";
    expect(text).toContain(first);
    expect(text).toContain(second);
    expect(text.indexOf(first)).toBeLessThan(text.indexOf(second));
  };

  // Saved send clocks may be ahead of retained session reads. Splitting still
  // follows reads; moving the opening must not invert its authored segments.
  it.each([
    { shape: "retained read with later sent steer", requestAt: 10, readAt: 8, foldedAt: undefined },
    { shape: "consumed starting input ahead of later read", requestAt: 10, readAt: 15, foldedAt: 20 },
    { shape: "saved send clock ahead of later read", requestAt: 20, readAt: 15, foldedAt: undefined },
  ])("preserves opening then later answer after reload: $shape", async ({ requestAt, readAt, foldedAt }) => {
    const request = comment("request", "Start the review.", requestAt);
    const steer = { ...comment("steer", "Also check the conclusion.", 12),
      consumedByRunId: runId, steeredIntoRunId: runId, conversationAnchorAt: new Date(at(readAt)) };
    const folded = foldedAt === undefined ? [] : [{ ...comment("folded", "Include the appendix in the starting request.", foldedAt), consumedByRunId: runId }];
    const opening = reply("opening", "Opening answer.", 5);
    const later = reply("later", "Later answer.", readAt + 1);
    const entries = [
      { kind: "system", text: "", ts: at(1), eventSeq: 1, steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", text: opening.body, channel: "final", ts: at(5), eventSeq: 2, itemId: opening.id },
      { kind: "system", text: "", ts: at(readAt - 1), eventSeq: 3,
        steeringEvent: { kind: "ack", turnId: "turn", commentId: steer.id } },
      { kind: "system", text: "", ts: at(readAt), eventSeq: 4, steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", text: later.body, channel: "final", ts: at(readAt + 1), eventSeq: 5, itemId: later.id },
    ];
    const props = { issueId: "issue", currentUserId: "viewer", onAdd: async () => {},
      comments: [request, steer, ...folded, opening, later],
      linkedRuns: [{ ...run, ...({ wakeCommentId: request.id } as object), resultJson: { continuousReplies: {
        opening: { commentId: opening.id, questionCommentIds: [request.id] },
        later: { commentId: later.id, questionCommentIds: [steer.id] },
      } } }] };
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, entries);
    for (const transport of ["native", "log"]) {
      if (transport === "log") {
        render(<div />);
        nativeTranscriptState.transcriptByRun.clear();
        transcriptState.transcriptByRun.set(runId, entries);
      }
      render(<TaskChatThread {...props} />);
      await settleThreadLayout();
      assertBefore(request.body, opening.body);
      assertBefore(steer.body, later.body);
      if (folded[0]) assertBefore(folded[0].body, opening.body);
      assertBefore(opening.body, later.body);
      expect(container.textContent!.split(opening.body)).toHaveLength(2);
      expect(container.textContent!.split(later.body)).toHaveLength(2);
      expect([...container.querySelectorAll('[data-testid="task-chat-answer-end-state"]')].map(node => node.textContent))
        .toEqual([`Worked for ${readAt + 1}s`]);
      const ending = container.querySelector('[data-testid="task-chat-answer-end-state"]')!;
      const laterAnswer = [...container.querySelectorAll('[data-testid="task-chat-agent-bubble"]')].find(node => node.textContent === later.body)!;
      expect(laterAnswer.compareDocumentPosition(ending) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    }
  });

  it.each(["native", "log"])("shows the Stop → lost-files → fresh-session answer row in order on %s and reload", async transport => {
    const request = comment("request", "Can you continue after Stop?", 10);
    const answer = reply("opening", "I am answering from the fresh workspace.", 93);
    const marker = { ...comment("session", "New session · Earlier messages and files are still available.", 9),
      updatedAt: new Date(at(27)), // Published after recovery, backdated before its wake input.
      authorType: "system" as const, authorUserId: null, conversationSessionGeneration: 0,
      metadata: { version: 1 as const, sourceRunId: runId, sections: [] } };
    const lost = { ...comment("lost", "Paperclip could not recover the unsaved files from the previous run: Paperclip cannot prove which runs used the sandbox that holds the saved files. Files that run did not save or push are not included.", 26),
      authorType: "system" as const, authorUserId: null, conversationAnchorAt: new Date(at(120)) };
    const entries = [
      { kind: "system", text: "", ts: at(11), eventSeq: 1, steeringEvent: { kind: "input", turnId: "fresh" } },
      { kind: "assistant", text: answer.body, channel: "final", ts: at(93), eventSeq: 2, itemId: answer.id },
    ];
    nativeTranscriptState.hydratedRunIds = new Set([runId, "stopped"]);
    (transport === "native" ? nativeTranscriptState : transcriptState).transcriptByRun.set(runId, entries);
    const props = { issueId: "issue", currentUserId: "viewer", onAdd: async () => {}, comments: [marker, request, lost, answer],
      linkedRuns: [{ ...run, finishedAt: at(94), ...({ wakeCommentId: request.id } as object) },
        { ...run, runId: "stopped", status: "cancelled", createdAt: at(0), finishedAt: at(5),
          resultJson: { personStop: { requestedAt: at(4) } } }] };
    for (let reload = 0; reload < 2; reload++) {
      if (reload) render(<div />);
      render(<TaskChatThread {...props} />);
      await settleThreadLayout();
      assertBefore(lost.body, answer.body);
      assertBefore(request.body, lost.body);
      expect(container.textContent).toContain("New session");
      expect(container.textContent).toContain("This reply started a new conversation: the agent does not have the earlier one in front of it. Your earlier messages are still here; files the stopped run did not save or push were not brought into this workspace.");
      expect(container.textContent).not.toContain("Earlier messages and files are still available.");
      expect(container.querySelector('#comment-lost button[aria-expanded]')).toBeNull();
      expect(container.querySelector('#comment-lost [data-testid="task-chat-system-notice-details"]')?.textContent).toContain(lost.body);
    }
  });

  // Keep reason: reset notices use server time, even when a sender retains its local send clock.
  it.each(["native", "log"])("places a late session marker without reordering drawn output on %s", async transport => {
    const earlier = comment("earlier", "An earlier question.", 0);
    const serverTime = new Date(Date.parse(at(10)) + 200);
    const request = { ...comment("request", "Reply OK only.", 10), clientId: "local-send", serverCreatedAt: serverTime };
    const answer = { ...reply("answer", "OK", 19), clientRequestId: `native-final:${runId}:answer:request` };
    const marker = { ...comment("session", "New session", 10),
      createdAt: new Date(serverTime.getTime() - 1), updatedAt: new Date(at(11)),
      authorType: "system" as const, authorUserId: null, conversationAnchorAt: null,
      conversationSessionGeneration: 0, presentation: { kind: "system_notice" as const, tone: "neutral" as const, detailsDefaultOpen: false } };
    const props: ComponentProps<typeof TaskChatThread> = { issueId: "issue", currentUserId: "viewer",
      conversationMode: true, onAdd: async () => {}, comments: [earlier, request, answer],
      linkedRuns: [{ ...run, createdAt: at(11), startedAt: at(11), finishedAt: at(20),
        ...({ contextCommentId: request.id } as object) }] };
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    (transport === "native" ? nativeTranscriptState : transcriptState).transcriptByRun.set(runId, [
      { kind: "system", text: "", ts: at(11), eventSeq: 1, steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", text: answer.body, channel: "final", ts: at(18), eventSeq: 2, itemId: answer.id },
    ]);
    const order = () => [...container.querySelectorAll('[data-testid="task-chat-human-bubble"], [data-testid="task-chat-agent-bubble"], [data-testid="task-chat-answer-footer"]')]
      .map(node => node.textContent);
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    const before = order();
    expect(container.textContent).toContain("Worked for");
    props.comments = [earlier, request, answer, marker];
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    assertBefore("New session", request.body);
    expect(order()).toEqual(before);
    const live = container.textContent;
    render(<div />);
    props.comments = [earlier, { ...request, clientId: undefined, createdAt: serverTime }, answer, marker];
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    expect(container.textContent).toEqual(live);
    expect(order()).toEqual(before);
  });

  it("keeps a folded non-steered starting input before the opening reply", async () => {
    const request = comment("request", "Start the review.", 10);
    const folded = { ...comment("folded", "Include the appendix in the starting request.", 20), consumedByRunId: runId };
    const answer = reply("opening", "The appendix is included.", 25);
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, [
      { kind: "system", text: "", ts: at(1), steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", text: answer.body, channel: "final", ts: at(25), itemId: answer.id },
    ]);
    render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}}
      comments={[request, folded, answer]} linkedRuns={[{ ...run, ...({ wakeCommentId: request.id } as object),
        resultJson: { continuousReplies: { opening: { commentId: answer.id, questionCommentIds: [request.id, folded.id] } } } }]} />);
    await settleThreadLayout();
    assertBefore(folded.body, answer.body);
    expect(container.textContent!.split(answer.body)).toHaveLength(2);
  });

  // Keep reason: a named saved answer must retain its completed footer through save/reload.
  it.each(["native", "log"] as const)("keeps the completed footer with an attributed saved answer on %s", async source => {
    const request = { ...comment("m1", "Create the launch tasks.", 0), consumedByRunId: runId };
    const followup = { ...comment("m2", "Also verify the release notes.", 8), consumedByRunId: runId,
      steeredIntoRunId: runId, conversationAnchorAt: new Date(at(8)) };
    const answer = { ...reply("answer", "The launch tasks are ready.", 18),
      clientRequestId: `native-final:${runId}:answer:m2` };
    const entries: TranscriptEntry[] = [
      { kind: "system", text: "", ts: at(0), eventSeq: 1, steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "tool_call", name: "Bash", toolUseId: "create", input: { command: "create-launch-tasks" }, ts: at(4), eventSeq: 2 },
      { kind: "tool_result", toolUseId: "create", content: "Created.", isError: false, ts: at(5), eventSeq: 3 },
    ];
    const props: ComponentProps<typeof TaskChatThread> = { issueId: "issue", currentUserId: "viewer", conversationMode: true,
      onAdd: async () => {}, comments: [request, followup], linkedRuns: [{ ...run, status: "running", finishedAt: null,
        ...({ contextCommentId: "m1" } as object) }] };
    const paint = async () => {
      nativeTranscriptState.hydratedRunIds = new Set([runId]);
      (source === "native" ? nativeTranscriptState : transcriptState).transcriptByRun.set(runId, [...entries]);
      render(<TaskChatThread {...props} />);
      await settleThreadLayout();
    };
    await paint();
    expect(container.querySelector('[data-testid="task-chat-answer-footer"]')).toBeNull();
    entries.push({ kind: "assistant", channel: "final", text: answer.body, itemId: "answer", ts: at(18), eventSeq: 4, delta: false });
    props.comments = [request, followup, answer];
    props.linkedRuns = [{ ...run, finishedAt: at(20), ...({ contextCommentId: "m1" } as object) }];
    for (const reload of [false, true]) {
      if (reload) render(<div />);
      await paint();
      const slot = container.querySelector('[data-saved-answer-slot="answer"]')!;
      const prose = slot.querySelector('[data-testid="task-chat-agent-bubble"]')!;
      const footer = slot.querySelector('[data-testid="task-chat-answer-footer"]');
      expect(prose.textContent).toBe(answer.body);
      expect(footer?.textContent).toContain("Worked for 18s");
      expect(prose.compareDocumentPosition(footer!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
      expect(container.querySelectorAll('[data-testid="task-chat-answer-footer"]')).toHaveLength(1);
      expect(slot.querySelector('[data-activity-group]')).toBeNull();
      expect(container.querySelector('[data-activity-group]')).not.toBeNull();
      assertBefore(followup.body, answer.body);
      assertBefore(answer.body, "Worked for 18s");
    }
  });

  // Saved native-final keys own answer placement, not work/status projection.
  // The same persisted fixtures are exercised through both transcript sources.
  describe("saved replies while the native run stays open", () => {
    const fixture = (mark: "none" | "ack" | "read", savedCount: number) => {
      const questions = [0, 11, 13].map((second, index) => ({
        ...comment(`m${index + 1}`, `m${index + 1} — request ${index + 1}`, second), consumedByRunId: runId,
        ...(index ? { steeredIntoRunId: runId } : {}),
      }));
      // Deliberately reverse lexical and authored answer order.
      const answers = [reply("z-ok", "OK", 10), reply("a-pageone", "PAGEONE", 12), reply("b-second", "SECONDPAGE", 14)]
        .slice(0, savedCount).map((answer, index) => ({ ...answer,
          clientRequestId: `${answer.clientRequestId}:${questions[index]!.id}` }));
      const entries: TranscriptEntry[] = [{ kind: "system", text: "", ts: at(0), eventSeq: 1,
        steeringEvent: { kind: "input", turnId: "turn" } }];
      questions.forEach((question, index) => {
        if (index && mark !== "none") entries.push({ kind: "system", text: "", ts: at(index === 1 ? 11 : 13),
          steeringEvent: { kind: "ack", turnId: "turn", commentId: question.id } });
        if (index && mark === "read") entries.push({ kind: "system", text: "", ts: at(index === 1 ? 11 : 13),
          steeringEvent: { kind: "input", turnId: "turn" } });
        const answer = answers[index];
        if (answer) entries.push({ kind: "assistant", channel: "final", text: answer.body, itemId: answer.id,
          ts: at(index === 0 ? 10 : index === 1 ? 12 : 14), delta: false });
      });
      entries.sort((a, b) => Date.parse(a.ts) - Date.parse(b.ts));
      entries.forEach((entry, index) => { entry.eventSeq = index + 1; });
      return { questions, answers, entries };
    };
    const verifySlots = (data: ReturnType<typeof fixture>) => {
      data.answers.forEach((answer, index) => {
        assertBefore(data.questions[index]!.body, answer.body);
        if (data.questions[index + 1]) assertBefore(answer.body, data.questions[index + 1]!.body);
        expect(container.textContent!.split(answer.body)).toHaveLength(2);
      });
    };
    for (const compactHistory of [false, true]) for (const mark of ["none", "ack", "read"] as const)
      for (const source of ["native", "log"] as const) for (const reload of [false, true])
      for (const savedCount of [2, 3]) for (const status of ["running", "succeeded", "failed", "cancelled"] as const)
      for (const receipt of [false, true]) {
      it(`interleaves each saved answer without changing its question slot (compact=${compactHistory}, mark=${mark}, source=${source}, reload=${reload}, saved=${savedCount}, status=${status}, receipt=${receipt})`, async () => {
        const data = fixture(mark, savedCount);
        const active = { ...run, id: runId, status: "running", finishedAt: null, runModel: null,
          invocationSource: "issue", triggerDetail: null };
        const receipts = Object.fromEntries(data.answers.map((answer, index) => [answer.id,
          { commentId: answer.id, questionCommentIds: [data.questions[index]!.id] }]));
        const props: ComponentProps<typeof TaskChatThread> = {
          issueId: "issue", companyId: "company", currentUserId: "viewer", conversationMode: true, compactHistory,
          comments: [...data.questions, ...data.answers], onAdd: async () => {}, onCancelRun: async () => {}, issueStatus: "in_progress",
          activeRun: status === "running" ? active : null,
          linkedRuns: [{ ...run, ...({ contextCommentId: "m1" } as object), status, finishedAt: status === "running" ? null : at(50),
            resultJson: { ...(receipt ? { continuousReplies: receipts } : {}),
              ...(status === "cancelled" ? { personStop: { requestedAt: at(50) } } : {}) } }],
        };
        const load = () => {
          nativeTranscriptState.hydratedRunIds = new Set([runId]);
          (source === "native" ? nativeTranscriptState : transcriptState).transcriptByRun.set(runId, [...data.entries]);
        };
        const paint = async () => { load(); render(<TaskChatThread {...props} />); await settleThreadLayout(); };
        await paint();
        verifySlots(data);
        // A later read and the run's lagging save receipt cannot re-anchor
        // answers whose explicit saved slots have already been drawn.
        data.entries.push({ kind: "system", text: "", ts: at(21), eventSeq: data.entries.length + 1,
          steeringEvent: { kind: "ack", turnId: "turn", commentId: "m3" } },
          { kind: "system", text: "", ts: at(22), eventSeq: data.entries.length + 2,
            steeringEvent: { kind: "input", turnId: "turn" } });
        props.linkedRuns = props.linkedRuns!.map(row => ({ ...row, resultJson: { ...row.resultJson, continuousReplies: receipts } }));
        await paint();
        verifySlots(data);
        if (reload) { render(<div />); await paint(); verifySlots(data); }
      });
    }
    it("uses the explicit saved slot even when recorded send clocks disagree", async () => {
      const data = fixture("none", 2);
      const answers = data.answers.map(answer => ({ ...answer, createdAt: new Date(at(1)) }));
      nativeTranscriptState.hydratedRunIds = new Set([runId]);
      nativeTranscriptState.transcriptByRun.set(runId, data.entries);
      render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}}
        comments={[...data.questions, ...answers]} linkedRuns={[{ ...run, ...({ contextCommentId: "m1" } as object) }]} />);
      await settleThreadLayout();
      verifySlots(data);
    });
    it.each(["missing", "unknown"] as const)("retains baseline placement for a %s question slot", async slot => {
      const data = fixture("none", 2);
      const answers = data.answers.map(answer => ({ ...answer, clientRequestId:
        slot === "missing" ? `native-final:${runId}:${answer.id}` : `native-final:${runId}:${answer.id}:unknown-question` }));
      nativeTranscriptState.hydratedRunIds = new Set([runId]);
      nativeTranscriptState.transcriptByRun.set(runId, data.entries);
      render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}}
        comments={[...data.questions, ...answers]} linkedRuns={[{ ...run, ...({ contextCommentId: "m1" } as object) }]} />);
      await settleThreadLayout();
      expect(container.querySelector('[data-saved-answer-slot]')).toBeNull();
      // No inferred ownership from send time, ACK or the answer text.
      assertBefore("PAGEONE", data.questions[1]!.body);
    });
  });

  // A saved answer never takes the run's header, clock or work with it.
  it("moves only the answer text in the three-message command shape", async () => {
    const questions = [0, 11, 20].map((second, index) => ({
      ...comment(`m${index + 1}`, `Question ${index + 1}`, second), consumedByRunId: runId,
      ...(index ? { steeredIntoRunId: runId } : {}),
    }));
    const answers = [reply("a1", "First answer", 8), reply("a2", "Second answer", 17)]
      .map((answer, index) => ({ ...answer, clientRequestId: `${answer.clientRequestId}:m${index + 1}` }));
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, [
      { kind: "system", text: "", ts: at(0), eventSeq: 1, steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", channel: "final", text: "First answer", itemId: "a1", ts: at(8), eventSeq: 2, delta: false },
      { kind: "assistant", channel: "final", text: "Second answer", itemId: "a2", ts: at(17), eventSeq: 3, delta: false },
      { kind: "system", text: "", ts: at(21), eventSeq: 4, steeringEvent: { kind: "ack", turnId: "turn", commentId: "m3" } },
      { kind: "system", text: "", ts: at(21), eventSeq: 5, steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "tool_call", name: "Bash", toolUseId: "current-command", input: { command: "inspect-third" }, ts: at(41), eventSeq: 6 },
    ]);
    const active = { ...run, id: runId, status: "running", finishedAt: null, runModel: null, invocationSource: "issue", triggerDetail: null };
    render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}}
      comments={[...questions, ...answers]} linkedRuns={[{ ...active, ...({ contextCommentId: "m1" } as object) }]} activeRun={active} />);
    await settleThreadLayout();
    const slot = container.querySelector('[data-saved-answer-slot="a2"]')!;
    expect(slot.textContent).toContain("Second answer");
    expect(slot.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(slot.querySelector('[data-activity-group]')).toBeNull();
    expect(slot.querySelectorAll('[data-testid="task-chat-agent-identity"]')).toHaveLength(1);
    assertBefore("Question 2", "Second answer");
    assertBefore("Second answer", "Question 3");
    // The command keeps its identity, not a second live status on the name row.
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).not.toBeNull();
    expect(container.textContent).toContain("inspect-third");
  });

  it("places a late answer with a plain name while all work and the clock stay at base", async () => {
    // Feed the already-computed group into the production renderer. Neither
    // earlier work nor later work belongs to the placed answer's text block.
    render(<TaskChatAnswerPlacementProvider answers={[{ answerId: "a1", questionId: "m1", transcriptPrefix: `${runId}:msg:a1:` }]}>
      <div>First question<TaskChatAnswerSlot questionId="m1" /></div>
      <div>Second question<TaskChatRunnerTurn runId={runId} agentName="Assistant" status="running"
        startedAtMs={Date.parse(at(12))} continuedAfterSteering
        items={[
          { kind: "tool", id: "first-work", name: "Bash", target: "inspect-first", status: "completed" },
          { kind: "message", id: `${runId}:msg:progress:5`, author: "agent", channel: "progress", text: "Unrelated progress stays here" },
          { kind: "message", id: `${runId}:msg:a1:6`, author: "agent", channel: "final", text: "Late first answer" },
          { kind: "tool", id: "second-work", name: "Bash", target: "inspect-second", status: "completed" },
          { kind: "message", id: `${runId}:msg:a2:9`, author: "agent", channel: "final", text: "Second answer streaming", streaming: true },
        ]}
        finalResponse={{ kind: "message", id: `${runId}:msg:a2:9`, author: "agent", channel: "final", text: "Second answer streaming", streaming: true }}
      /></div>
    </TaskChatAnswerPlacementProvider>);
    const slot = container.querySelector('[data-saved-answer-slot="a1"]')!;
    expect(slot.textContent).toContain("Late first answer");
    expect(slot.querySelectorAll('[data-testid="task-chat-agent-identity"]')).toHaveLength(1);
    expect(slot.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(slot.querySelector('[data-activity-group]')).toBeNull();
    expect(container.querySelector('[data-activity-group*="first-work"]')).not.toBeNull();
    expect(container.querySelector('[data-activity-group*="second-work"]')).not.toBeNull();
    expect(slot.textContent).not.toContain("Unrelated progress stays here");
    assertBefore("Second question", "Unrelated progress stays here");
    expect(container.querySelectorAll('[data-testid="task-chat-turn-status-header"]')).toHaveLength(1);
    assertBefore("Late first answer", "Second question");
    expect(container.textContent).toContain("Second answer streaming");
  });

  it.each([8, 43])("inserts by native authoring time, not a final display clock of %s", async displaySecond => {
    render(<TaskChatAnswerPlacementProvider answers={[{ answerId: "a1", questionId: "m1", transcriptPrefix: `${runId}:msg:a1:`, atMs: Date.parse(at(9)), authoredAtMs: Date.parse(at(8)) }]}>
      <TaskChatQuestionGroup questionId="m1">
        <div>First question</div>
        <TaskChatRunnerTurn runId="earlier" agentName="Assistant" status="running" startedAtMs={Date.parse(at(0))}
          items={[{ kind: "message", id: "later-progress", author: "agent", channel: "progress", text: "Later progress for another question", atMs: Date.parse(at(20)) }]}
          finalResponse={null} />
        <TaskChatAnswerSlot />
      </TaskChatQuestionGroup>
      <TaskChatQuestionGroup questionId="m2">
        <div>Second question</div>
        <TaskChatRunnerTurn runId={runId} agentName="Assistant" status="succeeded" startedAtMs={Date.parse(at(0))} finishedAtMs={Date.parse(at(30))}
          items={[]} finalResponse={{ kind: "message", id: "a1", author: "agent", channel: "final", text: "Earlier finished answer", atMs: Date.parse(at(displaySecond)) }} />
      </TaskChatQuestionGroup>
    </TaskChatAnswerPlacementProvider>);
    assertBefore("Earlier finished answer", "Later progress for another question");
    assertBefore("Later progress for another question", "Second question");
    const slot = container.querySelector('[data-saved-answer-slot="a1"]')!;
    expect(slot.textContent).toContain("Earlier finished answer");
    expect(slot.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(container.querySelectorAll('[data-testid="task-chat-turn-status-header"]')).toHaveLength(1);
  });

  it("inserts before later prose inside work already placed at the question's end", async () => {
    render(<TaskChatAnswerPlacementProvider answers={[{ answerId: "a2", questionId: "m2", transcriptPrefix: `${runId}:msg:a2:`, authoredAtMs: Date.parse(at(45)) }]}
      boundaries={[{ runId, questionId: "m2", atMs: Date.parse(at(12)) }]}>
      <TaskChatQuestionGroup questionId="m1"><div>First question</div>
        <TaskChatRunnerTurn runId={runId} agentName="Assistant" status="succeeded" startedAtMs={Date.parse(at(0))} finishedAtMs={Date.parse(at(48))}
          items={[
            { kind: "tool", id: "before-answer", name: "Bash", target: "earlier-tool", status: "completed", atMs: Date.parse(at(41)) },
            { kind: "message", id: "after-answer", author: "agent", channel: "progress", text: "Prose authored after the saved answer", atMs: Date.parse(at(47)) },
          ]}
          finalResponse={{ kind: "message", id: "a2", author: "agent", channel: "final", text: "Saved answer before later prose", atMs: Date.parse(at(45)) }} />
        <TaskChatAnswerSlot />
      </TaskChatQuestionGroup>
      <TaskChatQuestionGroup questionId="m2"><div>Second question<TaskChatAnswerSlot /></div></TaskChatQuestionGroup>
    </TaskChatAnswerPlacementProvider>);
    await act(async () => {});
    assertBefore("Second question", "Ran commands");
    assertBefore("Ran commands", "Saved answer before later prose");
    assertBefore("Saved answer before later prose", "Prose authored after the saved answer");
    expect(container.querySelector('[data-saved-answer-slot="a2"]')?.querySelector('[data-activity-group]')).toBeNull();
  });

  it("leaves an answer's files at base and retains the header over them", () => {
    render(<TaskChatAnswerPlacementProvider answers={[{ answerId: "a1", questionId: "m1", transcriptPrefix: `${runId}:msg:a1:`, atMs: Date.parse(at(8)) }]}>
      <TaskChatQuestionGroup questionId="m1"><div>First question<TaskChatAnswerSlot /></div></TaskChatQuestionGroup>
      <TaskChatQuestionGroup questionId="m2"><div>Second question</div>
        <TaskChatRunnerTurn runId={runId} agentName="Assistant" status="succeeded" startedAtMs={Date.parse(at(0))} finishedAtMs={Date.parse(at(30))}
          items={[]} finalResponse={{ kind: "message", id: "a1", author: "agent", channel: "final", text: "Moved answer text\n\n[report.pdf](/api/attachments/report/content)", atMs: Date.parse(at(8)) }} />
      </TaskChatQuestionGroup>
    </TaskChatAnswerPlacementProvider>);
    const slot = container.querySelector('[data-saved-answer-slot="a1"]')!;
    expect(slot.textContent).toContain("Moved answer text");
    expect(slot.textContent).not.toContain("report.pdf");
    expect(slot.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent).toBe("Worked for 30s");
    assertBefore("Moved answer text", "Worked for 30s");
    assertBefore("Second question", "report.pdf");
  });

  it.each(["failed", "timed_out"])("leaves an already placed single-question answer before its %s end notice", async status => {
    const question = { ...comment("m1", "Only question", 0), consumedByRunId: runId };
    const answer = { ...reply("a1", "Only answer", 8), clientRequestId: `native-final:${runId}:a1:m1` };
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, [
      { kind: "system", text: "", ts: at(0), eventSeq: 1, steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", channel: "final", text: answer.body, itemId: "a1", ts: at(8), eventSeq: 2, delta: false },
      { kind: "run_terminal", runState: status, turnState: status, disposition: "failed", stopReason: null, ts: at(10), eventSeq: 3 },
    ] as TranscriptEntry[]);
    for (let reload = 0; reload < 2; reload++) {
      if (reload) render(<div />);
      render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}} onRetryFailedRun={async () => {}}
        comments={[question, answer]} linkedRuns={[{ ...run, status, finishedAt: at(10), ...({ contextCommentId: "m1" } as object) }]} />);
      await settleThreadLayout();
      assertBefore(answer.body, status === "failed" ? "Run failed" : "Run timed out");
      expect(container.querySelector('[data-saved-answer-slot="a1"]')?.textContent ?? "").not.toContain(answer.body);
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
      expect([...container.querySelectorAll('[data-testid="task-chat-answer-footer"]')]
        .some(footer => footer.textContent?.includes(status === "failed" ? "Run failed" : "Run timed out"))).toBe(true);
    }
  });

  it.each(["failed", "timed_out", "cancelled"] as const)("keeps a moved answer separate from the %s run end after later work", async status => {
    const paint = () => <TaskChatAnswerPlacementProvider answers={[{ answerId: "a1", questionId: "m1", runId,
      transcriptPrefix: `${runId}:msg:a1:`, atMs: Date.parse(at(8)) }]}>
      <TaskChatQuestionGroup questionId="m1"><div>First question<TaskChatAnswerSlot /></div></TaskChatQuestionGroup>
      <TaskChatQuestionGroup questionId="m2"><div>Second question</div>
        <TaskChatRunnerTurn runId={runId} agentName="Assistant" status={status} startedAtMs={Date.parse(at(0))} finishedAtMs={Date.parse(at(30))}
          items={[{ kind: "tool", id: "later-tool", name: "Bash", target: "inspect-after-answer", status: "completed", atMs: Date.parse(at(20)) }]}
          finalResponse={{ kind: "message", id: "a1", author: "agent", channel: "final", text: "Moved saved answer", atMs: Date.parse(at(8)) }} />
        <TaskChatAnswerSlot />
      </TaskChatQuestionGroup>
    </TaskChatAnswerPlacementProvider>;
    for (let reload = 0; reload < 2; reload++) {
      if (reload) render(<div />);
      render(paint());
      await act(async () => {});
      assertBefore("Moved saved answer", "Second question");
      const tool = container.querySelector('[data-activity-group]')!;
      const footer = container.querySelector('[data-testid="task-chat-answer-footer"]')!;
      expect(tool).not.toBeNull();
      expect(footer).not.toBeNull();
      expect(Boolean(tool.compareDocumentPosition(footer) & Node.DOCUMENT_POSITION_FOLLOWING)).toBe(true);
    }
  });

  // Keep reason: a non-successful run ends after its last work, not beside moved prose.
  it.each(["failed", "timed_out", "cancelled"] as const)("keeps the %s end notice after tools later than a moved saved answer", async status => {
    const question = { ...comment("m1", "First question", 0), consumedByRunId: runId };
    const followup = { ...comment("m2", "Second question", 12), consumedByRunId: runId,
      steeredIntoRunId: runId, conversationAnchorAt: new Date(at(12)) };
    const answer = { ...reply("a1", "Saved answer for the first question", 8),
      clientRequestId: `native-final:${runId}:a1:m1` };
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    const entries: TranscriptEntry[] = [
      { kind: "system", text: "", ts: at(0), eventSeq: 1, steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", channel: "final", text: answer.body, itemId: "a1", ts: at(8), eventSeq: 2, delta: false },
      { kind: "tool_call", name: "Bash", toolUseId: "later", input: { command: "inspect-after-answer" }, ts: at(10), eventSeq: 3 },
      { kind: "tool_result", toolUseId: "later", content: "Inspected", isError: false, ts: at(11), eventSeq: 4 },
      { kind: "run_terminal", runState: status, turnState: status, disposition: "failed", stopReason: null, ts: at(15), eventSeq: 5 },
    ] as TranscriptEntry[];
    const props = { issueId: "issue", currentUserId: "viewer", onAdd: async () => {}, onRetryFailedRun: async () => {},
      comments: [question, followup, answer], linkedRuns: [{ ...run, status, finishedAt: at(15),
        ...({ contextCommentId: "m1" } as object), resultJson: { continuousReplies: { a1: { commentId: "a1", questionCommentIds: ["m1"] } } } }] };
    for (const source of ["native", "log"]) for (let reload = 0; reload < 2; reload++) {
      render(<div />);
      nativeTranscriptState.transcriptByRun.clear();
      transcriptState.transcriptByRun.clear();
      (source === "native" ? nativeTranscriptState : transcriptState).transcriptByRun.set(runId, entries);
      render(<TaskChatThread {...props} />);
      await settleThreadLayout();
      const footer = container.querySelector('[data-testid="task-chat-answer-footer"]');
      const tool = container.querySelector('[data-activity-group]');
      expect(footer).not.toBeNull();
      expect(tool).not.toBeNull();
      expect(Boolean(tool!.compareDocumentPosition(footer!) & Node.DOCUMENT_POSITION_FOLLOWING)).toBe(true);
      expect(container.textContent!.split(answer.body)).toHaveLength(2);
      assertBefore(answer.body, "Second question");
    }
  });

  it.each(["native", "log"] as const)("uses the named native ACK envelope for progress and a joint final on %s", async source => {
    const questions = [comment("m1", "List files, sleep 20, say DONE-1b", 7), comment("m2", "What is 2+2? Answer as A2.", 12), comment("m3", "What is 3+3? Answer as A3.", 18)]
      .map((question, index) => ({ ...question, consumedByRunId: runId, ...(index ? { steeredIntoRunId: runId } : {}) }));
    const ack = (seq: number, second: number, questionId: string) => ({
      id: seq, companyId: "company", runId, agentId: "assistant", seq, eventType: "item.completed", stream: "system", level: "info", color: null, message: null, createdAt: new Date(at(second)),
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceEventId: `ack-${seq}`, sourceSeq: seq,
        sourceInstanceId: "runner", sourceKind: "runner", runId, normalizedSessionId: "session", eventType: "item.completed", priority: 1,
        emittedAt: at(second), turnId: "turn", itemId: `turn:steer:${questionId}`,
        payload: { kind: "steering_acknowledgement", text: "Steering acknowledged for the active turn.", status: "acknowledged" } } },
    } as Parameters<typeof nativeRunEventsToTranscript>[0][number]);
    const receipts = nativeRunEventsToTranscript([ack(109, 13, "m2"), ack(122, 20, "m3")]);
    expect(receipts.map(entry => entry.steeringEvent)).toEqual([
      { kind: "ack", turnId: "turn", commentId: "m2" }, { kind: "ack", turnId: "turn", commentId: "m3" },
    ]);
    const progress = "The workspace contains files. A2: 4. I'll now run sleep 20.";
    const final = { ...reply("joint", "A2: 4 A3: 6 DONE-1b", 45), clientRequestId: `native-final:${runId}:turn:m5:b0:m2,m3` };
    const entries: TranscriptEntry[] = [
      { kind: "tool_call", name: "Bash", toolUseId: "list", input: { command: "list-files" }, ts: at(8), eventSeq: 92 },
      { kind: "tool_result", toolName: "Bash", toolUseId: "list", content: "files", isError: false, ts: at(9), eventSeq: 95 },
      receipts[0]!,
      { kind: "assistant", channel: "progress", text: progress, itemId: "turn:m3:b1", ts: at(19), eventSeq: 118, delta: false },
      receipts[1]!,
      { kind: "assistant", channel: "final", text: final.body, itemId: "turn:m5:b0", ts: at(45), eventSeq: 127, delta: false },
    ];
    const load = () => {
      nativeTranscriptState.hydratedRunIds = new Set([runId]);
      (source === "native" ? nativeTranscriptState : transcriptState).transcriptByRun.set(runId, entries);
    };
    const active = { ...run, id: runId, status: "running", finishedAt: null, runModel: null, invocationSource: "issue", triggerDetail: null };
    for (let reload = 0; reload < 2; reload++) {
      if (reload) render(<div />);
      load();
      render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}} comments={[...questions, final]}
        activeRun={active} linkedRuns={[{ ...active, ...({ contextCommentId: "m1" } as object) }]} />);
      await settleThreadLayout();
      for (const toggle of container.querySelectorAll<HTMLButtonElement>('[data-testid="task-chat-activity-phase-toggle"]')) if (toggle.getAttribute("aria-expanded") === "false") flushSync(() => toggle.click());
      assertBefore("list-files", questions[1]!.body);
      assertBefore(questions[1]!.body, progress);
      assertBefore(progress, questions[2]!.body);
      assertBefore(questions[2]!.body, final.body);
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
      expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).not.toBeNull();
    }
  });

  it.each([false, true])("keeps a tool and its result before an ACK inside that tool (completed=%s)", async completed => {
    const first = { ...comment("m1", "First request", 0), consumedByRunId: runId };
    const steer = { ...comment("m2", "Steered request", 11), consumedByRunId: runId, steeredIntoRunId: runId };
    const entries: TranscriptEntry[] = [
      { kind: "tool_call", name: "Bash", toolUseId: "long", input: { command: "long-before-ack" }, ts: at(10), eventSeq: 1 },
      { kind: "system", text: "", ts: at(12), eventSeq: 2, steeringEvent: { kind: "ack", turnId: "turn", commentId: "m2" } },
      ...(completed ? [{ kind: "tool_result", toolName: "Bash", toolUseId: "long", content: "late result", isError: false, ts: at(20), eventSeq: 3 } as TranscriptEntry] : []),
      { kind: "thinking", text: "Thinking after acknowledgement", ts: at(21), eventSeq: 4, itemId: "thinking" },
      { kind: "assistant", channel: "progress", text: "Progress after acknowledgement", ts: at(22), eventSeq: 5, itemId: "progress", delta: true },
    ];
    const active = { ...run, id: runId, status: "running", finishedAt: null, runModel: null, invocationSource: "issue", triggerDetail: null };
    for (let reload = 0; reload < 2; reload++) {
      if (reload) render(<div />);
      nativeTranscriptState.hydratedRunIds = new Set([runId]);
      nativeTranscriptState.transcriptByRun.set(runId, entries);
      render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}} comments={[first, steer]}
        activeRun={active} linkedRuns={[{ ...active, ...({ contextCommentId: "m1" } as object) }]} />);
      await settleThreadLayout();
      // Expand the pre-ACK activity so a completed call's target is visible.
      for (const toggle of container.querySelectorAll<HTMLButtonElement>('[data-testid="task-chat-activity-phase-toggle"]')) if (toggle.getAttribute("aria-expanded") === "false") flushSync(() => toggle.click());
      assertBefore("long-before-ack", steer.body);
      assertBefore(steer.body, "Thinking after acknowledgement");
      assertBefore(steer.body, "Progress after acknowledgement");
      expect(container.querySelectorAll('[data-activity-item-id$="tool:long"]')).toHaveLength(1);
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
      expect(container.querySelector('[data-testid="task-chat-agent-identity"]')).not.toBeNull();
    }
  });

  it.each(["running", "failed"])("keeps an unheard mid-run send last, including after %s and reload", async status => {
    const first = { ...comment("m1", "Initial request", 0), consumedByRunId: runId };
    const steer = { ...comment("m2", "Unheard follow-up", 5), consumedByRunId: runId, steeredIntoRunId: runId };
    const output = { ...comment("notice", "Run output after the send", 7), authorType: "system" as const, authorUserId: null, createdByRunId: runId };
    const active = { ...run, id: runId, status, finishedAt: status === "running" ? null : at(10), runModel: null, invocationSource: "issue", triggerDetail: null };
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, [
      { kind: "assistant", channel: "progress", text: "Still working", itemId: "progress", ts: at(6), delta: false },
      ...(status === "failed" ? [{ kind: "run_terminal", runState: status, turnState: status, disposition: "blocked", ts: at(10) } as TranscriptEntry] : []),
    ]);
    for (let reload = 0; reload < 2; reload++) {
      if (reload) render(<div />);
      render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}} comments={[first, steer, output]}
        activeRun={status === "running" ? active : null} linkedRuns={[{ ...active, ...({ contextCommentId: "m1" } as object) }]} />);
      await settleThreadLayout();
      assertBefore(output.body, steer.body);
      if (status === "failed") assertBefore("Run failed", steer.body);
      expect(container.querySelector('#comment-m2 [data-testid="task-chat-human-bubble"]')?.getAttribute("data-delivery-state")).toBe("unheard");
    }
  });

  it.each([false, true])("keeps pending sends ordered unless the newer send has its own ACK (heard=%s)", async heard => {
    const first = { ...comment("m1", "Initial request", 0), consumedByRunId: runId };
    const older = { ...comment("m2", "Older unheard send", 5), consumedByRunId: runId, steeredIntoRunId: runId };
    const newer = { ...comment("m3", "Newer send", 7), ...(heard ? { consumedByRunId: runId, steeredIntoRunId: runId } : {}) };
    const output = { ...comment("notice", "Live output after both sends", 9), authorType: "system" as const, authorUserId: null, createdByRunId: runId };
    const active = { ...run, id: runId, status: "running", finishedAt: null, runModel: null, invocationSource: "issue", triggerDetail: null };
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, [
      { kind: "system", text: "", ts: at(0), steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", channel: "progress", text: "Still working", itemId: "progress", ts: at(6), delta: false },
      ...(heard ? [{ kind: "system", text: "", ts: at(8), steeringEvent: { kind: "ack", turnId: "turn", commentId: "m3" } } as TranscriptEntry] : []),
    ]);
    for (let reload = 0; reload < 2; reload++) {
      if (reload) render(<div />);
      render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}} comments={[newer, first, older, output]}
        activeRun={active} linkedRuns={[{ ...active, ...({ contextCommentId: "m1" } as object) }]} />);
      await settleThreadLayout();
      assertBefore(output.body, older.body);
      assertBefore(heard ? newer.body : older.body, heard ? older.body : newer.body);
      expect(container.textContent).not.toContain("eslint-disable");
      expect(container.querySelector('#comment-m2 [data-testid="task-chat-human-bubble"]')?.getAttribute("data-delivery-state")).toBe("unheard");
    }
  });

  it("releases the faded send at its explicit ACK without reordering the preceding run notice", async () => {
    const first = { ...comment("m1", "Initial request", 0), consumedByRunId: runId };
    const steer = { ...comment("m2", "Unheard follow-up", 5), consumedByRunId: runId, steeredIntoRunId: runId };
    const output = { ...comment("notice", "Run output after the send", 7), authorType: "system" as const, authorUserId: null, createdByRunId: runId };
    const active = { ...run, id: runId, status: "running", finishedAt: null, runModel: null, invocationSource: "issue", triggerDetail: null };
    const props = { issueId: "issue", currentUserId: "viewer", onAdd: async () => {}, comments: [first, steer, output], activeRun: active,
      linkedRuns: [{ ...active, ...({ contextCommentId: "m1" } as object) }] };
    const entries: TranscriptEntry[] = [{ kind: "assistant", channel: "progress", text: "Still working", itemId: "progress", ts: at(6), delta: false }];
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, entries);
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    const before = [...container.querySelectorAll("[data-thread-anchor]")].map(node => node.getAttribute("data-thread-anchor"));
    nativeTranscriptState.transcriptByRun.set(runId, [...entries, { kind: "system", text: "", ts: at(10), steeringEvent: { kind: "ack", turnId: "turn", commentId: "m2" } }]);
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    expect([...container.querySelectorAll("[data-thread-anchor]")].map(node => node.getAttribute("data-thread-anchor"))).toEqual(before);
    assertBefore(output.body, steer.body);
    expect(container.querySelector('#comment-m2 [data-testid="task-chat-human-bubble"]')?.hasAttribute("data-delivery-state")).toBe(false);
  });

  it.each(["native", "log"] as const)("keeps authored prose order before and after a late receipt on %s", async source => {
    const first = { ...comment("m1", "Initial request", 0), consumedByRunId: runId };
    const steer = { ...comment("m2", "Follow-up request", 5), consumedByRunId: runId, steeredIntoRunId: runId };
    const saved = { ...reply("saved", "First authored answer", 16), clientRequestId: `native-final:${runId}:answer:m1` };
    const active = { ...run, id: runId, status: "running", finishedAt: null, runModel: null, invocationSource: "issue", triggerDetail: null };
    const entries: TranscriptEntry[] = [
      { kind: "system", text: "", ts: at(0), steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "assistant", channel: "final", text: saved.body, itemId: "answer", firstSeenAt: at(15), ts: at(16), delta: false },
      { kind: "assistant", channel: "progress", text: "Subsequent commentary", itemId: "later", ts: at(20), delta: false },
    ];
    const props = { issueId: "issue", currentUserId: "viewer", onAdd: async () => {}, comments: [first, steer, saved], activeRun: active,
      linkedRuns: [{ ...active, ...({ contextCommentId: "m1" } as object) }] };
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    const transcript = source === "native" ? nativeTranscriptState : transcriptState;
    for (const heard of [false, true]) {
      transcript.transcriptByRun.set(runId, heard ? [...entries, {
        kind: "system", text: "", ts: at(10), steeringEvent: { kind: "ack", turnId: "turn", commentId: "m2" },
      }] : entries);
      render(<TaskChatThread {...props} />);
      await settleThreadLayout();
      assertBefore(saved.body, "Subsequent commentary");
      assertBefore(heard ? steer.body : "Subsequent commentary", heard ? saved.body : steer.body);
      expect(container.textContent?.split(saved.body)).toHaveLength(2);
      expect(container.textContent?.split("Subsequent commentary")).toHaveLength(2);
    }
    render(<div />);
    render(<TaskChatThread {...props} />);
    await settleThreadLayout();
    assertBefore(steer.body, saved.body);
    assertBefore(saved.body, "Subsequent commentary");
  });

  it.each(["native", "log"] as const)("keeps an older receipt below the saved answer's authored floor on %s", async source => {
    const first = { ...comment("m1", "Initial request", 0), consumedByRunId: runId };
    const second = { ...comment("m2", "Second request", 5), consumedByRunId: runId, steeredIntoRunId: runId };
    const third = { ...comment("m3", "Third request", 7), consumedByRunId: runId, steeredIntoRunId: runId };
    const saved = { ...reply("saved", "Joint authored answer", 16), clientRequestId: `native-final:${runId}:answer:m2,m3` };
    const active = { ...run, id: runId, status: "running", finishedAt: null, runModel: null, invocationSource: "issue", triggerDetail: null };
    const entries: TranscriptEntry[] = [
      { kind: "system", text: "", ts: at(0), steeringEvent: { kind: "input", turnId: "turn" } },
      { kind: "system", text: "", ts: at(6), steeringEvent: { kind: "ack", turnId: "turn", commentId: "m2" } },
      { kind: "assistant", channel: "final", text: saved.body, itemId: "answer", firstSeenAt: at(15), ts: at(16), delta: false },
      { kind: "assistant", channel: "progress", text: "Later joint commentary", itemId: "later", ts: at(20), delta: false },
    ];
    const props = { issueId: "issue", currentUserId: "viewer", onAdd: async () => {}, comments: [first, second, third, saved], activeRun: active,
      linkedRuns: [{ ...active, ...({ contextCommentId: "m1" } as object) }] };
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    const transcript = source === "native" ? nativeTranscriptState : transcriptState;
    for (const heard of [false, true]) {
      transcript.transcriptByRun.set(runId, heard ? [...entries, {
        kind: "system", text: "", ts: at(10), steeringEvent: { kind: "ack", turnId: "turn", commentId: "m3" },
      }] : entries);
      render(<TaskChatThread {...props} />);
      await settleThreadLayout();
      assertBefore(saved.body, "Later joint commentary");
      expect(container.textContent?.split(saved.body)).toHaveLength(2);
      expect(container.textContent?.split("Later joint commentary")).toHaveLength(2);
    }
  });

  it.each([false, true])("keeps later prose below a finished saved answer with one plain name (ACK=%s)", async ack => {
    const first = { ...comment("m1", "Initial request", 0), consumedByRunId: runId };
    const steer = { ...comment("m2", "Follow-up request", 5), consumedByRunId: runId, steeredIntoRunId: runId };
    const saved = { ...comment("saved", "Finished follow-up answer", 16), authorType: "agent" as const,
      authorAgentId: "assistant", authorUserId: null, runId, createdByRunId: runId, clientRequestId: `native-final:${runId}:answer:m2` };
    const active = { ...run, id: runId, status: "running", finishedAt: null, runModel: null, invocationSource: "issue", triggerDetail: null };
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    nativeTranscriptState.transcriptByRun.set(runId, [
      { kind: "system", text: "", ts: at(0), steeringEvent: { kind: "input", turnId: "turn" } },
      ...(ack ? [{ kind: "system", text: "", ts: at(10), steeringEvent: { kind: "ack", turnId: "turn", commentId: "m2" } } as TranscriptEntry] : []),
      { kind: "tool_call", name: "Bash", toolUseId: "work", input: { command: "after-question-work" }, ts: at(12) },
      { kind: "tool_result", toolUseId: "work", content: "done", ts: at(13) },
      { kind: "assistant", channel: "final", text: saved.body, itemId: "answer", ts: at(15), delta: false },
      { kind: "assistant", channel: "progress", text: "Later work prose", itemId: "later", ts: at(20), delta: false },
    ]);
    for (let reload = 0; reload < 2; reload++) {
      if (reload) render(<div />);
      render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}} comments={[first, steer, saved]}
        activeRun={active} linkedRuns={[{ ...active, ...({ contextCommentId: "m1" } as object) }]} />);
      await settleThreadLayout();
      assertBefore(saved.body, "Later work prose");
      const question = container.querySelector("#comment-m2")!;
      const names = [...container.querySelectorAll('[data-testid="task-chat-agent-identity"]')]
        .filter(node => question.compareDocumentPosition(node) & Node.DOCUMENT_POSITION_FOLLOWING);
      expect(names).toHaveLength(1);
      expect(container.textContent?.split("Later work prose")).toHaveLength(2);
    }
  });

  it("keeps the empty-transcript summary duration independent of opening placement", async () => {
    const request = comment("request", "Start the review.", 10);
    const answer = reply("opening", "The review is complete.", 40);
    nativeTranscriptState.hydratedRunIds = new Set([runId]);
    render(<TaskChatThread issueId="issue" currentUserId="viewer" onAdd={async () => {}}
      comments={[request, answer]} linkedRuns={[{ ...run, ...({ wakeCommentId: request.id } as object) }]} />);
    await settleThreadLayout();
    assertBefore(request.body, answer.body);
    expect(container.querySelector('[data-testid="task-chat-turn-summary"]')?.textContent).toBe("Assistant");
    expect(container.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent).toBe("Worked for 40s");
  });
});

describe("continuous heartbeat two-answer chronology", () => {
  for (const compact of [false, true]) for (const opening of [false, true]) for (const steer of [false, true]) {
    it(`diagnoses and replays compact=${compact}, opening=${opening}, steer=${steer}`, async () => {
      const comment = (id: string, body: string, second: number) => ({
        id, body, companyId: "company", issueId: "issue", authorType: "user" as const,
        authorUserId: "viewer", authorAgentId: null, presentation: null, metadata: null,
        createdAt: new Date(historyReadAt(second)), updatedAt: new Date(historyReadAt(second)),
        consumedByRunId: historyReadRunA,
      });
      const requestA = comment("request-a", "Start turn A.", 0);
      const requestB = { ...comment("request-b", "Start turn B.", 30), steeredIntoRunId: historyReadRunA,
        conversationAnchorAt: new Date(historyReadAt(31)) };
      const steerB = { ...comment("steer-b", "Mid-turn B input.", 36), steeredIntoRunId: historyReadRunA,
        conversationAnchorAt: new Date(historyReadAt(37)) };
      const finalA = { ...comment("answer-a", "A final answer.", 20), authorType: "agent" as const,
        authorUserId: null, authorAgentId: "assistant", runId: historyReadRunA, createdByRunId: historyReadRunA,
        clientRequestId: `native-final:${historyReadRunA}:a-final` };
      nativeTranscriptState.hydratedRunIds = new Set([historyReadRunA]);
      nativeTranscriptState.transcriptByRun.set(historyReadRunA,
        nativeRunEventsToTranscript(continuousChatHistoryReadEvents(compact, opening, steer)
          .filter(event => (event.payload!.prpEvent as Record<string, unknown>).itemId !== "b-final")));
      const run = { ...nativePlanRun(historyReadRunA), agentId: "assistant", agentName: "Assistant",
        createdAt: historyReadAt(0), startedAt: historyReadAt(0) };
      const props = { issueId: "issue", currentUserId: "viewer", onAdd: async () => {}, compactHistory: compact,
        conversationMode: true, comments: [requestA, finalA, requestB, steerB], activeRun: run,
        linkedRuns: [{ ...run, runId: run.id, wakeCommentId: requestA.id,
          resultJson: { continuousReplies: { "a-final": { commentId: finalA.id, questionCommentIds: [requestA.id] } },
            queuedSteeringAcknowledgements: { "request-b": { acknowledgedAt: historyReadAt(31) },
              "steer-b": { acknowledgedAt: historyReadAt(37) } } } }],
      };
      for (let reload = 0; reload < 2; reload++) {
        if (reload) render(<div />);
        render(<TaskChatThread {...props} />);
        await settleThreadLayout();
        for (let pass = 0; pass < 3; pass++) flushSync(() => {
          for (const button of container.querySelectorAll<HTMLButtonElement>(
            '[data-testid="task-chat-turn-summary"][aria-expanded="false"], [data-testid="task-chat-activity-phase-toggle"][aria-expanded="false"]')) button.click();
        });
        const text = container.textContent ?? "";
        const position = (value: string) => { expect(text).toContain(value); return text.indexOf(value); };
        expect(position("A reasoning.")).toBeLessThan(position(finalA.body));
        if (!opening && steer) {
          // Without the initial input, B's read is mistaken for the run's
          // opening. A's already-authored final moves below B's submission.
          expect(position(requestB.body)).toBeLessThan(position(finalA.body));
        } else expect(position(finalA.body)).toBeLessThan(position(requestB.body));
        if (opening && steer) {
          expect(position("a-fixture.ts")).toBeLessThan(position(finalA.body));
          expect(position(requestB.body)).toBeLessThan(position("B reasoning before read."));
          expect(position("B reasoning before read.")).toBeLessThan(position("B opening line."));
          expect(position("B opening line.")).toBeLessThan(position("b-fixture.ts"));
          expect(position("b-fixture.ts")).toBeLessThan(position(steerB.body));
          expect(position("B reasoning before read.")).toBeLessThan(position(steerB.body));
          expect(position(steerB.body)).toBeLessThan(position("B reasoning after read."));
        } else if (!steer) {
          // The fixture keeps the named ACK even when it omits session reads.
          // That explicit receipt now places B's prefix after B, without
          // pushing A's finished answer below the later reasoning.
          expect(position(finalA.body)).toBeLessThan(position(requestB.body));
          expect(position(requestB.body)).toBeLessThan(position("B reasoning before read."));
        }
        // The same incomplete opening evidence also duplicates A's final;
        // the complete driver event contract must not do so.
        expect(text.split(finalA.body)).toHaveLength(!opening && steer ? 3 : 2);
      }
      if (opening && steer) {
        // B finishing must not move A's already-drawn answer. Repeat the same
        // check cold after the live-to-settled transition.
        nativeTranscriptState.transcriptByRun.set(historyReadRunA,
          nativeRunEventsToTranscript(continuousChatHistoryReadEvents(compact, true, true)));
        for (let reload = 0; reload < 2; reload++) {
          if (reload) render(<div />);
          render(<TaskChatThread {...props} activeRun={undefined} linkedRuns={[
            { ...props.linkedRuns[0]!, status: "succeeded", finishedAt: historyReadAt(41) },
          ]} />);
          await settleThreadLayout();
          const text = container.textContent ?? "";
          expect(text).toContain(finalA.body);
          expect(text).toContain(requestB.body);
          expect(text).toContain("B final answer.");
          expect(text.indexOf(finalA.body)).toBeLessThan(text.indexOf(requestB.body));
          expect(text.indexOf(requestB.body)).toBeLessThan(text.indexOf("B final answer."));
        }
      }
    });
  }
});

describe("unmounted answer destinations", () => {
  it("keeps run work visible exactly once when its destination never mounts", async () => {
    render(
      <TaskChatAnswerPlacementProvider answers={[]}>
        <TaskChatQuestionGroup questionId="opening">
          <TaskChatPlacedGroup
            header={null}
            identity={null}
            parts={[{
              key: "stranded-work",
              content: <span>Work without a mounted destination</span>,
              placement: { questionId: "not-mounted", atMs: 42, runId: "run" },
            }]}
          />
        </TaskChatQuestionGroup>
      </TaskChatAnswerPlacementProvider>,
    );
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)); });
    expect(container.textContent?.split("Work without a mounted destination")).toHaveLength(2);
  });
});

describe("compact history reads across consecutive turns", () => {
  for (const compact of [false, true]) for (const opening of [false, true]) for (const steer of [false, true]) {
    for (const running of [false, true]) {
      it(`preserves chronology on reload: compact=${compact}, opening=${opening}, steer=${steer}, running=${running}`, async () => {
        const comment = (id: string, body: string, second: number) => ({
          id, body, companyId: "company", issueId: "issue", authorType: "user" as const,
          authorUserId: "viewer", authorAgentId: null, presentation: null, metadata: null,
          createdAt: new Date(historyReadAt(second)), updatedAt: new Date(historyReadAt(second)),
        });
        const requestA = { ...comment("request-a", "Start turn A.", 0), consumedByRunId: historyReadRunA };
        const requestB = { ...comment("request-b", "Start turn B.", 30), consumedByRunId: historyReadRunB };
        const steerB = { ...comment("steer-b", "Mid-turn B input.", 36), consumedByRunId: historyReadRunB,
          steeredIntoRunId: historyReadRunB, conversationAnchorAt: new Date(historyReadAt(37)) };
        const finalA = { ...comment("answer-a", "A final answer.", 20), authorType: "agent" as const,
          authorUserId: null, authorAgentId: "assistant", runId: historyReadRunA, createdByRunId: historyReadRunA,
          clientRequestId: `native-final:${historyReadRunA}:a-final` };
        const meta = (runId: string, second: number) => ({ runId, runtimeMode: "native" as const,
          adapterType: "paperclip_runner", status: "succeeded", agentId: "assistant", agentName: "Assistant",
          createdAt: historyReadAt(second), startedAt: historyReadAt(second) });
        const source = compact ? compactChatHistoryReadEvents : chatHistoryReadEvents;
        nativeTranscriptState.hydratedRunIds = new Set([historyReadRunA, historyReadRunB]);
        nativeTranscriptState.transcriptByRun.set(historyReadRunA,
          nativeRunEventsToTranscript(omitHistoryReads(source(historyReadRunA), opening, steer)));
        nativeTranscriptState.transcriptByRun.set(historyReadRunB,
          nativeRunEventsToTranscript(omitHistoryReads(source(historyReadRunB), opening, steer)
            .filter(event => !running || event.seq !== 11)));
        const props = { issueId: "issue", currentUserId: "viewer", onAdd: async () => {}, compactHistory: compact,
          conversationMode: true, comments: [requestA, finalA, requestB, steerB],
          activeRun: running ? { ...nativePlanRun(historyReadRunB), agentId: "assistant", agentName: "Assistant",
            createdAt: historyReadAt(31), startedAt: historyReadAt(31) } : undefined,
          linkedRuns: [
            { ...meta(historyReadRunA, 0), finishedAt: historyReadAt(21), wakeCommentId: requestA.id,
              resultJson: { continuousReplies: { "a-final": { commentId: finalA.id, questionCommentIds: [requestA.id] } } } },
            { ...meta(historyReadRunB, 31), status: running ? "running" : "succeeded", wakeCommentId: requestB.id,
              finishedAt: running ? null : historyReadAt(41) },
          ],
        };
        for (let reload = 0; reload < 2; reload++) {
          if (reload) render(<div />);
          render(<TaskChatThread {...props} />);
          await settleThreadLayout();
          // Inspect expanded activity, not just the final bubbles. Open the
          // outer summaries first, then the activity phases mounted inside.
          for (let pass = 0; pass < 3; pass++) flushSync(() => {
            for (const button of container.querySelectorAll<HTMLButtonElement>(
              '[data-testid="task-chat-turn-summary"][aria-expanded="false"], [data-testid="task-chat-activity-phase-toggle"][aria-expanded="false"]')) button.click();
          });
          const text = container.textContent ?? "";
          const position = (value: string) => { expect(text).toContain(value); return text.indexOf(value); };
          expect(position("A reasoning.")).toBeLessThan(position(finalA.body));
          expect(position(finalA.body)).toBeLessThan(position(requestB.body));
          expect(position(requestB.body)).toBeLessThan(position("B reasoning before read."));
          expect(position("B reasoning before read.")).toBeLessThan(position("B opening line."));
          expect(position("B reasoning before read.")).toBeLessThan(position("B reasoning after read."));
          if (opening && steer) {
            expect(position("B reasoning before read.")).toBeLessThan(position(steerB.body));
            expect(position(steerB.body)).toBeLessThan(position("B reasoning after read."));
          }
          expect(text.split(finalA.body)).toHaveLength(2);
        }
      });
    }
  }
});
