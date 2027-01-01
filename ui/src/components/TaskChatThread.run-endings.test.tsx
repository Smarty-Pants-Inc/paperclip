// @vitest-environment jsdom

import type { ComponentProps } from "react";
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { TranscriptEntry } from "@/adapters/types";
import { heartbeatsApi } from "@/api/heartbeats";
import { TooltipProvider } from "@/components/ui/tooltip";
import { ThemeProvider } from "@/context/ThemeContext";
import { TaskChatThread } from "./TaskChatThread";

type ChatProps = ComponentProps<typeof TaskChatThread>;
type LinkedRun = NonNullable<ChatProps["linkedRuns"]>[number];

// The upstream suite's render fixtures are file-local. Use the same hook seams,
// with both transcript reads already complete for these settled-run scenarios.
const transcripts = vi.hoisted(() => new Map<string, TranscriptEntry[]>());
vi.mock("@/components/transcript/useLiveRunTranscripts", () => ({
  useLiveRunTranscripts: ({ runs }: { runs: { id: string }[] }) => ({
    transcriptByRun: new Map(),
    errorsByRun: new Map(),
    catchingUpRunIds: new Set(),
    incompleteRunIds: new Set(),
    isInitialHydrating: false,
    hydratedRunIds: new Set(runs.map(({ id }) => id)),
    truncatedRunIds: new Set(),
    retry() {},
  }),
}));
vi.mock("@/components/transcript/useNativeRunTranscripts", () => ({
  useNativeRunTranscripts: (runs: { id: string }[]) => ({
    transcriptByRun: new Map(transcripts),
    activityLabelByRun: new Map(),
    errorsByRun: new Map(),
    catchingUpRunIds: new Set(),
    isInitialHydrating: false,
    hydratedRunIds: new Set(runs.map(({ id }) => id)),
    terminalHydratedRunIds: new Set(runs.map(({ id }) => id)),
    retry() {},
  }),
}));
vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({
  useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true }),
}));
vi.mock("@/context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false }) }));
vi.mock("@/hooks/useIssuePlanDocument", () => ({ useIssuePlanDocument: () => ({ data: null }) }));
vi.mock("@/hooks/useStreamlinedUiEnabled", () => ({
  useStreamlinedUiEnabled: () => ({ enabled: true, loaded: true }),
}));
vi.mock("@/lib/router", () => ({
  useLocation: () => ({ pathname: "/issues/issue", hash: "", search: "", key: "test", state: null }),
  Link: ({ to, ...props }: { to: string } & ComponentProps<"a">) => <a href={to} {...props} />,
}));

let container: HTMLDivElement;
let root: Root;
let client: QueryClient;

beforeEach(() => {
  localStorage.clear();
  container = document.createElement("div");
  document.body.append(container);
  root = createRoot(container);
  client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
});

afterEach(() => {
  flushSync(() => root.unmount());
  client.clear();
  container.remove();
  transcripts.clear();
  localStorage.clear();
});

function renderThread(linkedRuns: LinkedRun[], props: Partial<ChatProps> = {}) {
  flushSync(() => root.render(
    <QueryClientProvider client={client}>
      <ThemeProvider><TooltipProvider>
        <TaskChatThread comments={[]} onAdd={async () => {}} linkedRuns={linkedRuns} {...props} />
      </TooltipProvider></ThemeProvider>
    </QueryClientProvider>,
  ));
}

function nativeRun(runId: string, errorCode: string, overrides: Partial<LinkedRun> = {}): LinkedRun {
  return {
    runId, errorCode, status: "failed", runtimeMode: "native", adapterType: "paperclip_runner",
    agentId: "agent-1", agentName: "Runner",
    createdAt: "2026-08-25T18:00:00.000Z", startedAt: "2026-08-25T18:00:00.000Z",
    finishedAt: "2026-08-25T18:00:02.000Z", ...overrides,
  };
}

function answerFooter(label: string) {
  const footers = [...container.querySelectorAll('[data-testid="task-chat-answer-footer"]')].filter(footer =>
    footer.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent?.startsWith(label),
  );
  expect(footers, `answer footer with end state: ${label}`).toHaveLength(1);
  return footers[0]!;
}

function revealDetails(footer: Element) {
  const toggle = footer.querySelector<HTMLButtonElement>('button[aria-expanded="false"]');
  expect(toggle).not.toBeNull();
  flushSync(() => toggle!.click());
  const details = footer.querySelector('[data-testid="task-chat-answer-details"]');
  expect(details).not.toBeNull();
  return details!.textContent;
}

async function retryFrom(footer: Element) {
  const button = footer.querySelector<HTMLButtonElement>('[data-testid="task-chat-run-failed-try-again"]');
  expect(button).not.toBeNull();
  flushSync(() => button!.click());
  await Promise.resolve();
}

function modelInterruption(runId: string, rejectedModel?: string): ChatProps["interruption"] {
  return {
    intentId: null, responsibility: "user", state: "waiting_for_user", nextRetryAt: null,
    canRetry: false, userAction: "choose_model", rejectedModel, sourceRunIds: [runId], observedRunId: runId,
  };
}

// d01412a3cc7b: the completed-run state, details, and retry belong to one answer footer.
describe("TaskChatThread answer footer", () => {
  it.each([
    ["failed", "Run failed"],
    ["interrupted", "Run interrupted"],
    ["timed_out", "Run timed out"],
  ] as const)("keeps a native %s run's visible final response and explains when it ended", (status, label) => {
    const id = `native-${status}`;
    const text = `Final response before ${status}.`;
    transcripts.set(id, [{ kind: "assistant", ts: "2026-08-25T18:00:01.000Z", text, channel: "final" }]);
    renderThread([nativeRun(id, `native_${status}`, { status })]);

    const responses = container.querySelectorAll('[data-testid="task-chat-final-response"]');
    expect(responses).toHaveLength(1);
    expect(responses[0]?.textContent).toContain(text);
    const details = revealDetails(answerFooter(label));
    expect(details).toContain("after returning a final response");
    expect(details).not.toContain("before returning an answer");
    expect(container.textContent).not.toContain("The runner returned no user-facing response.");
  });

  it("does not treat a progress comment as a final response", () => {
    const id = "native-progress-failed";
    const createdAt = new Date("2026-08-25T18:00:01.500Z");
    transcripts.set(id, [{
      kind: "assistant", ts: "2026-08-25T18:00:01.000Z", text: "Still working through the provider request.", channel: "progress",
    }]);
    renderThread([nativeRun(id, "provider_transport_failed", {
      resultJson: { presentationDecision: { schema: "paperclip.run_presentation_decision.v1", chosenSource: "none", commentId: null } },
    })], {
      comments: [{
        id: "progress-comment", companyId: "company-1", issueId: "issue-1", authorType: "agent", authorAgentId: "agent-1",
        authorUserId: null, body: "Progress checkpoint only.", presentation: null, metadata: null, runId: id,
        createdAt, updatedAt: createdAt,
      }],
    });

    expect(revealDetails(answerFooter("Run failed"))).toContain("The runner stopped (provider_transport_failed).");
    expect(container.querySelector('[data-testid="task-chat-final-response"]')).toBeNull();
  });

  it("explains a full sandbox disk without exposing its error code", () => {
    renderThread([nativeRun("native-disk-full", "sandbox_disk_full")], {
      issueStatus: "blocked", onRetryFailedRun: vi.fn(),
    });
    const details = revealDetails(answerFooter("Disk full"));
    expect(details).toContain("Ask the agent to use less disk space");
    expect(details).not.toContain("sandbox_disk_full");
  });

  it("explains a provider usage limit and retries that run from the footer", async () => {
    const onRetryFailedRun = vi.fn();
    renderThread([nativeRun("native-usage-limit", "native_provider_usage_limit")], { issueStatus: "blocked", onRetryFailedRun });
    const footer = answerFooter("Usage limit reached");
    expect(footer.textContent).not.toContain("Run failed");
    const details = revealDetails(footer);
    expect(details).toContain("The model provider has reached its current usage limit. Try again after the limit resets.");
    expect(details).not.toContain("native_provider_usage_limit");
    await retryFrom(footer);
    expect(onRetryFailedRun).toHaveBeenCalledExactlyOnceWith("native-usage-limit");
  });

  it("names the rejected model carried by the task interruption", () => {
    const id = "model-missing";
    renderThread([nativeRun(id, "native_provider_model_rejected", {
      error: "The selected model is not available through the current AI connection. Choose a supported model or a compatible AI connection.",
    })], { interruption: modelInterruption(id, "chaos-missing-model-1234") });

    const details = revealDetails(answerFooter("Model unavailable"));
    expect(details).toContain('The provider rejected the model "chaos-missing-model-1234".');
    expect(details).toContain("Choose a supported model");
  });

  it("offers Try again for a model-unavailable run and retries that run", async () => {
    const id = "model-rejected";
    const onRetryFailedRun = vi.fn();
    renderThread([nativeRun(id, "native_provider_model_rejected", { error: "The selected model is not available." })], {
      issueStatus: "blocked", onRetryFailedRun, interruption: modelInterruption(id, "openrouter/missing"),
    });
    await retryFrom(answerFooter("Model unavailable"));
    expect(onRetryFailedRun).toHaveBeenCalledExactlyOnceWith(id);
  });

  it.each([
    "The 'gpt-6.1-sol' model is not supported when using Codex with a ChatGPT account.",
    "The selected model is not supported by the current ChatGPT connection. Choose a supported model or a compatible AI connection.",
  ])("promotes the model rejection above the generated failure response: %s", (error) => {
    const id = "model-rejected";
    transcripts.set(id, [{
      kind: "run_result", ts: "2026-08-25T18:00:01.000Z", summary: "The Codex run failed before it completed.",
      disposition: "needs_review", objectiveSatisfied: false, verification: [], remainingWork: [], blocker: null, artifacts: [],
    }]);
    renderThread([nativeRun(id, "native_provider_model_rejected", { error })], { interruption: modelInterruption(id) });

    const details = revealDetails(answerFooter("Model unavailable"));
    expect(details).toContain(error);
    expect(details).toContain("clear the task's model override, then retry");
    expect(container.textContent).not.toContain("after returning a final response");
  });

  it("explains what to do when the provider requires approval", () => {
    renderThread([nativeRun("approval-required", "native_provider_approval_required")]);
    expect(revealDetails(answerFooter("Approval required"))).toContain(
      "Review the operation and update the agent's permission setting before retrying",
    );
    expect(container.textContent).not.toContain("The runner stopped");
  });
});

// 7e5e3dcb89c2: Stopped is for a person's Stop, not a reconciliation hold.
describe("TaskChatThread legacy pre-start holds", () => {
  it("groups repeated holds without hiding the run that started or calling it Stopped", () => {
    const heldRun = (runId: string, recoveryActionId: string, startedAt: string | null = null): LinkedRun => ({
      runId, runtimeMode: "legacy", status: "cancelled", errorCode: "execution_reconciliation_required",
      agentId: "agent-1", adapterType: "claude_local", createdAt: "2026-09-10T18:00:00.000Z",
      finishedAt: "2026-09-10T18:00:01.000Z", startedAt, resultJson: { executionWait: { recoveryActionId } },
    });
    renderThread([
      ...Array.from({ length: 100 }, (_, i) => heldRun(`wait-${i}`, "hold-1")),
      heldRun("ran", "hold-1", "2026-09-10T18:00:00.500Z"),
      heldRun("new-hold", "hold-2"),
      heldRun("same-new-hold", "hold-2"),
    ]);

    expect(container.textContent?.match(/Waiting to resume/g)).toHaveLength(2);
    expect(container.textContent).not.toContain("Couldn't start");
    expect(container.textContent).toContain("Couldn't finish");
    expect(container.textContent).not.toContain("Stopped");
  });
});

// Fork: a Stop gives a person's message back to their input box. Where no box took it, it still stands in the thread.
describe("TaskChatThread message that no input box took back", () => {
  const line = "Not read before you stopped. Send it again if you still want it.";
  const at = (second: number) => `2026-08-25T18:00:0${second}.000Z`;
  const message = (id: string, second: number) => ({ id, companyId: "company", issueId: "issue", authorType: "user", authorUserId: "her", authorAgentId: null,
    body: `Check ${id}.`, createdAt: at(second), updatedAt: at(second) }) as unknown as ChatProps["comments"][number];
  const run = (runId: string, second: number, more: object = {}) => nativeRun(runId, "cancelled", { status: "cancelled", createdAt: at(second), startedAt: at(second), finishedAt: at(second + 1), ...more });
  const stopped = run("stopped", 1, { wakeCommentIds: ["April"], resultJson: { personStop: { requestedAt: at(2), userId: "her", returned: ["April"] } } });
  const page = (runs: LinkedRun[], props: Partial<ChatProps> = {}) => {
    renderThread(runs, { issueId: "issue", companyId: "company", currentUserId: "her", comments: [message("April", 0), message("May", 4)], ...props });
    return container.textContent!;
  };

  it("says that it wasn't read, on that message only and to its author only", () => {
    expect(page([stopped]).split(line)).toHaveLength(2);
    expect(container.querySelector('[data-testid="task-chat-not-read"]')!.closest("[data-conversation-message]")!.textContent).toContain("Check April.");
    expect(page([stopped, run("repeat", 3, { retryOfRunId: "stopped", wakeCommentIds: ["April"] })])).toContain(line);
    expect(page([stopped], { currentUserId: "colleague" })).not.toContain(line);
  });

  it("says nothing on the screen that pressed Stop, whose box took it, and says it on another one", async () => {
    const takes = { onRestoreStoppedMessages: async () => true };
    expect(page([stopped], takes)).toContain(line);
    vi.stubGlobal("fetch", async () => new Response("null", { headers: { "content-type": "application/json" } }));
    await heartbeatsApi.cancel("stopped").finally(() => vi.unstubAllGlobals());
    expect(page([stopped], takes)).not.toContain(line);
  });

  it.each([["a later start carries it", [run("next", 5, { wakeCommentIds: ["April"] })], {}],
    ["she pressed Retry", [run("next", 5, { retriedBy: { kind: "person" } })], {}]] as const)("says nothing when %s", (_name, later, props) => {
    expect(page([stopped, ...later], props)).not.toContain(line);
  });
});
