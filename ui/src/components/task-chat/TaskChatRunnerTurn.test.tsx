// @vitest-environment jsdom

import type { ExecutionProjection, IssueThreadInteraction } from "@paperclipai/shared";
import { act } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { queryKeys } from "@/lib/queryKeys";
import { useReasoningDisplay } from "./reasoning-display";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ThemeProvider } from "@/context/ThemeContext";
import { MemoryRouter } from "@/lib/router";
import { TaskChatRunnerTurn } from "./TaskChatRunnerTurn";
import { pendingRunWaitLabel, runWaitLabel } from "@/lib/run-wait-label";
import { TaskChatSessionLogContext } from "./TaskChatSessionLog";
import { TaskChatThreadView } from "./TaskChatThreadView";
import { TaskChatAnswerFooter, TaskChatAnswerNoticeContext } from "./TaskChatAnswerFooter";
import { ExecutionBlockerNotice } from "../ExecutionBlockerNotice";
import { TaskChatRequestHistoryContext } from "./TaskChatComposerTakeoverContext";
import { transcriptToTaskChatItems } from "./transcript-adapter";
import type {
  TaskChatItem,
  TaskChatProviderActivityFamily,
  TaskChatProviderActivityItem,
  TaskChatRuntimeRequestDecision,
  TaskChatRuntimeRequestItem,
} from "./task-chat-model";

describe("TaskChatRunnerTurn", () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });

  afterEach(() => {
    act(() => root.unmount());
    container.remove();
  });

  const render = (
    items: TaskChatItem[],
    status: string | { status: string; finishedAtMs: number | null } = "running",
    runId: string | null = "run-1",
    onRuntimeRequestDecision?: (
      item: TaskChatRuntimeRequestItem,
      decision: TaskChatRuntimeRequestDecision,
    ) => void,
    awaitingContinuation = false,
    continuedAfterSteering = false,
    execution?: ExecutionProjection,
    preparationLabel?: string,
  ) =>
    act(() =>
      root.render(
        <MemoryRouter>
          <ThemeProvider>
            <TaskChatRequestHistoryContext.Provider value="issue-1">
            <TaskChatRunnerTurn
              runId={runId}
              agentName="Runner"
              items={items}
              status={typeof status === "string" ? status : status.status}
              finishedAtMs={typeof status === "string" ? undefined : status.finishedAtMs}
              execution={execution}
              preparationLabel={preparationLabel}
              startedAtMs={runId ? Date.now() - 2_000 : null}
              awaitingContinuation={awaitingContinuation}
              continuedAfterSteering={continuedAfterSteering}
              onRuntimeRequestDecision={onRuntimeRequestDecision}
            />
            </TaskChatRequestHistoryContext.Provider>
          </ThemeProvider>
        </MemoryRouter>,
      ),
    );

  // Keep reason: one footer per answer is the terminal-state presentation contract.
  it.each([
    { name: "finished", status: "succeeded", personStopped: false, label: "Worked for 3m 38s", text: "The changes are ready." },
    { name: "person-stopped", status: "cancelled", personStopped: true, label: "Stopped after 3m 38s", text: "The first part is ready." },
    { name: "failed", status: "failed", personStopped: false, label: "Couldn't finish after 3m 38s", text: "The first part is ready." },
    { name: "empty", status: "succeeded", personStopped: false, label: "Worked for 3m 38s", text: "" },
    { name: "stopped-before-content", status: "cancelled", personStopped: true, label: "Stopped after 3m 38s", text: "" },
  ])("owns the $name end state once in the answer footer", ({ status, personStopped, label, text }) => {
    const start = Date.parse("2026-11-28T10:00:00Z");
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatSessionLogContext.Provider value="run-1">
      <TaskChatRunnerTurn runId="run-1" agentName="Assistant" status={status} personStopped={personStopped}
        startedAtMs={start} finishedAtMs={start + 218_000} items={text ? [{ id: "final", kind: "message", author: "agent", text, channel: "final", completedAtMs: status === "succeeded" ? start + 218_000 : undefined }] : []} />
    </TaskChatSessionLogContext.Provider></ThemeProvider></MemoryRouter>));
    const footer = container.querySelector('[data-testid="task-chat-answer-footer"]');
    expect(footer?.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent).toBe(text || status !== "succeeded" ? label : undefined);
    expect(container.textContent?.split(label)).toHaveLength(text || status !== "succeeded" ? 2 : 1);
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(Boolean(footer?.querySelector('[aria-label="Copy message"]'))).toBe(Boolean(text));
    expect(footer?.querySelector("time")?.getAttribute("dateTime")).toBe(text || status !== "succeeded" ? "2026-11-28T10:03:38.000Z" : undefined);
  });

  it.each([null, "Waiting for your approval."])("gives waiting-on-person answers a neutral ending with summary %s", waitSummary => {
    const items: TaskChatItem[] = [{ id: "tool", kind: "tool", name: "Bash", target: "git status", status: "completed" }];
    const paint = (status: string, waiting = false) => act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatRunnerTurn runId="run-1" agentName="Assistant" status={status} items={items}
        startedAtMs={0} finishedAtMs={4_320_000} awaitingContinuation={waiting}
        continuationLabel={waiting ? "Waiting for your answer." : null} waitSummary={waiting ? waitSummary : null} />
    </ThemeProvider></MemoryRouter>));
    paint("succeeded");
    expect(container.querySelector('[data-testid="task-chat-answer-footer"]')).toBeNull();
    expect(container.querySelector('[aria-label="Copy message"]')).toBeNull();
    paint("succeeded", true);
    const waiting = container.querySelector('[data-testid="task-chat-answer-end-state"]')!;
    expect(waiting.textContent).toBe("Waiting for your answer.");
    expect(waiting.closest(".text-destructive")).toBeNull();
    expect(waiting.classList.contains("truncate")).toBe(false);
    expect(waiting.classList.contains("whitespace-normal")).toBe(true);
    expect(waiting.hasAttribute("title")).toBe(false);
    paint("running");
    expect(container.querySelector('[data-testid="task-chat-answer-footer"]')).toBeNull();
  });

  // Keep reason: this reason preserves an active task pause, not an admitted response wake.
  it("draws a preserved task pause with the stop tone", () => {
    const label = runWaitLabel({ continuation: { kind: "response_wake" } },
      { finalizationReasonCode: "response_wait_pause_preserved" }, [], "run-1");
    act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatRunnerTurn runId="run-1" status="succeeded" awaitingContinuation continuationLabel={label}
        startedAtMs={0} finishedAtMs={20_000}
        items={[{ id: "answer", kind: "message", author: "agent", channel: "final", text: "The first part is ready." }]} />
    </ThemeProvider></MemoryRouter>));
    const line = container.querySelector('[data-testid="task-chat-answer-footer-line"]')!;
    expect(line.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent).toBe("Paused.");
    expect(line.querySelector(".text-destructive")).not.toBeNull();
    expect(container.textContent).not.toContain("Waiting for the next message.");
  });

  // Keep reason: a transcript yield alone cannot identify who owes a response.
  it("does not name a person from a transcript-only yield without an addressee", () => {
    render([{ id: "yield", kind: "protocol", surface: "run_result", disposition: "yielded", summary: "Choose a region.",
      objectiveSatisfied: false, verification: [], remainingWork: [], blocker: null, artifacts: [] }], { status: "succeeded", finishedAtMs: Date.now() });
    expect(container.querySelector('[data-testid="task-chat-answer-footer"]')).toBeNull();
    expect(container.textContent).not.toContain("Waiting for your answer.");
    expect(container.querySelectorAll('[data-testid="task-chat-answer-end-state"]')).toHaveLength(0);
  });

  it.each([false, true])("wraps the complete compact failure with Retry at phone width (recovery=%s)", recovery => {
    container.style.width = "358px";
    const retry = vi.fn();
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const message = recovery
      ? "This conversation paused after a problem on our side. Press Retry to continue."
      : "Couldn’t finish this attempt. Your message is saved.";
    act(() => root.render(<MemoryRouter><ThemeProvider><QueryClientProvider client={client}>
      <TaskChatAnswerNoticeContext.Provider value={{ runId: "run-1", content: <ExecutionBlockerNotice compact
        presentation={{ state: "failed", responsibility: "system", canRetry: true, intentId: null, nextRetryAt: null,
          userAction: null, sourceRunIds: ["run-1"], observedRunId: "run-1" }}
        savedMessageBlocked={!recovery} observedStatus="failed" canRetry onRetry={retry} /> }}>
        <TaskChatRunnerTurn runId="run-1" agentName="Assistant" status="failed" startedAtMs={0} finishedAtMs={218_000}
          items={[{ id: "partial", kind: "message", author: "agent", text: "The first part is ready.", channel: "final" }]} />
      </TaskChatAnswerNoticeContext.Provider>
    </QueryClientProvider></ThemeProvider></MemoryRouter>));
    const footer = container.querySelector('[data-testid="task-chat-answer-footer"]')!;
    const status = footer.querySelector('[role="status"]')!;
    const text = status.querySelector("span")!;
    expect(text.textContent).toBe(message);
    expect(text.classList.contains("truncate")).toBe(false);
    expect(text.classList.contains("whitespace-normal")).toBe(true);
    expect(text.hasAttribute("title")).toBe(false);
    expect(status.classList.contains("flex-wrap")).toBe(true);
    expect(status.classList.contains("text-destructive")).toBe(true);
    expect(status.querySelector("svg")?.classList.contains("lucide-circle-alert")).toBe(true);
    expect(status.querySelector("svg")?.classList.contains("size-3")).toBe(true);
    expect(status.className).not.toMatch(/bg-|rounded|border/);
    expect(footer.querySelector('[data-testid="task-chat-answer-footer-line"]')?.classList.contains("whitespace-nowrap")).toBe(false);
    expect(footer.querySelector("time")).not.toBeNull();
    expect(footer.querySelector('[aria-label="Copy message"]')).not.toBeNull();
    const button = footer.querySelector<HTMLButtonElement>('[data-testid="task-execution-retry"]')!;
    expect(button.textContent).toBe("Retry");
    act(() => button.click());
    expect(retry).toHaveBeenCalledOnce();
    client.clear();
  });

  it.each([
    { failed: true, waiting: false, retry: true, alert: true },
    { failed: true, waiting: false, retry: false, alert: true },
    { failed: false, waiting: true, retry: false, alert: false },
    { failed: true, waiting: true, retry: true, alert: true },
  ])("alerts for every error-toned footer, with or without Retry ($failed/$waiting/$retry)", ({ failed, waiting, retry, alert }) => {
    act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatAnswerFooter failed={failed} waiting={waiting} state={waiting ? "Waiting for your approval." : "Couldn't finish"}
        notice={failed && !waiting ? { id: "failure", kind: "marker", variant: "interrupted", tone: "error", label: "Run failed" } : undefined}
        retry={retry ? <button>Retry</button> : undefined} />
    </ThemeProvider></MemoryRouter>));
    const line = container.querySelector('[data-testid="task-chat-answer-footer-line"]')!;
    const left = line.firstElementChild!;
    expect(left.classList.contains("text-destructive")).toBe(alert);
    expect(left.querySelector("svg.lucide-circle-alert") !== null).toBe(alert);
    expect([...left.querySelectorAll("button")].some(button => button.textContent === "Retry")).toBe(retry);
    expect(left.className).not.toMatch(/bg-|rounded|border/);
  });

  it.each(["marker", "message"] as const)("alerts for a non-retry %s error notice without a failed flag", kind => {
    act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatAnswerFooter state="Couldn't finish" notice={kind === "marker"
        ? { id: "access", kind: "marker", variant: "interrupted", tone: "error", label: "Access denied" }
        : { id: "credential", kind: "message", author: "system", text: "Credential access denied", presentation: { kind: "system_notice", tone: "danger", title: "Credential access denied", detailsDefaultOpen: false } }} />
    </ThemeProvider></MemoryRouter>));
    const left = container.querySelector('[data-testid="task-chat-answer-footer-line"]')!.firstElementChild!;
    expect(left.classList.contains("text-destructive")).toBe(true);
    expect(left.querySelector("svg.lucide-circle-alert")).not.toBeNull();
    expect(left.textContent).not.toContain("Retry");
  });

  it.each([
    { status: "failed", personStopped: false, waiting: false, label: "Couldn't finish after 3m 38s", alert: true },
    { status: "cancelled", personStopped: true, waiting: false, label: "Stopped after 3m 38s", alert: false },
    { status: "succeeded", personStopped: false, waiting: false, label: "Worked for 3m 38s", alert: false },
    { status: "failed", personStopped: false, waiting: true, label: "Couldn't finish after 3m 38s", alert: true },
  ])("keeps a bare $status footer's tone independent of Retry (waiting=$waiting)", ({ status, personStopped, waiting, label, alert }) => {
    act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatRunnerTurn runId="run-1" agentName="Assistant" status={status} personStopped={personStopped}
        startedAtMs={0} finishedAtMs={218_000} items={[]}
        awaitingContinuation={waiting} continuationLabel={waiting ? "Waiting for your answer." : null} waitSummary={waiting ? label : null} />
    </ThemeProvider></MemoryRouter>));
    const footer = container.querySelector('[data-testid="task-chat-answer-footer"]')!;
    if (status === "succeeded") { expect(footer).toBeNull(); return; }
    const left = footer.querySelector('[data-testid="task-chat-answer-footer-line"]')!.firstElementChild!;
    expect(left.textContent).toBe(label);
    expect(left.classList.contains("text-destructive")).toBe(alert);
    expect(left.querySelector("svg.lucide-circle-alert") !== null).toBe(alert);
    expect(left.querySelector("button")).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-answer-details"]')).toBeNull();
  });

  // Keep reason: an ending placed after the work must not leave a second clock on the answer.
  it.each(["failed", "succeeded"])("renders one answer clock with a separate %s ending", status => {
    const start = Date.parse("2026-11-28T12:00:00Z");
    act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatRunnerTurn runId="run-1" status={status} awaitingContinuation continuationLabel="Waiting for your answer."
        startedAtMs={start} finishedAtMs={start + 20_000}
        finalResponse={{ id: "saved", kind: "message", author: "agent", channel: "final", text: "The first part is ready.", timestamp: "12:00 PM", atMs: start + 10_000 }}
        items={[]} />
    </ThemeProvider></MemoryRouter>));
    expect(container.querySelectorAll("time")).toHaveLength(1);
    expect(container.textContent).not.toContain("12:00 PM");
    expect(container.querySelector('[data-testid="task-chat-answer-footer"] [aria-label="Copy message"]')).not.toBeNull();
  });

  // Keep reason: a pending question never replaces a failure or timeout ending.
  it.each(["failed", "timed_out"])("keeps %s red with one retry even after a yield", status => {
    const start = Date.parse("2026-11-28T10:00:00Z");
    act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatRunnerTurn runId="run-1" status={status} awaitingContinuation continuationLabel="Waiting for your answer."
        startedAtMs={start} finishedAtMs={start + 20_000} footerRetry={<button>Try again</button>}
        items={[{ id: "answer", kind: "message", author: "agent", channel: "final", text: "The first part is ready." }]} />
    </ThemeProvider></MemoryRouter>));
    const line = container.querySelector('[data-testid="task-chat-answer-footer-line"]')!;
    expect(line.textContent).toContain("Couldn't finish after 20s");
    expect(line.querySelector(".text-destructive")).not.toBeNull();
    expect(container.textContent).not.toContain("Waiting for your answer.");
    expect([...line.querySelectorAll("button")].filter(button => button.textContent === "Try again")).toHaveLength(1);
  });

  // Keep reason: admission waits can arrive before the run's execution projection refreshes.
  it("keeps the exact interruption's named retry wait without an execution projection", () => {
    expect(pendingRunWaitLabel("failed", null, { state: "retry_scheduled", responsibility: "system", canRetry: false,
      retryWait: { reason: "workspace_busy", message: "Waiting for workspace" }, intentId: null, nextRetryAt: null,
      userAction: null, sourceRunIds: ["run-1"], observedRunId: "run-1" })).toBe("Waiting for workspace");
  });

  // Keep reason: stale retry state cannot grant a user-owned confirmation to a second surface.
  it("does not turn a user-owned stop confirmation into a retry admission wait", () => {
    expect(pendingRunWaitLabel("failed", null, { state: "retry_scheduled", responsibility: "user", canRetry: false,
      retryWait: { reason: "process_identity_missing", message: "Confirm that the previous run stopped." },
      intentId: null, nextRetryAt: null, userAction: "confirm_run_stopped", sourceRunIds: ["run-1"],
      observedRunId: "run-1" })).toBeNull();
  });

  // Keep reason: server-owned waits do not become red endings merely because saved prose exists.
  it.each(["retry_scheduled", "waiting_for_provider"] as const)("keeps a saved answer calm during %s", phase => {
    const execution: ExecutionProjection = { phase, label: phase === "retry_scheduled" ? "Retry scheduled" : "Waiting for the provider",
      cause: "provider_usage_limit", lastConfirmedActivityAt: null, retryAt: null, attempt: 1, maxAttempts: 3,
      recoveryOwner: "agent", nextAction: null, permittedActions: [], predecessorRunId: null, successorRunId: null };
    act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatRunnerTurn runId="run-1" status="failed" execution={execution} startedAtMs={0} finishedAtMs={20_000}
        finalResponse={{ id: "saved", kind: "message", author: "agent", channel: "final", text: "The first part is ready." }}
        items={[]} footerRetry={<button>Try again</button>} />
    </ThemeProvider></MemoryRouter>));
    const line = container.querySelector('[data-testid="task-chat-answer-footer-line"]')!;
    expect(line.textContent).toContain(execution.label);
    expect(line.querySelector(".text-destructive")).toBeNull();
    expect(line.textContent).not.toContain("Try again");
    expect(line.textContent).not.toContain("Waiting for your answer.");
  });

  // Keep reason: continuation kinds identify timers, tasks and agents, not a person.
  it.each([
    ["monitor", "Waiting for the scheduled check."],
    ["same_agent", "Waiting to continue."],
    ["retry", "Waiting to retry."],
    ["delegated_issue", "Waiting for the delegated task."],
    ["case_handoff", "Waiting for the handoff."],
    ["response_wake", null],
  ])("labels only the named continuation kind %s", (kind, expected) => {
    expect(runWaitLabel({ continuation: { kind } }, {}, [], "run-1")).toBe(expected);
  });

  // Keep reason: a question addressed to another person or agent is not the viewer's answer debt.
  it.each([
    [null, null, "Waiting for your answer."],
    ["viewer", null, "Waiting for your answer."],
    ["other-person", null, "Waiting for an answer."],
    [null, "other-agent", "Waiting for another agent."],
  ])("names the saved question's addressee (%s/%s)", (addresseeUserId, addresseeAgentId, expected) => {
    const question = { id: "question", sourceRunId: "run-1", kind: "ask_user_questions", status: "pending",
      addresseeUserId, addresseeAgentId } as IssueThreadInteraction;
    expect(runWaitLabel(null, null, [question], "run-1", "viewer")).toBe(expected);
  });

  // Keep reason: failure disclosures must expand below their unchanged status line.
  it.each(["marker", "message"] as const)("opens %s failure details below the label and flips its chevron", kind => {
    act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatAnswerFooter failed state="Couldn't finish" duration="3m 38s"
        notice={kind === "marker"
          ? { id: "failure", kind: "marker", variant: "interrupted", tone: "error", label: "Run failed", detail: "The provider disconnected." }
          : { id: "failure", kind: "message", author: "system", text: "The provider disconnected.", presentation: { kind: "system_notice", tone: "danger", title: "Run failed", detailsDefaultOpen: false } }}
        retry={<button>Try again</button>} />
    </ThemeProvider></MemoryRouter>));
    const line = container.querySelector('[data-testid="task-chat-answer-footer-line"]')!;
    const toggle = line.querySelector<HTMLButtonElement>('button[aria-expanded]')!;
    const chevron = toggle.querySelector("svg.lucide-chevron-down")!;
    expect(toggle.getAttribute("aria-expanded")).toBe("false");
    expect(chevron.classList.contains("rotate-180")).toBe(false);
    expect(container.querySelector('[data-testid="task-chat-answer-details"]')).toBeNull();
    act(() => toggle.click());
    const details = container.querySelector('[data-testid="task-chat-answer-details"]')!;
    expect(toggle.getAttribute("aria-controls")).toBe(details.id);
    expect(toggle.getAttribute("aria-expanded")).toBe("true");
    expect(chevron.classList.contains("rotate-180")).toBe(true);
    expect(line.compareDocumentPosition(details) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(details.textContent).toContain("The provider disconnected.");
    expect(line.textContent).toContain("Try again");
    act(() => toggle.click());
    expect(toggle.getAttribute("aria-expanded")).toBe("false");
    expect(chevron.classList.contains("rotate-180")).toBe(false);
    expect(container.querySelector('[data-testid="task-chat-answer-details"]')).toBeNull();
  });

  it("alerts for a failed footer offering Retry even without an error notice", () => {
    act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatAnswerFooter failed state="Couldn't finish" retry={<button>Retry</button>} />
    </ThemeProvider></MemoryRouter>));
    const left = container.querySelector('[data-testid="task-chat-answer-footer-line"]')!.firstElementChild!;
    expect(left.classList.contains("text-destructive")).toBe(true);
    expect(left.querySelector("svg.lucide-circle-alert")).not.toBeNull();
    expect(left.querySelector("button")?.textContent).toBe("Retry");
  });

  it.each([false, true].flatMap(recovery => [[false, false], [true, false], [false, true]].map(([canRetry, projectedRetry]) => ({ recovery, canRetry, projectedRetry }))))(
    "keeps a compact failure red and an explicit hold muted without Retry ($recovery/$canRetry/$projectedRetry)", ({ recovery, canRetry, projectedRetry }) => {
    act(() => root.render(<ExecutionBlockerNotice compact
      presentation={{ state: "failed", responsibility: "system", canRetry: projectedRetry, intentId: null, nextRetryAt: null,
        userAction: null, sourceRunIds: ["run-1"], observedRunId: "run-1",
        retryWait: recovery ? undefined : { reason: "dependency_blocked", message: "Waiting for dependency." } }}
      observedStatus="failed" canRetry={canRetry} onRetry={vi.fn()} />));
    const status = container.querySelector('[role="status"]')!;
    // The page's explicit dependency hold is not a failed recovery. Keep its
    // existing neutral treatment; actual failed recovery stays red without Retry.
    expect(status.classList.contains("text-muted-foreground")).toBe(!recovery);
    expect(status.classList.contains("text-destructive")).toBe(recovery);
    expect(Boolean(status.querySelector("svg.lucide-circle-alert"))).toBe(recovery);
    expect(status.querySelector("button")).toBeNull();
  });

  it.each(["retry_scheduled", "waiting_for_user"] as const)("keeps a compact %s notice muted even when Retry is permitted", state => {
    act(() => root.render(<ExecutionBlockerNotice compact
      presentation={{ state, responsibility: "system", canRetry: true, intentId: null,
        nextRetryAt: state === "retry_scheduled" ? "2026-11-29T12:00:00Z" : null,
        userAction: state === "waiting_for_user" ? "question" : null, sourceRunIds: ["run-1"], observedRunId: "run-1" }}
      canRetry onRetry={vi.fn()} />));
    const status = container.querySelector('[role="status"]')!;
    expect(status.classList.contains("text-muted-foreground")).toBe(true);
    expect(status.classList.contains("text-destructive")).toBe(false);
    expect(status.querySelector("svg.lucide-circle-alert")).toBeNull();
  });

  it.each([
    { status: "succeeded", personStopped: false, label: "Worked for 1h 12m" },
    { status: "cancelled", personStopped: true, label: "Stopped after 1h 12m" },
  ])("preserves the one-line $status footer", ({ status, personStopped, label }) => {
    act(() => root.render(<MemoryRouter><ThemeProvider>
      <TaskChatRunnerTurn runId="run-1" agentName="Assistant" status={status} personStopped={personStopped}
        startedAtMs={0} finishedAtMs={4_320_000} items={[]} />
    </ThemeProvider></MemoryRouter>));
    const state = container.querySelector('[data-testid="task-chat-answer-end-state"]')!;
    if (status === "succeeded") { expect(state).toBeNull(); return; }
    expect(state.textContent).toBe(label);
    expect(state.className).toBe("min-w-0 truncate");
    expect(state.getAttribute("title")).toBe(label);
    expect(container.querySelector('[data-testid="task-chat-answer-footer-line"]')?.className).toBe(
      "flex w-full min-w-0 flex-nowrap items-center justify-between gap-2 whitespace-nowrap px-1 text-xs text-muted-foreground");
  });

  it.each([false, true])("wraps a saved waiting answer's label (attached=%s)", attached => {
    container.style.width = "358px";
    const turn = { id: "run-1:turn:0", kind: "turn" as const, standaloneHeader: true, settled: true,
      waitingLabel: "Respond to the pending question to continue. Your message is saved.",
      items: [], summary: { durationLabel: "1h 12m", toolCount: 0, added: 0, removed: 0 } };
    const items: TaskChatItem[] = attached
      ? [{ id: "answer", kind: "message", author: "agent", text: "I need your decision.", attachedTurn: turn }]
      : [turn];
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatThreadView scroll={false} items={items} /></ThemeProvider></MemoryRouter>));
    const label = container.querySelector('[data-testid="task-chat-answer-end-state"]')!;
    expect(label.textContent).toBe(turn.waitingLabel);
    expect(label.classList.contains("truncate")).toBe(false);
    expect(label.classList.contains("whitespace-normal")).toBe(true);
    expect(label.hasAttribute("title")).toBe(false);
  });

  it.each(["Run failed", "Run timed out"])("moves %s and Retry into the run's only ending", noticeLabel => {
    const retry = vi.fn();
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatThreadView scroll={false} onRetryFailedRun={retry} items={[
      { id: "run-1:turn:earlier", kind: "turn", standaloneHeader: true, settled: true, agentName: "Assistant", items: [],
        finalResponse: { id: "first", kind: "message", author: "agent", text: "The first answer." },
        summary: { durationLabel: "10s", toolCount: 0, added: 0, removed: 0, failed: false } },
      { id: "steer", kind: "message", author: "human", text: "Use the existing release." },
      { id: "run-1:turn:0", kind: "turn", standaloneHeader: true, settled: true, agentName: "Assistant", items: [], finishedAtMs: 218_000,
        summary: { durationLabel: "3m 38s", toolCount: 0, added: 0, removed: 0, failed: true } },
      { id: "run-1:failure", kind: "marker", runId: "run-1", variant: "interrupted", tone: "error", label: noticeLabel, detail: "The provider stopped before it could finish.", retryable: true, collapsible: true },
    ]} /></ThemeProvider></MemoryRouter>));
    const label = [...container.querySelectorAll('[data-testid="task-chat-answer-end-state"]')].at(-1)!;
    const footer = label.closest('[data-testid="task-chat-answer-footer"]')!;
    expect(container.querySelectorAll('[data-testid="task-chat-answer-end-state"]')).toHaveLength(2);
    expect(container.querySelectorAll('[data-testid="task-chat-run-failed-try-again"]')).toHaveLength(1);
    expect(container.querySelectorAll('[aria-label="Copy message"]')).toHaveLength(1);
    expect(label.textContent).toBe(`${noticeLabel} after 3m 38s`);
    expect(label.classList.contains("truncate")).toBe(false);
    expect(label.classList.contains("whitespace-normal")).toBe(true);
    expect(label.parentElement?.hasAttribute("title")).toBe(false);
    expect(container.textContent?.split(noticeLabel)).toHaveLength(2);
    expect(container.textContent).not.toContain("Couldn't finish");
    act(() => (label.parentElement as HTMLButtonElement).click());
    expect(footer.querySelector('[data-testid="task-chat-answer-details"]')?.textContent).toContain("The provider stopped before it could finish.");
    act(() => (footer.querySelector('[data-testid="task-chat-run-failed-try-again"]') as HTMLButtonElement).click());
    return vi.waitFor(() => expect(retry).toHaveBeenCalledWith("run-1"));
  });

  it.each([true, false])("keeps failure duration, neutral Retry and timestamp baseline (known=%s)", known => {
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatRunnerTurn runId="run-1" agentName="Assistant"
      status="failed" items={[]} startedAtMs={known ? 0 : null} finishedAtMs={30_000}
      footerNotice={{ id: "failure", kind: "marker", variant: "interrupted", tone: "error", label: "Run failed" }}
      footerRetry={<button data-variant="outline">Try again</button>} />
    </ThemeProvider></MemoryRouter>));
    const footer = container.querySelector('[data-testid="task-chat-answer-footer"]')!;
    expect(footer.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent).toBe(known ? "Run failed after 30s" : "Run failed");
    const line = footer.querySelector('[data-testid="task-chat-answer-footer-line"]')!;
    expect(line.classList.contains("items-baseline")).toBe(true);
    expect(line.firstElementChild?.classList.contains("text-destructive")).toBe(true);
    expect(footer.className).toContain("[&_[data-variant=outline]]:text-foreground");
  });

  it.each(["prose", "tool", "reasoning", "empty"])("reserves the shared footer gap after %s", content => {
    const items: TaskChatItem[] = content === "prose" ? [{ id: "final", kind: "message", author: "agent", text: "Ready.", channel: "final" }]
      : content === "tool" ? [{ id: "tool", kind: "tool", name: "Bash", target: "git status", status: "completed" }]
      : content === "reasoning" ? [{ id: "reason", kind: "thinking", lines: ["Checking the release notes."] }] : [];
    render(items, "succeeded");
    expect(container.querySelector('[data-testid="task-chat-answer-footer"]')).toBeNull();
  });

  it.each(["turn", "attached", "native"])("ends a steered run once below its last answer (%s)", renderer => {
    const items: TaskChatItem[] = [
      { id: "run-1:turn:0", kind: "turn", standaloneHeader: true, historical: true, settled: true, agentName: "Assistant", items: [],
        finalResponse: { id: "first", kind: "message", author: "agent", text: "The first answer.", completedAtMs: 218_000 },
        summary: { durationLabel: "3m 38s", toolCount: 0, added: 0, removed: 0 } },
      { id: "steer", kind: "message", author: "human", text: "Now check the other file." },
      { id: "run-1:turn:1", kind: "turn", standaloneHeader: true, settled: true, agentName: "Assistant", items: [],
        finalResponse: { id: "second", kind: "message", author: "agent", text: "The second answer.", completedAtMs: 4_320_000 },
        summary: { durationLabel: "1h 12m", toolCount: 0, added: 0, removed: 0 } },
    ];
    const renderedItems = renderer === "attached" ? items.map(item => item.kind === "turn" && item.finalResponse
      ? { ...item.finalResponse, attachedTurn: item } : item) : items;
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatThreadView scroll={false} items={renderedItems}
      renderTurn={renderer === "native" ? item => <TaskChatRunnerTurn runId="run-1" agentName={item.agentName}
        status="succeeded" startedAtMs={0} finishedAtMs={4_320_000} items={[]} finalResponse={item.finalResponse} /> : undefined}
    /></ThemeProvider></MemoryRouter>));
    const endings = container.querySelectorAll('[data-testid="task-chat-answer-end-state"]');
    expect([...endings].map(node => node.textContent)).toEqual(["Worked for 3m 38s", "Worked for 1h 12m"]);
    const lastAnswer = [...container.querySelectorAll('[data-testid="task-chat-agent-bubble"]')].find(node => node.textContent?.includes("The second answer."))!;
    expect(lastAnswer.compareDocumentPosition(endings[1]! ) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(container.querySelectorAll('[aria-label="Copy message"]')).toHaveLength(2);
  });

  it("does not lend a later failure notice to earlier successful steering segments", () => {
    act(() => root.render(<MemoryRouter><ThemeProvider><TaskChatAnswerNoticeContext.Provider value={{ runId: "run-1", content: <span>Existing failure wording</span> }}>
      <TaskChatThreadView scroll={false} items={[
        { id: "run-1:turn:0", kind: "turn", standaloneHeader: true, historical: true, settled: true, items: [], summary: { durationLabel: "3m 38s", toolCount: 0, added: 0, removed: 0 } },
        { id: "steer", kind: "message", author: "human", text: "Continue with the other file." },
        { id: "run-1:turn:1", kind: "turn", standaloneHeader: true, settled: true, items: [], summary: { failed: true, durationLabel: "1m", toolCount: 0, added: 0, removed: 0 } },
      ]} />
    </TaskChatAnswerNoticeContext.Provider></ThemeProvider></MemoryRouter>));
    expect([...container.querySelectorAll('[data-testid="task-chat-answer-end-state"]')].map(node => node.textContent))
      .toEqual(["Existing failure wording"]);
  });

  it.each([null, "run-1"].flatMap(runId => [false, true].map(projected => ({ runId, projected }))))(
    "shows Working and Thinking during ordinary admission (runId=$runId, projected=$projected)",
    ({ runId, projected }) => {
      render([], "queued", runId, undefined, false, false, projected ? {
        phase: "queued", label: "Queued", cause: null,
        lastConfirmedActivityAt: null, retryAt: null, attempt: 1, maxAttempts: 3,
        recoveryOwner: null, nextAction: null, permittedActions: ["inspect_run"],
        predecessorRunId: null, successorRunId: null,
      } : undefined);
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent).toContain("Working");
      if (!runId) {
        expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent).toBe("Working");
      }
      const activity = container.querySelector('[data-testid="task-chat-current-activity-label"]');
      expect(activity?.textContent).toBe("Thinking");
      expect(activity?.classList.contains("shimmer-text")).toBe(true);
      expect(container.textContent).not.toContain("Queued");
    },
  );

  it("preserves a specific preparation label before a run ID exists", () => {
    render([], "queued", null, undefined, false, false, undefined, "Preparing workspace");
    expect(container.querySelector('[data-testid="task-chat-current-activity-label"]')?.textContent).toBe("Preparing workspace");
  });

  it.each([
    ["task_drain", "Waiting for maintenance"],
    ["agent_setup_pending", "Waiting for agent setup"],
    ["agent_setup_failed", "Agent setup needs attention"],
    ["server_restarting", "Waiting for server restart"],
    ["previous_run_settling", "Waiting for previous run to stop"],
    ["routine_execution_in_progress", "Waiting for PAP-5656 to finish"],
  ])("shows the server's %s wait while admission is held", (cause, label) => {
    render([], "queued", "run-1", undefined, false, false, {
      phase: "queued", label, cause,
      lastConfirmedActivityAt: null, retryAt: null, attempt: 1, maxAttempts: 3,
      recoveryOwner: null, nextAction: "Starts automatically when maintenance finishes.",
      permittedActions: ["inspect_run"], predecessorRunId: null, successorRunId: null,
    });
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent).toContain(label);
    expect(container.textContent?.split(label)).toHaveLength(2);
    expect(container.querySelector('[data-testid="task-chat-current-activity"]')).toBeNull();
    expect(container.textContent).not.toContain("Thinking");
  });

  it("keeps startup feedback briefly, then says a queued turn with no named hold is waiting to start", () => {
    vi.useFakeTimers();
    try {
      vi.setSystemTime(new Date("2026-11-13T17:39:05Z"));
      render([], "queued");
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent).toContain("Working");
      expect(container.querySelector('[data-testid="task-chat-current-activity-label"]')?.textContent).toBe("Thinking");
      // The fixture's run was queued 2 s before render: the grace ends at +28 s.
      act(() => { vi.advanceTimersByTime(27_000); });
      expect(container.textContent).not.toContain("Waiting to start");
      act(() => { vi.advanceTimersByTime(2_000); });
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent).toContain("Waiting to start");
      expect(container.textContent?.split("Waiting to start")).toHaveLength(2);
      expect(container.querySelector('[data-testid="task-chat-current-activity"]')).toBeNull();
      expect(container.textContent).not.toContain("Working");
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not repeat the agent's waiting line in the turn body", () => {
    // The shared header (rendered by the thread) shows the waiting line; the body adds no second line.
    act(() => root.render(
      <MemoryRouter><ThemeProvider><TaskChatRequestHistoryContext.Provider value="issue-1">
        <TaskChatRunnerTurn runId="run-1" agentName="Runner" items={[]} status="queued" showHeader={false}
          startedAtMs={Date.now() - 2_000} execution={{
            phase: "queued", label: "Waiting for Codie", cause: "agent_at_capacity",
            lastConfirmedActivityAt: null, retryAt: null, attempt: 1, maxAttempts: 3,
            recoveryOwner: null, nextAction: null, permittedActions: ["inspect_run"], predecessorRunId: null, successorRunId: null,
            agentQueue: { agentId: "agent-1", agentName: "Codie", maxConcurrentRuns: 20, runningCount: 20, position: 41, queuedCount: 295 },
          }} />
      </TaskChatRequestHistoryContext.Provider></ThemeProvider></MemoryRouter>,
    ));
    expect(container.textContent).not.toContain("Waiting for Codie");
    expect(container.querySelector('[data-testid="task-chat-current-activity"]')).toBeNull();
  });

  it("does not call a running turn waiting, however long it runs", () => {
    vi.useFakeTimers();
    try {
      render([], "running");
      act(() => { vi.advanceTimersByTime(10 * 60_000); });
      expect(container.textContent).not.toContain("Waiting to start");
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent).toContain("Working");
    } finally {
      vi.useRealTimers();
    }
  });

  const resolvedQuestion = (
    id: string,
    prompt: string,
  ): TaskChatRuntimeRequestItem => ({
    id,
    kind: "protocol",
    surface: "runtime_request",
    runId: "run-1",
    requestId: id,
    requestKind: "user_input",
    turnId: "turn-1",
    requestType: "input",
    status: "resolved",
    prompt: "Codex needs your input.",
    choices: [],
    fields: [],
    questionSet: {
      schema: "paperclip.question_set.v1",
      questions: [
        { id: `${id}-field`, prompt, required: true, answerMode: "text" },
      ],
    },
    response: {
      schema: "paperclip.question_response.v1",
      answers: { [`${id}-field`]: { text: "Answered" } },
    },
  });

  it("shows a stable Working header with Thinking at the turn tail", () => {
    render([], "running");
    expect(container.textContent).toContain("Thinking");
    expect(container.textContent).toContain("Runner");
    expect(
      container.querySelector(
        '[data-testid="task-chat-runner-disclosure-caret"]',
      ),
    ).toBeNull();
    expect(
      container.querySelector(
        '[data-testid="task-chat-current-activity-icon"]',
      ),
    ).toBeNull();
    expect(
      container.querySelector(
        '[data-testid="task-chat-current-activity-label"]',
      )?.textContent,
    ).toBe("Thinking");
    expect(
      container.querySelector('[data-testid="task-chat-current-activity"]')
        ?.tagName,
    ).toBe("DIV");
    expect(
      container.querySelector('[data-testid="task-chat-turn-status-header"]')
        ?.textContent,
    ).toContain("Working for");
    expect(container.textContent).not.toContain("Waiting for transcript");
    const identity = container.querySelector(
      '[data-testid="task-chat-agent-identity"]',
    );
    const status = container.querySelector(
      '[data-testid="task-chat-turn-status-header"]',
    );
    const identityRow = container.querySelector(
      '[data-testid="task-chat-runner-identity-row"]',
    );
    const activity = container.querySelector(
      '[data-testid="task-chat-current-activity"]',
    );
    expect(identity?.parentElement).toBe(identityRow);
    expect(status?.parentElement).toBe(identityRow);
    expect(status?.getAttribute("data-turn-position")).toBe("identity");
    expect(identity?.compareDocumentPosition(activity!)).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING,
    );
    expect(activity?.getAttribute("data-turn-position")).toBe("tail");
    expect(activity?.classList.contains("px-1")).toBe(true);
    expect(activity?.firstElementChild?.hasAttribute("aria-hidden")).toBe(
      false,
    );
  });

  it.each(["reconnecting", "retry_scheduled"] as const)(
    "keeps the active turn and Thinking tail visible with a %s projection",
    (phase) => {
      const execution = { phase } as ExecutionProjection;
      render([], "running", "run-1", undefined, false, false, execution);
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent)
        .toContain("Working for");
      expect(container.querySelector('[data-testid="task-chat-current-activity-label"]')?.textContent)
        .toBe("Thinking");
      render([], "succeeded", "run-1", undefined, false, false, execution);
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent)
        .toContain("Worked");
      expect(container.querySelector('[data-testid="task-chat-current-activity"]')).toBeNull();
      render([], "failed", "run-1", undefined, false, false, execution);
      expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent)
        .toContain("Stopped");
      expect(container.textContent).not.toContain("Reconnecting");
    },
  );

  it.each(["Muse", "Dot"])("shows Waiting for %s until native acceptance, without a Thinking claim", provider => {
    const waiting = { phase: "waiting_for_provider", label: `Waiting for ${provider}` } as ExecutionProjection;
    render([], "running", "run-1", undefined, false, false, waiting);
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent)
      .toContain(`Waiting for ${provider}`);
    const tail = container.querySelector('[data-testid="task-chat-current-activity-label"]');
    expect(tail?.textContent).toBe(`Waiting for ${provider}`);
    expect(tail?.classList.contains("shimmer-text")).toBe(false);
    expect(container.textContent).not.toContain("Working");
    expect(container.textContent).not.toContain("Thinking");

    // Re-render the same live turn after the native acceptance projection changes.
    render([], "running", "run-1", undefined, false, false,
      { phase: "working", label: "Working" } as ExecutionProjection);
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent)
      .toContain("Working for");
    expect(container.querySelector('[data-testid="task-chat-current-activity-label"]')?.textContent)
      .toBe("Thinking");

    // A stale waiting projection must never override a terminal run outcome.
    render([], "failed", "run-1", undefined, false, false, waiting);
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')?.textContent)
      .toContain("Stopped");
    expect(container.querySelector('[data-testid="task-chat-current-activity"]')).toBeNull();
    expect(container.textContent).not.toContain(`Waiting for ${provider}`);
  });

  it("labels the streaming tail as a continuation after steering", () => {
    render([], "running", "run-1", undefined, false, true);

    expect(
      container.querySelector('[data-testid="task-chat-turn-status-header"]')
        ?.textContent,
    ).toContain("Continued after steering · Working for");
  });

  it("renders completed progress exactly once when the live run returns to Thinking", () => {
    const text = "Understood—I’ll use a two-second wait instead.";
    const items = transcriptToTaskChatItems(
      [
        {
          kind: "thinking",
          ts: "2026-09-04T13:39:20.000Z",
          text: "",
          lifecycle: "started",
          channel: "summary",
          itemId: "reasoning-1",
        },
        {
          kind: "thinking",
          ts: "2026-09-04T13:39:20.100Z",
          text: "",
          lifecycle: "completed",
          channel: "summary",
          itemId: "reasoning-1",
        },
        {
          kind: "assistant",
          ts: "2026-09-04T13:39:21.100Z",
          text,
          channel: "progress",
          itemId: "message-1",
        },
      ],
      { runId: "run-1", agentName: "Runner", running: true },
    );

    render(items);

    expect(container.textContent?.split(text)).toHaveLength(2);
    expect(
      container.querySelector('[data-testid="task-chat-phase-interstitial"]')
        ?.textContent,
    ).toContain(text);
    expect(
      container.querySelector('[data-testid="task-chat-live-narration"]'),
    ).toBeNull();
    expect(
      container.querySelector(
        '[data-testid="task-chat-current-activity-label"]',
      )?.textContent,
    ).toBe("Thinking");
  });

  it("keeps progress mounted above its grouped current command", () => {
    render([
      {
        id: "p1",
        kind: "message",
        author: "agent",
        text: "Running the exact command now.",
        interstitial: true,
        channel: "progress",
        streaming: true,
      },
      {
        id: "t1",
        kind: "tool",
        name: "command",
        rawName: "Bash",
        target: "for i in 1 2 3 4; do echo STREAM-$i; done",
        status: "in_progress",
        detail: "STREAM-1\n",
      },
    ]);
    const commentary = container.querySelector('[data-testid="task-chat-phase-interstitial"]');
    const activity = container.querySelector('[data-testid="task-chat-activity-viewport"]');
    expect(commentary?.textContent).toContain("Running the exact command now.");
    expect(activity?.textContent).toContain("Running$ ");
    expect(activity?.textContent).toContain("STREAM-$i");
    expect(container.querySelector('[data-testid="task-chat-current-activity"]')).toBeNull();
    expect(commentary?.compareDocumentPosition(activity!)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);

  });

  it("keeps the timer at the top and moves resumed Thinking below completed activity", () => {
    render([
      {
        id: "commentary",
        kind: "message",
        author: "agent",
        text: "I’ll inspect the workspace.",
        interstitial: true,
        channel: "progress",
      },
      {
        id: "tool",
        kind: "tool",
        name: "Command",
        rawName: "bash",
        status: "completed",
      },
      {
        id: "thinking",
        kind: "thinking",
        lines: [],
        lifecycleOnly: true,
        streaming: true,
      },
    ]);

    const header = container.querySelector('[data-testid="task-chat-turn-status-header"]');
    const activity = container.querySelector('[data-testid="task-chat-activity-viewport"]');
    expect(header?.textContent).toContain("Working for");
    expect(activity?.textContent).toBe("Thinking");
    expect(header?.compareDocumentPosition(activity!)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    expect(container.querySelector('[data-testid="task-chat-current-activity"]')).toBeNull();

  });

  it("keeps earlier commentary mounted when later commentary streams", () => {
    render([
      {
        id: "commentary",
        kind: "message",
        author: "agent",
        text: "I’ll inspect the card.",
        interstitial: true,
        channel: "progress",
        transcriptIndex: 1,
      },
      {
        id: "reasoning",
        kind: "thinking",
        lines: ["The saved preview can be reused."],
        streaming: true,
        channel: "summary",
        transcriptIndex: 2,
      },
    ]);
    expect(
      container.querySelector('[data-testid="task-chat-phase-interstitial"]')
        ?.textContent,
    ).toContain("I’ll inspect the card.");

    render([
      {
        id: "commentary",
        kind: "message",
        author: "agent",
        text: "I’ll inspect the card.",
        interstitial: true,
        channel: "progress",
        transcriptIndex: 1,
      },
      {
        id: "reasoning",
        kind: "thinking",
        lines: ["The saved preview can be reused."],
        streaming: true,
        channel: "summary",
        transcriptIndex: 2,
      },
      {
        id: "commentary-later",
        kind: "message",
        author: "agent",
        text: "I’ve found the rendering seam.",
        interstitial: true,
        channel: "progress",
        transcriptIndex: 3,
      },
    ]);
    const commentary = container.querySelectorAll(
      '[data-testid="task-chat-phase-interstitial"]',
    );
    expect(commentary).toHaveLength(2);
    expect(commentary[0]?.textContent).toContain("I’ll inspect the card.");
    expect(commentary[1]?.textContent).toContain(
      "I’ve found the rendering seam.",
    );
    expect(
      container.querySelector('[data-testid="task-chat-runner-activity-list"]'),
    ).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-thinking-inline"]')?.textContent)
      .toContain("The saved preview can be reused.");
  });

  it("shows all provider-authored reasoning inline without opening activity", () => {
    render([
      {
        id: "reasoning",
        kind: "thinking",
        lines: ["Inspecting the task state.", "Checking the steering path."],
        streaming: true,
        channel: "summary",
        transcriptIndex: 2,
      },
    ]);

    const prose = container.querySelector('[data-testid="task-chat-thinking-inline"]');
    expect(prose?.textContent).toContain("Inspecting the task state.");
    expect(prose?.textContent).toContain("Checking the steering path.");
    expect(prose?.classList.contains("italic")).toBe(true);
    expect(prose?.querySelector("button, ul")).toBeNull();
    expect(
      container.querySelector('[data-testid="task-chat-runner-activity-list"]'),
    ).toBeNull();
  });

  it("keeps a visible fallback when completion tools are filtered before the final reply", () => {
    render([{ id: "finish", kind: "tool", name: "paperclip_finish", status: "in_progress" }]);
    expect(container.querySelector('[data-testid="task-chat-current-activity"]')?.textContent).toContain("Thinking");
    expect(container.querySelector('[data-testid="task-chat-activity-phase"]')).toBeNull();
    render([{ id: "finish-provider", kind: "protocol", surface: "provider_activity", family: "tool_execution", eventType: "tool.execution.started", status: "running", title: "Finish", details: [{ label: "Name", value: "paperclip_finish" }], steps: [], links: [], children: [] }]);
    expect(container.querySelector('[data-testid="task-chat-current-activity"]')?.textContent).toContain("Thinking");
    expect(container.querySelector('[data-testid="task-chat-activity-phase"]')).toBeNull();
  });

  it("surfaces native activity transport failure while retrying", () => {
    act(() =>
      root.render(
        <MemoryRouter>
          <ThemeProvider>
            <TaskChatRunnerTurn
              runId="run-1"
              agentName="Runner"
              items={[]}
              status="running"
              startedAtMs={Date.now() - 2_000}
              activityUnavailable
            />
          </ThemeProvider>
        </MemoryRouter>,
      ),
    );

    expect(
      container.querySelector('[data-testid="task-chat-activity-unavailable"]')
        ?.textContent,
    ).toContain("temporarily unavailable");
  });

  it("starts a separate activity group at every commentary boundary", () => {
    render([
      {
        id: "commentary-one",
        kind: "message",
        author: "agent",
        text: "First phase.",
        interstitial: true,
        channel: "progress",
      },
      {
        id: "tool-one",
        kind: "tool",
        name: "Read",
        rawName: "read_file",
        status: "completed",
      },
      {
        id: "commentary-two",
        kind: "message",
        author: "agent",
        text: "Second phase.",
        interstitial: true,
        channel: "progress",
      },
      {
        id: "tool-two",
        kind: "tool",
        name: "Bash",
        rawName: "bash",
        status: "completed",
      },
    ]);
    const rows = container.querySelectorAll(
      '[data-testid="task-chat-turn-timeline-row"]',
    );
    expect(rows).toHaveLength(2);
    expect(rows[0]?.textContent).toContain("First phase.");
    expect(rows[0]?.textContent).toContain("Read file");
    expect(rows[1]?.textContent).toContain("Second phase.");
    expect(rows[1]?.textContent).toContain("Ran a command");
    act(() =>
      rows[0]
        ?.querySelector<HTMLButtonElement>(
          '[data-testid="task-chat-activity-phase-toggle"]',
        )
        ?.click(),
    );
    expect(
      rows[0]
        ?.querySelector('[data-activity-icon] svg')
        ?.parentElement?.classList.contains("size-5"),
    ).toBe(true);
  });

  it("keeps summary and detail reasoning inline in chronological order", () => {
    render([
      {
        id: "summary",
        kind: "thinking",
        lines: ["Inspect the current card."],
        streaming: false,
        channel: "summary",
        transcriptIndex: 1,
      },
      {
        id: "detail",
        kind: "thinking",
        lines: ["Keep the canonical revision atomic."],
        streaming: true,
        channel: "detail",
        transcriptIndex: 2,
      },
    ]);
    const prose = container.querySelectorAll('[data-testid="task-chat-thinking-inline"]');
    expect(prose).toHaveLength(2);
    expect(prose[0]?.textContent).toContain("Inspect the current card.");
    expect(prose[1]?.textContent).toContain("Keep the canonical revision atomic.");
    expect(container.querySelector('[data-testid="task-chat-activity-phase-toggle"]')).toBeNull();

  });

  it("keeps reasoning on either side of inspectable tool activity", () => {
    render([
      {
        id: "old-reasoning",
        kind: "thinking",
        lines: ["Inspect the current card."],
        streaming: true,
        transcriptIndex: 1,
      },
      {
        id: "read",
        kind: "tool",
        name: "Read files",
        rawName: "Read",
        status: "completed",
      },
      {
        id: "current-reasoning",
        kind: "thinking",
        lines: ["Verify the updated state."],
        streaming: true,
        transcriptIndex: 3,
      },
    ]);

    act(() =>
      container
        .querySelector<HTMLButtonElement>(
          '[data-testid="task-chat-activity-phase-toggle"]',
        )
        ?.click(),
    );

    const prose = container.querySelectorAll('[data-testid="task-chat-thinking-inline"]');
    expect(prose[0]?.textContent).toContain("Inspect the current card.");
    expect(prose[1]?.textContent).toContain("Verify the updated state.");
    const tools = container.querySelector('[data-testid="task-chat-activity-phase"]');
    expect(prose[0]?.compareDocumentPosition(tools!)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    expect(tools?.compareDocumentPosition(prose[1]!)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);

  });

  it("does not let a textless reasoning lifecycle remove sticky commentary", () => {
    render([
      {
        id: "commentary",
        kind: "message",
        author: "agent",
        text: "Old commentary",
        interstitial: true,
        channel: "progress",
        transcriptIndex: 1,
      },
      {
        id: "reasoning",
        kind: "thinking",
        lines: [],
        lifecycleOnly: true,
        streaming: true,
        transcriptIndex: 2,
      },
    ]);
    expect(
      container.querySelector('[data-testid="task-chat-phase-interstitial"]')
        ?.textContent,
    ).toContain("Old commentary");
    expect(
      container.querySelector('[data-testid="task-chat-current-activity"]'),
    ).toBeNull();
    expect(
      container.querySelector(
        '[data-testid="task-chat-activity-viewport"]',
      )?.textContent,
    ).toBe("Thinking");
  });

  it("keeps the within-turn plan in activity history without rendering a Plan document preview", () => {
    const activity: TaskChatProviderActivityItem = {
      id: "live-plan",
      kind: "protocol",
      surface: "provider_activity",
      family: "plan",
      eventType: "plan.updated",
      status: "running",
      title: "Plan",
      details: [{ label: "Revision", value: "4" }],
      steps: [
        {
          id: "one",
          label: "Extract the shared preview",
          status: "in_progress",
        },
      ],
      links: [],
      children: [],
      transcriptIndex: 1,
    };
    render([activity]);
    expect(
      container.querySelector('[data-testid="task-chat-live-plan-preview"]'),
    ).toBeNull();
    const disclosure = container.querySelector<HTMLButtonElement>(
      '[data-testid="task-chat-activity-phase-toggle"]',
    );
    expect(disclosure?.getAttribute("aria-label")).toContain("Expand 1 activity");
    act(() => disclosure?.click());
    const history = container.querySelector(
      '[data-testid="task-chat-runner-activity-list"]',
    );
    expect(history?.textContent).toContain("Updating the plan");
    expect(
      history?.querySelector('[data-activity-family="plan"]'),
    ).not.toBeNull();
    expect(
      history
        ?.querySelector('[data-activity-icon] svg')
        ?.parentElement?.classList.contains("size-5"),
    ).toBe(true);
  });

  it("shows canonical web research as the current Codex-style activity", () => {
    render([
      {
        id: "research-1",
        kind: "protocol",
        surface: "provider_activity",
        family: "research",
        eventType: "research.started",
        status: "running",
        title: "Research",
        summary: "site:openai.com model guide GPT-5.4",
        details: [
          { label: "Query", value: "site:openai.com model guide GPT-5.4" },
        ],
        steps: [],
        links: [],
        children: [],
      },
    ]);

    const activity = container.querySelector(
      '[data-testid="task-chat-activity-viewport"]',
    );
    expect(activity?.textContent).toContain("Searching the web");
    expect(activity?.textContent).toContain(
      "site:openai.com model guide GPT-5.4",
    );
    expect(activity?.querySelector("[data-activity-family]")?.getAttribute("data-activity-family")).toBe("research");
  });

  it("has a purpose-built current-activity presentation for every provider family", () => {
    const cases: Array<{
      family: TaskChatProviderActivityFamily;
      eventType: string;
      status: TaskChatProviderActivityItem["status"];
      expected: string;
      details?: TaskChatProviderActivityItem["details"];
    }> = [
      {
        family: "plan",
        eventType: "plan.updated",
        status: "running",
        expected: "Updating the plan",
      },
      {
        family: "tool_execution",
        eventType: "tool.execution.started",
        status: "running",
        expected: "Running an unnamed tool",
      },
      {
        family: "research",
        eventType: "research.started",
        status: "running",
        expected: "Searching the web",
        details: [{ label: "Action", value: "search" }],
      },
      {
        family: "delegation",
        eventType: "delegation.started",
        status: "running",
        expected: "Starting a subagent",
        details: [{ label: "Action", value: "spawn" }],
      },
      {
        family: "model_identity",
        eventType: "model.route.changed",
        status: "informational",
        expected: "Switched models",
      },
      {
        family: "context",
        eventType: "context.compacted",
        status: "completed",
        expected: "Compacted context",
      },
      {
        family: "artifact",
        eventType: "artifact.generated",
        status: "running",
        expected: "Generating an artifact",
      },
      {
        family: "review",
        eventType: "review.mode.changed",
        status: "informational",
        expected: "Entered review mode",
        details: [{ label: "State", value: "entered" }],
      },
      {
        family: "hook",
        eventType: "hook.started",
        status: "running",
        expected: "Running a hook",
      },
      {
        family: "memory",
        eventType: "memory.citation.referenced",
        status: "informational",
        expected: "Referenced memory",
      },
      {
        family: "safety",
        eventType: "safety.review.started",
        status: "running",
        expected: "Auto-reviewing",
      },
      {
        family: "terminal",
        eventType: "terminal.input.sent",
        status: "informational",
        expected: "Sent terminal input",
      },
      {
        family: "wait",
        eventType: "wait.started",
        status: "running",
        expected: "Waiting",
      },
      {
        family: "provider_notice",
        eventType: "provider.notice.recorded",
        status: "informational",
        expected: "Provider notice",
      },
    ];

    expect(cases.map((entry) => entry.family)).toEqual([
      "plan",
      "tool_execution",
      "research",
      "delegation",
      "model_identity",
      "context",
      "artifact",
      "review",
      "hook",
      "memory",
      "safety",
      "terminal",
      "wait",
      "provider_notice",
    ] satisfies TaskChatProviderActivityFamily[]);

    for (const entry of cases) {
      render([
        {
          id: `provider-${entry.family}`,
          kind: "protocol",
          surface: "provider_activity",
          family: entry.family,
          eventType: entry.eventType,
          status: entry.status,
          title: entry.family,
          details: entry.details ?? [],
          steps: [],
          links: [],
          children: [],
        },
      ]);
      const activity = container.querySelector(
        '[data-testid="task-chat-activity-viewport"]',
      );
      expect(activity?.querySelector("[data-activity-family]")?.getAttribute("data-activity-family"), entry.family).toBe(
        entry.family,
      );
      expect(activity?.textContent, entry.family).toContain(entry.expected);
    }
  });

  it("shows provider failures and interruptions instead of a successful past-tense label", () => {
    const provider = (
      status: "failed" | "interrupted",
    ): TaskChatProviderActivityItem => ({
      id: `research-${status}`,
      kind: "protocol",
      surface: "provider_activity",
      family: "research",
      eventType: "research.completed",
      status,
      title: "Research",
      details: [],
      steps: [],
      links: [],
      children: [],
    });
    render([provider("failed")]);
    expect(
      container.querySelector('[data-testid="task-chat-activity-viewport"]')
        ?.textContent,
    ).toContain("Web search failed");
    render([provider("interrupted")]);
    expect(
      container.querySelector('[data-testid="task-chat-activity-viewport"]')
        ?.textContent,
    ).toContain("Web search stopped");
  });

  it("surfaces workspace changes and file references as current activity", () => {
    render([
      {
        id: "workspace-change",
        kind: "protocol",
        surface: "workspace_change",
        changeSetId: "change-1",
        revision: 1,
        source: "harness_reported",
        complete: false,
        files: [],
        totals: { files: 2, additions: 3, deletions: 1 },
        patchArtifactRef: null,
      },
    ]);
    const card = container.querySelector(
      '[data-testid="task-chat-workspace-change"]',
    );
    expect(card).not.toBeNull();
    expect(
      card?.closest('[data-testid="task-chat-activity-phase"]'),
    ).toBeNull();

    render([
      {
        id: "workspace-file",
        kind: "protocol",
        surface: "workspace_file",
        referenceId: "file-1",
        source: "runner_verified",
        path: "ui/src/App.tsx",
        displayName: "App.tsx",
        mediaType: "text/typescript",
        presentation: "code",
        line: 42,
        preview: null,
        previewTruncated: false,
      },
    ]);
    const activity = container.querySelector(
      '[data-testid="task-chat-activity-viewport"]',
    );
    expect(activity?.textContent).toContain("Referenced a file");
    expect(activity?.textContent).toContain("ui/src/App.tsx:42");
    const icon = activity?.querySelector(
      '[data-activity-icon] svg',
    );
    expect(icon).not.toBeNull();
    expect(icon?.parentElement?.classList.contains("size-5")).toBe(true);
    expect(icon?.parentElement?.classList.contains("justify-center")).toBe(
      true,
    );
  });

  it("streams the final response in its durable slot and settles the disclosure", () => {
    render(
      [
        {
          id: "p1",
          kind: "message",
          author: "agent",
          text: "Checking.",
          interstitial: true,
          channel: "progress",
        },
        {
          id: "f1",
          kind: "message",
          author: "agent",
          authorName: "Runner",
          text: "Completed successfully.",
          channel: "final",
          streaming: true,
        },
      ],
      { status: "succeeded", finishedAtMs: Date.now() },
    );
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]')
        ?.textContent,
    ).toContain("Completed successfully.");
    expect(
      container.querySelectorAll('[data-testid="task-chat-agent-avatar"]'),
    ).toHaveLength(1);
    expect(
      container.querySelector('[data-testid="task-chat-answer-end-state"]')
        ?.textContent,
    ).toBeUndefined();
    expect(
      container.querySelector('[data-testid="task-chat-phase-interstitial"]')
        ?.textContent,
    ).toContain("Checking.");
  });

  it("collapses progress text repeated verbatim by the final response", () => {
    const repeated = "BASELINE-DONE";
    render(
      [
        {
          id: "progress",
          kind: "message",
          author: "agent",
          text: repeated,
          interstitial: true,
          channel: "progress",
        },
        {
          id: "tool",
          kind: "tool",
          name: "Command",
          status: "completed",
        },
        {
          id: "final",
          kind: "message",
          author: "agent",
          text: repeated,
          channel: "final",
        },
      ],
      "succeeded",
    );

    expect(container.textContent?.split(repeated)).toHaveLength(2);
    expect(
      container.querySelector('[data-testid="task-chat-phase-interstitial"]'),
    ).toBeNull();
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]')
        ?.textContent,
    ).toContain(repeated);
  });

  it("clears provider wait prose when the run is accepted as yielded", () => {
    const providerWait: TaskChatItem = {
      id: "provider-wait",
      kind: "message",
      author: "agent",
      authorName: "Runner",
      text: "Waiting for Review browser RTS plan.",
      channel: "final",
      streaming: false,
    };
    render([providerWait], "succeeded");
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]'),
    ).not.toBeNull();

    render(
      [
        providerWait,
        {
          id: "result",
          kind: "protocol",
          surface: "run_result",
          disposition: "yielded",
          summary: "Waiting for Review browser RTS plan.",
          objectiveSatisfied: false,
          verification: [],
          remainingWork: [],
          blocker: null,
          artifacts: [],
        },
      ],
      "succeeded",
    );

    expect(
      container.querySelector('[data-testid="task-chat-final-response"]'),
    ).toBeNull();
  });

  it("clears provider wait prose as soon as interaction authority is known", () => {
    const providerWait: TaskChatItem = {
      id: "provider-wait-before-result",
      kind: "message",
      author: "agent",
      authorName: "Runner",
      text: "Waiting for structured input.",
      channel: "final",
      streaming: false,
    };
    render([providerWait], "running");
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]'),
    ).not.toBeNull();

    render([providerWait], "running", "run-1", undefined, true);
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]'),
    ).toBeNull();
  });

  it("waits for settlement before using a structured result fallback", () => {
    const items: TaskChatItem[] = [
      {
        id: "result",
        kind: "protocol",
        surface: "run_result",
        disposition: "done",
        summary: "Structured fallback.",
        objectiveSatisfied: true,
        verification: [],
        remainingWork: [],
        blocker: null,
        artifacts: [],
      },
    ];

    render(items, "running");

    expect(
      container.querySelector('[data-testid="task-chat-final-response"]'),
    ).toBeNull();
  });

  it("lets a shorter provider final replace a structured result fallback", () => {
    const result: TaskChatItem = {
      id: "result",
      kind: "protocol",
      surface: "run_result",
      disposition: "done",
      summary: "A much longer structured summary fallback.",
      objectiveSatisfied: true,
      verification: [],
      remainingWork: [],
      blocker: null,
      artifacts: [],
    };

    render([result], "succeeded");
    expect(container.textContent).toContain(
      "A much longer structured summary fallback.",
    );

    render(
      [
        result,
        {
          id: "provider-final",
          kind: "message",
          author: "agent",
          text: "Done.",
          channel: "final",
          streaming: false,
        },
      ],
      "succeeded",
    );

    expect(
      container.querySelector('[data-testid="task-chat-final-response"]')
        ?.textContent,
    ).toContain("Done.");
    expect(container.textContent).not.toContain(
      "A much longer structured summary fallback.",
    );
  });

  it("stores Inline / Folded per viewer and updates mounted reasoning", () => {
    const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity, retry: false } } });
    client.setQueryData(queryKeys.auth.session, { user: { id: "reasoning-viewer-a" } });
    localStorage.setItem("paperclip.reasoning-display.reasoning-viewer-a", "folded");
    localStorage.setItem("paperclip.reasoning-display.reasoning-viewer-b", "folded");
    function Preference() {
      const preference = useReasoningDisplay("paperclip_runner");
      return <button data-testid="reasoning-preference" onClick={() => preference.setDisplay("inline")}>{preference.display}</button>;
    }
    const show = () => act(() => root.render(<QueryClientProvider client={client}><MemoryRouter><ThemeProvider>
      <Preference /><TaskChatRunnerTurn status="running" startedAtMs={null} items={[
        { id: "reason", kind: "thinking", lines: ["Visible provider reasoning."], streaming: true },
      ]} />
    </ThemeProvider></MemoryRouter></QueryClientProvider>));
    show();
    expect(container.querySelector('[data-testid="task-chat-thinking-inline"]')).toBeNull();
    act(() => container.querySelector<HTMLButtonElement>('[data-testid="reasoning-preference"]')!.click());
    expect(container.querySelector('[data-testid="task-chat-thinking-inline"]')?.textContent).toContain("Visible provider reasoning.");
    expect(localStorage.getItem("paperclip.reasoning-display.reasoning-viewer-a")).toBe("inline");
    act(() => client.setQueryData(queryKeys.auth.session, { user: { id: "reasoning-viewer-b" } }));
    show();
    expect(container.querySelector('[data-testid="task-chat-thinking-inline"]')).toBeNull();
    expect(localStorage.getItem("paperclip.reasoning-display.reasoning-viewer-b")).toBe("folded");
    client.clear();
  });

  it("retains inline reasoning after the turn settles", () => {
    render(
      [
        {
          id: "reasoning",
          kind: "thinking",
          lines: ["Provider-authored trace"],
          channel: "summary",
          transcriptIndex: 1,
        },
      ],
      { status: "succeeded", finishedAtMs: Date.now() },
    );
    expect(
      container.querySelector('[data-testid="task-chat-live-narration"]'),
    ).toBeNull();
    expect(
      container.querySelector('[data-testid="task-chat-answer-end-state"]')
        ?.textContent,
    ).toBeUndefined();
    expect(
      container.querySelector('[data-testid="task-chat-thinking-inline"]')
        ?.textContent,
    ).toContain("Provider-authored trace");
  });

  it("keeps final text mounted through a transient replay gap", () => {
    render([
      {
        id: "f1",
        kind: "message",
        author: "agent",
        authorName: "Runner",
        text: "Completed successfully.",
        channel: "final",
        streaming: true,
      },
    ]);
    render([
      { id: "t1", kind: "tool", name: "Paperclip_finish", status: "completed" },
    ]);

    expect(
      container.querySelector('[data-testid="task-chat-final-response"]')
        ?.textContent,
    ).toContain("Completed successfully.");
    expect(
      container.querySelectorAll('[data-testid="task-chat-final-response"]'),
    ).toHaveLength(1);
  });

  it("clears replay-latched final text when the next run takes over the lane", () => {
    render(
      [
        {
          id: "f1",
          kind: "message",
          author: "agent",
          authorName: "Runner",
          text: "First answer.",
          channel: "final",
        },
      ],
      "running",
      "run-1",
    );
    render([], "running", "run-2");

    expect(container.textContent).not.toContain("First answer.");
    expect(
      container.querySelector('[data-testid="task-chat-current-activity"]')
        ?.textContent,
    ).toContain("Thinking");
  });

  it("omits runner lifecycle and token noise while preserving useful history", () => {
    render([
      {
        id: "session",
        kind: "marker",
        variant: "session_start",
        label: "Session started",
        detail: "session-id",
      },
      {
        id: "start",
        kind: "marker",
        variant: "turn_boundary",
        label: "Turn started",
      },
      {
        id: "usage",
        kind: "usage",
        usage: {
          used: 10_520,
          size: 0,
          inputTokens: 10_254,
          outputTokens: 266,
        },
      },
      {
        id: "tool",
        kind: "tool",
        name: "Paperclip_finish",
        rawName: "paperclip_finish",
        target: "reportedWorkDisposition: done",
        status: "completed",
      },
      {
        id: "interrupt",
        kind: "marker",
        variant: "interrupted",
        label: "Interrupted",
      },
      {
        id: "complete",
        kind: "marker",
        variant: "turn_boundary",
        label: "Turn completed",
      },
    ]);

    expect(container.textContent).not.toContain("Paperclip_finish");
    expect(container.textContent).toContain("Interrupted");
    expect(container.textContent).not.toContain("Session started");
    expect(container.textContent).not.toContain("Turn started");
    expect(container.textContent).not.toContain("Turn completed");
    expect(container.textContent).not.toContain("10,520");
    act(() =>
      container
        .querySelector<HTMLButtonElement>(
          '[data-testid="task-chat-activity-phase-toggle"]',
        )
        ?.click(),
    );
    expect(
      container
        .querySelector('[data-activity-icon] svg')
        ?.parentElement?.classList.contains("size-5"),
    ).toBe(true);
  });

  it("keeps a compact pending runtime entry without duplicating composer controls", async () => {
    const onDecision = vi.fn();
    render(
      [
        {
          id: "request",
          kind: "protocol",
          surface: "runtime_request",
          runId: "run-1",
          requestId: "request-1",
          requestKind: "command_approval",
          turnId: "turn-1",
          requestType: "permission",
          status: "pending",
          prompt: "Allow command?",
          choices: [{ key: "accept", label: "Allow once" }],
          fields: [],
        },
      ],
      "running",
      "run-1",
      onDecision,
    );

    expect(
      container.querySelector(
        '[data-testid="task-chat-runtime-request-marker"]',
      ),
    ).toBeNull();
    expect(
      container.querySelector('[data-testid="task-chat-runtime-request"]'),
    ).toBeNull();
    expect(container.querySelector('[data-testid="task-chat-pending-runtime-request"]')?.textContent).toContain("Allow command?");
    expect(onDecision).not.toHaveBeenCalled();
  });

  it("keeps a resolved question as a compact expandable receipt outside folded activity", () => {
    render(
      [
        {
          id: "resolved-request",
          kind: "protocol",
          surface: "runtime_request",
          runId: "run-1",
          requestId: "request-1",
          requestKind: "runtime",
          turnId: "turn-1",
          requestType: "input",
          status: "resolved",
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
                answerMode: "text",
              },
            ],
          },
          response: {
            schema: "paperclip.question_response.v1",
            answers: { goal: { text: "Serve a small JSON API." } },
          },
        },
      ],
      "succeeded",
    );

    const receipt = container.querySelector<HTMLDetailsElement>(
      '[data-testid="task-chat-runtime-request"]',
    );
    const history = receipt?.querySelector(
      '[data-testid="task-chat-runtime-request-history"]',
    );
    expect(receipt?.open).toBe(false);
    expect(receipt?.querySelector("summary")?.textContent).toBe(
      "Questions answered",
    );
    expect(history?.closest(".tc-turn-fold")).toBeNull();
    expect(history?.textContent).toContain("What should the server do?");
    expect(history?.textContent).toContain("Serve a small JSON API.");
  });

  it("renders the DOT-217 mixed turn in exact transcript order", () => {
    render(
      [
        {
          id: "commentary-1",
          kind: "message",
          author: "agent",
          text: "I’ll inspect the workspace first.",
          interstitial: true,
          channel: "progress",
        },
        {
          id: "tool-1",
          kind: "tool",
          name: "Read",
          rawName: "read_file",
          status: "completed",
        },
        {
          id: "tool-2",
          kind: "tool",
          name: "Read",
          rawName: "read_file",
          status: "completed",
        },
        {
          id: "commentary-2",
          kind: "message",
          author: "agent",
          text: "I need the first product choices.",
          interstitial: true,
          channel: "progress",
        },
        resolvedQuestion("questions-1", "Which core loop?"),
        {
          id: "commentary-3",
          kind: "message",
          author: "agent",
          text: "Now I’ll pin down the simulation.",
          interstitial: true,
          channel: "progress",
        },
        {
          id: "tool-3",
          kind: "tool",
          name: "Search",
          rawName: "web_search",
          status: "completed",
        },
        resolvedQuestion("questions-2", "How should time work?"),
        {
          id: "commentary-4",
          kind: "message",
          author: "agent",
          text: "The final implementation shape is clear.",
          interstitial: true,
          channel: "progress",
        },
        {
          id: "tool-4",
          kind: "tool",
          name: "Bash",
          rawName: "bash",
          status: "completed",
        },
        {
          id: "final",
          kind: "message",
          author: "agent",
          text: "The plan is ready.",
          channel: "final", completedAtMs: Date.now(),
        },
      ],
      { status: "succeeded", finishedAtMs: Date.now() },
    );

    const timeline = container.querySelector(
      '[data-testid="task-chat-turn-timeline"]',
    );
    const rows = Array.from(
      timeline?.querySelectorAll(
        '[data-testid="task-chat-turn-timeline-row"]',
      ) ?? [],
    );
    expect(rows.map((row) => row.getAttribute("data-timeline-row-id"))).toEqual(
      [
        "commentary-1:phase",
        "commentary-2:phase",
        "questions-1",
        "commentary-3:phase",
        "questions-2",
        "commentary-4:phase",
      ],
    );
    expect(rows[0]?.textContent).toContain("Read file");
    expect(rows[2]?.textContent).toContain("Questions answered");
    expect(rows[3]?.textContent).toContain("Searched the web");
    expect(rows[5]?.textContent).toContain("Ran commands");
    const worked = container.querySelector(
      '[data-testid="task-chat-answer-footer"]',
    );
    const identityRow = container.querySelector(
      '[data-testid="task-chat-runner-identity-row"]',
    );
    const identity = container.querySelector(
      '[data-testid="task-chat-agent-identity"]',
    );
    const final = container.querySelector(
      '[data-testid="task-chat-final-response"]',
    );
    expect(container.querySelector('[data-testid="task-chat-turn-status-header"]')).toBeNull();
    expect(worked?.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent).toContain("Worked for");
    expect(identity?.parentElement).toBe(identityRow);
    expect(identityRow?.classList.contains("items-center")).toBe(true);
    expect(worked?.classList.contains("border-b")).toBe(false);
    expect(final!.compareDocumentPosition(worked!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(timeline?.compareDocumentPosition(final!)).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING,
    );
  });

  it("expands a grouped live phase without hiding its commentary", () => {
    render([
      {
        id: "thinking-empty",
        kind: "thinking",
        lines: [],
        streaming: false,
        lifecycleOnly: true,
      },
      {
        id: "commentary",
        kind: "message",
        author: "agent",
        text: "Checking the current implementation.",
        interstitial: true,
        channel: "progress",
      },
      {
        id: "tool",
        kind: "tool",
        name: "Read",
        rawName: "read_file",
        target: "ui/src/App.tsx",
        status: "completed",
        detail: "export function App() {}",
      },
    ]);

    const disclosure = container.querySelector<HTMLButtonElement>(
      '[data-testid="task-chat-activity-phase-toggle"]',
    );
    expect(disclosure?.getAttribute("aria-expanded")).toBe("false");
    expect(
      container.querySelectorAll('[data-testid="task-chat-thinking"]'),
    ).toHaveLength(0);

    act(() => disclosure?.click());

    expect(disclosure?.getAttribute("aria-expanded")).toBe("true");
    expect(
      container.querySelector('[data-testid="task-chat-runner-activity-list"]'),
    ).not.toBeNull();
    expect(
      container.querySelector('[data-testid="task-chat-phase-interstitial"]')
        ?.textContent,
    ).toContain("Checking the current implementation.");
    expect(container.textContent).toContain("ui/src/App.tsx");
  });

  it("preserves an open phase while the live run becomes terminal", () => {
    const items: TaskChatItem[] = [
      {
        id: "tool",
        kind: "tool",
        name: "Search",
        rawName: "web_search",
        target: "smoked pork shoulder",
        status: "in_progress",
      },
    ];
    render(items);
    const disclosure = container.querySelector<HTMLButtonElement>(
      '[data-testid="task-chat-activity-phase-toggle"]',
    );
    act(() => disclosure?.click());
    expect(disclosure?.getAttribute("aria-expanded")).toBe("true");

    render(
      [{ ...items[0], kind: "tool", status: "completed" } as TaskChatItem],
      "succeeded",
    );

    const settled = container.querySelector<HTMLButtonElement>(
      '[data-testid="task-chat-activity-phase-toggle"]',
    );
    expect(settled?.getAttribute("aria-expanded")).toBe("true");
    expect(container.querySelector('[data-testid="task-chat-answer-end-state"]')?.textContent ?? "").toBe("");
    render(
      [{ ...items[0], kind: "tool", status: "completed" } as TaskChatItem],
      { status: "succeeded", finishedAtMs: Date.now() },
    );
    expect(container.querySelector('[data-testid="task-chat-answer-footer"]')).toBeNull();
  });

  it("resets phase disclosure state when a different run takes over", () => {
    const items: TaskChatItem[] = [
      {
        id: "tool",
        kind: "tool",
        name: "Read",
        rawName: "read_file",
        target: "ui/src/App.tsx",
        status: "completed",
      },
    ];
    render(items, "running", "run-1");
    act(() =>
      container
        .querySelector<HTMLButtonElement>(
          '[data-testid="task-chat-activity-phase-toggle"]',
        )
        ?.click(),
    );
    expect(
      container
        .querySelector('[data-testid="task-chat-activity-phase-toggle"]')
        ?.getAttribute("aria-expanded"),
    ).toBe("true");

    render(items, "running", "run-2");

    expect(
      container
        .querySelector('[data-testid="task-chat-activity-phase-toggle"]')
        ?.getAttribute("aria-expanded"),
    ).toBe("false");
  });

  it("renders a failed terminal disclosure without treating prose as status authority", () => {
    render(
      [
        {
          id: "final",
          kind: "message",
          author: "agent",
          text: "I finished the draft.",
          channel: "final",
        },
        {
          id: "tool",
          kind: "tool",
          name: "Command",
          rawName: "bash",
          target: "pnpm test",
          status: "failed",
        },
      ],
      "failed",
    );

    expect(
      container.querySelector('[data-testid="task-chat-turn-status-header"]')
        ?.textContent,
    ).toContain("Stopped after");
    expect(
      container.querySelector('[data-testid="task-chat-final-response"]')
        ?.textContent,
    ).toContain("I finished the draft.");
  });
});
