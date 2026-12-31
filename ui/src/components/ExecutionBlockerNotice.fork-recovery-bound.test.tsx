// @vitest-environment jsdom
// Fork-only: a saved-work recovery in progress names when its retry window ends, never a time already past,
// and no Retry advice shows without Retry.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ExecutionBlocker, TaskInterruptionPresentation } from "@paperclipai/shared";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
import { formatTaskChatTimestamp } from "./task-chat/task-chat-adapter";

const inMinutes = (minutes: number) => new Date(Date.now() + minutes * 60_000).toISOString();
const recovering = (waitUntil: string, patch: Partial<ExecutionBlocker> = {}): ExecutionBlocker => ({
  recoveryActionId: "action-1", runId: "run-1", agentId: "agent-1", cause: "native_workspace_sync_out_retry_exhausted",
  nextAction: "Recovering saved work…", runStatus: "failed", canContinue: false, canRetry: false, savedMessageCount: 1,
  workspaceRecovery: { status: "recovering", stage: "restoring_files", canRetry: false, message: "Recovering saved work…", waitUntil },
  ...patch,
});
const pausedConversation: TaskInterruptionPresentation = { intentId: null, responsibility: "system", state: "failed", canRetry: false,
  nextRetryAt: null, userAction: null, sourceRunIds: ["run-1"], observedRunId: "run-1" };

describe("saved-work recovery stop time", () => {
  let root: Root, container: HTMLDivElement;
  beforeEach(() => { container = document.createElement("div"); document.body.append(container); root = createRoot(container); });
  afterEach(async () => { await act(async () => root.unmount()); container.remove(); });
  const status = () => container.querySelector('[role="status"]')?.textContent ?? "";
  const render = (props: Partial<Parameters<typeof ExecutionBlockerNotice>[0]>) => act(async () => root.render(<MemoryRouter>
    <ExecutionBlockerNotice presentation={null} canRetry onRetry={vi.fn()} {...props} />
  </MemoryRouter>));

  it("says nothing of a reply being prepared while the server still owes the start after a crash", async () => {
    const words = "Your message is waiting until the last turn is saved. This can take up to 20 minutes. Your agent answers after that. You don't need to do anything.";
    const blocker = recovering(inMinutes(20), { cause: "native_provider_process_crashed", nextAction: words, workspaceRecovery: undefined });
    await render({ conversationMode: true, observedStatus: "failed", blocker, presentation: { ...pausedConversation, state: "working", observedRunStatus: "failed", observedRunStartOwed: true } });
    expect(status()).toBe(words);
    await render({ conversationMode: true, observedStatus: "failed", blocker, presentation: { ...pausedConversation, state: "working", observedRunStatus: "failed" } });
    expect(status(), "as before elsewhere").toContain("Preparing your reply…");
  });

  it("asks nobody for a message while theirs waits: the files are recovered and the next reply is on its way", async () => {
    const words = "Saved work recovered. Send a message to continue.";
    const blocker = (savedMessageCount: number): ExecutionBlocker => ({ recoveryActionId: "action-1", runId: "run-1", agentId: "agent-1",
      cause: "native_continuation_requires_reconciliation", nextAction: words, runStatus: "cancelled", canContinue: false, canRetry: false, savedMessageCount,
      workspaceRecovery: { status: "recovered", stage: "saving_receipts", canRetry: false, message: words } });
    const afterInterrupt = { conversationMode: true, observedStatus: "cancelled", observedErrorCode: "operator_interrupted",
      presentation: { ...pausedConversation, state: "working", observedRunStatus: "cancelled" },
      queuedMessageWait: { reason: "interrupt_handoff", message: "Sending your messages." } } as const;
    await render({ ...afterInterrupt, blocker: blocker(1) });
    expect(status()).toMatch(/^Saved work recovered\.\s*Preparing your reply…$/);
    await render({ ...afterInterrupt, queuedMessageWait: undefined, blocker: blocker(0) });
    expect(status(), "with none waiting it still says what to do").toContain("Send a message to continue.");
  });

  it("names when the retry window ends while files are recovered for a required repair", async () => {
    const waitUntil = inMinutes(20);
    await render({ blocker: recovering(waitUntil, { workspaceRepairRequired: true }) });
    expect(status()).toBe(`Recovering saved work; its retry window ends at ${formatTaskChatTimestamp(new Date(waitUntil))}.`);
    expect(container.querySelector('[data-testid="task-execution-retry"]')).toBeNull();
  });

  it("names when the retry window ends in a paused conversation, with no open-ended spinner and no Retry", async () => {
    const waitUntil = inMinutes(20);
    await render({ conversationMode: true, observedStatus: "failed", blocker: recovering(waitUntil), presentation: pausedConversation });
    expect(status()).toContain(`Recovering saved work; its retry window ends at ${formatTaskChatTimestamp(new Date(waitUntil))}.`);
    expect(status(), "no Retry control named").not.toMatch(/\bRetry\b/);
    expect(status(), "no Retry advice").not.toMatch(/\bpress retry\b|\bretry to\b/i);
    expect(container.querySelector(".motion-safe\\:animate-spin")).toBeNull();
    expect(container.querySelector('[data-testid="task-execution-retry"]')).toBeNull();
  });

  it.each([
    ["required repair", { blocker: recovering(inMinutes(-5), { workspaceRepairRequired: true }) }],
    ["paused conversation", { conversationMode: true, observedStatus: "failed", blocker: recovering(inMinutes(-5)), presentation: pausedConversation }],
  ] as const)("never shows a stop time already past: %s", async (_name, props) => {
    await render(props);
    expect(status()).toContain("This is taking longer than expected.");
    expect(status()).not.toContain("retry window ends");
    expect(status()).not.toContain(formatTaskChatTimestamp(new Date(props.blocker.workspaceRecovery!.waitUntil!)));
  });

  it("switches to the overdue line when the stop time passes on an open page, and stays there", async () => {
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    try {
      const waitUntil = new Date(Date.now() + 60_000).toISOString();
      await render({ conversationMode: true, observedStatus: "failed", blocker: recovering(waitUntil), presentation: pausedConversation });
      expect(status()).toContain(`its retry window ends at ${formatTaskChatTimestamp(new Date(waitUntil))}.`);
      await act(async () => { vi.advanceTimersByTime(61_000); });
      expect(status()).toContain("This is taking longer than expected.");
      expect(status()).not.toContain("retry window ends");
      expect(status()).not.toContain("Preparing your reply");
    } finally { vi.useRealTimers(); }
  });

  it("switches to the overdue line at the stop time on an open page also when an automatic retry is scheduled, and keeps that retry's time", async () => {
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    try {
      const waitUntil = new Date(Date.now() + 60_000).toISOString(), nextRetryAt = new Date(Date.now() + 2 * 60 * 60_000).toISOString();
      const scheduled: TaskInterruptionPresentation = { ...pausedConversation, state: "retry_scheduled", nextRetryAt };
      await render({ conversationMode: true, observedStatus: "failed", blocker: recovering(waitUntil), presentation: scheduled });
      expect(status()).toContain(`its retry window ends at ${formatTaskChatTimestamp(new Date(waitUntil))}.`);
      await act(async () => { vi.advanceTimersByTime(61_000); });
      expect(status(), "the open page turns overdue").toContain("This is taking longer than expected.");
      expect(status()).not.toContain("retry window ends");
      expect(status(), "the scheduled retry is still named").toContain(`Trying again at ${formatTaskChatTimestamp(new Date(nextRetryAt))}`);
    } finally { vi.useRealTimers(); }
  });

  it("shows the saved copy and one enabled Retry when the task hands the unconfirmed stop to the board", async () => {
    const message = "A copy of the files was saved, but the computer's stop could not be confirmed. Press Retry to check again.";
    const blocker = recovering("", { cause: "native_continuation_requires_reconciliation", savedMessageCount: 0,
      workspaceRepairRequired: true, canRetry: true, nextAction: message,
      workspaceRecovery: { status: "blocked", stage: "saving_receipts", canRetry: true, message } });
    const onRetry = vi.fn();
    const retry = () => container.querySelector<HTMLButtonElement>('[data-testid="task-execution-retry"]');
    const props = { blocker, onRetry, observedStatus: "failed", observedErrorCode: "native_provider_process_crashed" };
    // Neither a blocker read ahead of the task nor a paused task grants permission.
    await render({ ...props, presentation: { ...pausedConversation, state: "retry_scheduled", nextRetryAt: inMinutes(1) } });
    expect(status()).not.toContain("Press Retry");
    expect(retry()).toBeNull();
    await render({ ...props, presentation: { ...pausedConversation, responsibility: "user", state: "waiting_for_user", userAction: "resume" } });
    expect(retry()).toBeNull();
    await render({ ...props, presentation: { ...pausedConversation, canRetry: true } });
    expect(status()).toContain(message);
    expect(container.querySelectorAll("button")).toHaveLength(1);
    expect(retry()?.disabled).toBe(false);
    await act(async () => retry()!.click());
    expect(onRetry).toHaveBeenCalledOnce();
  });

  it("shows the server's overdue state without the open-ended calm line", async () => {
    const overdue = "Still recovering saved work; this is taking longer than expected.";
    await render({ conversationMode: true, observedStatus: "failed", presentation: pausedConversation,
      blocker: recovering("", { nextAction: overdue, workspaceRecovery: { status: "recovering", stage: "restoring_files", canRetry: false, message: overdue } }) });
    expect(status()).toContain(overdue);
    expect(status()).not.toContain("Preparing your reply");
    expect(container.querySelector(".motion-safe\\:animate-spin")).toBeNull();
  });
});
