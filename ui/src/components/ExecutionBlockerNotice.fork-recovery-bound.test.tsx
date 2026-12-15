// @vitest-environment jsdom
// Fork-only: a saved-work recovery in progress names the latest time it stops waiting, never a time already past,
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

  it("names the latest stop time while files are recovered for a required repair", async () => {
    const waitUntil = inMinutes(20);
    await render({ blocker: recovering(waitUntil, { workspaceRepairRequired: true }) });
    expect(status()).toBe(`Recovering saved work… It stops waiting by ${formatTaskChatTimestamp(new Date(waitUntil))} at the latest.`);
    expect(container.querySelector('[data-testid="task-execution-retry"]')).toBeNull();
  });

  it("names the latest stop time in a paused conversation, with no open-ended spinner and no Retry", async () => {
    const waitUntil = inMinutes(20);
    await render({ conversationMode: true, observedStatus: "failed", blocker: recovering(waitUntil), presentation: pausedConversation });
    expect(status()).toContain("Recovering saved work…");
    expect(status()).toContain(`It stops waiting by ${formatTaskChatTimestamp(new Date(waitUntil))} at the latest.`);
    expect(status()).not.toMatch(/\bretry\b/i);
    expect(container.querySelector(".motion-safe\\:animate-spin")).toBeNull();
    expect(container.querySelector('[data-testid="task-execution-retry"]')).toBeNull();
  });

  it.each([
    ["required repair", { blocker: recovering(inMinutes(-5), { workspaceRepairRequired: true }) }],
    ["paused conversation", { conversationMode: true, observedStatus: "failed", blocker: recovering(inMinutes(-5)), presentation: pausedConversation }],
  ] as const)("never shows a stop time already past: %s", async (_name, props) => {
    await render(props);
    expect(status()).toContain("This is taking longer than expected.");
    expect(status()).not.toContain("It stops waiting by");
    expect(status()).not.toContain(formatTaskChatTimestamp(new Date(props.blocker.workspaceRecovery!.waitUntil!)));
  });

  it("switches to the overdue line when the stop time passes on an open page, and stays there", async () => {
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    try {
      const waitUntil = new Date(Date.now() + 60_000).toISOString();
      await render({ conversationMode: true, observedStatus: "failed", blocker: recovering(waitUntil), presentation: pausedConversation });
      expect(status()).toContain(`It stops waiting by ${formatTaskChatTimestamp(new Date(waitUntil))} at the latest.`);
      await act(async () => { vi.advanceTimersByTime(61_000); });
      expect(status()).toContain("This is taking longer than expected.");
      expect(status()).not.toContain("It stops waiting by");
      expect(status()).not.toContain("Preparing your reply");
    } finally { vi.useRealTimers(); }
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
