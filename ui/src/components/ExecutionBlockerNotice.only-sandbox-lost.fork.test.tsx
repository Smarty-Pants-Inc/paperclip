// @vitest-environment jsdom
// Fork: the only sandbox of an environment is reported gone. The page says what is lost and from which save Retry goes on, and offers Retry.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ExecutionBlocker, TaskInterruptionPresentation } from "@paperclipai/shared";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
import { formatTaskChatTimestamp } from "./task-chat/task-chat-adapter";

const LOST = "Paperclip can't fetch the unsaved files from the previous run: the provider says that their sandbox no longer exists. "
  + "Retry continues the task from the last saved version, of December 24, 2026 at 11:57 AM UTC, without those files.";
const ENDED = "Paperclip could not recover the agent's saved files after 11 tries. Press Retry to try again; the agent will not repeat its work.";

describe("files of a stopped run whose only sandbox is gone", () => {
  let root: Root, container: HTMLDivElement;
  beforeEach(() => { container = document.createElement("div"); document.body.append(container); root = createRoot(container); });
  afterEach(async () => { await act(async () => root.unmount()); container.remove(); });

  it.each([
    ["while the provider is still asked, in a task", "queued", LOST, false], ["while the provider is still asked, in a chat", "queued", LOST, true],
    ["when the two hours are over, in a task", "blocked", LOST, false], ["when the two hours are over, in a chat", "blocked", LOST, true],
    ["when the doubt about the key has stayed, in a task", "blocked", ENDED, false],
  ] as const)("says so and offers Retry %s", async (_when, status, message, conversationMode) => {
    const onRetry = vi.fn(), waitUntil = new Date(Date.now() + 100 * 60_000).toISOString();
    const blocker: ExecutionBlocker = { recoveryActionId: "action-1", runId: "run-1", agentId: "agent-1", cause: "native_continuation_requires_reconciliation",
      nextAction: message, workspaceRecovery: { status, stage: "verifying_stop", canRetry: true, message, ...(status === "queued" ? { waitUntil } : {}) },
      runStatus: "cancelled", runError: "Stopped", canContinue: false, canRetry: true, workspaceRepairRequired: true, canRecordWorkspaceRepair: true, savedMessageCount: 1 };
    const presentation: TaskInterruptionPresentation = { intentId: null, responsibility: "system", state: "failed", nextRetryAt: null, canRetry: true, userAction: null,
      sourceRunIds: ["run-2"], observedRunId: "run-2", observedRunStatus: "cancelled" };
    await act(async () => root.render(<MemoryRouter><ExecutionBlockerNotice presentation={presentation} blocker={blocker} conversationMode={conversationMode}
      observedStatus="cancelled" observedErrorCode="execution_reconciliation_required" canRetry onRetry={onRetry} /></MemoryRouter>));
    expect(container.textContent).toContain(message);
    const button = container.querySelector<HTMLButtonElement>('[data-testid="task-execution-retry"]');
    expect(button).not.toBeNull();
    await act(async () => button!.click());
    expect(onRetry).toHaveBeenCalledOnce();
  });

  it("names beside the end of the retry window why it takes so long", async () => {
    const waitUntil = new Date(Date.now() + 100 * 60_000).toISOString(), message = "Recovering saved work… The provider reports its sandbox gone.";
    const blocker: ExecutionBlocker = { recoveryActionId: "action-1", runId: "run-1", agentId: "agent-1", cause: "native_continuation_requires_reconciliation",
      nextAction: message, workspaceRecovery: { status: "queued", stage: "verifying_stop", canRetry: false, message, waitUntil },
      runStatus: "cancelled", runError: "Stopped", canContinue: false, canRetry: false, workspaceRepairRequired: true, canRecordWorkspaceRepair: true, savedMessageCount: 1 };
    await act(async () => root.render(<MemoryRouter><ExecutionBlockerNotice presentation={null} blocker={blocker} canRetry onRetry={vi.fn()} /></MemoryRouter>));
    expect(container.querySelector('[role="status"]')?.textContent)
      .toBe(`Recovering saved work; its retry window ends at ${formatTaskChatTimestamp(new Date(waitUntil))}. The provider reports its sandbox gone.`);
    expect(container.querySelector('[data-testid="task-execution-retry"]')).toBeNull();
  });
});
