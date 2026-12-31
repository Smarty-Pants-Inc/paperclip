// @vitest-environment jsdom
// Fork-only: a start failed because the task's computer didn't come back, and no other start is planned. A Retry a few
// minutes later helps, so the card says how long to wait, in a chat as well as on a task, and says nothing against it.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { PREVIOUS_TURN_WORDS, type ExecutionBlocker, type TaskInterruptionPresentation } from "@paperclipai/shared";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";

const presentation: TaskInterruptionPresentation = { intentId: null, responsibility: "system", state: "failed", canRetry: true,
  nextRetryAt: null, userAction: null, sourceRunIds: ["run-1"], observedRunId: "run-1" };
/** What the server sends beside it for a task, and doesn't for a chat. */
const retryWait = { reason: "reusable_sandbox_resume_failed", message: PREVIOUS_TURN_WORDS.pressAgain };
const blocker: ExecutionBlocker = { recoveryActionId: "action-1", runId: "run-1", agentId: "agent-1", cause: "stranded_assigned_issue",
  nextAction: PREVIOUS_TURN_WORDS.pressAgain, runStatus: "failed", canContinue: true, canRetry: true, savedMessageCount: 0 };

describe("a start whose computer did not come back", () => {
  let root: Root, container: HTMLDivElement;
  beforeEach(() => { container = document.createElement("div"); document.body.append(container); root = createRoot(container); });
  afterEach(async () => { await act(async () => root.unmount()); container.remove(); });

  it.each([["a chat", true], ["a task", false]] as const)("says how long to wait before Retry, in %s", async (_where, conversationMode) => {
    await act(async () => root.render(<MemoryRouter><ExecutionBlockerNotice presentation={conversationMode ? presentation : { ...presentation, retryWait }} blocker={blocker} canRetry onRetry={vi.fn()}
      conversationMode={conversationMode} observedStatus="failed" observedErrorCode="reusable_sandbox_resume_failed" /></MemoryRouter>));
    const said = container.querySelector('[role="status"] span')?.textContent ?? container.textContent ?? "";
    expect(said.split("Wait about three minutes, then press Retry.").length - 1, said).toBe(1);
    expect(said).not.toMatch(/Press Retry to|once more/);
    expect(container.querySelector('[data-testid="task-execution-retry"]')).not.toBeNull();
  });
});
