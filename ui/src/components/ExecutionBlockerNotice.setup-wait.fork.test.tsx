// @vitest-environment jsdom
// Fork-only: a task whose setup stayed broken tells only a person who has the button to press Retry.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { TaskInterruptionPresentation } from "@paperclipai/shared";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";

let root: Root, container: HTMLDivElement;
beforeEach(() => { container = document.createElement("div"); document.body.append(container); root = createRoot(container); });
afterEach(async () => { await act(async () => root.unmount()); container.remove(); });

const stopped: TaskInterruptionPresentation = { intentId: null, responsibility: "system", state: "failed", canRetry: true, nextRetryAt: null,
  userAction: null, sourceRunIds: ["run-1"], observedRunId: "run-1", setupWait: { state: "stopped", title: "Still no computer after 30 hours",
    message: "Paperclip has stopped trying. Nothing starts until you press Retry.",
    readerMessage: "Paperclip has stopped trying. Nothing starts until someone who may retry this task does." } };

it.each([{ canRetry: true, words: "until you press Retry" }, { canRetry: false, words: "until someone who may retry this task does" }])(
  "says who can start the task again (may retry: $canRetry)", async ({ canRetry, words }) => {
  await act(async () => root.render(<MemoryRouter><ExecutionBlockerNotice presentation={stopped} canRetry={canRetry} onRetry={vi.fn()} /></MemoryRouter>));
  expect(container.textContent).toContain(words);
  expect(container.textContent?.includes("press Retry")).toBe(canRetry);
  expect(Boolean(container.querySelector('[data-testid="task-execution-retry"]'))).toBe(canRetry);
});
