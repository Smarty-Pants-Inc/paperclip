// @vitest-environment jsdom
// #25981: a saved-work recovery in progress names when it stops waiting, and no Retry advice shows without Retry.
import { act, type AnchorHTMLAttributes } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ExecutionBlocker } from "@paperclipai/shared";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
import { formatTaskChatTimestamp } from "./task-chat/task-chat-adapter";
vi.mock("@/lib/router", () => ({
  Link: ({ children, to, ...props }: AnchorHTMLAttributes<HTMLAnchorElement> & { to: string }) => <a href={to} {...props}>{children}</a>,
}));

const waitUntil = "2026-12-15T15:05:00.000Z";
const recovering = (patch: Partial<ExecutionBlocker> = {}): ExecutionBlocker => ({
  recoveryActionId: "action-1", runId: "run-1", agentId: "agent-1", cause: "native_workspace_sync_out_retry_exhausted",
  nextAction: "Recovering saved work…", runStatus: "failed", canContinue: false, canRetry: false, savedMessageCount: 1,
  workspaceRecovery: { status: "recovering", stage: "restoring_files", canRetry: false, message: "Recovering saved work…", waitUntil },
  ...patch,
});

describe("saved-work recovery bound", () => {
  let root: Root, container: HTMLDivElement;
  beforeEach(() => { container = document.createElement("div"); document.body.append(container); root = createRoot(container); });
  afterEach(async () => { await act(async () => root.unmount()); container.remove(); });
  const status = () => container.querySelector('[role="status"]');

  it("names the stop time while files are recovered for a required repair", async () => {
    await act(async () => root.render(<ExecutionBlockerNotice presentation={null} blocker={recovering({ workspaceRepairRequired: true })}
      canRetry onRetry={vi.fn()} />));
    expect(status()?.textContent).toBe(`Recovering saved work… It stops waiting by ${formatTaskChatTimestamp(waitUntil)} at the latest.`);
    expect(container.querySelector(".animate-spin, .motion-safe\\:animate-spin")).toBeNull();
    expect(container.querySelector('[data-testid="task-execution-retry"]')).toBeNull();
  });

  it("names the stop time in a paused conversation, with no open-ended spinner and no Retry", async () => {
    await act(async () => root.render(<ExecutionBlockerNotice conversationMode observedStatus="failed" blocker={recovering()}
      presentation={{ intentId: null, responsibility: "system", state: "failed", canRetry: false, nextRetryAt: null,
        userAction: null, sourceRunIds: ["run-1"], observedRunId: "run-1" }}
      canRetry onRetry={vi.fn()} />));
    const text = status()?.textContent ?? "";
    expect(text).toContain("Recovering saved work…");
    expect(text).toContain(`It stops waiting by ${formatTaskChatTimestamp(waitUntil)} at the latest.`);
    expect(text).not.toMatch(/\bRetry\b/);
    expect(container.querySelector(".motion-safe\\:animate-spin")).toBeNull();
    expect(container.querySelector('[data-testid="task-execution-retry"]')).toBeNull();
  });
});
