// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { IssueQueuedCommentEntry, IssueQueuedCommentQueue } from "@paperclipai/shared";
import { ThemeProvider } from "@/context/ThemeContext";
import { TooltipProvider } from "@/components/ui/tooltip";
import { TaskChatQueuedMessages } from "./TaskChatQueuedMessages";
import { queuedMessageAutoSteerEligible } from "./queued-message-auto-steer";

// A chat message the server holds from the live reply until that run has replied once (its entry carries
// automaticHold): the queue says it waits for its own run, offers the person's Steer, and never auto-steers it.

// eslint-disable-next-line @typescript-eslint/no-explicit-any
(globalThis as any).IS_REACT_ACT_ENVIRONMENT = true;

if (typeof window !== "undefined" && typeof window.matchMedia !== "function") {
  window.matchMedia = () => ({
    matches: false, media: "", onchange: null, addListener: () => {}, removeListener: () => {},
    addEventListener: () => {}, removeEventListener: () => {}, dispatchEvent: () => false,
  });
}
if (typeof globalThis.ResizeObserver === "undefined") {
  globalThis.ResizeObserver = class ResizeObserver { observe() {} unobserve() {} disconnect() {} };
}

function entry(id: string, extra: Partial<Omit<IssueQueuedCommentEntry, "comment">> = {}): IssueQueuedCommentEntry {
  return {
    comment: {
      id, body: `message ${id}`, companyId: "company-1", issueId: "issue-1", authorType: "user", authorAgentId: null,
      authorUserId: "user-me", presentation: null, metadata: null,
      createdAt: new Date("2026-12-15T09:00:00Z"), updatedAt: new Date("2026-12-15T09:00:00Z"),
    } as IssueQueuedCommentEntry["comment"],
    position: 0, canEdit: true, canDiscard: true, ...extra,
  };
}

function liveQueue(entries: IssueQueuedCommentEntry[]): IssueQueuedCommentQueue {
  return {
    issueId: "issue-1", queueId: "queue-1", state: "deferred", targetRunId: "run-1", revision: "rev-1",
    protocol: "paperclip_runner_v1", steeringDisposition: "available",
    entries: entries.map((item, position) => ({ ...item, position })),
  };
}

describe("a chat message held until the run's first reply", () => {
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

  async function render(queue: IssueQueuedCommentQueue, onSteer = vi.fn(async () => {})) {
    await act(async () => {
      root.render(
        <ThemeProvider>
          <TooltipProvider>
            <TaskChatQueuedMessages queue={queue} conversationMode currentUserId="user-me"
              onEdit={vi.fn()} onReorder={vi.fn(async () => {})} onSteer={onSteer}
              onInterrupt={vi.fn(async () => {})} onDiscard={vi.fn(async () => {})} />
          </TooltipProvider>
        </ThemeProvider>,
      );
    });
    return onSteer;
  }

  it("says it is queued for the next run and still offers the person's Steer", async () => {
    const onSteer = await render(liveQueue([entry("held", { automaticHold: "until_first_reply" })]));
    const held = container.querySelector('[data-testid="task-chat-queued-held-held"]');
    expect(held?.textContent).toContain("Queued for next run");
    const steer = container.querySelector<HTMLButtonElement>('[data-testid="task-chat-queued-steer-held"]');
    expect(steer).not.toBeNull();
    expect(steer!.disabled).toBe(false);
    await act(async () => { steer!.click(); });
    expect(onSteer).toHaveBeenCalledTimes(1);
  });

  it("keeps today's row for a message the server does not hold", async () => {
    await render(liveQueue([entry("plain")]));
    expect(container.querySelector('[data-testid="task-chat-queued-held-plain"]')).toBeNull();
    expect(container.textContent).not.toContain("Queued for next run");
    expect(container.querySelector('[data-testid="task-chat-queued-steer-plain"]')).not.toBeNull();
  });

  it("never auto-steers a held message, and still auto-steers an ordinary one", () => {
    const base = { holdsSend: true, cancelledIds: new Set<string>(), attemptedKeys: new Set<string>(), editingCommentId: null };
    const held = entry("held", { automaticHold: "until_first_reply" });
    const plain = entry("plain");
    expect(queuedMessageAutoSteerEligible({ ...base, queue: liveQueue([held]), entry: held })).toBe(false);
    expect(queuedMessageAutoSteerEligible({ ...base, queue: liveQueue([plain]), entry: plain })).toBe(true);
  });
});
