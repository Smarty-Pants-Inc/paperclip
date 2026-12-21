// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { expect, it } from "vitest";
import { TooltipProvider } from "@/components/ui/tooltip";
import { ThemeProvider } from "@/context/ThemeContext";
import { normalizeIssueQueuedCommentQueue } from "@/lib/issue-queued-comment-queue";
import { TaskChatQueuedMessages } from "./TaskChatQueuedMessages";

it("keeps a daily-limit message visible but sends only the two owned ids on keyboard reorder", async () => {
  const container = document.createElement("div");
  document.body.appendChild(container);
  const root = createRoot(container);
  const submitted: unknown[] = [];
  const queue = normalizeIssueQueuedCommentQueue({
    issueId: "task", queueId: "wake", revision: "rev-1", state: "deferred", targetRunId: "run",
    protocol: "paperclip_runner_v1", steeringDisposition: "unsupported",
    entries: ["first", "second", "held"].map((id, position) => ({
      position, canEdit: id !== "held", canDiscard: id !== "held",
      ...(id === "held" && { heldForLaterWake: true }),
      comment: { id, body: id, authorType: "user", authorUserId: "me", createdAt: new Date(), updatedAt: new Date() },
    })),
  }, "task");
  const unexpected = () => { throw new Error("Unexpected queue mutation"); };
  const row = (id: string) => container.querySelector<HTMLElement>(`[data-testid="task-chat-queued-message-${id}"]`)!;
  const handle = (id: string) => row(id).querySelector<HTMLButtonElement>('button[aria-label^="Reorder queued message"]')!;
  const key = (target: EventTarget, code: string) => act(async () => {
    target.dispatchEvent(new KeyboardEvent("keydown", { key: code === "Space" ? " " : code, code, bubbles: true, cancelable: true }));
  });
  try {
    await act(async () => root.render(<MemoryRouter><ThemeProvider><TooltipProvider>
      <TaskChatQueuedMessages queue={queue} currentUserId="me" onEdit={unexpected} onDiscard={unexpected} onSteer={unexpected}
        onReorder={async (ids, revision) => { submitted.push({ ids, revision }); }} />
    </TooltipProvider></ThemeProvider></MemoryRouter>));
    // Give the keyboard sensor the layout that jsdom lacks.
    for (const { comment, position } of queue.entries) {
      row(comment.id).getBoundingClientRect = () => new DOMRect(0, position * 44, 400, 44);
    }
    handle("first").focus();
    await key(handle("first"), "Space");
    await key(document, "ArrowDown");
    await key(document, "Space");
    expect(submitted).toEqual([{ ids: ["second", "first"], revision: "rev-1" }]);
    expect(handle("held").disabled).toBe(true);
    expect(row("held").textContent).toContain("held");
  } finally {
    act(() => root.unmount());
    container.remove();
  }
});
