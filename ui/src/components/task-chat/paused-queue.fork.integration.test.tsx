// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { expect, it } from "vitest";
import type { IssueQueuedCommentEntry, IssueQueuedCommentQueue } from "@paperclipai/shared";
import { TooltipProvider } from "@/components/ui/tooltip";
import { ThemeProvider } from "@/context/ThemeContext";
import { TaskChatQueuedMessages } from "./TaskChatQueuedMessages";

it("keeps a later held message out of the editable wake's order until it joins that wake", async () => {
  const container = document.createElement("div");
  document.body.appendChild(container);
  const root = createRoot(container);
  const entry = (id: string, position: number, later = false): IssueQueuedCommentEntry => ({
    comment: { id, body: id, companyId: "company", issueId: "task", authorType: "user", authorUserId: "me",
      authorAgentId: null, presentation: null, metadata: null, createdAt: new Date(), updatedAt: new Date() },
    position, canEdit: !later, canDiscard: !later, ...(later && { heldForLaterWake: true as const }),
  });
  const render = (later: boolean) => act(async () => {
    const queue: IssueQueuedCommentQueue = { issueId: "task", queueId: "wake", state: "deferred", targetRunId: null,
      revision: later ? "one" : "both", protocol: "legacy", steeringDisposition: "unsupported",
      executionWait: { reason: "agent.not_invokable", message: "The agent is paused." },
      entries: [entry("first", 0), entry("second", 1, later)] };
    const unexpected = () => { throw new Error("no queue mutation expected"); };
    root.render(<MemoryRouter><ThemeProvider><TooltipProvider>
      <TaskChatQueuedMessages queue={queue} currentUserId="me" onReorder={unexpected} onEdit={unexpected}
        onDiscard={unexpected} onSteer={unexpected} />
    </TooltipProvider></ThemeProvider></MemoryRouter>);
  });
  const enabled = () => Array.from(container.querySelectorAll<HTMLButtonElement>('button[aria-label^="Reorder queued message"]'),
    button => !button.disabled);
  try {
    await render(true);
    expect(enabled()).toEqual([false, false]);
    expect(container.querySelector('[data-testid="task-chat-queued-message-second"]')?.textContent).toContain("Waiting");
    await render(false);
    expect(enabled()).toEqual([true, true]);
  } finally {
    act(() => root.unmount());
    container.remove();
  }
});
