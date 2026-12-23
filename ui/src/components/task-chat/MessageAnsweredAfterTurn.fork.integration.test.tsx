// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { IssueQueuedCommentQueue } from "@paperclipai/shared";
import { ThemeProvider } from "@/context/ThemeContext";
import { TooltipProvider } from "@/components/ui/tooltip";
import { normalizeIssueQueuedCommentQueue } from "@/lib/issue-queued-comment-queue";
import { TaskChatQueuedMessages } from "./TaskChatQueuedMessages";

// A task's page while the agent works, as it stands with a message that is answered after the running turn.
vi.mock("@/context/CompanyContext", async importOriginal => ({ ...await importOriginal<typeof import("@/context/CompanyContext")>(), useCompany: () => ({ selectedCompany: null }) }));
(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
let container: HTMLElement, root: Root;
beforeEach(() => {
  vi.stubGlobal("matchMedia", () => ({ matches: false, addListener() {}, removeListener() {}, addEventListener() {}, removeEventListener() {} }));
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} });
  container = document.body.appendChild(document.createElement("div"));
  root = createRoot(container);
});
afterEach(() => { act(() => root.unmount()); container.remove(); vi.unstubAllGlobals(); });

const at = "2026-12-23T12:00:00.000Z";
const queue = (hold: object) => ({ issueId: "task", queueId: "queue", state: "deferred", targetRunId: "run", revision: "1", protocol: "paperclip_runner_v1",
  steeringDisposition: "available", entries: [{ comment: { id: "message", body: "A question", companyId: "company", issueId: "task", authorType: "user", authorAgentId: null, authorUserId: "pat",
    presentation: null, metadata: null, createdAt: at, updatedAt: at }, position: 0, canEdit: false, canDiscard: true, ...hold }] }) as unknown as IssueQueuedCommentQueue;
async function shown(hold: object) {
  const read = normalizeIssueQueuedCommentQueue(queue(hold), "task");
  const none = vi.fn(async () => {});
  await act(async () => root.render(<ThemeProvider><TooltipProvider><TaskChatQueuedMessages queue={read} currentUserId="pat" onEdit={vi.fn()} onReorder={none} onSteer={none}
    onInterrupt={none} onDiscard={none} /></TooltipProvider></ThemeProvider>));
  return { text: container.textContent, steer: container.querySelector('[data-testid="task-chat-queued-steer-message"]') !== null };
}

it("says that the message waits for the next run, and offers no Steer", async () => {
  const waits = await shown({ automaticHold: "behind_held" });
  expect(waits.text).toContain("Queued for next run");
  expect(waits.steer).toBe(false);
});

it("offers Steer for a message that can join the turn", async () => {
  const joins = await shown({});
  expect(joins.text).not.toContain("Queued for next run");
  expect(joins.steer).toBe(true);
});
