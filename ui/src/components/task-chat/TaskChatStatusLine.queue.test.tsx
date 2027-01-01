// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import type { ExecutionProjection } from "@paperclipai/shared";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MemoryRouter } from "@/lib/router";
import { TaskChatStatusLine, taskChatLineState } from "./TaskChatStatusLine";

vi.mock("@/context/CompanyContext", () => ({ useCompany: () => ({ selectedCompany: null }) }));

const queue = { agentId: "agent-1", agentName: "Assistant", maxConcurrentRuns: 1,
  runningCount: 1, position: 3, queuedCount: 4 };
const execution: ExecutionProjection = { phase: "queued", label: "Queued", cause: "agent_at_capacity",
  lastConfirmedActivityAt: null, retryAt: null, attempt: 1, maxAttempts: 1, recoveryOwner: null,
  nextAction: null, permittedActions: [], predecessorRunId: null, successorRunId: null, agentQueue: queue };

// Keep: a taken run slot reads as plain words; the chat status offers no
// concurrency-settings action. Real browser coverage checks layout.
describe("status-line slot wait", () => {
  let container: HTMLDivElement;
  let root: Root;
  beforeEach(() => {
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });
  afterEach(() => { act(() => root.unmount()); container.remove(); });
  function render(status = "queued", projection: ExecutionProjection | null = execution, stopping = false) {
    act(() => root.render(<MemoryRouter initialEntries={["/PAP/tasks/task-1"]}>
      <TaskChatStatusLine clockKey="queued-run" startedAtMs={null}
        state={taskChatLineState({ status, execution: projection, stopping, reconnecting: false, items: [] })} />
    </MemoryRouter>));
  }
  it("keeps non-model holds on their own label", () => {
    render("queued", { ...execution, cause: "server_at_capacity", agentQueue: null,
      label: "Waiting for server capacity", nextAction: "No action needed." });
    expect(container.querySelector('[role="status"]')?.textContent).toBe("Waiting for server capacity");
  });
  it("names a taken run slot in plain words, with no count and no Configure link", () => {
    render();
    const label = container.querySelector('[role="status"]')!;
    expect(label.textContent).toBe("Waiting: your agent is finishing other tasks");
    expect(container.querySelector("a")).toBeNull();
    expect(container.textContent).not.toMatch(/ahead|Configure/);
    expect(label.classList.contains("truncate")).toBe(true);
    expect(container.querySelector(".task-chat-status-shimmer")).toBeNull();
  });
});
