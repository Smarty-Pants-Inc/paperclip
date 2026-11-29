// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import type { ExecutionProjection } from "@paperclipai/shared";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MemoryRouter } from "@/lib/router";
import { agentQueueConfigureHref } from "@/lib/agent-queue-wait";
import { TaskChatStatusLine, taskChatLineState } from "./TaskChatStatusLine";

vi.mock("@/context/CompanyContext", () => ({ useCompany: () => ({ selectedCompany: null }) }));

const queue = { agentId: "agent-1", agentName: "Assistant", maxConcurrentRuns: 1,
  runningCount: 1, position: 3, queuedCount: 4 };
const execution: ExecutionProjection = { phase: "queued", label: "Queued", cause: "agent_at_capacity",
  lastConfirmedActivityAt: null, retryAt: null, attempt: 1, maxAttempts: 1, recoveryOwner: null,
  nextAction: null, permittedActions: [], predecessorRunId: null, successorRunId: null, agentQueue: queue };

// Keep: queue-only routing and admission/stopping boundaries must not turn other
// holds into a concurrency-settings action. Real browser coverage checks layout.
describe("status-line queue configuration", () => {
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
  it("trails the queue label with Configure, using the existing target and accessible name", () => {
    render();
    const label = container.querySelector('[role="status"]')!;
    const link = container.querySelector("a")!;
    expect(label.textContent).toBe("Waiting in line · 2 ahead");
    expect(link).not.toBeNull();
    expect(link.textContent).toBe("Configure");
    expect(link.getAttribute("href")).toBe(`/PAP${agentQueueConfigureHref(queue)}`);
    expect(link.getAttribute("aria-label")).toBe("Configure Assistant's concurrent run limit");
    expect(label.nextElementSibling?.textContent).toBe("·Configure");
    expect(label.classList.contains("truncate")).toBe(true);
    expect(link.parentElement?.classList.contains("shrink-0")).toBe(true);
    expect(link.parentElement?.classList.contains("whitespace-nowrap")).toBe(true);
    expect(container.querySelector(".task-chat-status-shimmer")).toBeNull();
  });
  it.each([
    ["running", execution, false],
    ["succeeded", execution, false],
    ["queued", null, false],
    ["queued", { ...execution, cause: null }, false],
    ["queued", { ...execution, agentQueue: null }, false],
    ["queued", execution, true],
  ] as const)("omits Configure outside a slot wait (%s, %j, stopping=%s)", (status, projection, stopping) => {
    render(status, projection, stopping);
    expect(container.querySelector("a")).toBeNull();
  });
  it("removes the action as soon as the queued run starts", () => {
    render();
    expect(container.querySelector("a")).not.toBeNull();
    render("running");
    expect(container.querySelector("a")).toBeNull();
  });
});
