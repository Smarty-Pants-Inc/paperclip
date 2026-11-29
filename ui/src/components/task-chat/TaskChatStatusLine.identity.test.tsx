// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { AgentDetail, HeartbeatRun } from "@paperclipai/shared";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { heartbeatsApi } from "@/api/heartbeats";
import { agentsApi } from "@/api/agents";
import { queryKeys } from "@/lib/queryKeys";
import { TaskChatStatusContext, TaskChatStatusLine } from "./TaskChatStatusLine";

// Keep: dependent-query and replay races are cheap to drive deterministically
// here, without reading any person's chat. Render the real QueryClient, context,
// status label, clock and shared avatar; stub only the authorized HTTP boundary.
const runRecord = (id = "context-run", agentId = "owner") => ({
  id, agentId, companyId: "company",
}) as HeartbeatRun;
const agentRecord = (id = "owner", name = "Running agent") => ({
  id, name, companyId: "company",
}) as AgentDetail;
function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => { resolve = done; });
  return { promise, resolve };
}

describe("status-line running-agent lookup without a core seam", () => {
  let container: HTMLDivElement;
  let root: Root;
  let client: QueryClient;
  beforeEach(() => {
    vi.useFakeTimers();
    client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
    vi.spyOn(heartbeatsApi, "get").mockResolvedValue(runRecord());
    vi.spyOn(agentsApi, "get").mockResolvedValue(agentRecord());
  });
  afterEach(() => {
    act(() => root.unmount());
    client.clear();
    container.remove();
    vi.restoreAllMocks();
    vi.useRealTimers();
  });
  const render = (runId: string | null = "context-run") => act(() => root.render(
    <QueryClientProvider client={client}>
      <TaskChatStatusContext.Provider value={runId}>
        <TaskChatStatusLine clockKey="not-a-run-id:turn" startedAtMs={null}
          state={{ label: "Reading a file", working: true }} />
      </TaskChatStatusContext.Provider>
    </QueryClientProvider>,
  ));
  const settle = () => act(async () => { await vi.advanceTimersByTimeAsync(10); });
  const avatar = () => container.querySelector('[data-slot="agent-avatar"]');
  const expectStatusIntact = () => {
    expect(container.querySelector('[role="status"]')?.textContent).toBe("Reading a file");
    expect(container.querySelector(".task-chat-status-shimmer")?.textContent).toBe("Reading a file");
    expect(container.querySelector(".task-chat-status-clock")?.textContent).toBe("—");
  };

  it("looks up the owner from run context, not a clock key or draft recipient", async () => {
    render();
    expectStatusIntact();
    await settle();
    expect(avatar()?.getAttribute("aria-label")).toBe("Running agent");
    expect(avatar()?.querySelector("img")?.getAttribute("width")).toBe("16");
    expect(container.querySelector('[data-testid="task-chat-status-line"]')?.firstElementChild?.contains(avatar())).toBe(true);
    expectStatusIntact();
    expect(heartbeatsApi.get).toHaveBeenCalledWith("context-run");
    expect(agentsApi.get).toHaveBeenCalledWith("owner", "company");
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(avatar()?.getAttribute("aria-label")).toBe("Running agent");
    expect(heartbeatsApi.get).toHaveBeenCalledTimes(1);
    expect(agentsApi.get).toHaveBeenCalledTimes(1);
  });

  it("uses existing cached run and agent identity without extra requests", async () => {
    client.setQueryData(queryKeys.runDetail("context-run"), runRecord());
    client.setQueryData(queryKeys.agents.detail("owner"), agentRecord("owner", "Cached owner"));
    render();
    await settle();
    expect(avatar()?.getAttribute("aria-label")).toBe("Cached owner");
    expect(heartbeatsApi.get).not.toHaveBeenCalled();
    expect(agentsApi.get).not.toHaveBeenCalled();
    expectStatusIntact();
  });

  it("clears the previous avatar immediately on a new run and ignores a late old identity", async () => {
    const oldAgent = deferred<AgentDetail>();
    const newAgent = deferred<AgentDetail>();
    vi.mocked(agentsApi.get).mockImplementation((id) => id === "owner" ? oldAgent.promise : newAgent.promise);
    render();
    await settle();
    vi.mocked(heartbeatsApi.get).mockResolvedValue(runRecord("new-run", "new-owner"));
    render("new-run");
    expect(avatar()).toBeNull();
    await settle();
    oldAgent.resolve(agentRecord());
    await settle();
    expect(avatar()).toBeNull();
    expectStatusIntact();
    newAgent.resolve(agentRecord("new-owner", "New run owner"));
    await settle();
    expect(avatar()?.getAttribute("aria-label")).toBe("New run owner");
    render(null);
    expect(avatar()).toBeNull();
    expectStatusIntact();
  });

  it("never retains a resolved old avatar while the next run identity is loading", async () => {
    render();
    await settle();
    expect(avatar()?.getAttribute("aria-label")).toBe("Running agent");
    vi.mocked(heartbeatsApi.get).mockReturnValue(deferred<HeartbeatRun>().promise);
    render("pending-run");
    expect(avatar()).toBeNull();
    expectStatusIntact();
  });

  it.each(["run", "agent"])("keeps label/clock when the %s query is denied", async (which) => {
    if (which === "run") vi.mocked(heartbeatsApi.get).mockRejectedValue(new Error("Forbidden"));
    else vi.mocked(agentsApi.get).mockRejectedValue(new Error("Forbidden"));
    render();
    await settle();
    expect(avatar()).toBeNull();
    expectStatusIntact();
  });

  it("does not display identity from a mismatched company or agent record", async () => {
    vi.mocked(agentsApi.get).mockResolvedValue({ ...agentRecord(), companyId: "other-company" });
    render();
    await settle();
    expect(avatar()).toBeNull();
    expectStatusIntact();
    vi.mocked(agentsApi.get).mockResolvedValue(agentRecord("different-agent"));
    await act(async () => { await client.invalidateQueries({ queryKey: queryKeys.agents.detail("owner") }); });
    await settle();
    expect(avatar()).toBeNull();
    expectStatusIntact();
  });

  it("needs no identity request without a running context", async () => {
    render(null);
    await settle();
    expect(avatar()).toBeNull();
    expectStatusIntact();
    expect(heartbeatsApi.get).not.toHaveBeenCalled();
    expect(agentsApi.get).not.toHaveBeenCalled();
  });
});
