// @vitest-environment jsdom
// Fork-only: the configuration-limit card keeps its limit guidance and skills link, but its Retry follows the same
// verified-Retry gates as every other failure card: drawn disabled until a fresh read confirms the run, disabled
// after a failed read or while the run's record lags the verdict, and absent for a run the server would refuse.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Issue, TaskInterruptionPresentation } from "@paperclipai/shared";

const get = vi.hoisted(() => vi.fn());
vi.mock("../api/issues", () => ({ issuesApi: { get } }));
vi.mock("@/lib/router", async () => ({ Link: (await import("react-router-dom")).Link }));

import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
import { useRetryDrawn, useVerifiedTaskRetry } from "../hooks/useVerifiedTaskRetry";

const limitFailure: TaskInterruptionPresentation = {
  intentId: null, responsibility: "system", state: "failed", userAction: null, canRetry: true, nextRetryAt: null,
  configurationLimitFailure: {
    message: "This agent has too many pinned skills for AWS AgentCore (maximum 49). Unpin skills this agent does not need every run, then press Retry.",
    manageSkills: true,
  },
  sourceRunIds: ["run-limit-1"], observedRunId: "run-limit-1",
};
const issue = { id: "issue-1", identifier: "PAP-1", companyId: "company-1", interruption: limitFailure } as unknown as Issue;

/** The task page's wiring of the verified Retry into the notice (IssueDetail), with the real hook. */
function Page({ queryClient, onRetry, observedRunPending = false, observedAgentId, assigneeAgentId }: {
  queryClient: QueryClient; onRetry: () => void; observedRunPending?: boolean; observedAgentId?: string; assigneeAgentId?: string;
}) {
  const verified = useVerifiedTaskRetry(queryClient, issue, issue.id);
  useRetryDrawn(verified.state === "waiting" ? verified.runId : null, verified.onDrawn);
  return <MemoryRouter>
    <ExecutionBlockerNotice presentation={issue.interruption} agentConfigHref="/agents/codie/runtime"
      canRetry={verified.state !== "removed"} retryWaiting={verified.state === "waiting"} onRetry={onRetry}
      observedRunPending={observedRunPending} observedAgentId={observedAgentId} assigneeAgentId={assigneeAgentId} />
  </MemoryRouter>;
}

describe("configuration-limit card Retry", () => {
  let root: Root, container: HTMLDivElement, queryClient: QueryClient;
  beforeEach(() => {
    get.mockReset();
    queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    container = document.createElement("div"); document.body.append(container); root = createRoot(container);
  });
  afterEach(async () => { await act(async () => root.unmount()); container.remove(); queryClient.clear(); });

  const retry = () => container.querySelector<HTMLButtonElement>('[data-testid="task-execution-retry"]');
  // Two frames for the control to be painted, then the fresh read settles.
  const settle = () => act(async () => { await new Promise(resolve => setTimeout(resolve, 80)); });
  const render = async (props: Omit<Parameters<typeof Page>[0], "queryClient">) => {
    await act(async () => root.render(<Page queryClient={queryClient} {...props} />));
    await settle();
  };
  const expectGuidance = () => {
    expect(container.textContent).toContain("AWS AgentCore (maximum 49)");
    expect(container.querySelector('[data-testid="task-execution-manage-skills"]')?.getAttribute("href")).toBe("/agents/codie/skills");
  };
  const press = async () => { await act(async () => { retry()?.click(); }); };

  it("DELAYED: draws Retry disabled while the fresh read has not answered", async () => {
    get.mockReturnValue(new Promise(() => {}));
    const onRetry = vi.fn();
    await render({ onRetry });
    expect(get).toHaveBeenCalledWith("issue-1", { fresh: true });
    expectGuidance();
    expect(retry(), "Retry is drawn").not.toBeNull();
    expect(retry()!.disabled, "Retry waits for the read").toBe(true);
    await press();
    expect(onRetry).not.toHaveBeenCalled();
  });

  it("FAILED: keeps Retry disabled after the fresh read fails", async () => {
    get.mockRejectedValue(new Error("network down"));
    const onRetry = vi.fn();
    await render({ onRetry });
    expect(get).toHaveBeenCalledTimes(1);
    expectGuidance();
    expect(retry(), "Retry is drawn").not.toBeNull();
    expect(retry()!.disabled, "a failed read does not enable Retry").toBe(true);
    await press();
    expect(onRetry).not.toHaveBeenCalled();
  });

  it("CONFIRMED: enables Retry once a fresh read names the same run", async () => {
    get.mockResolvedValue(issue);
    const onRetry = vi.fn();
    await render({ onRetry });
    expectGuidance();
    expect(retry()!.disabled).toBe(false);
    await press();
    expect(onRetry).toHaveBeenCalledTimes(1);
  });

  it("keeps a confirmed Retry disabled while the run's record does not yet show the ending the verdict names", async () => {
    get.mockResolvedValue(issue);
    const onRetry = vi.fn();
    await render({ onRetry, observedRunPending: true });
    expectGuidance();
    expect(retry()!.disabled).toBe(true);
  });

  it("offers no Retry for a run whose agent no longer has the task", async () => {
    get.mockResolvedValue(issue);
    await render({ onRetry: vi.fn(), observedAgentId: "agent-old", assigneeAgentId: "agent-new" });
    expectGuidance();
    expect(retry()).toBeNull();
  });
});
