// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { expect, it } from "vitest";
import { CompanyProvider } from "../context/CompanyContext";
import { boardContinuationHold, ContinuationHoldNotice } from "./ContinuationHoldNotice";

function task(status: string) {
  const runId = crypto.randomUUID();
  return { id: "task", companyId: "company", status, assigneeAgentId: "worker",
    activeRecoveryAction: { companyId: "company", id: "hold", sourceIssueId: "task", status: "active", kind: "active_run_watchdog",
      ownerType: "board", cause: "native_continuation_requires_reconciliation", returnOwnerAgentId: "worker",
      nextAction: "Check the agent message.", evidence: { runId, priorDisposition: { outcome: "blocked" } } },
    executionBlocker: { recoveryActionId: "hold", runId, runStatus: "failed", agentId: "worker", canRetry: false },
    interruption: { canRetry: false },
  } as unknown as Issue;
}

it.each(["in_progress", "blocked", "todo"])("%s: inspect the stopped run, never offer automatic replay", async status => {
  const issue = task(status);
  const hold = boardContinuationHold(issue);
  expect(hold).not.toBeNull();
  const host = document.body.appendChild(document.createElement("div"));
  const client = new QueryClient({ defaultOptions: { queries: { enabled: false } } });
  const root = createRoot(host);
  try {
    await act(async () => root.render(<MemoryRouter><QueryClientProvider client={client}><CompanyProvider>
      <ContinuationHoldNotice hold={hold!} canResolve onRecorded={() => {}} />
    </CompanyProvider></QueryClientProvider></MemoryRouter>));
    expect(host.querySelector("a")?.getAttribute("href")).toContain(`/agents/worker/runs/${hold!.runId}`);
    expect(host.textContent).toContain("Check the agent message.");
    expect(host.textContent).toContain("send a new message");
    expect(host.querySelector("button")).toBeNull();
  } finally {
    await act(async () => root.unmount());
    host.remove();
    client.clear();
  }
});

it("keeps the existing Retry and unrelated board review", () => {
  const issue = task("blocked");
  issue.interruption!.canRetry = true;
  expect(boardContinuationHold(issue)).toBeNull();
  issue.interruption!.canRetry = false;
  delete issue.activeRecoveryAction!.evidence.priorDisposition;
  expect(boardContinuationHold(issue)?.canContinue).toBe(true);
});
