// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { expect, it } from "vitest";
import { CompanyProvider } from "../context/CompanyContext";
import { boardContinuationHold, ContinuationHoldNotice } from "./ContinuationHoldNotice";

function task(repair: boolean) {
  const runId = crypto.randomUUID();
  return { id: "task", companyId: "company", status: "in_progress", assigneeAgentId: "worker",
    activeRecoveryAction: { companyId: "company", id: "hold", sourceIssueId: "task", status: "active", kind: "active_run_watchdog",
      ownerType: "board", cause: "native_continuation_requires_reconciliation", returnOwnerAgentId: "worker",
      evidence: { runId, replayDisposition: { outcome: "blocked" }, ...(repair ? { workspaceRestoreRecovery: {} } : {}) } },
    executionBlocker: { recoveryActionId: "hold", runId, runStatus: "failed", agentId: "worker",
      workspaceRepairRequired: repair, canRecordWorkspaceRepair: repair, canRetry: repair }, interruption: { canRetry: false },
  } as unknown as Issue;
}

it.each([false, true])("a returned decision opens the board review for an in-progress task (repair only: %s)", async repair => {
  const issue = task(repair);
  const hold = boardContinuationHold(issue);
  expect(hold).not.toBeNull();
  const host = document.body.appendChild(document.createElement("div"));
  const client = new QueryClient({ defaultOptions: { queries: { enabled: false } } });
  const root = createRoot(host);
  try {
    const render = (canResolve: boolean) => act(async () => root.render(
      <MemoryRouter><QueryClientProvider client={client}><CompanyProvider>
        <ContinuationHoldNotice hold={hold!} canResolve={canResolve} onRecorded={() => {}} />
      </CompanyProvider></QueryClientProvider></MemoryRouter>));
    await render(false);
    expect(host.querySelector("button")).toBeNull();
    await render(true);
    const trigger = host.querySelector("button");
    expect(trigger?.textContent).toBe("Review outcome");
    await act(async () => { trigger!.click(); });
    const form = document.querySelector('[role="dialog"]')!;
    const record = [...form.querySelectorAll("button")].find(b => b.textContent === (repair ? "Record repair" : "Record and continue"));
    expect(record?.disabled).toBe(true);
    const hint = () => document.getElementById(record!.getAttribute("aria-describedby") ?? "")?.textContent;
    expect(hint()).toContain("Confirm");
    expect(form.textContent).toContain("Keep on hold");
    expect(form.textContent?.includes("Send a new message")).toBe(repair);
    const fields = form.querySelectorAll("textarea");
    expect(fields).toHaveLength(repair ? 2 : 1);
    await act(async () => {
      form.querySelector<HTMLElement>('[role="checkbox"]')!.click();
    });
    expect(hint()).toContain("Choose");
    await act(async () => {
      const select = form.querySelector("select")!;
      select.value = "not_performed";
      select.dispatchEvent(new Event("change", { bubbles: true }));
    });
    for (const field of fields) {
      const fill = (value: string) => act(async () => {
        Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(field, value);
        field.dispatchEvent(new Event("input", { bubbles: true }));
      });
      await fill("Checked.");
      expect(record?.disabled).toBe(true);
      expect(hint()).toContain(field === fields[0] ? "what you verified" : "the repair");
      expect(hint()).toContain("20 characters");
      await fill("I checked the run and verified its output.");
    }
    expect(record?.disabled).toBe(false);
    expect(hint()).toBeUndefined();
  } finally {
    await act(async () => root.unmount());
    host.remove();
    client.clear();
  }
});

it("does not replace an offered Retry or extend an unrelated board review", () => {
  const files = task(true);
  files.interruption!.canRetry = true;
  expect(boardContinuationHold(files)).toBeNull();
  const issue = task(false);
  issue.interruption!.canRetry = true;
  expect(boardContinuationHold(issue)).toBeNull();
  issue.interruption!.canRetry = false;
  delete issue.activeRecoveryAction!.evidence.replayDisposition;
  expect(boardContinuationHold(issue)?.canContinue).toBe(false);
  issue.status = "blocked";
  expect(boardContinuationHold(issue)?.canContinue).toBe(true);
});
