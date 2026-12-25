// @vitest-environment jsdom
// Fork: the save of a run's files rests because the workspace has a file that Paperclip is not allowed to read. The run's page reads that from the
// server over HTTP and tells the person what it is, and what Retry or a message does.
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { expect, it, vi } from "vitest";
import { RunWorkspaceSourceInspection } from "./RunWorkspaceSourceInspection";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const action = { id: "action-1", companyId: "company-1", sourceIssueId: "issue-1", cause: "native_workspace_sync_out_retry_exhausted",
  kind: "active_run_watchdog", status: "active", ownerType: "board", wakePolicy: null,
  evidence: { runId: "run-1", workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: "run-1", status: "blocked",
    stage: "restoring_files", attempt: 1, requestIds: [], retryable: true },
  systemRecovery: { state: "exhausted", preservationOperationIds: [], failure: { code: "export_interrupted",
    retryClass: "user_action_required", cause: { label: "unreadable_file", code: null, status: null } } } } };

it("says that a file could not be read, and what Retry or a message does", async () => {
  const server = createServer((request, response) => {
    const url = new URL(request.url!, "http://server"), known = url.pathname === "/api/issues/issue-1/recovery-actions" && url.searchParams.get("inspectSourceRunId") === "run-1";
    response.writeHead(known ? 200 : 404, { "content-type": "application/json" });
    response.end(JSON.stringify(known ? { active: action, actions: [action] } : { error: "not found" }));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const fetch = globalThis.fetch, address = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  vi.stubGlobal("fetch", (path: string) => fetch(new URL(path, address)));
  const page = document.body.appendChild(document.createElement("div")), root = createRoot(page), client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  try {
    await act(async () => root.render(<QueryClientProvider client={client}><RunWorkspaceSourceInspection issueId="issue-1" runId="run-1" companyId="company-1" /></QueryClientProvider>));
    await act(async () => page.querySelector("button")!.click());
    const note = () => page.querySelector('[data-testid="retained-file-recovery"] [role="status"]')?.textContent;
    await vi.waitFor(async () => { await act(async () => undefined); expect(note()).toBeTruthy(); }, 5_000);
    expect(note()).toContain("The workspace has a file or folder that Paperclip is not allowed to read, so the save cannot finish.");
    expect(note()).toContain("You can use Retry to save them once more, or send a message");
  } finally {
    await act(async () => root.unmount());
    page.remove();
    client.clear();
    vi.unstubAllGlobals();
    await new Promise(resolve => server.close(resolve));
  }
});
