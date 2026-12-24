import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it } from "vitest";
import type { IssueRecoveryAction } from "@paperclipai/shared";
import { WorkspaceExportRecovery } from "./WorkspaceExportRecovery";

it("says that a file could not be read, and what Retry or a message does", () => {
  const action = { id: "action-1", companyId: "company-1", sourceIssueId: "issue-1", cause: "native_workspace_sync_out_retry_exhausted",
    kind: "active_run_watchdog", status: "active", ownerType: "board", wakePolicy: null,
    evidence: { runId: "run-1", workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: "run-1", status: "blocked",
      stage: "restoring_files", attempt: 1, requestIds: [], retryable: true },
    systemRecovery: { state: "exhausted", preservationOperationIds: [], failure: { code: "export_interrupted",
      retryClass: "user_action_required", cause: { label: "unreadable_file", code: null, status: null } } } } } as unknown as IssueRecoveryAction;
  const html = renderToStaticMarkup(<QueryClientProvider client={new QueryClient()}>
    <WorkspaceExportRecovery action={action} issueId="issue-1" companyId="company-1" />
  </QueryClientProvider>);
  expect(html).toContain("The workspace has a file or folder that Paperclip is not allowed to read, so the save cannot finish.");
  expect(html).toContain("You can use Retry to save them once more, or send a message");
});
