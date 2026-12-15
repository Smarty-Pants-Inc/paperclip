// Fork-only: the task page shows a held task's saved-work recovery window in exactly one place. When the retained-file
// panel owns the recovery, the panel gets the window and the task notice gets no blocker; otherwise the notice does.
import { describe, expect, it } from "vitest";
import type { ExecutionBlocker } from "@paperclipai/shared";
import { retainedRecoveryDisplay } from "./IssueDetail";

const blocker: ExecutionBlocker = {
  recoveryActionId: "action-1", runId: "run-1", agentId: "agent-1", cause: "native_workspace_sync_out_retry_exhausted",
  nextAction: "Recovering saved work…", canRetry: false, canContinue: false, workspaceRepairRequired: true,
  workspaceRecovery: { status: "recovering", stage: "restoring_files", canRetry: false, message: "Recovering saved work…",
    waitUntil: "2026-12-15T17:05:00.000Z" },
};

describe("where a held task's recovery window shows", () => {
  it("in the retained-file panel when the panel owns the recovery", () => {
    expect(retainedRecoveryDisplay(blocker, true)).toEqual({ noticeBlocker: null, panelRecoveryWaitUntil: "2026-12-15T17:05:00.000Z" });
  });
  it("in the task notice otherwise", () => {
    expect(retainedRecoveryDisplay(blocker, false)).toEqual({ noticeBlocker: blocker, panelRecoveryWaitUntil: undefined });
  });
  it("nowhere when there is no blocker", () => {
    expect(retainedRecoveryDisplay(undefined, true)).toEqual({ noticeBlocker: null, panelRecoveryWaitUntil: undefined });
  });
});
