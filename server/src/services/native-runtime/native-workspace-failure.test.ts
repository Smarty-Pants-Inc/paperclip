import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import {
  classifyNativeWorkspaceFailure,
  isWorkspaceGitOperationInProgress,
  workspaceGitSettingRefusal,
  workspaceSaveRestCause,
} from "./native-workspace-failure.js";
import { remoteWorkspaceCaptureFailureMessage } from "../remote-workspace-snapshot-archive.js";
import {
  REMOTE_WORKSPACE_SANDBOX_DISK_FULL,
  remoteWorkspaceFailureCause,
} from "../remote-workspace-transport.js";
import {
  createSystemRecovery,
  exhaustedSystemRecoveryAction,
  failSystemRecovery,
  readSystemRecovery,
  reserveSystemRecoveryAttempt,
  savedFilesUnrecoverable,
  SystemRecoveryFailure,
} from "../system-recovery-state.js";

describe("native workspace failure classification and save-rest policy", () => {
  it("recognizes the exact producer output for an in-progress Git operation through redaction", () => {
    const producerMessage = remoteWorkspaceCaptureFailureMessage({
      message: "remote_workspace_archive_git_operation_in_progress: finish or abort the Git operation before saving the workspace",
    });
    expect(producerMessage).not.toBeNull();
    const redactedCause = remoteWorkspaceFailureCause(new Error(producerMessage!));
    expect(redactedCause).toBe(producerMessage);
    expect(isWorkspaceGitOperationInProgress(new Error(producerMessage!))).toBe(true);
    expect(isWorkspaceGitOperationInProgress(redactedCause)).toBe(true);
    expect(workspaceSaveRestCause(new Error(producerMessage!))).toBe("git_operation_in_progress");
    expect(workspaceSaveRestCause(redactedCause)).toBe("git_operation_in_progress");
    expect(classifyNativeWorkspaceFailure(new Error(producerMessage!))).toEqual({
      code: "workspace_sync_out_failed",
      failureCode: "native_workspace_sync_out_failed",
      permanent: false,
    });
  });

  it("recognizes sandbox disk full and keeps transient or unrelated errors retryable", () => {
    const diskFullCause = remoteWorkspaceFailureCause(new Error(REMOTE_WORKSPACE_SANDBOX_DISK_FULL));
    expect(workspaceSaveRestCause(diskFullCause)).toBe("sandbox_disk_full");
    expect(workspaceSaveRestCause(new Error(REMOTE_WORKSPACE_SANDBOX_DISK_FULL))).toBe("sandbox_disk_full");

    for (const transient of [
      "remote_workspace_archive_changed",
      "remote_workspace_capture_failed: stage=archive code=ECONNRESET",
      "Daytona syncOut directory download failed: timeout",
    ]) {
      expect(isWorkspaceGitOperationInProgress(transient)).toBe(false);
      expect(workspaceSaveRestCause(transient)).toBeNull();
      expect(workspaceSaveRestCause(new Error(transient))).toBeNull();
    }

    expect(classifyNativeWorkspaceFailure(new Error("daytona_sandbox_not_found"))).toEqual({
      code: "workspace_sync_out_unrecoverable",
      failureCode: "native_workspace_sync_out_unrecoverable",
      permanent: true,
    });
  });

  it("renders plain-language recovery copy for an in-progress Git operation rest", () => {
    const gitOp = failSystemRecovery(
      reserveSystemRecoveryAttempt(createSystemRecovery(randomUUID()), 0)!,
      new SystemRecoveryFailure("export_interrupted", "user_action_required"),
      { now: 0, cause: { label: "git_operation_in_progress", code: null, status: null } },
    );
    expect(gitOp).toMatchObject({ state: "exhausted", attempts: 1, retriesUsed: 0, nextAttemptAt: null });
    expect(savedFilesUnrecoverable(gitOp)).toBe(false);
    const text = exhaustedSystemRecoveryAction(gitOp);
    expect(text).toMatch(/Git operation/i);
    expect(text).toContain("Retry");
    expect(text).not.toContain("git_operation_in_progress");
    expect(text).not.toMatch(/administrator|\bowner\b|board member|inspect the run|environment/i);
  });
  // The refusal Shipping Code hit on Dec 12 (made-up names): a scratch repository
  // fetched with --filter from a URL and no named remote.
  const gitSettingRefusal = "remote_workspace_archive_unsupported_git_setting: repo=work/fork key=remote.(url).promisor reason=promisor_remote_without_url";

  it("rests at once on a refused Git setting and keeps its text through redaction", () => {
    const redactedCause = remoteWorkspaceFailureCause(new Error(gitSettingRefusal));
    expect(redactedCause).toBe(gitSettingRefusal);
    expect(workspaceGitSettingRefusal(new Error(gitSettingRefusal))).toBe(gitSettingRefusal);
    expect(workspaceSaveRestCause(redactedCause)).toBe("unsupported_git_setting");
    // A sandbox from before the named refusal reports the bare code; it cannot change either.
    expect(workspaceSaveRestCause("remote_workspace_archive_unsupported_git_setting")).toBe("unsupported_git_setting");
    for (const forged of [
      "remote_workspace_archive_unsupported_git_setting: repo=work/fork key=remote.https://user:token@example.invalid/x.promisor reason=promisor_remote_without_url",
      "remote_workspace_archive_unsupported_git_setting: repo=/home/user/work key=remote.origin.url reason=setting_not_supported",
      "remote_workspace_archive_unsupported_git_setting: repo=work fork key=remote.origin.url reason=setting_not_supported",
      "remote_workspace_archive_unsupported_git_setting: repo=work key=remote.origin.url reason=setting_not_supported value=secret",
    ]) {
      expect(remoteWorkspaceFailureCause(new Error(forged))).toBeNull();
      expect(workspaceGitSettingRefusal(forged)).toBeNull();
      expect(workspaceSaveRestCause(forged)).toBeNull();
    }
  });

  it("names the refused Git setting in the recovery action after one attempt", () => {
    const rested = failSystemRecovery(
      reserveSystemRecoveryAttempt(createSystemRecovery(randomUUID()), 0)!,
      new SystemRecoveryFailure("export_interrupted", "user_action_required"),
      { now: 0, cause: { label: "unsupported_git_setting", code: null, status: null }, refusal: gitSettingRefusal },
    );
    expect(rested).toMatchObject({ state: "exhausted", attempts: 1, retriesUsed: 0, nextAttemptAt: null,
      failure: { retryClass: "user_action_required", refusal: gitSettingRefusal } });
    expect(readSystemRecovery({ systemRecovery: rested })?.failure?.refusal).toBe(gitSettingRefusal);
    const text = exhaustedSystemRecoveryAction(rested);
    expect(text).toContain(gitSettingRefusal);
    expect(text).toContain("Retry");
    expect(text).toMatch(/does not repeat a save that fails the same way/);
    // Only the archive's own grammar is kept; anything else is dropped, never shown.
    const forged = failSystemRecovery(
      reserveSystemRecoveryAttempt(createSystemRecovery(randomUUID()), 0)!,
      new SystemRecoveryFailure("export_interrupted", "user_action_required"),
      { now: 0, cause: { label: "unsupported_git_setting", code: null, status: null }, refusal: "token=SYNTHETIC_PRIVATE_TOKEN" },
    );
    expect(forged.failure?.refusal).toBeUndefined();
    expect(exhaustedSystemRecoveryAction(forged)).not.toContain("SYNTHETIC_PRIVATE_TOKEN");
  });
});
