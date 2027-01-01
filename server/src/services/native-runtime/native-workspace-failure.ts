import { classifyWorkspaceRestoreFailure } from "@paperclipai/adapter-utils/workspace-restore-merge";
import { REMOTE_WORKSPACE_SANDBOX_DISK_FULL_CODE } from "../remote-workspace-transport.js";
import { REMOTE_WORKSPACE_GIT_OBJECT_MISSING_CODE, REMOTE_WORKSPACE_UNSUPPORTED_GIT_SETTING_CODE, remoteWorkspaceGitRepositoryRefusal, remoteWorkspaceGitSettingRefusal } from "../remote-workspace-snapshot-archive.js";

export type NativeWorkspaceFailureCode =
  | "workspace_sync_out_failed"
  | "workspace_sync_out_unrecoverable"
  | "workspace_sync_out_unsafe_archive";

export type WorkspaceSaveRestCause =
  | "sandbox_disk_full"
  | "git_operation_in_progress"
  | "git_object_missing"
  | "git_repository_unreadable"
  | "unsupported_git_setting";

export const REMOTE_WORKSPACE_GIT_OPERATION_IN_PROGRESS_CODE =
  "remote_workspace_archive_git_operation_in_progress";
export { REMOTE_WORKSPACE_UNSUPPORTED_GIT_SETTING_CODE };

function readFailureText(value: unknown): string {
  return typeof value === "string"
    ? value.trim()
    : value instanceof Error
      ? value.message.trim()
      : "";
}

/**
 * A workspace with an unfinished Git operation (such as a conflicted merge or
 * rebase) fails every copy-back attempt the same way: nothing finishes or
 * aborts the Git operation between automatic attempts.
 */
export function isWorkspaceGitOperationInProgress(value: unknown): boolean {
  const text = readFailureText(value);
  return text === REMOTE_WORKSPACE_GIT_OPERATION_IN_PROGRESS_CODE
    || text.startsWith(`${REMOTE_WORKSPACE_GIT_OPERATION_IN_PROGRESS_CODE}:`);
}

/**
 * A Git setting or Git file in the workspace that the save does not carry. The
 * same files give the same refusal, so no automatic attempt can change it.
 * Returns the refusal's own text, which names the repository's path in the
 * workspace and the setting's key or file (never a value), or null.
 */
export function workspaceGitSettingRefusal(value: unknown): string | null {
  return remoteWorkspaceGitSettingRefusal(value);
}

/**
 * A Git repository in the workspace has a reachable object missing. Files at rest give the same refusal each time; a
 * repository that is still being written to can give it for a while, so it does not end a save at the first try.
 */
export function isWorkspaceGitObjectMissing(value: unknown): boolean {
  const text = readFailureText(value);
  return text === REMOTE_WORKSPACE_GIT_OBJECT_MISSING_CODE
    || text.startsWith(`${REMOTE_WORKSPACE_GIT_OBJECT_MISSING_CODE}:`);
}

/**
 * Workspace-save refusals that name a state of the sandbox and not a passing failure. They repeat identically across automatic
 * attempts, except that a Git repository which is still being written to can look damaged for a while.
 */
export function workspaceSaveRestCause(value: unknown): WorkspaceSaveRestCause | null {
  const text = readFailureText(value);
  if (text.startsWith(`${REMOTE_WORKSPACE_SANDBOX_DISK_FULL_CODE}:`)) return "sandbox_disk_full";
  if (isWorkspaceGitOperationInProgress(text)) return "git_operation_in_progress";
  if (isWorkspaceGitObjectMissing(text)) return "git_object_missing";
  // Only a refusal that names the repository counts: the save has asked Git twice by then. As for a missing object, the
  // save is still tried three times.
  if (remoteWorkspaceGitRepositoryRefusal(text)) return "git_repository_unreadable";
  if (workspaceGitSettingRefusal(text)) return "unsupported_git_setting";
  return null;
}

/** Keep initial and recovered copy-back failures on the same retry policy. */
export function classifyNativeWorkspaceFailure(error: unknown): {
  code: NativeWorkspaceFailureCode;
  failureCode: `native_${NativeWorkspaceFailureCode}`;
  permanent: boolean;
} {
  const message = readFailureText(error);
  const code: NativeWorkspaceFailureCode =
    message === "workspace_sync_out_unrecoverable" || message.includes("daytona_sandbox_not_found")
      || classifyWorkspaceRestoreFailure(error) === "restore_invalid_metadata"
      ? "workspace_sync_out_unrecoverable"
      : message === "workspace_sync_out_unsafe_archive" || classifyWorkspaceRestoreFailure(error) === "restore_unsafe_archive"
        ? "workspace_sync_out_unsafe_archive"
        : "workspace_sync_out_failed";
  return { code, failureCode: `native_${code}`, permanent: code !== "workspace_sync_out_failed" };
}
