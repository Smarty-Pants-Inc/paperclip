import { and, eq } from "drizzle-orm";
import { executionWorkspaces, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { readRemoteWorkspaceSaveCheck, remoteWorkspaceCheckScript, type RemoteWorkspaceSaveCheck } from "../remote-workspace-snapshot-archive.js";

const SAVE_CHECK_TIMEOUT_MS = 60_000;

/**
 * Runs the workspace save's refusal rules in the run's own sandbox while the
 * run is live, on the directory the save will capture. Null when the save
 * would accept the workspace, when this sandbox is not the one the save reads,
 * or when the check cannot run: the save itself stays the authority.
 */
export async function nativeWorkspaceSaveCheck(input: {
  db: Db; companyId: string; workspaceId: string | null | undefined; leaseId: string | null | undefined; runner: Pick<CommandManagedRuntimeRunner, "execute">;
}): Promise<RemoteWorkspaceSaveCheck | null> {
  try {
    if (!input.workspaceId || !input.leaseId) return null;
    const workspace = await input.db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
      .where(and(eq(executionWorkspaces.id, input.workspaceId), eq(executionWorkspaces.companyId, input.companyId)))
      .then(rows => rows[0]);
    const location = workspace ? readRemoteWorkspaceAuthority(workspace.metadata)?.location : null;
    if (!location?.remoteCwd || location.leaseId !== input.leaseId) return null;
    const result = await input.runner.execute({ command: "node", args: ["-e", remoteWorkspaceCheckScript(), location.remoteCwd],
      cwd: location.remoteCwd, timeoutMs: SAVE_CHECK_TIMEOUT_MS, bypassSession: true,
      env: { NODE_OPTIONS: "", NODE_PATH: "", NODE_NO_WARNINGS: "1", PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS: String(SAVE_CHECK_TIMEOUT_MS - 5_000) } });
    if (result.timedOut || result.exitCode !== 0) return null;
    return readRemoteWorkspaceSaveCheck(result.stdout.trim());
  } catch {
    return null;
  }
}

const OPERATION_REPAIR: Record<NonNullable<RemoteWorkspaceSaveCheck["operation"]>, (repo: string) => string> = {
  am: repo => `git -C ${repo} am --abort`,
  rebase: repo => `git -C ${repo} rebase --abort (or --quit to keep the files as they are)`,
  "cherry-pick": repo => `git -C ${repo} cherry-pick --abort (or --quit to keep the files as they are)`,
  revert: repo => `git -C ${repo} revert --abort (or --quit to keep the files as they are)`,
  merge: repo => `git -C ${repo} merge --abort, or resolve the conflicts and commit`,
  bisect: repo => `git -C ${repo} bisect reset`,
  sequencer: repo => `git -C ${repo} cherry-pick --quit, or git -C ${repo} revert --quit`,
};

/**
 * The finish feedback for a workspace the save would refuse, or null when the
 * refusal is not a fixed state of the workspace (a file that changed while it
 * was read, a full disk, a time-out) and the save should simply run.
 */
export function workspaceSaveCheckFeedback(check: RemoteWorkspaceSaveCheck): string | null {
  const reason = /^remote_workspace_archive_([a-z_]+)/.exec(check.refusal)?.[1];
  const repoPath = check.repository?.startsWith("repo=") ? check.repository.slice("repo=".length) : null;
  const repo = repoPath ?? "<repository>";
  const where = repoPath === "." ? "the Git repository at the workspace root"
    : repoPath ? `the Git repository at ${repoPath}` : "a Git repository in the workspace";
  const setting = /\bkey=(\S+) reason=([a-z_]+)$/.exec(check.refusal);
  const file = /\bfile=(\S+) reason=([a-z_]+)$/.exec(check.refusal);
  let repair: string;
  switch (reason) {
    case "git_operation_in_progress":
      repair = `A Git operation is unfinished in ${where}. Run ${check.operation ? OPERATION_REPAIR[check.operation](repo) : `git -C ${repo} status to see which one, then finish or abort it`}.`
        + (check.linkedWorktree ? ` If you no longer need this linked worktree, git -C ${repo} worktree remove --force . removes it instead.` : "");
      break;
    case "unsupported_git_setting":
      repair = setting?.[2] === "promisor_remote_url_not_portable"
        ? `In ${where}, the partial-clone remote has a fetch or push URL that a restored copy cannot use. Give it a portable https or ssh URL; for a no-push guard use git -C ${repo} remote set-url --push <remote> https://no-push.invalid/<name>.git.`
        : setting?.[2] === "promisor_remote_without_url"
          ? `In ${where}, a filtered fetch by URL recorded a partial-clone remote with no url setting. If you fetched from an https or ssh URL, name it: git -C ${repo} config remote.<URL>.url <URL>. A local path or file:// URL is not carried; fetch from a portable URL instead.`
          : file?.[2] === "alternate_object_store"
            ? `In ${where}, the object store borrows objects from another store. Run git -C ${repo} repack -a -d, then remove its objects/info/alternates file.`
            : file
              ? `In ${where}, ${file[1]} is not a regular file. Remove it.`
              : setting && !/\(/u.test(setting[1]!)
                ? `In ${where}, the setting ${setting[1]} has a value the save does not carry. Correct it, or remove it with git -C ${repo} config --unset-all ${setting[1]}.`
                : `In ${where}, a setting has a value the save does not carry; its remote or branch name is hidden here. Find it with git -C ${repo} config --local --list, then correct or remove it.`;
      repair += " A repository you do not need can be removed instead.";
      break;
    case "credential_in_git_remote":
      repair = `A remote URL in ${where} holds a credential, a user name, a query or a fragment. Set it without them: git -C ${repo} remote set-url [--push] <remote> <url>.`;
      break;
    case "invalid_git_repository":
      repair = `${repoPath ? `The Git repository at ${repoPath}` : "A Git repository in the workspace"} is damaged, for example a removed worktree's .git file. Run git worktree prune in its main repository and remove the stale entry, or remove the directory.`;
      break;
    case "unsafe_git_link":
      repair = `A .git entry, or a file inside one, is a symbolic link. Replace it with the real directory or file, or remove the repository.`;
      break;
    case "unsupported_filename":
      repair = "A path in the workspace has a control character or a backslash in its name. Rename or remove it.";
      break;
    case "unsupported_entry":
      repair = "The workspace holds a device file. Remove it.";
      break;
    default:
      return null;
  }
  const paths = repoPath ? " Paths here are relative to the workspace root." : "";
  return `Paperclip saves this workspace when your turn ends, and the save would refuse it as it is now (${check.refusal}). `
    + `${repair}${paths} Then check that your work is still in place and submit the same report again in this turn. `
    + "If you cannot repair it, report it with paperclip_block. "
    + "Unrepaired, the save is refused after your turn and the task waits on the board.";
}
