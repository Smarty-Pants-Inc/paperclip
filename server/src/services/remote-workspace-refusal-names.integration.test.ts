import { createHash } from "node:crypto";
import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";
import { readRemoteWorkspaceSaveCheck, remoteWorkspaceCaptureFailureMessage, workspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { recoveryRefusalSchema } from "./system-recovery-state.js";
import { workspaceSaveCheckFeedback } from "./native-runtime/native-workspace-save-check.js";

const run = promisify(execFile);
const git = (cwd: string, ...args: string[]) => run("git", args, { cwd, env: { ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null" } });

/**
 * Ours: a workspace save that refuses a Git setting names the repository, and one that finds a file
 * changed while it was read names the check. A repository path outside the closed set the save prints, or a changed
 * path, must never be named by a hash of it: an unsalted SHA-256 prefix of a guessable path tells which path it is.
 * The real archive check over real Git repositories in a temporary workspace.
 */
describe("a workspace save's refusal never names a path by a hash of it", () => {
  const made: string[] = [];
  afterEach(async () => { for (const dir of made.splice(0)) await fs.rm(dir, { recursive: true, force: true }); });

  it("RED: a refused setting in a repository whose path the save does not print names it by its place in capture's order", async () => {
    const workspace = await fs.mkdtemp(path.join(os.tmpdir(), "refusal-names-"));
    made.push(workspace);
    // Three repositories; the middle one's path has a space, which the save does not print.
    for (const name of ["alpha", "my repo", "zulu"]) {
      await fs.mkdir(path.join(workspace, name));
      await git(path.join(workspace, name), "init", "-q");
    }
    // A filter that names a file of the source: a setting the save refuses (filter_not_supported).
    await git(path.join(workspace, "my repo"), "config", "remote.origin.url", "https://example.invalid/source.git");
    await git(path.join(workspace, "my repo"), "config", "remote.origin.partialclonefilter", "sparse:oid=main:list");
    const failure = await workspaceArchive({ kind: "check", cwd: workspace, archivePath: path.join(workspace, "unused.archive") })
      .then(() => null, (error: Error & { repository?: string }) => error);
    const hash = createHash("sha256").update("my repo").digest("hex");
    const refusal = failure?.message ?? "";
    const check = readRemoteWorkspaceSaveCheck(JSON.stringify({ ok: false, refusal, repository: failure?.repository ?? null }));
    const feedback = check ? workspaceSaveCheckFeedback(check) : null;
    const carriesHash = (text: string | null | undefined) => Boolean(text && /[0-9a-f]{12}/.test(text) && text.includes(hash.slice(0, 12)));
    expect({ refusal, repository: failure?.repository, hash: [refusal, failure?.repository, feedback].some(carriesHash),
      keptForTheBoard: recoveryRefusalSchema.safeParse(refusal).success, read: check?.repository ?? null,
      feedback: feedback?.includes("the workspace's Git repository #2 of 3, whose path is not shown") ?? false }).toEqual({
      refusal: "remote_workspace_archive_unsupported_git_setting: repo=#2 of 3 key=remote.origin.partialclonefilter reason=filter_not_supported",
      repository: "repo=#2 of 3", hash: false, keptForTheBoard: true, read: "repo=#2 of 3", feedback: true });
  }, 60_000);

  it("RED: a changed file's refusal names the check and the key, and the allowlist never passes a path hash", async () => {
    const legacy = "remote_workspace_archive_changed: check=file_read key=size pathHash=0123456789ab";
    const named = "remote_workspace_archive_changed: check=file_read key=size";
    expect({ legacy: remoteWorkspaceCaptureFailureMessage({ message: legacy }) === legacy,
      named: remoteWorkspaceCaptureFailureMessage({ message: named }) === named }).toEqual({ legacy: false, named: true });
  });
});
