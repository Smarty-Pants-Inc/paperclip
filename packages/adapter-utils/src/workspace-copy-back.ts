import fs from "node:fs/promises";
import path from "node:path";
import { createHash, randomUUID } from "node:crypto";
import { manifestFileSha256 } from "./workspace-manifest.js";

const text = (value: Buffer | Uint8Array | ArrayBuffer) => Buffer.from(value instanceof ArrayBuffer ? new Uint8Array(value) : value).toString("utf8");
async function flush(file: string) {
  const handle = await fs.open(file, "r");
  try { await handle.sync(); } finally { await handle.close(); }
}
import type { SandboxManagedRuntimeClient, SandboxRemoteExecutionSpec, SandboxSyncOperation } from "./sandbox-managed-runtime.js";
import { buildRemoteGitDeltaBundleScript, createImportedGitRef, createRemoteGitExportRef, deleteLocalGitRef,
  fetchGitBundleIntoLocalRef, integrateImportedGitHead, resetLocalGitIndexToHead,
  type GitWorkspaceSnapshot } from "./git-workspace-sync.js";
import { disposeDirectorySnapshot, mergeDirectoryWithBaseline, serializeDirectorySnapshot,
  type DirectorySnapshot, type SerializedDirectorySnapshot } from "./workspace-restore-merge.js";
import { readCheckpointSnapshot, validateCheckpointPayload, workspaceCheckpointScript, writeCheckpointBaseline } from "./workspace-checkpoint.js";
import { withWorkspaceRestoreStep } from "./workspace-restore-diagnostics.js";

const quote = (value: string) => `'${value.replace(/'/g, `'"'"'`)}'`;

/** Counts reported by the frozen checkpoint, not a later scan of live files. */
export interface WorkspaceCopyBackCounts {
  changedFiles: number | null;
  payloadBytes: number | null;
  scannedFiles: number | null;
}

/** An immutable box-side checkpoint. Neither transfer nor replay reads the live
 * workspace. The manifest is also the successor turn's baseline, not host state. */
export interface WorkspaceCopyBackCapture {
  /** Optional for captures persisted before counts were recorded. */
  counts?: WorkspaceCopyBackCounts;
  schema: "paperclip.workspace-copy-back.v1";
  remoteRoot: string;
  localRoot: string;
  snapshot: SerializedDirectorySnapshot;
  git: Array<{ relative: string; exportRef: string; head: string; clean: boolean }>;
}

/** Outside the editable tree, but under its same-filesystem parent. A root
 * workspace cannot provide that boundary and retains synchronous export. */
export function workspaceCopyBackScratchBase(workspaceRemoteDir: string): string | null {
  if (!path.posix.isAbsolute(workspaceRemoteDir) || path.posix.normalize(workspaceRemoteDir) !== workspaceRemoteDir
    || workspaceRemoteDir === "/" || workspaceRemoteDir.includes("\0")) return null;
  return path.posix.join(path.posix.dirname(workspaceRemoteDir), ".paperclip-copy-back",
    createHash("sha256").update(workspaceRemoteDir).digest("hex"));
}

function operation(files: SandboxSyncOperation["files"]): SandboxSyncOperation[] {
  return [{ operationId: randomUUID(), files }];
}

/** Capture MUST finish before admitting another writer. Unsupported transports
 * return null before touching the workspace: callers retain synchronous restore. */
export async function captureWorkspaceCopyBack(input: {
  client: SandboxManagedRuntimeClient;
  spec: SandboxRemoteExecutionSpec;
  runtimeRoot: string;
  workspaceRemoteDir: string;
  localRoot: string;
  baseline: DirectorySnapshot;
  gitSnapshot: GitWorkspaceSnapshot | null;
  repositories: NonNullable<GitWorkspaceSnapshot["repositories"]>;
}): Promise<WorkspaceCopyBackCapture | null> {
  if (!input.client.syncOut || !input.client.syncIn) return null;
  const supports = await input.client.run(`node --input-type=module -e ${quote("import {DatabaseSync} from 'node:sqlite'; new DatabaseSync(':memory:').close()")}`,
    { timeoutMs: 15_000 }).then(() => true, () => false);
  if (!supports) return null;
  const remoteBase = workspaceCopyBackScratchBase(input.workspaceRemoteDir);
  if (!remoteBase) return null;
  const remoteRoot = path.posix.join(remoteBase, `checkpoint-${randomUUID()}`);
  // Check every existing ancestor, create private framework directories, and
  // verify device identity before selecting the sparse road. Never follow an
  // agent-created sibling symlink back into its editable workspace.
  const reserve = `import fs from 'node:fs/promises'; import path from 'node:path';
const workspace = ${JSON.stringify(input.workspaceRemoteDir)}, root = ${JSON.stringify(remoteRoot)};
const workspaceStat = await fs.lstat(workspace);
if (!workspaceStat.isDirectory() || workspaceStat.isSymbolicLink()) throw new Error('workspace_copy_back_root_unsafe');
let current = '/';
for (const name of root.split('/').filter(Boolean)) {
  current = path.posix.join(current, name);
  try { await fs.mkdir(current, {mode: 0o700}); } catch (error) { if (error.code !== 'EEXIST') throw error; }
  const stat = await fs.lstat(current);
  if (!stat.isDirectory() || stat.isSymbolicLink()) throw new Error('workspace_copy_back_root_unsafe');
}
if ((await fs.stat(root)).dev !== workspaceStat.dev) throw new Error('workspace_copy_back_cross_device');`;
  const reserved = await input.client.run(`node --input-type=module -e ${quote(reserve)}`, { timeoutMs: 15_000 }).then(() => true, () => false);
  if (!reserved) return null;
  await fs.mkdir(input.localRoot, { recursive: true, mode: 0o700 });
  const localRoot = await fs.mkdtemp(path.join(input.localRoot, "capture-"));
  let captured = false;
  try {
    const baselinePath = path.join(localRoot, "baseline.sqlite");
    const helperPath = path.join(localRoot, "checkpoint.mjs");
    await writeCheckpointBaseline(input.baseline, baselinePath);
    await fs.writeFile(helperPath, workspaceCheckpointScript(), { mode: 0o600 });
    const uploaded = await input.client.syncIn(operation([
      { sourcePath: baselinePath, targetPath: path.posix.join(remoteRoot, "baseline.sqlite"), kind: "file" },
      { sourcePath: helperPath, targetPath: path.posix.join(remoteRoot, "checkpoint.mjs"), kind: "file" },
    ])).then(() => true, () => false);
    // A provider may confine transfer to the editable root even though exec
    // can reserve a sibling. That layout is synchronous, not unsafe sparse.
    if (!uploaded) return null;
    const git: WorkspaceCopyBackCapture["git"] = [];
    const repositories: Array<{ relative: string; snapshot: GitWorkspaceSnapshot }> = [];
    const visit = (snapshot: GitWorkspaceSnapshot | null, relative = "") => {
      if (!snapshot) return;
      repositories.push({ relative, snapshot });
      for (const child of snapshot.repositories ?? []) visit(child.snapshot, relative ? `${relative}/${child.path}` : child.path);
    };
    if (input.gitSnapshot) visit(input.gitSnapshot);
    else for (const child of input.repositories) visit(child.snapshot, child.path);
    for (const [index, repository] of repositories.entries()) {
      const remoteDir = path.posix.join(input.workspaceRemoteDir, repository.relative);
      const exportRef = createRemoteGitExportRef("copyback");
      if (repository.relative === "" && path.posix.relative(remoteDir, input.runtimeRoot).startsWith(".paperclip-runtime/")) {
        // Unlike the old synchronous restore, scratch remains while the next
        // model turn runs `git add .`. Keep framework-owned bytes out of its
        // commits without changing a person's .gitignore or tracked files.
        const script = `set -eu
cd ${quote(remoteDir)}
test -z "$(git ls-files -- .paperclip-runtime)" || { echo workspace_copy_back_runtime_already_tracked >&2; exit 1; }
exclude=$(git rev-parse --git-path info/exclude)
parent=$(dirname "$exclude")
test ! -L "$parent" && test ! -L "$exclude" || { echo workspace_copy_back_runtime_ignore_unsafe >&2; exit 1; }
mkdir -p "$parent"
if ! test -f "$exclude" || ! grep -Fqx '/.paperclip-runtime/' "$exclude"; then
  printf '\\n/.paperclip-runtime/\\n' >> "$exclude"
fi`;
        await input.client.run(`sh -c ${quote(script)}`, { timeoutMs: 15_000 });
      }
      // Freeze the delta now; only its download is deferred. The predecessor
      // must be saved before this copy applies, so its Git prerequisite exists.
      await input.client.run(`sh -c ${quote(buildRemoteGitDeltaBundleScript({ remoteDir,
        baseSha: repository.snapshot.headCommit, exportRef,
        bundlePath: path.posix.join(remoteRoot, `git-${index}.bundle`),
        statusPath: path.posix.join(remoteRoot, `git-${index}.status`),
        shallowPath: path.posix.join(remoteRoot, `git-${index}.shallow`),
      }))}`, { timeoutMs: input.spec.timeoutMs });
      const headPath = path.posix.join(remoteRoot, `git-${index}.head`);
      await input.client.run(`git -C ${quote(remoteDir)} rev-parse HEAD > ${quote(headPath)}`, { timeoutMs: 15_000 });
      const head = text(await input.client.readFile(headPath)).trim();
      if (!/^[0-9a-f]{40,64}$/.test(head)) throw new Error("workspace_copy_back_git_head_invalid");
      const status = text(await input.client.readFile(path.posix.join(remoteRoot, `git-${index}.status`))).trim();
      git.push({ relative: repository.relative, exportRef, head, clean: status === "clean" });
      // The immutable bundle owns the objects now; do not accumulate temporary
      // export refs on a long-lived conversation's sandbox.
      await input.client.run(`git -C ${quote(remoteDir)} update-ref -d ${quote(exportRef)}`, { timeoutMs: 15_000 });
    }
    // rf-5 boundary: this process has copied changed bytes into output/payload
    // and committed output/manifest.sqlite. Later writers may now change the
    // live tree, but the caller waits for durable manifest publication first.
    await withWorkspaceRestoreStep("checkpoint_capture", () => input.client.run([
      "node", path.posix.join(remoteRoot, "checkpoint.mjs"), input.workspaceRemoteDir,
      path.posix.join(remoteRoot, "baseline.sqlite"), path.posix.join(remoteRoot, "output"), JSON.stringify(input.baseline.exclude),
    ].map(quote).join(" "), { timeoutMs: input.spec.timeoutMs }));
    // The checkpoint already counted these bytes and entries while freezing
    // them. Receipt observability must never gate the actual capture or copy.
    let counts: WorkspaceCopyBackCounts = { changedFiles: null, payloadBytes: null, scannedFiles: null };
    try {
      const receipt = JSON.parse(text(await input.client.readFile(path.posix.join(remoteRoot, "output", "receipt.json"))));
      const count = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : null;
      if (receipt?.version === 1) counts = { changedFiles: count(receipt.files), payloadBytes: count(receipt.bytes), scannedFiles: count(receipt.scanned) };
    } catch { /* Missing/unreadable legacy receipt: retain unknown counts. */ }
    const manifest = path.join(localRoot, "end.sqlite");
    await input.client.syncOut(operation([{ sourcePath: path.posix.join(remoteRoot, "output", "manifest.sqlite"), targetPath: manifest, kind: "file" }]));
    await flush(manifest);
    const digest = await manifestFileSha256(manifest);
    const immutableManifest = path.join(localRoot, `manifest.${digest}.sqlite`);
    await fs.rename(manifest, immutableManifest);
    await fs.chmod(immutableManifest, 0o600);
    await flush(localRoot);
    const snapshot = readCheckpointSnapshot(immutableManifest, input.baseline);
    try {
      const capture: WorkspaceCopyBackCapture = { schema: "paperclip.workspace-copy-back.v1", remoteRoot, localRoot,
        snapshot: serializeDirectorySnapshot(snapshot), git, counts };
      captured = true;
      return capture;
    } finally { await disposeDirectorySnapshot(snapshot); }
  } finally {
    if (!captured) {
      await input.client.remove(remoteRoot).catch(() => undefined);
      await fs.rm(localRoot, { recursive: true, force: true });
    }
  }
}

/** Download into durable private scratch, then apply under the existing target
 * merge lock. A restart reuses these exact bytes; it never recaptures turn N+1. */
export async function restoreWorkspaceCopyBack(input: {
  client: SandboxManagedRuntimeClient;
  capture: WorkspaceCopyBackCapture;
  baseline: DirectorySnapshot;
  workspaceLocalDir: string;
  gitSnapshot: GitWorkspaceSnapshot | null;
  repositories: NonNullable<GitWorkspaceSnapshot["repositories"]>;
  workspaceSnapshotIsolation?: "worker";
  assertOwnership?: () => Promise<void>;
  onTransferred?: () => Promise<void>;
}): Promise<void> {
  const { capture } = input;
  const download = path.join(capture.localRoot, "download");
  const transferReady = path.join(capture.localRoot, "transferred");
  const downloaded = await fs.readFile(transferReady, "utf8").then(text => text === "complete\n", () => false);
  if (!downloaded) {
    if (!input.client.syncOut) throw new Error("workspace_copy_back_transport_unavailable");
    const temporary = await fs.mkdtemp(path.join(capture.localRoot, "download-"));
    try {
      await withWorkspaceRestoreStep("workspace_transfer", () => input.client.syncOut!(operation([
        { sourcePath: path.posix.join(capture.remoteRoot, "output"), targetPath: path.join(temporary, "workspace"), kind: "directory", preserveSourceEntries: true },
        ...capture.git.flatMap((_, index) => ["bundle", "shallow"].map(extension => ({
          sourcePath: path.posix.join(capture.remoteRoot, `git-${index}.${extension}`), targetPath: path.join(temporary, `git-${index}.${extension}`), kind: "file" as const,
        }))),
      ])));
      const downloadedManifest = path.join(temporary, "workspace", "manifest.sqlite");
      if (capture.snapshot.version !== 2 || await manifestFileSha256(downloadedManifest) !== await manifestFileSha256(capture.snapshot.entries.filePath)) {
        throw new Error("workspace_copy_back_manifest_mismatch");
      }
      const snapshot = readCheckpointSnapshot(downloadedManifest, input.baseline);
      try { await validateCheckpointPayload({ baseline: input.baseline, snapshot, payload: path.join(temporary, "workspace", "payload") }); }
      finally { await disposeDirectorySnapshot(snapshot); }
      await input.assertOwnership?.();
      await fs.rm(download, { recursive: true, force: true });
      await fs.rename(temporary, download);
      // Persist the source bytes before releasing the provider pin. The marker
      // is only trusted after an ordered filesystem barrier.
      const flushTree = async (directory: string): Promise<void> => {
        for (const entry of await fs.readdir(directory, { withFileTypes: true })) {
          const file = path.join(directory, entry.name);
          if (entry.isDirectory()) await flushTree(file);
          else if (entry.isFile()) await flush(file);
        }
        await flush(directory);
      };
      await flushTree(download);
      await fs.writeFile(transferReady, "complete\n", { mode: 0o600 });
      await flush(transferReady);
      await flush(capture.localRoot);
    } finally { await fs.rm(temporary, { recursive: true, force: true }); }
  }
  // Release the provider pin only after the complete checkpoint (including Git)
  // is recoverable on the server. Removing remote scratch remains after syncOut.
  await input.onTransferred?.();
  await input.client.remove(capture.remoteRoot).catch(() => undefined);
  const snapshot = readCheckpointSnapshot(path.join(download, "workspace", "manifest.sqlite"), input.baseline);
  const imported: Array<{ localDir: string; ref: string; head: string; baseline: GitWorkspaceSnapshot; clean: boolean }> = [];
  const findGit = (relative: string): GitWorkspaceSnapshot | null => {
    if (!relative) return input.gitSnapshot;
    const find = (repositories: NonNullable<GitWorkspaceSnapshot["repositories"]>, prefix = ""): GitWorkspaceSnapshot | null => {
      for (const repository of repositories) {
        const name = prefix ? `${prefix}/${repository.path}` : repository.path;
        if (name === relative) return repository.snapshot;
        const nested = find(repository.snapshot.repositories ?? [], name);
        if (nested) return nested;
      }
      return null;
    };
    return find(input.gitSnapshot?.repositories ?? input.repositories);
  };
  try {
    for (const [index, git] of capture.git.entries()) {
      const baseline = findGit(git.relative);
      if (!baseline) throw new Error("workspace_copy_back_git_binding_missing");
      const localDir = path.join(input.workspaceLocalDir, git.relative);
      const ref = createImportedGitRef("copyback");
      const head = await fetchGitBundleIntoLocalRef({ localDir, bundlePath: path.join(download, `git-${index}.bundle`),
        shallowPath: path.join(download, `git-${index}.shallow`), importedRef: ref, exportRef: git.exportRef, baseSha: baseline.headCommit });
      if (head !== git.head) throw new Error("workspace_copy_back_git_head_mismatch");
      imported.push({ localDir, ref, head, baseline, clean: git.clean });
    }
    await withWorkspaceRestoreStep("directory_merge", () => mergeDirectoryWithBaseline({
      baseline: input.baseline, snapshots: { source: snapshot }, sourceDir: path.join(download, "workspace", "payload"),
      targetDir: input.workspaceLocalDir, workspaceSnapshotIsolation: input.workspaceSnapshotIsolation, conflictPolicy: "reject",
      beforeApply: input.assertOwnership,
      afterPreflight: async () => {
        await input.assertOwnership?.();
        for (const git of imported) await integrateImportedGitHead({ localDir: git.localDir, importedHead: git.head, baseline: git.baseline });
      },
      afterApply: async () => {
        for (const git of imported) await resetLocalGitIndexToHead({ localDir: git.localDir, checkWorkingTreeClean: git.clean });
        await input.assertOwnership?.();
      },
    }));
  } finally {
    await disposeDirectorySnapshot(snapshot);
    for (const git of imported) await deleteLocalGitRef({ localDir: git.localDir, ref: git.ref });
  }
}
