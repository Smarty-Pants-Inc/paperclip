import { existsSync } from "node:fs";
import { lstat, readFile, readdir } from "node:fs/promises";
import { createHash } from "node:crypto";
import { posix, resolve } from "node:path";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { NativeRuntimeContextSnapshot } from "../../vendor/paperclip-runner/index.js";
import type { NativeRunTrace } from "./native-run-trace.js";
import { remoteStagingFailure } from "./remote-runner-disk-reserve.js";

type StageAsset = {
  sourcePath: string;
  targetPath: string;
  mode: number;
};

const sha256 = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");

async function runtimeBundleIdentity(root: string, modes = true) {
  const files: { path: string; mode: number; size: number }[] = [];
  async function visit(relative: string): Promise<void> {
    const stat = await lstat(resolve(root, relative));
    if (stat.isDirectory()) {
      for (const name of await readdir(resolve(root, relative))) await visit(relative ? `${relative}/${name}` : name);
    } else if (stat.isFile()) files.push({ path: relative, mode: stat.mode & 0o7777, size: stat.size });
    else throw new Error("runner_remote_bundle_source_invalid");
  }
  await visit("");
  files.sort((a, b) => a.path < b.path ? -1 : a.path > b.path ? 1 : 0);
  const entries = [];
  for (const file of files) entries.push(modes ? [file.path, file.mode, sha256(await readFile(resolve(root, file.path)))]
    : [file.path, sha256(await readFile(resolve(root, file.path)))]);
  return { digest: sha256(JSON.stringify(entries)), fileCount: files.length, totalBytes: files.reduce((sum, file) => sum + file.size, 0) };
}

// Walk metadata first: a missing or partially hydrated target must not force
// downloads by reading file contents before its count and byte size match.
const checkRuntimeBundles = `
const fs = require("node:fs"), p = require("node:path"), crypto = require("node:crypto");
const hash = bytes => crypto.createHash("sha256").update(bytes).digest("hex");
const present = JSON.parse(process.argv[1]).map(asset => {
  try {
    const files = [];
    function visit(relative) {
      const stat = fs.lstatSync(p.join(asset.targetPath, relative));
      if (stat.isDirectory()) {
        if (asset.modes && stat.mode & 0o222) throw Error("writable_bundle_directory");
        for (const name of fs.readdirSync(p.join(asset.targetPath, relative))) visit(relative ? relative + "/" + name : name);
      } else if (stat.isFile()) files.push({ path: relative, mode: stat.mode & 0o7777, size: stat.size });
      else throw Error("unsafe_bundle_entry");
    }
    const root = fs.lstatSync(asset.targetPath);
    if (!root.isDirectory() || (asset.modes && (root.mode & 0o7777) !== asset.mode)) return false;
    visit("");
    if (files.length !== asset.fileCount || files.reduce((sum, file) => sum + file.size, 0) !== asset.totalBytes) return false;
    files.sort((a, b) => a.path < b.path ? -1 : a.path > b.path ? 1 : 0);
    return hash(JSON.stringify(files.map(file => asset.modes ? [file.path, file.mode, hash(fs.readFileSync(p.join(asset.targetPath, file.path)))]
      : [file.path, hash(fs.readFileSync(p.join(asset.targetPath, file.path)))]))) === asset.digest;
  } catch { return false; }
});
process.stdout.write(JSON.stringify(present));
`;

// modes=false compares paths and bytes only: a provider's own sync-in road writes
// its own permission bits, so content alone decides there.
async function missingRuntimeBundles(runner: CommandManagedRuntimeRunner, assets: StageAsset[], modes = true): Promise<StageAsset[]> {
  const identities = [];
  for (const asset of assets) identities.push({ targetPath: asset.targetPath, mode: asset.mode, modes, ...await runtimeBundleIdentity(asset.sourcePath, modes) });
  const result = await runner.execute({ command: "node", args: ["-e", checkRuntimeBundles, JSON.stringify(identities)],
    bypassSession: true, timeoutMs: 30_000 });
  if (result.exitCode !== 0 || result.timedOut) {
    throw remoteStagingFailure("runner_remote_directory_staging_failed", result);
  }
  const present: unknown = JSON.parse(result.stdout);
  if (!Array.isArray(present) || present.length !== assets.length || present.some(value => typeof value !== "boolean")) {
    throw new Error("runner_remote_directory_presence_invalid");
  }
  return assets.filter((_, index) => !present[index]);
}

type LaunchAssetsInput = {
  scope?: "launch" | "recovery";
  /** The target was created for this run and nothing has staged a bundle yet:
   * every bundle is sent without the on-box presence probe. */
  bundlesAbsent?: boolean;
  root: string;
  transport: "ssh" | "sandbox";
  runner: CommandManagedRuntimeRunner;
  persistenceDirectories: readonly {
    name: string;
    location: "runner" | "filesystem";
    targetPath: string | null;
  }[];
  runtimeContext: {
    source: NativeRuntimeContextSnapshot;
    target: NativeRuntimeContextSnapshot;
    filesystemRoot: string;
  } | null;
  caBundleMapping: { sourcePath: string; targetPath: string } | null;
  stageFile: (input: StageAsset) => Promise<void>;
  stageDirectory: (input: StageAsset) => Promise<void>;
  stageRuntimeBundle?: (input: StageAsset) => Promise<void>;
  stageRuntimeBundles?: (assets: readonly StageAsset[]) => Promise<void>;
  /**
   * Sync-in targets: stage small runtime-context bundles and the context file in one
   * command. Resolves null when nothing was sent, so the separate syncs run as before.
   */
  stageLaunchBatch?: (input: { directories: readonly StageAsset[]; files: readonly StageAsset[] }) => Promise<{ kept: number; replace: readonly StageAsset[] } | null>;
  isolatedCodexSkills?: { workspaceRoot: string };
  trace?: NativeRunTrace;
};

async function assertSelectedSkillsTree(root: string, names: string[]): Promise<void> {
  const found = new Set<string>();
  const reject = () => { throw new Error("runner_remote_codex_skills_invalid"); };
  async function visit(relativePath: string) {
    const path = relativePath ? resolve(root, relativePath) : root;
    const stat = await lstat(path);
    if (stat.isSymbolicLink()) reject();
    if (stat.isDirectory()) {
      if (relativePath && !names.some(name => relativePath === name || relativePath.startsWith(`${name}/`) || name.startsWith(`${relativePath}/`))) reject();
      for (const entry of await readdir(path)) await visit(relativePath ? `${relativePath}/${entry}` : entry);
    } else {
      if (!stat.isFile() || (stat.mode & 0o222) !== 0 || !names.some(name => relativePath.startsWith(`${name}/`))) reject();
      for (const name of names) if (relativePath === `${name}/SKILL.md`) found.add(name);
    }
  }
  await visit("");
  if (found.size !== names.length) reject();
}

// Launch preparation owns this isolated directory and runs only after the old
// provider has stopped. Never follow a retained symlink while removing stale
// assignments; auth, config and provider conversation history are not touched.
const validateRemoteCodexHome = `
const fs = require("node:fs"), path = require("node:path");
const home = path.resolve(process.argv[1]), workspace = path.resolve(process.argv[2]);
const relative = path.relative(workspace, home);
if (!relative || relative === ".." || relative.startsWith(".." + path.sep) || path.isAbsolute(relative)) throw Error("unsafe_codex_home");
// The execution target authorizes the workspace anchor. Resolve only that
// anchor (which can have an OS alias), then refuse links below it.
let current = fs.realpathSync(workspace);
if (!fs.lstatSync(current).isDirectory()) throw Error("unsafe_workspace_root");
for (const segment of relative.split(path.sep)) {
  current = path.join(current, segment);
  if (!fs.lstatSync(current, { throwIfNoEntry: false })) fs.mkdirSync(current, { mode: 0o700 });
  const stat = fs.lstatSync(current);
  if (!stat.isDirectory() || stat.isSymbolicLink()) throw Error("unsafe_codex_home");
}
for (const name of ["auth.json", "config.toml"]) {
  const file = fs.lstatSync(path.join(current, name), { throwIfNoEntry: false });
  if (file && (!file.isFile() || file.isSymbolicLink() || file.nlink > 1)) throw Error("unsafe_codex_launch_file");
}
`;

const clearRemoteCodexSkills = `${validateRemoteCodexHome}
const skills = path.join(current, "skills");
function unseal(directory) {
  const stat = fs.lstatSync(directory);
  if (stat.isSymbolicLink() || !stat.isDirectory()) throw Error("unsafe_skills_root");
  fs.chmodSync(directory, 0o700);
  for (const name of fs.readdirSync(directory)) {
    const child = path.join(directory, name), stat = fs.lstatSync(child);
    if (stat.isDirectory() && !stat.isSymbolicLink()) unseal(child);
  }
}
if (fs.lstatSync(skills, { throwIfNoEntry: false })) {
  unseal(skills);
  fs.rmSync(skills, { recursive: true });
}
// Native directory transfers omit the source root and may ignore its mapping
// mode. Create the private discovery root before their mkdir/extract step.
fs.mkdirSync(skills, { mode: 0o700 });
fs.chmodSync(skills, 0o700);
`;

const prepareRemoteCodexRecoveryHome = `${validateRemoteCodexHome}
if (process.argv[3] === "remove-auth") fs.rmSync(path.join(current, "auth.json"), { force: true });
`;

export async function stageRemoteLaunchAssets(input: LaunchAssetsInput): Promise<void> {
  const measure = async (name: string, operation: () => Promise<void>) =>
    input.trace ? input.trace.measure(name, operation) : operation();
  const materializeLaunchState = () => measure("harness_state.launch_material", async () => {
    for (const directory of input.persistenceDirectories) {
      if (directory.location !== "filesystem") continue;
      const targetPath = directory.targetPath;
      if (!targetPath) throw new Error("runner_harness_state_mismatch: bootstrap_target_unavailable");
      const escapedTarget = targetPath.replaceAll("'", "'\\''");
      const created = await input.runner.execute({
        command: "sh",
        args: ["-c", `umask 077; install -d -m 0700 '${escapedTarget}'`],
        bypassSession: true,
        timeoutMs: 10_000,
      });
      if (created.exitCode !== 0 || created.timedOut) {
        throw remoteStagingFailure("runner_remote_directory_staging_failed", created);
      }
      if (directory.name !== "codex-home") continue;
      const localDirectory = resolve(input.root, directory.name);
      for (const name of input.scope === "recovery" ? ["config.toml", "auth.json"] : ["auth.json", "config.toml"]) {
        const sourcePath = resolve(localDirectory, name);
        if (input.scope === "recovery" && name === "config.toml" && !existsSync(sourcePath)) throw new Error("runner_remote_codex_recovery_config_missing");
        if (!existsSync(sourcePath)) continue;
        await input.stageFile({ sourcePath, targetPath: posix.join(targetPath, name), mode: 0o600 });
      }
    }
  });
  if (input.scope === "recovery") {
    const home = input.persistenceDirectories.find(directory => directory.name === "codex-home" && directory.location === "filesystem");
    if (!home?.targetPath || !input.isolatedCodexSkills) throw new Error("runner_remote_codex_credentials_path_invalid");
    const validated = await input.runner.execute({
      command: "node",
      args: ["-e", prepareRemoteCodexRecoveryHome, home.targetPath, input.isolatedCodexSkills.workspaceRoot,
        existsSync(resolve(input.root, "codex-home", "auth.json")) ? "keep-auth" : "remove-auth"],
      bypassSession: true,
      timeoutMs: 10_000,
    });
    if (validated.exitCode !== 0 || validated.timedOut) throw new Error("runner_remote_codex_credentials_path_invalid");
    await materializeLaunchState();
    return;
  }
  const stageRuntimeContext = async () => {
    const context = input.runtimeContext;
    if (!context) return;
    await measure("stage.asset.runtime_context", async () => {
      const sources = [context.source.instructions.bundle, ...context.source.skills.map((skill: NativeRuntimeContextSnapshot["skills"][number]) => skill.bundle)];
      const targets = [context.target.instructions.bundle, ...context.target.skills.map((skill: NativeRuntimeContextSnapshot["skills"][number]) => skill.bundle)];
      const assets = sources.map((bundle, index) => ({ sourcePath: bundle.rootPath,
        targetPath: targets[index]!.rootPath, mode: 0o555 }));
      const contextFile = {
        sourcePath: resolve(input.root, "runtime-context.json"),
        targetPath: posix.join(context.filesystemRoot, "runtime-context.json"),
        mode: 0o600,
      };
      if (input.runner.syncIn && input.stageLaunchBatch) {
        // One command replaces the presence check, one sync per bundle and the file sync.
        // A present bundle with the same paths and bytes is kept, as the check kept it.
        const stageBatch = () => input.stageLaunchBatch!({ directories: assets, files: [contextFile] });
        const batched = input.trace
          ? await input.trace.measure("stage.asset.runtime_context.batch", stageBatch, { attributes: { bundles: assets.length } })
          : await stageBatch();
        if (batched) {
          if (batched.replace.length === 0) return;
          // A bundle already on the box that differs is replaced only by the provider's own sync, as before the batch.
          const replace = async () => { for (const asset of batched.replace) await input.stageDirectory(asset); };
          if (input.trace) {
            await input.trace.measure("stage.asset.runtime_context.bundles", replace,
              { attributes: { sent: batched.replace.length, skipped: assets.length - batched.replace.length } });
          } else await replace();
          return;
        }
      }
      if (input.stageRuntimeBundle && !input.runner.syncIn) {
        const bundlesToStage = input.bundlesAbsent ? assets : await missingRuntimeBundles(input.runner, assets);
        const stage = async () => {
          if (bundlesToStage.length > 1 && input.stageRuntimeBundles) await input.stageRuntimeBundles(bundlesToStage);
          else for (const bundle of bundlesToStage) await input.stageRuntimeBundle!(bundle);
        };
        if (input.trace) {
          await input.trace.measure("stage.asset.runtime_context.bundles", stage,
            { attributes: { sent: bundlesToStage.length, skipped: assets.length - bundlesToStage.length } });
        } else await stage();
      } else if (input.runner.syncIn) {
        // Sync-in targets (a sandbox provider's own file road) skip the same
        // verified bundles; only the missing ones are synced as before. A check
        // that cannot run there (no node on the box) sends every bundle, as before.
        const bundlesToStage = input.bundlesAbsent ? assets
          : await missingRuntimeBundles(input.runner, assets, false).catch(() => assets);
        const stage = async () => { for (const { sourcePath, targetPath, mode } of bundlesToStage) await input.stageDirectory({ sourcePath, targetPath, mode }); };
        if (input.trace) {
          await input.trace.measure("stage.asset.runtime_context.bundles", stage,
            { attributes: { sent: bundlesToStage.length, skipped: assets.length - bundlesToStage.length } });
        } else await stage();
      } else {
        // Callers without runtime-bundle staging stay unchanged.
        for (const { sourcePath, targetPath, mode } of assets) await input.stageDirectory({ sourcePath, targetPath, mode });
      }
      await input.stageFile(contextFile);
    });
  };
  const stageCodexSkills = async () => {
    if (!input.isolatedCodexSkills) return;
    const directory = input.persistenceDirectories.find(entry => entry.name === "codex-home" && entry.location === "filesystem");
    if (!directory?.targetPath) throw new Error("runner_harness_state_mismatch: bootstrap_target_unavailable");
    const sourcePath = resolve(input.root, "codex-home", "skills");
    await measure("stage.asset.codex_skills.verify", () =>
      assertSelectedSkillsTree(sourcePath, input.runtimeContext?.source.skills.map(skill => skill.runtimeName) ?? []));
    await measure("stage.asset.codex_skills", async () => {
      const cleared = await input.runner.execute({
        command: "node",
        args: ["-e", clearRemoteCodexSkills, directory.targetPath!, input.isolatedCodexSkills!.workspaceRoot],
        bypassSession: true,
        timeoutMs: 10_000,
      });
      if (cleared.exitCode !== 0 || cleared.timedOut) throw new Error("runner_remote_codex_skills_reset_failed");
      // Match prepareIsolatedCodexHome: the discovery root is private/writable
      // for Codex's own built-ins; each selected package remains sealed.
      await input.stageDirectory({ sourcePath, targetPath: posix.join(directory.targetPath!, "skills"), mode: 0o700 });
    });
  };
  // Resolve the owned home and remove obsolete assignments before any launch
  // file can be written through a retained, redirected path.
  await stageCodexSkills();
  if (input.transport === "sandbox" && input.runner.allowConcurrentSyncOperations === true) {
    const outcomes = await Promise.allSettled([materializeLaunchState(), stageRuntimeContext()]);
    for (const outcome of outcomes) {
      if (outcome.status === "rejected") throw outcome.reason;
    }
  } else {
    await materializeLaunchState();
    await stageRuntimeContext();
  }
  if (input.caBundleMapping) {
    const mapping = input.caBundleMapping;
    await measure("stage.asset.ca_bundle", () => input.stageFile({ ...mapping, mode: 0o600 }));
  }
}
