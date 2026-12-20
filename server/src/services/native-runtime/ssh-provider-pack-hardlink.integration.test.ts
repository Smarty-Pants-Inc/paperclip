import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmod, lstat, mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  buildSshEnvLabFixtureConfig,
  getSshEnvLabSupport,
  shellQuote,
  startSshEnvLabFixture,
  stopSshEnvLabFixture,
  type SshConnectionConfig,
} from "@paperclipai/adapter-utils/ssh";
import { QUALIFIED_ACPX_PROFILES, QUALIFIED_ACPX_VERSION } from "../../vendor/paperclip-runner/index.js";
import { createNativeSshCommandRunner } from "./native-ssh-command-runner.js";
import {
  prepareRemoteProviderPackOnTarget,
  resolveRemoteProviderPackSource,
  sha256DirectoryTree,
} from "./native-session-executor.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";

const sshd = "/usr/sbin/sshd";
const runtimePath = `${dirname(process.execPath)}:/usr/local/bin:/usr/bin:/bin`;
// Larger than the 50 MB budget for a reused workspace, so a copy cannot pass by accident.
const LARGE_ARTIFACT_BYTES = 64 * 1024 * 1024;
const REUSE_BUDGET_BYTES = 50 * 1024 * 1024;
const sshSupport = await getSshEnvLabSupport();
const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;

async function writeSyntheticPack(root: string, revision = "b") {
  const large = Buffer.alloc(LARGE_ARTIFACT_BYTES, 0x5a);
  const files: Record<string, string | Buffer> = {
    "node_modules/node/bin/node": `#!/bin/sh\nexec '${process.execPath}' "$@"\n`,
    "node_modules/.bin/opencode": "#!/bin/sh\necho 1.18.34\n",
    "node_modules/opencode-ai/bin/opencode.exe": large,
    "node_modules/opencode-ai/package.json": JSON.stringify({ version: "1.18.34" }),
    "node_modules/acpx/package.json": JSON.stringify({ version: QUALIFIED_ACPX_VERSION }),
    "node_modules/@agentclientprotocol/claude-agent-acp/package.json": JSON.stringify({ version: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion }),
    "node_modules/@agentclientprotocol/codex-acp/package.json": JSON.stringify({ version: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion }),
    "pnpm-lock.yaml": "lockfileVersion: '9.0'\n",
    "dist/cli/opencode-app-server-proxy.cjs": "module.exports = 'proxy';\n",
    "dist/cli/acpx-runtime-sidecar.cjs": "module.exports = 'sidecar';\n",
    "dist/providers/grok/launcher.cjs": "module.exports = 'grok';\n",
  };
  for (const [path, content] of Object.entries(files)) {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), content);
  }
  await chmod(join(root, "node_modules/node/bin/node"), 0o755);
  await chmod(join(root, "node_modules/.bin/opencode"), 0o755);
  const artifact = (path: string) => ({ path, sha256: sha(files[path]!) });
  const proxy = artifact("dist/cli/opencode-app-server-proxy.cjs");
  const sidecar = artifact("dist/cli/acpx-runtime-sidecar.cjs");
  const distDigest = sha256DirectoryTree(join(root, "dist"));
  const payload = {
    pins: {
      nodeMinimum: "24.11.0",
      codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion,
      opencode: "1.18.34",
      acpx: QUALIFIED_ACPX_VERSION,
      claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion,
      codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion,
      grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion,
    },
    target: { platform: process.platform, architecture: process.arch },
    runnerSourceRevision: revision.repeat(40),
    distDigest,
    bridgeDigest: `sha256:${createHash("sha256").update(proxy.sha256).update("\n").update(sidecar.sha256).update("\n").update(distDigest).digest("hex")}`,
    acpxProfileDigests: {
      grok: QUALIFIED_ACPX_PROFILES.grok.commandDigest,
      claude: QUALIFIED_ACPX_PROFILES.claude.commandDigest,
      codex: QUALIFIED_ACPX_PROFILES.codex.commandDigest,
    },
    artifacts: {
      grokLauncher: artifact("dist/providers/grok/launcher.cjs"),
      nodeCommand: artifact("node_modules/node/bin/node"),
      productionLock: artifact("pnpm-lock.yaml"),
      opencodeCommand: artifact("node_modules/.bin/opencode"),
      opencodeExecutable: artifact("node_modules/opencode-ai/bin/opencode.exe"),
      opencodeProxy: proxy,
      acpxSidecar: sidecar,
    },
  };
  await writeFile(
    join(root, "provider-pack.json"),
    JSON.stringify({
      schema: "paperclip-runner/remote-provider-pack/v1",
      digest: sha(canonicalProviderPackJson(payload)),
      payload,
    }),
  );
}

async function startHost(root: string, options: { prependTargetPath?: string } = {}) {
  const home = join(root, "ssh-home");
  const bin = join(root, "bin");
  await mkdir(home, { recursive: true });
  await mkdir(bin, { recursive: true });
  const targetPath = options.prependTargetPath ? `${options.prependTargetPath}:${runtimePath}` : runtimePath;
  // SSH sets HOME from passwd. Keep the runner cache and preinstalled packs inside this fixture.
  const settings = shellQuote(`SetEnv=HOME=${home} PATH=${targetPath}`);
  await writeFile(join(bin, "sshd"), `#!/bin/sh\nexec ${sshd} -o PermitUserRC=no -o ${settings} "$@"\n`, { mode: 0o700 });
  const previousPath = process.env.PATH;
  try {
    process.env.PATH = `${bin}:${previousPath}`;
    const state = await startSshEnvLabFixture({ statePath: join(root, "lab", "state.json") });
    return { state, home };
  } finally {
    process.env.PATH = previousPath;
  }
}

async function makeTreeWritable(root: string) {
  const info = await lstat(root).catch(() => null);
  if (!info || info.isSymbolicLink()) return;
  if (info.isDirectory()) {
    if ((info.mode & 0o700) !== 0o700) await chmod(root, (info.mode & 0o777) | 0o700);
    for (const entry of await readdir(root)) await makeTreeWritable(join(root, entry));
  } else if (info.isFile() && (info.mode & 0o200) === 0) {
    await chmod(root, (info.mode & 0o777) | 0o200);
  }
}

type TreeEntry = { kind: "file" | "directory"; dev: number; ino: number; blocks: number; nlink: number; writable: boolean };

async function walkTree(root: string, relative = "", entries = new Map<string, TreeEntry>()) {
  const info = await lstat(root);
  entries.set(relative, {
    kind: info.isDirectory() ? "directory" : "file",
    dev: info.dev,
    ino: info.ino,
    blocks: info.blocks,
    nlink: info.nlink,
    writable: info.isSymbolicLink() ? false : (info.mode & 0o222) !== 0,
  });
  if (info.isDirectory()) {
    for (const name of await readdir(root)) {
      await walkTree(join(root, name), relative ? `${relative}/${name}` : name, entries);
    }
  }
  return entries;
}

function uniqueAddedBytes(target: Map<string, TreeEntry>, baseline: Map<string, TreeEntry>) {
  const known = new Set([...baseline.values()].map(entry => `${entry.dev}:${entry.ino}`));
  let bytes = 0;
  for (const entry of target.values()) {
    if (entry.kind === "file" && known.has(`${entry.dev}:${entry.ino}`)) continue;
    bytes += entry.blocks * 512;
  }
  return Number(bytes);
}

function newRunner(remoteCwd: string, spec: SshConnectionConfig) {
  return createNativeSshCommandRunner({ spec: { ...spec, remoteCwd }, defaultCwd: remoteCwd });
}

function targetFor(remoteCwd: string, spec: SshConnectionConfig) {
  return {
    kind: "remote" as const,
    transport: "ssh" as const,
    remoteCwd,
    spec: { ...spec, remoteCwd },
  } as never;
}

async function prepareTask(input: {
  workspaceDir: string;
  taskName: string;
  spec: SshConnectionConfig;
  sourceRoot: string;
  manifest: ReturnType<typeof resolveRemoteProviderPackSource>["manifest"];
}) {
  const remoteCwd = join(input.workspaceDir, input.taskName);
  await mkdir(remoteCwd, { recursive: true });
  const runner = newRunner(remoteCwd, input.spec);
  return await prepareRemoteProviderPackOnTarget({
    target: targetFor(remoteCwd, input.spec),
    runner,
    configuredProviderPackRoot: input.sourceRoot,
    manifest: input.manifest,
  });
}

describe.skipIf(!sshSupport.supported)("SSH cached provider pack reuse", () => {
  it("hard-links a cached read-only pack into a second workspace and keeps its digest verified", async () => {
    const root = await mkdtemp(join(tmpdir(), "paperclip-ssh-pack-hardlink-"));
    const sourceRoot = join(root, "source-pack");
    await writeSyntheticPack(sourceRoot);
    const selected = resolveRemoteProviderPackSource(sourceRoot);
    let host: Awaited<ReturnType<typeof startHost>> | null = null;
    try {
      host = await startHost(root);
      const config = await buildSshEnvLabFixtureConfig(host.state);
      const first = await prepareTask({
        workspaceDir: host.state.workspaceDir,
        taskName: "task-one",
        spec: config,
        sourceRoot: selected.configuredRoot,
        manifest: selected.manifest,
      });
      expect(first).toMatchObject({
        source: "uploaded",
        root: join(host.state.workspaceDir, "task-one", ".paperclip-runtime/paperclip-runner/provider-pack"),
        manifest: selected.manifest,
      });
      const digestHex = selected.manifest.digest.replace(/^sha256:/, "");
      const cacheRoot = join(host.home, ".local/share/paperclip-runner/cache/provider-pack");
      const cacheDir = join(cacheRoot, digestHex);
      expect((await lstat(cacheDir)).isDirectory()).toBe(true);
      expect((await lstat(cacheDir)).isSymbolicLink()).toBe(false);

      const firstTree = await walkTree(first.root);
      const cacheTree = await walkTree(cacheDir);
      expect([...firstTree.values()].every(entry => !entry.writable)).toBe(true);
      expect([...cacheTree.values()].every(entry => !entry.writable)).toBe(true);

      // Runner session directories are traces and must survive pack maintenance.
      const sessionDir = join(host.state.workspaceDir, "task-one", ".paperclip-runtime/paperclip-runner/sessions", "c".repeat(64));
      await mkdir(sessionDir, { recursive: true });
      await writeFile(join(sessionDir, "trace.txt"), "session trace\n");

      const second = await prepareTask({
        workspaceDir: host.state.workspaceDir,
        taskName: "task-two",
        spec: config,
        sourceRoot: selected.configuredRoot,
        manifest: selected.manifest,
      });
      expect(second).toMatchObject({
        source: "preinstalled",
        root: join(host.state.workspaceDir, "task-two", ".paperclip-runtime/paperclip-runner/provider-pack"),
        manifest: selected.manifest,
      });
      expect((await lstat(join(sessionDir, "trace.txt"))).isFile()).toBe(true);

      const secondTree = await walkTree(second.root);
      expect([...secondTree.values()].every(entry => !entry.writable)).toBe(true);
      expect([...secondTree.keys()].sort()).toEqual([...cacheTree.keys()].sort());
      for (const [path, cacheEntry] of cacheTree) {
        const secondEntry = secondTree.get(path)!;
        if (cacheEntry.kind === "file") {
          expect(secondEntry).toMatchObject({
            kind: "file",
            dev: cacheEntry.dev,
            ino: cacheEntry.ino,
            blocks: cacheEntry.blocks,
            writable: false,
          });
          expect(secondEntry.nlink).toBeGreaterThanOrEqual(2);
        } else {
          expect(secondEntry).toMatchObject({ kind: "directory", writable: false });
        }
      }
      const baseline = new Map([...firstTree, ...cacheTree]);
      expect(uniqueAddedBytes(secondTree, baseline)).toBeLessThan(REUSE_BUDGET_BYTES);
    } finally {
      if (host) {
        await makeTreeWritable(root);
        await stopSshEnvLabFixture(host.state).catch(() => undefined);
      }
      await makeTreeWritable(root);
      await rm(root, { recursive: true, force: true });
    }
  }, 120_000);

  it("replacing a stale hard-linked workspace pack leaves the cache read-only and lets a preinstalled pack link", async () => {
    const root = await mkdtemp(join(tmpdir(), "paperclip-ssh-pack-stale-"));
    const oldSource = join(root, "old-pack");
    const newSource = join(root, "new-pack");
    await writeSyntheticPack(oldSource, "b");
    await writeSyntheticPack(newSource, "d");
    const oldSelected = resolveRemoteProviderPackSource(oldSource);
    const newSelected = resolveRemoteProviderPackSource(newSource);
    expect(newSelected.manifest.digest).not.toBe(oldSelected.manifest.digest);
    let host: Awaited<ReturnType<typeof startHost>> | null = null;
    try {
      host = await startHost(root);
      const config = await buildSshEnvLabFixtureConfig(host.state);
      const prepare = (taskName: string, selected: typeof oldSelected) => prepareTask({
        workspaceDir: host!.state.workspaceDir, taskName, spec: config,
        sourceRoot: selected.configuredRoot, manifest: selected.manifest,
      });
      // task-one uploads the old pack; the cache entry shares its files.
      expect(await prepare("task-one", oldSelected)).toMatchObject({ source: "uploaded" });
      const oldCache = join(host.home, ".local/share/paperclip-runner/cache/provider-pack", oldSelected.manifest.digest.replace(/^sha256:/, ""));
      // task-two is linked from that cache entry.
      expect(await prepare("task-two", oldSelected)).toMatchObject({ source: "preinstalled" });

      // The release moves on: task-one uploads the new pack over its stale one.
      expect(await prepare("task-one", newSelected)).toMatchObject({ source: "uploaded" });
      // Clearing task-one's stale pack must not make the shared files writable.
      const oldCacheTree = await walkTree(oldCache);
      expect.soft([...oldCacheTree.entries()].filter(([, entry]) => entry.writable).map(([path]) => path)).toEqual([]);
      const taskTwoPack = join(host.state.workspaceDir, "task-two", ".paperclip-runtime/paperclip-runner/provider-pack");
      expect.soft([...(await walkTree(taskTwoPack)).entries()].filter(([, entry]) => entry.writable).map(([path]) => path)).toEqual([]);

      // A manifest-matched preinstalled pack replaces task-two's stale read-only pack with a link, not an upload.
      const preinstalled = join(host.home, ".local/share/paperclip-runner/provider-pack");
      await writeSyntheticPack(preinstalled, "e");
      const preSelected = resolveRemoteProviderPackSource(preinstalled);
      const linked = await prepare("task-two", preSelected);
      expect(linked).toMatchObject({ source: "preinstalled", root: taskTwoPack });
      expect((await lstat(taskTwoPack)).isSymbolicLink()).toBe(true);
    } finally {
      if (host) {
        await makeTreeWritable(root);
        await stopSshEnvLabFixture(host.state).catch(() => undefined);
      }
      await makeTreeWritable(root);
      await rm(root, { recursive: true, force: true });
    }
  }, 180_000);

  it("falls back to a read-only full copy when cp -al is unavailable and keeps shared files read-only on removal", async () => {
    const root = await mkdtemp(join(tmpdir(), "paperclip-ssh-pack-cp-fallback-"));
    const shimDir = join(root, "target-shim");
    const shimLog = join(root, "cp-shim.log");
    await mkdir(shimDir, { recursive: true });
    const realCp = execFileSync("/bin/sh", ["-c", "command -v cp"], { encoding: "utf8" }).trim();
    await writeFile(join(shimDir, "cp"), [
      "#!/bin/sh",
      `printf '%s\\n' "cp $*" >> ${shellQuote(shimLog)}`,
      'for arg in "$@"; do',
      '  if [ "$arg" = "-al" ]; then exit 1; fi',
      "done",
      `exec ${shellQuote(realCp)} "$@"`,
      "",
    ].join("\n"), { mode: 0o755 });
    const oldSource = join(root, "old-pack");
    const newSource = join(root, "new-pack");
    await writeSyntheticPack(oldSource, "b");
    await writeSyntheticPack(newSource, "d");
    const oldSelected = resolveRemoteProviderPackSource(oldSource);
    const newSelected = resolveRemoteProviderPackSource(newSource);
    expect(newSelected.manifest.digest).not.toBe(oldSelected.manifest.digest);
    let host: Awaited<ReturnType<typeof startHost>> | null = null;
    try {
      host = await startHost(root, { prependTargetPath: shimDir });
      const config = await buildSshEnvLabFixtureConfig(host.state);
      const prepare = (taskName: string, selected: typeof oldSelected) => prepareTask({
        workspaceDir: host!.state.workspaceDir, taskName, spec: config,
        sourceRoot: selected.configuredRoot, manifest: selected.manifest,
      });

      // No /opt pack matches the synthetic digest, so task-one uploads the old pack.
      const first = await prepare("task-one", oldSelected);
      expect(first).toMatchObject({
        source: "uploaded",
        root: join(host.state.workspaceDir, "task-one", ".paperclip-runtime/paperclip-runner/provider-pack"),
        manifest: oldSelected.manifest,
      });
      const oldCache = join(host.home, ".local/share/paperclip-runner/cache/provider-pack", oldSelected.manifest.digest.replace(/^sha256:/, ""));
      const firstTree = await walkTree(first.root);
      const oldCacheTree = await walkTree(oldCache);
      expect([...firstTree.values()].every(entry => !entry.writable)).toBe(true);
      expect([...oldCacheTree.values()].every(entry => !entry.writable)).toBe(true);

      // Runner session directories are traces and must survive pack maintenance.
      const sessionDir = join(host.state.workspaceDir, "task-one", ".paperclip-runtime/paperclip-runner/sessions", "c".repeat(64));
      await mkdir(sessionDir, { recursive: true });
      await writeFile(join(sessionDir, "trace.txt"), "session trace\n");

      // The second workspace gets the cached pack by full copy, never by links.
      const second = await prepare("task-two", oldSelected);
      expect(second).toMatchObject({
        source: "preinstalled",
        root: join(host.state.workspaceDir, "task-two", ".paperclip-runtime/paperclip-runner/provider-pack"),
        manifest: oldSelected.manifest,
      });
      const secondTree = await walkTree(second.root);
      expect([...secondTree.keys()].sort()).toEqual([...oldCacheTree.keys()].sort());
      expect([...secondTree.entries()].filter(([, entry]) => entry.writable).map(([path]) => path)).toEqual([]);
      const firstInodes = new Set([...firstTree.values()].filter(entry => entry.kind === "file").map(entry => `${entry.dev}:${entry.ino}`));
      const cacheInodes = new Set([...oldCacheTree.values()].filter(entry => entry.kind === "file").map(entry => `${entry.dev}:${entry.ino}`));
      for (const [path, entry] of secondTree) {
        if (entry.kind !== "file") continue;
        expect(entry.nlink, path).toBe(1);
        expect(firstInodes.has(`${entry.dev}:${entry.ino}`), path).toBe(false);
        expect(cacheInodes.has(`${entry.dev}:${entry.ino}`), path).toBe(false);
      }
      const installedPack = JSON.parse(await readFile(join(second.root, "provider-pack.json"), "utf8")) as { payload: unknown };
      expect(sha(canonicalProviderPackJson(installedPack.payload))).toBe(oldSelected.manifest.digest);
      expect(await readFile(join(sessionDir, "trace.txt"), "utf8")).toBe("session trace\n");

      // The release moves on: task-one clears its stale old pack and uploads the new one.
      const replaced = await prepare("task-one", newSelected);
      expect(replaced).toMatchObject({
        source: "uploaded",
        root: join(host.state.workspaceDir, "task-one", ".paperclip-runtime/paperclip-runner/provider-pack"),
        manifest: newSelected.manifest,
      });
      expect(await readFile(join(sessionDir, "trace.txt"), "utf8")).toBe("session trace\n");
      const taskTwoPack = join(host.state.workspaceDir, "task-two", ".paperclip-runtime/paperclip-runner/provider-pack");
      expect.soft([...(await walkTree(taskTwoPack)).entries()].filter(([, entry]) => entry.writable).map(([path]) => path)).toEqual([]);
      expect.soft([...(await walkTree(oldCache)).entries()].filter(([, entry]) => entry.writable).map(([path]) => path)).toEqual([]);

      // The target PATH shim refused every cp -al, and the copy fallbacks ran instead.
      const shimCalls = await readFile(shimLog, "utf8");
      expect(shimCalls).toMatch(/^cp -al /m);
      expect(shimCalls).toMatch(/^cp -cRp /m);
      expect(shimCalls).toMatch(/^cp -Rp /m);
    } finally {
      if (host) {
        await makeTreeWritable(root);
        await stopSshEnvLabFixture(host.state).catch(() => undefined);
      }
      await makeTreeWritable(root);
      await rm(root, { recursive: true, force: true });
    }
  }, 240_000);

  it("control: a preinstalled pack is linked without using the SSH cache", async () => {
    const root = await mkdtemp(join(tmpdir(), "paperclip-ssh-pack-preinstalled-"));
    const sourceRoot = join(root, "source-pack");
    await writeSyntheticPack(sourceRoot);
    const selected = resolveRemoteProviderPackSource(sourceRoot);
    let host: Awaited<ReturnType<typeof startHost>> | null = null;
    try {
      host = await startHost(root);
      const config = await buildSshEnvLabFixtureConfig(host.state);
      // Same branch as /opt/paperclip-runner/provider-pack: a manifest-matched non-cache pack.
      const preinstalled = join(host.home, ".local/share/paperclip-runner/provider-pack");
      await mkdir(dirname(preinstalled), { recursive: true });
      await writeSyntheticPack(preinstalled);
      const prepared = await prepareTask({
        workspaceDir: host.state.workspaceDir,
        taskName: "task-one",
        spec: config,
        sourceRoot: selected.configuredRoot,
        manifest: selected.manifest,
      });
      expect(prepared).toMatchObject({
        source: "preinstalled",
        root: join(host.state.workspaceDir, "task-one", ".paperclip-runtime/paperclip-runner/provider-pack"),
      });
      const workspacePack = await lstat(prepared.root);
      expect(workspacePack.isSymbolicLink()).toBe(true);
      expect(await readdir(join(prepared.root, "dist"), { recursive: true }).then(files => files.length)).toBeGreaterThan(0);
      const cacheRoot = join(host.home, ".local/share/paperclip-runner/cache/provider-pack");
      expect(await lstat(cacheRoot).catch(() => null)).toBeNull();
    } finally {
      if (host) {
        await makeTreeWritable(root);
        await stopSshEnvLabFixture(host.state).catch(() => undefined);
      }
      await makeTreeWritable(root);
      await rm(root, { recursive: true, force: true });
    }
  }, 120_000);
});

