/**
 * A fresh target workspace on a box whose runner cache already holds the exact
 * selected provider pack must reuse that verified pack instead of uploading it
 * again. The environment below is a fake sandbox plugin: commands run on this
 * host with the box's HOME, and syncIn copies a directory while counting the
 * upload. Every first-party action goes through the product's own provider-pack
 * selection, verification and installation services.
 */
import { execFile } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { chmod, cp, mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, posix } from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { QUALIFIED_ACPX_PROFILES, QUALIFIED_ACPX_VERSION } from "../../vendor/paperclip-runner/index.js";
import { prepareRemoteProviderPackOnTarget, resolveRemoteProviderPackSource, sha256DirectoryTree } from "./native-session-executor.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";

const exec = promisify(execFile);
const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const PACK_SIZE = 64 * 1024;

type PackVariant = { marker: string; revision: string };

async function writePack(root: string, variant: PackVariant) {
  const files: Record<string, string | Buffer> = {
    "node_modules/node/bin/node": `#!/bin/sh\nexec '${process.execPath}' "$@"\n`,
    "node_modules/.bin/opencode": "#!/bin/sh\necho 1.18.34\n",
    "node_modules/opencode-ai/bin/opencode.exe": Buffer.concat([Buffer.from(variant.marker), randomBytes(PACK_SIZE)]),
    "node_modules/opencode-ai/package.json": JSON.stringify({ version: "1.18.34" }),
    "node_modules/acpx/package.json": JSON.stringify({ version: QUALIFIED_ACPX_VERSION }),
    "node_modules/@agentclientprotocol/claude-agent-acp/package.json": JSON.stringify({ version: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion }),
    "node_modules/@agentclientprotocol/codex-acp/package.json": JSON.stringify({ version: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion }),
    "pnpm-lock.yaml": "lockfileVersion: '9.0'\n",
    "dist/cli/opencode-app-server-proxy.cjs": `module.exports = ${JSON.stringify(`proxy:${variant.marker}`)};\n`,
    "dist/cli/acpx-runtime-sidecar.cjs": `module.exports = ${JSON.stringify(`sidecar:${variant.marker}`)};\n`,
    "dist/providers/grok/launcher.cjs": `module.exports = ${JSON.stringify(`grok:${variant.marker}`)};\n`,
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
    runnerSourceRevision: variant.revision.repeat(40),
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
  const manifest = {
    schema: "paperclip-runner/remote-provider-pack/v1",
    digest: sha(canonicalProviderPackJson(payload)),
    payload,
  };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify(manifest));
  return manifest;
}

async function directoryBytes(root: string): Promise<number> {
  let total = 0;
  for (const entry of await readdir(root, { withFileTypes: true, recursive: true })) {
    if (entry.isFile()) total += (await stat(join(entry.parentPath, entry.name))).size;
  }
  return total;
}

function fakeEnvironmentPlugin(home: string, workspace: string) {
  const usage = { syncInCalls: 0, bytesUploaded: 0, commands: 0 };
  const runner: CommandManagedRuntimeRunner = {
    execute: async request => {
      usage.commands += 1;
      try {
        const result = await exec(request.command, request.args ?? [], {
          cwd: request.cwd,
          env: { ...process.env, HOME: home, ...(request.env ?? {}) },
          timeout: request.timeoutMs,
          maxBuffer: 1 << 24,
        });
        return { exitCode: 0, signal: null, pid: null, startedAt: null, timedOut: false, stdout: result.stdout, stderr: result.stderr };
      } catch (error) {
        const failed = error as Error & { code?: number; signal?: string | null; stdout?: string; stderr?: string; killed?: boolean };
        return {
          exitCode: typeof failed.code === "number" ? failed.code : 127,
          signal: failed.signal ?? null,
          pid: null,
          startedAt: null,
          timedOut: failed.killed === true,
          stdout: failed.stdout ?? "",
          stderr: failed.stderr ?? String(error),
        };
      }
    },
    syncIn: async operations => {
      usage.syncInCalls += 1;
      const results = [];
      for (const operation of operations) {
        let bytes = 0;
        for (const file of operation.files) {
          if (file.kind !== "directory" || !file.sourcePath) throw new Error("unexpected upload");
          const target = posix.normalize(file.targetPath);
          const root = posix.normalize(workspace);
          if (target !== root && !target.startsWith(`${root}/`)) throw new Error("upload escapes the workspace");
          bytes += await directoryBytes(file.sourcePath);
          await mkdir(dirname(file.targetPath), { recursive: true });
          await cp(file.sourcePath, file.targetPath, { recursive: true, verbatimSymlinks: true });
        }
        usage.bytesUploaded += bytes;
        results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: bytes });
      }
      return { operations: results };
    },
  };
  return { runner, usage };
}

describe("provider pack cache discovery on an environment", () => {
  let root: string;
  let serverPack: Awaited<ReturnType<typeof resolveRemoteProviderPackSource>>;
  let otherPack: Awaited<ReturnType<typeof resolveRemoteProviderPackSource>>;

  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "provider-pack-cache-discovery-"));
    const serverRoot = join(root, "controller-pack");
    const otherRoot = join(root, "other-pack");
    await mkdir(serverRoot, { recursive: true });
    await mkdir(otherRoot, { recursive: true });
    await writePack(serverRoot, { marker: "selected", revision: "a" });
    await writePack(otherRoot, { marker: "other", revision: "b" });
    serverPack = resolveRemoteProviderPackSource(serverRoot);
    otherPack = resolveRemoteProviderPackSource(otherRoot);
  });

  afterAll(async () => {
    if (root) await rm(root, { recursive: true, force: true });
  });

  async function sandbox(name: string) {
    const dir = await mkdtemp(join(root, `${name}-`));
    const home = join(dir, "home");
    const workspace = join(dir, "workspace");
    await mkdir(home, { recursive: true });
    await mkdir(workspace, { recursive: true });
    const { runner, usage } = fakeEnvironmentPlugin(home, workspace);
    return { dir, home, workspace, runner, usage };
  }

  const cacheEntry = (home: string, digest: string) =>
    join(home, ".local", "share", "paperclip-runner", "cache", "provider-pack", digest.replace(/^sha256:/, ""));

  async function prepare(box: Awaited<ReturnType<typeof sandbox>>) {
    return prepareRemoteProviderPackOnTarget({
      target: { kind: "remote", transport: "sandbox", remoteCwd: box.workspace, runner: box.runner } as never,
      runner: box.runner,
      configuredProviderPackRoot: serverPack.configuredRoot,
      manifest: serverPack.manifest,
    });
  }

  it("reuses the exact verified pack from the runner cache without uploading", async () => {
    const box = await sandbox("exact");
    const cached = cacheEntry(box.home, serverPack.manifest.digest);
    await mkdir(dirname(cached), { recursive: true });
    await cp(serverPack.configuredRoot, cached, { recursive: true, verbatimSymlinks: true });

    const prepared = await prepare(box);

    expect(prepared.source).toBe("preinstalled");
    expect(prepared.manifest).toEqual(serverPack.manifest);
    expect(box.usage.syncInCalls).toBe(0);
    expect(box.usage.bytesUploaded).toBe(0);
    expect(JSON.parse(await readFile(join(prepared.root, "provider-pack.json"), "utf8")).digest).toBe(serverPack.manifest.digest);
  }, 30_000);

  it("still uploads when the cache only holds a pack with a different digest", async () => {
    const box = await sandbox("different-digest");
    const cachedOther = cacheEntry(box.home, otherPack.manifest.digest);
    await mkdir(dirname(cachedOther), { recursive: true });
    await cp(otherPack.configuredRoot, cachedOther, { recursive: true, verbatimSymlinks: true });

    const prepared = await prepare(box);

    expect(prepared.source).toBe("uploaded");
    expect(prepared.manifest).toEqual(serverPack.manifest);
    expect(box.usage.syncInCalls).toBe(1);
    expect(box.usage.bytesUploaded).toBeGreaterThan(0);
  }, 30_000);

  it("still uploads when the selected cache entry holds a pack with a different digest", async () => {
    const box = await sandbox("selected-entry-different-digest");
    const cached = cacheEntry(box.home, serverPack.manifest.digest);
    await mkdir(dirname(cached), { recursive: true });
    await cp(otherPack.configuredRoot, cached, { recursive: true, verbatimSymlinks: true });

    const prepared = await prepare(box);

    expect(prepared.source).toBe("uploaded");
    expect(prepared.manifest).toEqual(serverPack.manifest);
    expect(box.usage.syncInCalls).toBe(1);
    expect(box.usage.bytesUploaded).toBeGreaterThan(0);
  }, 30_000);

  it("still uploads when the cached entry fails the verifier", async () => {
    const box = await sandbox("failing-verifier");
    const cached = cacheEntry(box.home, serverPack.manifest.digest);
    await mkdir(dirname(cached), { recursive: true });
    await cp(serverPack.configuredRoot, cached, { recursive: true, verbatimSymlinks: true });
    await writeFile(join(cached, "dist/cli/acpx-runtime-sidecar.cjs"), "tampered after verification\n");

    const prepared = await prepare(box);

    expect(prepared.source).toBe("uploaded");
    expect(prepared.manifest).toEqual(serverPack.manifest);
    expect(box.usage.syncInCalls).toBe(1);
    expect(box.usage.bytesUploaded).toBeGreaterThan(0);
  }, 30_000);
});
