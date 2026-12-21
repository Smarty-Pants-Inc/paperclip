import { createHash } from "node:crypto";
import { execFile } from "node:child_process";
import { chmod, cp, mkdir, mkdtemp, readFile, readlink, rm, stat, symlink, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { describe, expect, it } from "vitest";
import { QUALIFIED_ACPX_PROFILES, QUALIFIED_ACPX_VERSION } from "../../vendor/paperclip-runner/index.js";
import { prepareRemoteProviderPackOnTarget, resolveRemoteProviderPackSource, sha256DirectoryTree } from "./native-session-executor.js";
import { canonicalProviderPackJson, clearSealedProviderPacksForTest, verifyRemoteProviderPack } from "./remote-provider-pack-verification.js";

const exec = promisify(execFile);
const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;

async function writePack(root: string, executable: string | Buffer = "opencode") {
  const { claude, codex, grok } = QUALIFIED_ACPX_PROFILES;
  const files: Record<string, string | Buffer> = {
    "node_modules/node/bin/node": `#!/bin/sh\nexec '${process.execPath}' "$@"\n`,
    "node_modules/.bin/opencode": "#!/bin/sh\necho 1.18.34\n",
    "node_modules/opencode-ai/bin/opencode.exe": executable,
    "node_modules/opencode-ai/package.json": JSON.stringify({ version: "1.18.34" }),
    "node_modules/acpx/package.json": JSON.stringify({ version: QUALIFIED_ACPX_VERSION }),
    "node_modules/@agentclientprotocol/claude-agent-acp/package.json": JSON.stringify({ version: claude.agentServerVersion }),
    "node_modules/@agentclientprotocol/codex-acp/package.json": JSON.stringify({ version: codex.agentServerVersion }),
    "pnpm-lock.yaml": "lockfileVersion: '9.0'\n",
    "dist/cli/opencode-app-server-proxy.cjs": "proxy\n",
    "dist/cli/acpx-runtime-sidecar.cjs": "sidecar\n",
    "dist/providers/grok/launcher.cjs": "grok\n",
  };
  for (const [path, content] of Object.entries(files)) {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), content);
  }
  await chmod(join(root, "node_modules/node/bin/node"), 0o755);
  await chmod(join(root, "node_modules/.bin/opencode"), 0o755);
  const artifact = (path: string) => ({ path, sha256: sha(files[path]!) });
  const opencodeProxy = artifact("dist/cli/opencode-app-server-proxy.cjs");
  const acpxSidecar = artifact("dist/cli/acpx-runtime-sidecar.cjs");
  const distDigest = sha256DirectoryTree(join(root, "dist"));
  const payload = {
    pins: {
      nodeMinimum: "24.11.0", opencode: "1.18.34", acpx: QUALIFIED_ACPX_VERSION,
      claudeAcp: claude.agentServerVersion, codexAcp: codex.agentServerVersion,
      codex: codex.agentRuntimeVersion, grok: grok.agentRuntimeVersion,
    },
    acpxProfileDigests: { grok: grok.commandDigest, claude: claude.commandDigest, codex: codex.commandDigest },
    target: { platform: process.platform, architecture: process.arch },
    runnerSourceRevision: "b".repeat(40),
    distDigest,
    bridgeDigest: sha([opencodeProxy.sha256, acpxSidecar.sha256, distDigest].join("\n")),
    artifacts: {
      nodeCommand: artifact("node_modules/node/bin/node"),
      productionLock: artifact("pnpm-lock.yaml"),
      opencodeCommand: artifact("node_modules/.bin/opencode"),
      opencodeExecutable: artifact("node_modules/opencode-ai/bin/opencode.exe"),
      opencodeProxy,
      acpxSidecar,
      grokLauncher: artifact("dist/providers/grok/launcher.cjs"),
    },
  };
  const manifest = {
    schema: "paperclip-runner/remote-provider-pack/v1",
    payload,
    digest: sha(canonicalProviderPackJson(payload)),
  };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify(manifest));
  return resolveRemoteProviderPackSource(root);
}

function sandboxRunner(home: string) {
  const calls: string[] = [];
  const execute: CommandManagedRuntimeRunner["execute"] = async request => {
    const script = String(request.args?.[1] ?? "");
    calls.push(request.args?.[0] === "--version" ? "version"
      : script.includes("paperclip-pack-check") ? "full"
      : script.includes("paperclip-pack-identity") ? "identity" : "other");
    try {
      const result = await exec(request.command, request.args ?? [], { cwd: request.cwd, env: { ...process.env, HOME: home }, maxBuffer: 1 << 24 });
      return { exitCode: 0, signal: null, pid: null, startedAt: null, timedOut: false, stdout: result.stdout, stderr: result.stderr };
    } catch (error) {
      const failed = error as Error & { code?: number; stdout?: string; stderr?: string };
      return { exitCode: typeof failed.code === "number" ? failed.code : 127, signal: null, pid: null, startedAt: null, timedOut: false,
        stdout: failed.stdout ?? "", stderr: failed.stderr ?? String(error) };
    }
  };
  return { runner: { execute }, calls };
}

describe("provider pack seal", () => {
  it("does not re-hash an unchanged staged link on the same box's next start", async () => {
    clearSealedProviderPacksForTest();
    const sandbox = await mkdtemp(join(tmpdir(), "provider-pack-repeat-"));
    try {
      const home = join(sandbox, "home"), workspace = join(sandbox, "workspace");
      await mkdir(workspace, { recursive: true });
      const server = await writePack(join(sandbox, "server-pack"), Buffer.alloc(24 * 1024 * 1024));
      const image = join(home, ".local/share/paperclip-runner/provider-pack");
      await cp(server.configuredRoot, image, { recursive: true });
      const { runner, calls } = sandboxRunner(home);
      const target = {
        kind: "remote", transport: "sandbox", remoteCwd: workspace,
        environmentId: "env-repeat", leaseId: "lease-repeat", runner,
      } as const;
      const input = { target, runner, configuredProviderPackRoot: server.configuredRoot, manifest: server.manifest };
      expect((await prepareRemoteProviderPackOnTarget(input)).source).toBe("preinstalled");
      expect(await readlink(join(workspace, ".paperclip-runtime/paperclip-runner/provider-pack"))).toBe(image);

      calls.length = 0;
      expect((await prepareRemoteProviderPackOnTarget(input)).source).toBe("staged");
      expect(
        calls.length,
        `second start on the same box ran ${calls.length} remote commands; an unchanged staged pack should need at most the one-command kernel identity check`,
      ).toBeLessThanOrEqual(1);
      expect(calls).toEqual(["identity"]);
    } finally {
      await rm(sandbox, { recursive: true, force: true });
    }
  }, 120_000);

  it("hits the seal through a staged symlink and rejects a corrupted pack", async () => {
    clearSealedProviderPacksForTest();
    const sandbox = await mkdtemp(join(tmpdir(), "provider-pack-seal-integration-"));
    try {
      const home = join(sandbox, "home"), workspace = join(sandbox, "workspace");
      await mkdir(workspace, { recursive: true });
      const image = join(home, ".local/share/paperclip-runner/provider-pack");
      const { manifest } = await writePack(image);
      const staged = join(workspace, ".paperclip-runtime/paperclip-runner/provider-pack");
      await mkdir(dirname(staged), { recursive: true });
      await symlink(image, staged);
      const { runner, calls } = sandboxRunner(home);
      const seal = { targetKey: "sandbox:env-seal:lease-seal" };
      const provider = { kind: "opencode" as const };

      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: image, manifest, provider, seal })).resolves.toEqual(manifest);
      expect(calls).toEqual(["full", "version"]);

      // The staged symlink resolves to the sealed /image root: one metadata command, no re-hashing.
      calls.length = 0;
      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: staged, manifest, provider, seal })).resolves.toEqual(manifest);
      expect(calls).toEqual(["identity"]);

      // The acceptance flag does not split the key for an already fully verified pack.
      calls.length = 0;
      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: staged, manifest, provider, seal, acceptProvenance: true }))
        .resolves.toEqual(manifest);
      expect(calls).toEqual(["identity"]);

      // A same-size rewrite with its mtime restored still fails the seal and the full verification.
      const sidecar = join(image, "dist/cli/acpx-runtime-sidecar.cjs");
      const before = await stat(sidecar);
      expect(await readFile(sidecar, "utf8")).toBe("sidecar\n");
      await writeFile(sidecar, "sidecaX\n");
      await utimes(sidecar, before.atime, before.mtime);
      calls.length = 0;
      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: staged, manifest, provider, seal }))
        .rejects.toMatchObject({ failureCheck: "artifact_digest:acpxSidecar" });
      expect(calls).toEqual(["identity", "full"]);
    } finally {
      await rm(sandbox, { recursive: true, force: true });
    }
  }, 60_000);

  it("refuses a same-size in-place edit behind a symlinked dist directory", async () => {
    clearSealedProviderPacksForTest();
    const sandbox = await mkdtemp(join(tmpdir(), "provider-pack-seal-symlink-"));
    try {
      const home = join(sandbox, "home"), workspace = join(sandbox, "workspace");
      await mkdir(workspace, { recursive: true });
      const image = join(home, ".local/share/paperclip-runner/provider-pack");
      const { manifest } = await writePack(image);
      const outsideDist = join(sandbox, "outside-dist");
      await cp(join(image, "dist"), outsideDist, { recursive: true });
      await rm(join(image, "dist"), { recursive: true, force: true });
      await symlink(outsideDist, join(image, "dist"));
      const staged = join(workspace, ".paperclip-runtime/paperclip-runner/provider-pack");
      await mkdir(dirname(staged), { recursive: true });
      await symlink(image, staged);
      const { runner, calls } = sandboxRunner(home);
      const seal = { targetKey: "sandbox:env-symlink:lease-symlink" };
      const provider = { kind: "opencode" as const };

      // First start fully verifies the pack (including the directory behind the dist symlink) and seals it.
      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: image, manifest, provider, seal })).resolves.toEqual(manifest);
      expect(calls).toEqual(["full", "version"]);

      // Control: the unchanged staged link reuses the seal with the single metadata command.
      calls.length = 0;
      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: staged, manifest, provider, seal })).resolves.toEqual(manifest);
      expect(calls).toEqual(["identity"]);

      // Change one file's bytes behind the same staged real root: same size, inode and exact mtime via touch -r.
      const sidecar = join(outsideDist, "cli/acpx-runtime-sidecar.cjs");
      const before = await stat(sidecar, { bigint: true });
      const mtimeRef = join(sandbox, "mtime-ref");
      await exec("touch", ["-r", sidecar, mtimeRef]);
      expect(await readFile(sidecar, "utf8")).toBe("sidecar\n");
      await writeFile(sidecar, "sidecaX\n");
      await exec("touch", ["-r", mtimeRef, sidecar]);
      const after = await stat(sidecar, { bigint: true });
      expect(after.ino).toBe(before.ino);
      expect(after.size).toBe(before.size);
      expect(after.mtimeNs).toBe(before.mtimeNs);
      expect(after.ctimeNs).not.toBe(before.ctimeNs);
      expect(await readFile(join(staged, "dist/cli/acpx-runtime-sidecar.cjs"), "utf8")).toBe("sidecaX\n");

      // The next verification must not reuse the seal for changed bytes: full verification must run and refuse them.
      calls.length = 0;
      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: staged, manifest, provider, seal }))
        .rejects.toMatchObject({ failureCheck: "artifact_digest:acpxSidecar" });
      expect(calls).toEqual(["identity", "full"]);
    } finally {
      await rm(sandbox, { recursive: true, force: true });
    }
  }, 60_000);
});
