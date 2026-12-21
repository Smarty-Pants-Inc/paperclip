import { createHash } from "node:crypto";
import { execFile } from "node:child_process";
import { chmod, mkdir, mkdtemp, rename, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { describe, expect, it } from "vitest";
import { QUALIFIED_ACPX_PROFILES, QUALIFIED_ACPX_VERSION } from "../../vendor/paperclip-runner/index.js";
import { resolveRemoteProviderPackSource, sha256DirectoryTree } from "./native-session-executor.js";
import { canonicalProviderPackJson, clearSealedProviderPacksForTest, verifyRemoteProviderPack } from "./remote-provider-pack-verification.js";

const exec = promisify(execFile);
const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;

async function writePack(root: string) {
  const { claude, codex, grok } = QUALIFIED_ACPX_PROFILES;
  const files: Record<string, string> = {
    "node_modules/node/bin/node": `#!/bin/sh\nexec '${process.execPath}' "$@"\n`,
    "node_modules/.bin/opencode": "#!/bin/sh\necho 1.18.34\n",
    "node_modules/opencode-ai/bin/opencode.exe": "opencode",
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

describe("provider pack seal with directory links", () => {
  it("fully verifies every start when a linked provider directory is outside the pack", async () => {
    clearSealedProviderPacksForTest();
    const sandbox = await mkdtemp(join(tmpdir(), "provider-pack-external-"));
    try {
      const image = join(sandbox, "provider-pack");
      const { manifest } = await writePack(image);
      const providerDir = join(image, "node_modules/opencode-ai");
      // A sibling sharing the pack's name prefix is not a descendant.
      const outside = join(sandbox, "provider-pack-deps");
      await rename(providerDir, outside);
      await symlink(outside, providerDir);
      const { runner, calls } = sandboxRunner(sandbox);
      const verify = () => verifyRemoteProviderPack({
        runner, cwd: sandbox, packRoot: image, manifest,
        provider: { kind: "opencode" }, seal: { targetKey: "sandbox:env-external:lease-external" },
      });
      await expect(verify()).resolves.toEqual(manifest);
      expect(calls).toEqual(["full", "version"]);
      calls.length = 0;
      await expect(verify()).resolves.toEqual(manifest);
      expect(calls).toEqual(["full", "version"]);

      await writeFile(join(outside, "bin/opencode.exe"), "opencodX");
      calls.length = 0;
      await expect(verify()).rejects.toMatchObject({ failureCheck: "artifact_digest:opencodeExecutable" });
      expect(calls).toEqual(["full"]);
    } finally {
      await rm(sandbox, { recursive: true, force: true });
    }
  }, 60_000);

  it("walks a symlink loop to the end and keeps the seal correct", async () => {
    clearSealedProviderPacksForTest();
    const sandbox = await mkdtemp(join(tmpdir(), "provider-pack-seal-cycle-"));
    try {
      const home = join(sandbox, "home"), workspace = join(sandbox, "workspace");
      await mkdir(workspace, { recursive: true });
      const image = join(home, ".local/share/paperclip-runner/provider-pack");
      const { manifest } = await writePack(image);
      const store = join(image, "store");
      await mkdir(store);
      await writeFile(join(store, "note.txt"), "one\n");
      // The link sorts before its in-pack target, which links back to the root.
      // The identity walk must terminate and keep this pack eligible for reuse.
      await symlink(store, join(image, "linked"));
      await symlink(image, join(store, "back"));
      await symlink(".", join(image, "self"));
      await mkdir(join(image, "loopdir"));
      await symlink("..", join(image, "loopdir/up"));
      const staged = join(workspace, ".paperclip-runtime/paperclip-runner/provider-pack");
      await mkdir(dirname(staged), { recursive: true });
      await symlink(image, staged);
      const { runner, calls } = sandboxRunner(home);
      const seal = { targetKey: "sandbox:env-cycle:lease-cycle" };
      const provider = { kind: "opencode" as const };

      // First start fully verifies the pack, walks the cycles and seals it.
      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: image, manifest, provider, seal })).resolves.toEqual(manifest);
      expect(calls).toEqual(["full", "version"]);

      // The walk ends and the unchanged staged link reuses the seal.
      calls.length = 0;
      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: staged, manifest, provider, seal })).resolves.toEqual(manifest);
      expect(calls).toEqual(["identity"]);

      // A same-size change behind the symlinked directory crosses the cycle:
      // the identity changes, full verification runs again, and the pack re-seals.
      const note = join(store, "note.txt");
      const before = await stat(note, { bigint: true });
      const mtimeRef = join(sandbox, "mtime-ref");
      await exec("touch", ["-r", note, mtimeRef]);
      await writeFile(note, "two\n");
      await exec("touch", ["-r", mtimeRef, note]);
      const after = await stat(note, { bigint: true });
      expect(after.mtimeNs).toBe(before.mtimeNs);
      expect(after.ctimeNs).not.toBe(before.ctimeNs);
      calls.length = 0;
      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: staged, manifest, provider, seal })).resolves.toEqual(manifest);
      expect(calls).toEqual(["identity", "full", "version"]);

      calls.length = 0;
      await expect(verifyRemoteProviderPack({ runner, cwd: workspace, packRoot: staged, manifest, provider, seal })).resolves.toEqual(manifest);
      expect(calls).toEqual(["identity"]);
    } finally {
      await rm(sandbox, { recursive: true, force: true });
    }
  }, 60_000);
});
