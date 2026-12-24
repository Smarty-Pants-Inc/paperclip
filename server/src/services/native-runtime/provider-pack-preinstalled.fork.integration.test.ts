import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { chmod, cp, lstat, mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, posix } from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { QUALIFIED_ACPX_PROFILES, QUALIFIED_ACPX_VERSION } from "../../vendor/paperclip-runner/index.js";
import { createNativeRunTrace, type NativeRunTrace } from "./native-run-trace.js";
import { prepareRemoteProviderPackOnTarget, resolveRemoteProviderPackSource, sha256DirectoryTree } from "./native-session-executor.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";

const exec = promisify(execFile);
const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;

async function writePack(root: string, revision: string) {
  const files: Record<string, string> = {
    "node_modules/node/bin/node": `#!/bin/sh\nexec '${process.execPath}' "$@"\n`,
    "node_modules/.bin/opencode": "#!/bin/sh\necho 1.18.34\n",
    "node_modules/opencode-ai/bin/opencode.exe": "opencode-binary\n",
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
    bridgeDigest: `sha256:${createHash("sha256")
      .update(proxy.sha256)
      .update("\n")
      .update(sidecar.sha256)
      .update("\n")
      .update(distDigest)
      .digest("hex")}`,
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

type LocalEvent = { kind: "execute"; script: string | null } | { kind: "syncIn" };

function localRunner(home: string, workspace: string) {
  const calls = { events: [] as LocalEvent[], uploads: 0, bytesUploaded: 0 };
  const runner: CommandManagedRuntimeRunner = {
    execute: async request => {
      calls.events.push({ kind: "execute", script: request.command === "sh" ? request.args?.[1] ?? null : null });
      try {
        const result = await exec(request.command, request.args ?? [], {
          cwd: request.cwd,
          env: { ...process.env, HOME: home },
          maxBuffer: 1 << 24,
        });
        return { exitCode: 0, signal: null, pid: null, startedAt: null, timedOut: false, stdout: result.stdout, stderr: result.stderr };
      } catch (error) {
        const failed = error as Error & { code?: number; stdout?: string; stderr?: string };
        return {
          exitCode: typeof failed.code === "number" ? failed.code : 127,
          signal: null,
          pid: null,
          startedAt: null,
          timedOut: false,
          stdout: failed.stdout ?? "",
          stderr: failed.stderr ?? String(error),
        };
      }
    },
    syncIn: async operations => {
      calls.events.push({ kind: "syncIn" });
      const results = [];
      for (const operation of operations) {
        let bytes = 0;
        for (const file of operation.files) {
          if (file.kind !== "directory" || !file.sourcePath) throw new Error("unexpected transfer");
          const root = posix.normalize(workspace);
          const normalized = posix.normalize(file.targetPath);
          if (normalized !== root && !normalized.startsWith(`${root}/`)) {
            throw new Error(`sync target path escapes the workspace remote dir: ${file.targetPath}`);
          }
          const entries = await stat(file.sourcePath);
          if (!entries.isDirectory()) throw new Error("unexpected non-directory upload");
          await mkdir(dirname(file.targetPath), { recursive: true });
          await cp(file.sourcePath, file.targetPath, { recursive: true });
          calls.uploads += 1;
          bytes += 1;
        }
        calls.bytesUploaded += bytes;
        results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: 0 });
      }
      return { operations: results };
    },
  };
  return { runner, calls };
}

function spanRows(events: Array<{ payload?: unknown }>) {
  return events
    .map(event => (event.payload && typeof event.payload === "object" ? event.payload as Record<string, unknown> : null))
    .filter((payload): payload is Record<string, unknown> => typeof payload?.span === "string");
}

async function traceWithEvents() {
  const events: Array<{ eventType: string; payload?: unknown }> = [];
  const trace = createNativeRunTrace({
    runId: "provider-pack-preinstalled",
    onEvent: async event => { events.push(event as { eventType: string; payload?: unknown }); },
  });
  return { trace, events };
}

async function runPrepare(input: {
  transport: "sandbox" | "ssh";
  home: string;
  workspace: string;
  controllerRoot: string;
  manifest: ReturnType<typeof resolveRemoteProviderPackSource>["manifest"];
}) {
  const { runner, calls } = localRunner(input.home, input.workspace);
  const { trace, events } = await traceWithEvents();
  const logs: string[] = [];
  const prepared = await prepareRemoteProviderPackOnTarget({
    target: {
      kind: "remote",
      transport: input.transport,
      remoteCwd: input.workspace,
      runner,
      ...(input.transport === "ssh" ? { spec: { hostname: "remote.invalid", username: "runner" } } : {}),
    } as never,
    runner,
    configuredProviderPackRoot: input.controllerRoot,
    manifest: input.manifest,
    trace,
    onLog: (_stream, chunk) => { logs.push(chunk); },
  });
  await trace.finish("ok");
  return { prepared, calls, logs: logs.join(""), spans: spanRows(events) };
}

describe("preinstalled provider pack fast path", () => {
  let root: string;
  let controllerRoot: string;
  let server: ReturnType<typeof resolveRemoteProviderPackSource>;
  const stagePath = (workspace: string) => posix.join(workspace, ".paperclip-runtime", "paperclip-runner", "provider-pack");

  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "provider-pack-preinstalled-"));
    controllerRoot = join(root, "controller-pack");
    await writePack(controllerRoot, "b");
    server = resolveRemoteProviderPackSource(controllerRoot);
  });

  afterAll(async () => {
    await rm(root, { recursive: true, force: true });
  });

  it("uses a sandbox image pack at the discovered home path with zero uploads", async () => {
    const sandbox = await mkdtemp(join(root, "sandbox-image-"));
    const home = join(sandbox, "home");
    const workspace = join(sandbox, "workspace");
    await mkdir(workspace, { recursive: true });
    const imagePack = join(home, ".local/share/paperclip-runner/provider-pack");
    await writePack(imagePack, "b");

    const result = await runPrepare({ transport: "sandbox", home, workspace, controllerRoot, manifest: server.manifest });
    const target = stagePath(workspace);

    expect(result.prepared).toEqual({ root: target, manifest: server.manifest, source: "preinstalled" });
    expect(result.calls.uploads).toBe(0);
    expect(result.calls.events.some(event => event.kind === "execute" && event.script === `rm -rf -- '${target}'`)).toBe(false);
    expect(result.logs).toContain("using manifest-matched preinstalled provider pack");
    expect((await lstat(target)).isSymbolicLink()).toBe(true);
    expect(result.spans.find(row => row.span === "provider_pack.select")).toMatchObject({
      stateSource: "preinstalled",
      reason: "verified_pack_reused",
    });
    expect(result.spans.map(row => row.span)).toEqual(expect.arrayContaining([
      "provider_pack.discover",
      "provider_pack.verify_preinstalled",
      "provider_pack.link_preinstalled",
    ]));
    expect(result.spans.map(row => row.span)).not.toEqual(expect.arrayContaining([
      "provider_pack.clear_stale",
      "provider_pack.upload",
    ]));
  });

  it("copies a digest-keyed SSH cache pack at the discovered digest path with zero uploads", async () => {
    const sandbox = await mkdtemp(join(root, "ssh-cache-exact-"));
    const home = join(sandbox, "home");
    const workspace = join(sandbox, "workspace");
    await mkdir(workspace, { recursive: true });
    const digestHex = server.manifest.digest.slice("sha256:".length);
    const cachedPack = join(home, ".local/share/paperclip-runner/cache/provider-pack", digestHex);
    await writePack(cachedPack, "b");

    const result = await runPrepare({ transport: "ssh", home, workspace, controllerRoot, manifest: server.manifest });
    const target = stagePath(workspace);

    expect(result.prepared).toEqual({ root: target, manifest: server.manifest, source: "preinstalled" });
    expect(result.calls.uploads).toBe(0);
    expect(result.calls.events.some(event => event.kind === "execute" && event.script === `rm -rf -- '${target}'`)).toBe(false);
    expect(result.logs).toContain("reusing cached provider pack from the SSH host");
    expect((await lstat(target)).isSymbolicLink()).toBe(false);
    expect(result.spans.find(row => row.span === "provider_pack.select")).toMatchObject({
      stateSource: "preinstalled",
      reason: "verified_pack_reused",
    });
    expect(result.spans.filter(row => row.span === "provider_pack.verify_preinstalled").some(row => row.outcome === "ok")).toBe(true);
    expect(result.spans.map(row => row.span)).toEqual(expect.arrayContaining([
      "provider_pack.discover",
      "provider_pack.verify_preinstalled",
      "provider_pack.link_preinstalled",
    ]));
    expect(result.spans.map(row => row.span)).not.toEqual(expect.arrayContaining([
      "provider_pack.clear_stale",
      "provider_pack.upload",
    ]));
  });

  it("clears and uploads when one byte of cached provider-pack.json differs, naming the check", async () => {
    const sandbox = await mkdtemp(join(root, "ssh-cache-corrupt-"));
    const home = join(sandbox, "home");
    const workspace = join(sandbox, "workspace");
    await mkdir(workspace, { recursive: true });
    const digestHex = server.manifest.digest.slice("sha256:".length);
    const cachedPack = join(home, ".local/share/paperclip-runner/cache/provider-pack", digestHex);
    await writePack(cachedPack, "b");
    const cachedManifestPath = join(cachedPack, "provider-pack.json");
    const before = await readFile(cachedManifestPath, "utf8");
    const marker = `"runnerSourceRevision":"${"b".repeat(40)}"`;
    expect(before).toContain(marker);
    const changed = before.replace(marker, `"runnerSourceRevision":"c${"b".repeat(39)}"`);
    expect(changed).not.toBe(before);
    expect(Buffer.byteLength(changed) - Buffer.byteLength(before)).toBe(0);
    let differingBytes = 0;
    for (let index = 0; index < before.length; index += 1) {
      if (before[index] !== changed[index]) differingBytes += 1;
    }
    expect(differingBytes).toBe(1);
    await writeFile(cachedManifestPath, changed);

    const result = await runPrepare({ transport: "ssh", home, workspace, controllerRoot, manifest: server.manifest });
    const target = stagePath(workspace);

    expect(result.prepared).toEqual({ root: target, manifest: server.manifest, source: "uploaded" });
    expect(result.calls.uploads).toBe(1);
    expect(result.logs).not.toContain("reusing cached provider pack from the SSH host");
    expect(result.logs).not.toContain("using manifest-matched preinstalled provider pack");
    const clearIndex = result.calls.events.findIndex(event =>
      event.kind === "execute" && event.script === `rm -rf -- '${target}'`);
    const firstUploadIndex = result.calls.events.findIndex(event => event.kind === "syncIn");
    expect(clearIndex).toBeGreaterThanOrEqual(0);
    expect(firstUploadIndex).toBeGreaterThan(clearIndex);
    expect(result.spans.find(row => row.span === "provider_pack.select")).toMatchObject({
      stateSource: "uploaded",
      reason: "cached_packs_unverified",
      check: "manifest_mismatch:runnerSourceRevision",
    });
    const verifyPreinstalled = result.spans.filter(row => row.span === "provider_pack.verify_preinstalled");
    expect(verifyPreinstalled.some(row =>
      row.outcome === "failed" && row.check === "manifest_mismatch:runnerSourceRevision")).toBe(true);
    expect(result.spans.map(row => row.span)).toEqual(expect.arrayContaining([
      "provider_pack.clear_stale",
      "provider_pack.upload",
      "provider_pack.verify_uploaded",
    ]));
  });
});
