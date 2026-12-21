import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { PROVIDER_PACK_COMPATIBILITY } from "@paperclipai/paperclip-runner";
import {
  prepareRemoteProviderPackOnTarget,
  sha256DirectoryTree,
  verifyRemoteProviderPackManifest,
} from "./native-session-executor.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";

const exec = promisify(execFile);
const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const installedPack = process.env.PAPERCLIP_PI_PACK_ROOT?.trim();
const installedRuntime = installedPack ? join(installedPack, "pi-runtime") : "";
const runtimeAvailable = Boolean(installedRuntime && existsSync(installedRuntime));
const MODEL = { id: "paperclip-chat/deepseek-v4.1-flash-1214", name: "DeepSeek", provider: "paperclip-chat" };

function localSandboxRunner(home: string): CommandManagedRuntimeRunner {
  return {
    execute: async request => {
      try {
        const result = await exec(request.command, request.args ?? [], {
          cwd: request.cwd,
          env: { ...process.env, ...(request.env ?? {}), HOME: home },
          timeout: request.timeoutMs ?? 30_000,
          maxBuffer: 64 * 1024 * 1024,
        });
        return { pid: null, startedAt: null, exitCode: 0, timedOut: false, signal: null,
          stdout: result.stdout, stderr: result.stderr };
      } catch (error) {
        const failed = error as Error & { code?: number | string; signal?: string | null; stdout?: string; stderr?: string; killed?: boolean };
        return { pid: null, startedAt: null,
          exitCode: typeof failed.code === "number" ? failed.code : 127,
          timedOut: failed.killed === true || failed.signal === "SIGTERM",
          signal: failed.signal ?? null, stdout: failed.stdout ?? "", stderr: failed.stderr ?? String(error) };
      }
    },
    syncIn: async operations => {
      const results = [];
      for (const operation of operations) {
        let bytes = 0;
        for (const file of operation.files) {
          if (file.kind !== "directory" || !file.sourcePath) throw new Error("unexpected transfer");
          await mkdir(dirname(file.targetPath), { recursive: true });
          await rm(file.targetPath, { recursive: true, force: true });
          await exec("cp", ["-a", file.sourcePath, file.targetPath], { timeout: 120_000 });
          bytes += 1;
        }
        results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: bytes });
      }
      return { operations: results };
    },
  };
}

async function writePiPack(root: string, options: { runtimeSource?: string; resourcesText?: string } = {}) {
  const nodeText = `#!/bin/sh\nexec '${process.execPath.replaceAll("'", "'\\''")}' "$@"\n`;
  const lockText = "lockfileVersion: '9.0'\n";
  await mkdir(dirname(join(root, "node_modules/node/bin/node")), { recursive: true });
  await writeFile(join(root, "node_modules/node/bin/node"), nodeText, { mode: 0o755 });
  await writeFile(join(root, "pnpm-lock.yaml"), lockText);
  await mkdir(join(root, "dist"), { recursive: true });
  await writeFile(join(root, "dist", "marker"), "pi-rpc\n");
  await mkdir(join(root, "pi-runtime"), { recursive: true });
  if (options.runtimeSource) {
    await rm(join(root, "pi-runtime"), { recursive: true, force: true });
    await exec("cp", ["-a", options.runtimeSource, join(root, "pi-runtime")], { timeout: 120_000 });
  } else {
    await writeFile(join(root, "pi-runtime", "runtime.js"), "export const fixture = true;\n");
  }
  await mkdir(join(root, "pi-resources"), { recursive: true });
  await writeFile(join(root, "pi-resources", "resources.json"), options.resourcesText ?? "{}\n");
  const runtimeSha = sha256DirectoryTree(join(root, "pi-runtime"));
  const resourcesSha = sha256DirectoryTree(join(root, "pi-resources"));
  const distDigest = sha256DirectoryTree(join(root, "dist"));
  const payload = {
    compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc },
    pins: { nodeMinimum: "24.11.0" },
    target: { platform: process.platform, architecture: process.arch },
    runnerSourceRevision: "a".repeat(40),
    distDigest,
    pi_rpc: {
      version: "1.10.0",
      runtime: { path: "pi-runtime", sha256: runtimeSha },
      resources: { path: "pi-resources", sha256: resourcesSha },
    },
    artifacts: {
      nodeCommand: { path: "node_modules/node/bin/node", sha256: sha(nodeText) },
      productionLock: { path: "pnpm-lock.yaml", sha256: sha(lockText) },
    },
  };
  const manifest = {
    schema: "paperclip-runner/remote-provider-pack/v1",
    digest: sha(canonicalProviderPackJson(payload)),
    payload,
  };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify(manifest));
  await verifyRemoteProviderPackManifest(root);
  return manifest as never;
}

async function preparePiPack(input: {
  leaseDir: string;
  sourceRoot: string;
  manifest: Awaited<ReturnType<typeof verifyRemoteProviderPackManifest>>;
}) {
  await mkdir(input.leaseDir, { recursive: true });
  const runner = localSandboxRunner(join(input.leaseDir, ".pi-home"));
  return prepareRemoteProviderPackOnTarget({
    target: { kind: "remote", transport: "sandbox", remoteCwd: input.leaseDir, runner } as never,
    runner,
    configuredProviderPackRoot: input.sourceRoot,
    manifest: input.manifest,
    provider: { kind: "pi_rpc" },
  });
}

/** The exact Pi system prompt the real bundled Pi package builds from its own location. */
async function piSystemPrompt(packRoot: string, home: string) {
  const entry = join(packRoot, "pi-runtime/node_modules/@earendil-works/pi-coding-agent/dist/core/system-prompt.js");
  const script = [
    "import { pathToFileURL } from 'node:url';",
    "const m = await import(pathToFileURL(process.argv[1]).href);",
    `const input = { cwd: '/workspace', model: ${JSON.stringify(MODEL)} };`,
    "process.stdout.write(JSON.stringify({ sections: m.buildSystemPromptSections(input), prompt: m.buildSystemPrompt(input) }));",
  ].join("\n");
  const { stdout } = await exec(process.execPath, ["--input-type=module", "-e", script, entry], {
    env: { ...process.env, HOME: home },
    timeout: 30_000,
    maxBuffer: 32 * 1024 * 1024,
  });
  return JSON.parse(stdout) as { sections: Record<string, string>; prompt: string };
}

let sharedRoot = "", sourceRoot = "", manifest: Awaited<ReturnType<typeof verifyRemoteProviderPackManifest>>;
beforeAll(async () => {
  if (!runtimeAvailable) return;
  sharedRoot = await mkdtemp(join(tmpdir(), "pi-pack-stable-root-source-"));
  sourceRoot = join(sharedRoot, "source-pack");
  manifest = await writePiPack(sourceRoot, { runtimeSource: installedRuntime });
}, 120_000);
afterAll(async () => {
  if (sharedRoot) await rm(sharedRoot, { recursive: true, force: true });
});

it.skipIf(!runtimeAvailable)("a Pi conversation resumed on a fresh box keeps the same pack path and system prompt", async () => {
  const root = await mkdtemp(join(tmpdir(), "pi-pack-stable-root-"));
  let secondRoot: string | null = null;
  try {
    const first = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot, manifest });
    const firstPrompt = await piSystemPrompt(first.root, join(root, "home-a"));
    expect(firstPrompt.sections.docs).toContain(`${first.root}/pi-runtime/`);

    // A fresh box has no staged pack; the second lease stages the same pack under its own workspace.
    await rm(first.root, { recursive: true, force: true });
    const second = await preparePiPack({ leaseDir: join(root, "lease-b"), sourceRoot, manifest });
    secondRoot = second.root;
    const secondPrompt = await piSystemPrompt(second.root, join(root, "home-b"));

    expect(second.root, "the provider pack path must be the same on every box, not lease-rooted").toBe(first.root);
    expect(secondPrompt.sections.docs, "Pi's docs paths must be byte-identical after a fresh-box resume").toBe(firstPrompt.sections.docs);
    expect(secondPrompt.prompt).toBe(firstPrompt.prompt);
    expect(second.root.startsWith(join(root, "lease-b"))).toBe(false);
  } finally {
    if (secondRoot) await rm(secondRoot, { recursive: true, force: true });
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);

it.skipIf(!runtimeAvailable)("control: two leases on one box share a valid staged pack without colliding", async () => {
  const root = await mkdtemp(join(tmpdir(), "pi-pack-stable-root-box-"));
  let firstRoot: string | null = null, secondRoot: string | null = null;
  try {
    const first = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot, manifest });
    firstRoot = first.root;
    const firstPrompt = await piSystemPrompt(first.root, join(root, "home-a"));
    const markerPath = join(first.root, "pi-resources/resources.json");
    const rootBefore = await stat(first.root);
    const markerBefore = await stat(markerPath);

    // Same box, second lease: a valid shared pack is reused in place, never deleted or rewritten.
    const second = await preparePiPack({ leaseDir: join(root, "lease-b"), sourceRoot, manifest });
    secondRoot = second.root;
    const secondPrompt = await piSystemPrompt(second.root, join(root, "home-b"));
    expect(await readFile(markerPath, "utf8")).toBe("{}\n");
    if (second.root === first.root) {
      expect(second.source).toBe("staged");
      expect((await stat(first.root)).ino).toBe(rootBefore.ino);
      expect((await stat(markerPath)).ino).toBe(markerBefore.ino);
      expect(secondPrompt).toEqual(firstPrompt);
    } else {
      // Base stages per lease; either way each lease has its own intact pack.
      expect(first.root).not.toBe(second.root);
      expect(firstPrompt.sections.docs).toContain(`${first.root}/pi-runtime/`);
      expect(secondPrompt.sections.docs).toContain(`${second.root}/pi-runtime/`);
    }
  } finally {
    if (secondRoot) await rm(secondRoot, { recursive: true, force: true });
    if (firstRoot && firstRoot !== secondRoot) await rm(firstRoot, { recursive: true, force: true });
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);

it.skipIf(!runtimeAvailable)("control: pack digest and identity verification still run on real staged files", async () => {
  const root = await mkdtemp(join(tmpdir(), "pi-pack-stable-root-verify-"));
  let stagedRoot: string | null = null;
  try {
    const first = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot, manifest });
    stagedRoot = first.root;
    await verifyRemoteProviderPackManifest(first.root);
    await writeFile(join(first.root, "dist/marker"), "tampered\n");
    await expect(verifyRemoteProviderPackManifest(first.root)).rejects.toThrow(/digest mismatch/);
    // Re-preparing replaces the tampered files and verifies the uploaded bytes again.
    const repaired = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot, manifest });
    expect(repaired.root).toBe(first.root);
    expect(repaired.source).toBe("uploaded");
    expect(await readFile(join(repaired.root, "dist/marker"), "utf8")).toBe("pi-rpc\n");
    await verifyRemoteProviderPackManifest(repaired.root);
  } finally {
    if (stagedRoot) await rm(stagedRoot, { recursive: true, force: true });
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);

it.skipIf(!runtimeAvailable)("control: a same-box resumed conversation keeps its exact Pi system prompt", async () => {
  const root = await mkdtemp(join(tmpdir(), "pi-pack-stable-root-same-box-"));
  let stagedRoot: string | null = null;
  try {
    const first = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot, manifest });
    stagedRoot = first.root;
    const firstPrompt = await piSystemPrompt(first.root, join(root, "home-a"));
    const again = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot, manifest });
    const secondPrompt = await piSystemPrompt(again.root, join(root, "home-b"));
    expect(again.root).toBe(first.root);
    expect(again.source).toBe("staged");
    expect(secondPrompt).toEqual(firstPrompt);
    expect(secondPrompt.sections.docs).toContain(`${first.root}/pi-runtime/`);
  } finally {
    if (stagedRoot) await rm(stagedRoot, { recursive: true, force: true });
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);
