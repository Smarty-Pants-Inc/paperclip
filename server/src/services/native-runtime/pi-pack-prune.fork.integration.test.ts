import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { cp, lstat, mkdir, mkdtemp, readFile, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import {
  buildSshEnvLabFixtureConfig, createSshCommandManagedRuntimeRunner, getSshEnvLabSupport,
  startSshEnvLabFixture, stopSshEnvLabFixture,
} from "@paperclipai/adapter-utils/ssh";
import { PROVIDER_PACK_COMPATIBILITY } from "@paperclipai/paperclip-runner";
import { createNativeRunTrace, NATIVE_RUN_SPAN_EVENT_TYPE } from "./native-run-trace.js";
import {
  prepareRemoteProviderPackOnTarget,
  sha256DirectoryTree,
  stagedPiProviderPackRootForManifest,
  verifyRemoteProviderPackManifest,
} from "./native-session-executor.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";

const exec = promisify(execFile);
const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const installedPack = process.env.PAPERCLIP_PI_PACK_ROOT?.trim();
const installedRuntime = installedPack ? join(installedPack, "pi-runtime") : "";
const runtimeAvailable = Boolean(installedRuntime && existsSync(installedRuntime));
const sshLab = await getSshEnvLabSupport();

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
          await cp(file.sourcePath, file.targetPath, { recursive: true });
          bytes += 1;
        }
        results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: bytes });
      }
      return { operations: results };
    },
  };
}

async function writePiPack(root: string, options: { runtimeSource: string; resourcesText: string }) {
  const nodeText = `#!/bin/sh\nexec '${process.execPath.replaceAll("'", "'\\''")}' "$@"\n`;
  const lockText = "lockfileVersion: '9.0'\n";
  await mkdir(dirname(join(root, "node_modules/node/bin/node")), { recursive: true });
  await writeFile(join(root, "node_modules/node/bin/node"), nodeText, { mode: 0o755 });
  await writeFile(join(root, "pnpm-lock.yaml"), lockText);
  await mkdir(join(root, "dist"), { recursive: true });
  await writeFile(join(root, "dist", "marker"), "pi-rpc\n");
  await rm(join(root, "pi-runtime"), { recursive: true, force: true });
  await exec("cp", ["-a", options.runtimeSource, join(root, "pi-runtime")], { timeout: 120_000 });
  await mkdir(join(root, "pi-resources"), { recursive: true });
  await writeFile(join(root, "pi-resources", "resources.json"), options.resourcesText);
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
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ ...manifest, schema: "paperclip-runner/remote-provider-pack/v1" }));
  await verifyRemoteProviderPackManifest(root);
  return manifest as never;
}

type PiManifest = Awaited<ReturnType<typeof verifyRemoteProviderPackManifest>>;
type LiveLeaseDigests = readonly string[] | (() => Promise<readonly string[]>);

async function preparePiPack(input: {
  leaseDir: string;
  sourceRoot: string;
  manifest: PiManifest;
  liveLeaseProviderPackDigests?: LiveLeaseDigests;
  trace?: ReturnType<typeof createNativeRunTrace>;
}) {
  await mkdir(input.leaseDir, { recursive: true });
  const runner = localSandboxRunner(join(input.leaseDir, ".pi-home"));
  // Cast through an untyped shape so this RED test also runs against the base
  // tree, which does not yet know the live-lease digest input.
  return prepareRemoteProviderPackOnTarget({
    target: { kind: "remote", transport: "sandbox", remoteCwd: input.leaseDir, runner } as never,
    runner,
    configuredProviderPackRoot: input.sourceRoot,
    manifest: input.manifest,
    provider: { kind: "pi_rpc" },
    ...(input.liveLeaseProviderPackDigests !== undefined
      ? { liveLeaseProviderPackDigests: input.liveLeaseProviderPackDigests }
      : {}),
    ...(input.trace ? { trace: input.trace } : {}),
  } as never);
}

async function removeDigestDir(path: string) {
  if (existsSync(path)) await rm(path, { recursive: true, force: true });
}

let sharedRoot = "", sourceA = "", sourceB = "";
let manifestA: PiManifest, manifestB: PiManifest;
beforeAll(async () => {
  if (!runtimeAvailable) return;
  sharedRoot = await mkdtemp(join(tmpdir(), "pi-pack-prune-source-"));
  sourceA = join(sharedRoot, "source-a");
  sourceB = join(sharedRoot, "source-b");
  manifestA = await writePiPack(sourceA, { runtimeSource: installedRuntime, resourcesText: "{\"variant\":\"a\"}\n" });
  manifestB = await writePiPack(sourceB, { runtimeSource: installedRuntime, resourcesText: "{\"variant\":\"b\"}\n" });
  expect(manifestA.digest).not.toBe(manifestB.digest);
}, 180_000);
afterAll(async () => {
  if (sharedRoot) await rm(sharedRoot, { recursive: true, force: true });
});

it.skipIf(!runtimeAvailable)("after the next digest is verified and in use, an older staged digest directory is removed", async () => {
  const root = await mkdtemp(join(tmpdir(), "pi-pack-prune-red-"));
  let rootA: string | null = null, rootB: string | null = null;
  try {
    const first = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot: sourceA, manifest: manifestA,
      liveLeaseProviderPackDigests: [] });
    rootA = first.root;
    expect((await stat(rootA)).isDirectory()).toBe(true);

    const spans: Record<string, unknown>[] = [];
    const trace = createNativeRunTrace({ runId: "pi-pack-prune-red-run", startedAtMs: Date.now(),
      onEvent: async event => {
        if (event.eventType === NATIVE_RUN_SPAN_EVENT_TYPE) spans.push(event.payload as Record<string, unknown>);
      } });
    const second = await preparePiPack({ leaseDir: join(root, "lease-b"), sourceRoot: sourceB, manifest: manifestB,
      liveLeaseProviderPackDigests: async () => [], trace });
    rootB = second.root;
    await trace.finish("ok");

    expect(rootB).toBe(stagedPiProviderPackRootForManifest(manifestB));
    expect(rootA).toBe(stagedPiProviderPackRootForManifest(manifestA));
    expect(existsSync(rootA), "an older staged digest must be removed once the new digest is verified and in use").toBe(false);
    expect((await stat(rootB)).isDirectory()).toBe(true);
    const prune = spans.find(span => span.span === "provider_pack.prune");
    expect(prune).toMatchObject({ removedDigests: 1 });
  } finally {
    if (rootA) await removeDigestDir(rootA);
    if (rootB) await removeDigestDir(rootB);
    await rm(root, { recursive: true, force: true });
  }
}, 180_000);

it.skipIf(!runtimeAvailable)("control: same-digest reuse stays unchanged and does not remove its staged directory", async () => {
  const root = await mkdtemp(join(tmpdir(), "pi-pack-prune-same-"));
  let stagedRoot: string | null = null;
  try {
    const first = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot: sourceA, manifest: manifestA,
      liveLeaseProviderPackDigests: [] });
    stagedRoot = first.root;
    const marker = join(stagedRoot, "pi-resources/resources.json");
    const markerIno = (await stat(marker)).ino;
    const rootIno = (await stat(stagedRoot)).ino;
    const again = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot: sourceA, manifest: manifestA,
      liveLeaseProviderPackDigests: [] });
    expect(again.root).toBe(stagedRoot);
    expect(again.source).toBe("staged");
    expect((await stat(stagedRoot)).ino).toBe(rootIno);
    expect((await stat(marker)).ino).toBe(markerIno);
    expect(await readFile(marker, "utf8")).toBe("{\"variant\":\"a\"}\n");
  } finally {
    if (stagedRoot) await removeDigestDir(stagedRoot);
    await rm(root, { recursive: true, force: true });
  }
}, 180_000);

it.skipIf(!runtimeAvailable)("control: two live leases on one box with different admitted digests keep both", async () => {
  const root = await mkdtemp(join(tmpdir(), "pi-pack-prune-live-"));
  let rootA: string | null = null, rootB: string | null = null;
  try {
    const first = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot: sourceA, manifest: manifestA,
      liveLeaseProviderPackDigests: [] });
    rootA = first.root;
    const second = await preparePiPack({ leaseDir: join(root, "lease-b"), sourceRoot: sourceB, manifest: manifestB,
      liveLeaseProviderPackDigests: async () => [manifestA.digest] });
    rootB = second.root;
    expect(rootA).not.toBe(rootB);
    expect((await stat(rootA)).isDirectory()).toBe(true);
    expect((await stat(rootB)).isDirectory()).toBe(true);
    expect(JSON.parse(await readFile(join(rootA, "provider-pack.json"), "utf8")).digest).toBe(manifestA.digest);
    expect(JSON.parse(await readFile(join(rootB, "provider-pack.json"), "utf8")).digest).toBe(manifestB.digest);
    expect(await readFile(join(rootA, "pi-resources/resources.json"), "utf8")).toBe("{\"variant\":\"a\"}\n");
    expect(await readFile(join(rootB, "pi-resources/resources.json"), "utf8")).toBe("{\"variant\":\"b\"}\n");
  } finally {
    if (rootA) await removeDigestDir(rootA);
    if (rootB) await removeDigestDir(rootB);
    await rm(root, { recursive: true, force: true });
  }
}, 180_000);

it.skipIf(!runtimeAvailable)("control: non-hex and symlinked entries under the pack root are left alone", async () => {
  const root = await mkdtemp(join(tmpdir(), "pi-pack-prune-guard-"));
  const packRoot = dirname(stagedPiProviderPackRootForManifest(manifestA));
  const nonHex = join(packRoot, "not-a-hex-digest");
  const linkName = "f".repeat(64);
  const linkPath = join(packRoot, linkName);
  const outside = join(root, "outside");
  const marker = join(outside, "keep.txt");
  let rootA: string | null = null, rootB: string | null = null;
  try {
    await mkdir(packRoot, { recursive: true });
    await mkdir(nonHex, { recursive: true });
    await mkdir(outside, { recursive: true });
    await writeFile(marker, "outside data\n");
    await symlink(outside, linkPath);

    const first = await preparePiPack({ leaseDir: join(root, "lease-a"), sourceRoot: sourceA, manifest: manifestA,
      liveLeaseProviderPackDigests: [] });
    rootA = first.root;
    const second = await preparePiPack({ leaseDir: join(root, "lease-b"), sourceRoot: sourceB, manifest: manifestB,
      liveLeaseProviderPackDigests: [] });
    rootB = second.root;

    expect((await lstat(nonHex)).isDirectory()).toBe(true);
    expect((await lstat(linkPath)).isSymbolicLink()).toBe(true);
    expect(await readFile(marker, "utf8")).toBe("outside data\n");
  } finally {
    if (rootA) await removeDigestDir(rootA);
    if (rootB) await removeDigestDir(rootB);
    await rm(nonHex, { recursive: true, force: true });
    await rm(linkPath, { force: true });
    await rm(root, { recursive: true, force: true });
  }
}, 180_000);

it.skipIf(!runtimeAvailable || !sshLab.supported)("an SSH target never prunes staged packs because its live lease identity is an ssh:// URL", async () => {
  const root = await mkdtemp(join(tmpdir(), "pi-pack-prune-ssh-"));
  let rootA: string | null = null, rootB: string | null = null, sshd: Awaited<ReturnType<typeof startSshEnvLabFixture>> | null = null;
  try {
    sshd = await startSshEnvLabFixture({ statePath: join(root, "lab", "state.json") });
    const config = await buildSshEnvLabFixtureConfig(sshd);
    const remoteCwd = sshd.workspaceDir;
    const runner = createSshCommandManagedRuntimeRunner({ spec: { ...config, remoteCwd }, fileSync: true });
    const target = {
      kind: "remote", transport: "ssh", environmentId: randomUUID(), leaseId: randomUUID(),
      remoteCwd, spec: { ...config, remoteCwd, useHostAuth: false },
    } as never;
    // Environment leases on SSH store ssh://user@host:port/path as providerLeaseId,
    // while the execution target carries the lease UUID. A lookup by the UUID
    // cannot see the running lease, so the box must not prune at all.
    rootA = stagedPiProviderPackRootForManifest(manifestA);
    rootB = stagedPiProviderPackRootForManifest(manifestB);
    await rm(rootA, { recursive: true, force: true });
    await rm(rootB, { recursive: true, force: true });
    await cp(sourceA, rootA, { recursive: true });
    await cp(sourceB, rootB, { recursive: true });
    const first = await prepareRemoteProviderPackOnTarget({
      target, runner, configuredProviderPackRoot: sourceA, manifest: manifestA,
      provider: { kind: "pi_rpc" }, liveLeaseProviderPackDigests: [],
    } as never);
    expect(first.root).toBe(rootA);
    expect((await stat(rootA)).isDirectory()).toBe(true);
    const spans: Record<string, unknown>[] = [];
    const trace = createNativeRunTrace({ runId: "pi-pack-prune-ssh-run", startedAtMs: Date.now(),
      onEvent: async event => {
        if (event.eventType === NATIVE_RUN_SPAN_EVENT_TYPE) spans.push(event.payload as Record<string, unknown>);
      } });
    const second = await prepareRemoteProviderPackOnTarget({
      target, runner, configuredProviderPackRoot: sourceB, manifest: manifestB,
      provider: { kind: "pi_rpc" }, liveLeaseProviderPackDigests: [], trace,
    } as never);
    expect(second.root).toBe(rootB);
    await trace.finish("ok");
    expect(existsSync(rootA), "a running holder's staged pack must survive another lease on SSH").toBe(true);
    expect(existsSync(rootB)).toBe(true);
    const prune = spans.find(span => span.span === "provider_pack.prune");
    expect(prune).toMatchObject({ removedDigests: 0, pruneSkipped: "ssh" });
  } finally {
    if (sshd) await stopSshEnvLabFixture(sshd);
    if (rootA) await removeDigestDir(rootA);
    if (rootB) await removeDigestDir(rootB);
    await rm(root, { recursive: true, force: true });
  }
}, 180_000);
