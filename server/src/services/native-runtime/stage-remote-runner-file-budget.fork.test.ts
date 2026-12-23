// Fork guard (Smarty-Pants-Inc/paperclip): 616dcf1c gave a runner file upload to a
// sandbox a size-based time budget, min(30 min, 60 s + 1 s per MiB), 60 s when
// the size is unknown. stageRemoteRunnerFile keeps upstream's one-argument
// syncIn call, so the sandbox execution target applies the budget. This drives
// a real runner file upload through the sandbox execution target and the
// environment runtime and reads the deadline the plugin worker call gets.
import { mkdtemp, rm, truncate, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";

const { mockResolveEnvironmentDriverConfigForRuntime } = vi.hoisted(() => ({
  mockResolveEnvironmentDriverConfigForRuntime: vi.fn(),
}));
vi.mock("../environment-config.js", async importOriginal => ({
  ...(await importOriginal<typeof import("../environment-config.js")>()),
  resolveEnvironmentDriverConfigForRuntime: mockResolveEnvironmentDriverConfigForRuntime,
}));

import { resolveEnvironmentExecutionTarget } from "../environment-execution-target.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import type { PluginWorkerManager } from "../plugin-worker-manager.js";
import { stageRemoteRunnerFile } from "./native-session-executor.js";

const MiB = 1024 ** 2;
// plugin-environment-driver's RPC_OVERHEAD_BUFFER_MS; an omitted RPC budget is
// plugin-worker-manager's 30 s default.
const RPC_OVERHEAD_MS = 30_000;
const DEFAULT_RPC_MS = 30_000;
let leaseCounter = 0;

async function stageThroughSandboxTarget(input: { sourcePath: string; config?: Record<string, unknown> }) {
  mockResolveEnvironmentDriverConfigForRuntime.mockResolvedValue({
    driver: "sandbox",
    config: { provider: "fake-plugin", ...(input.config ?? {}) },
  });
  const call = vi.fn(async (..._args: unknown[]) => ({ operations: [] }));
  const runtime = environmentRuntimeService({} as never, { pluginWorkerManager: {
    isRunning: vi.fn(() => true), call,
    getWorker: vi.fn(() => ({ supportedMethods: ["environmentSyncIn", "environmentSyncOut"] })),
  } as unknown as PluginWorkerManager });
  const leaseId = `lease-runner-stage-${++leaseCounter}`;
  const lease = { id: leaseId, companyId: "company-1", issueId: null, providerLeaseId: "provider-lease-1",
    leasePolicy: "reuse_by_environment", expiresAt: null,
    metadata: { sandboxProviderPlugin: true, pluginId: "plugin-1", provider: "fake-plugin", remoteCwd: "/work" } };
  const environment = { id: "env-1", driver: "sandbox", config: { provider: "fake-plugin" } };
  const target = await resolveEnvironmentExecutionTarget({
    db: {} as never,
    companyId: "company-1",
    adapterType: "codex_local",
    environment,
    leaseId,
    leaseMetadata: lease.metadata,
    lease: lease as never,
    environmentRuntime: {
      execute: vi.fn(),
      supportsSync: runtime.supportsSync,
      syncIn: runtime.syncIn,
      syncOut: runtime.syncOut,
      resolveCapabilities: vi.fn(async () => null),
    } as never,
  });
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner?.syncIn) {
    throw new Error("expected a sandbox target with native sync");
  }
  await stageRemoteRunnerFile({ target, runner: target.runner, sourcePath: input.sourcePath,
    targetPath: "/work/.paperclip-runtime/paperclip-runner/bin/paperclip-runnerd", mode: 0o700 });
  expect(call).toHaveBeenCalledTimes(1);
  const [, method, params, rpcTimeoutMs] = call.mock.calls[0]!;
  expect(method).toBe("environmentSyncIn");
  return {
    minimumTimeoutMs: (params as { minimumTimeoutMs?: number }).minimumTimeoutMs,
    rpcTimeoutMs: (rpcTimeoutMs as number | undefined) ?? DEFAULT_RPC_MS,
  };
}

describe("runner file upload deadline through the sandbox execution target (fork)", () => {
  let root: string;
  let file31: string;
  let file300: string;
  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "runner-stage-budget-"));
    // Sparse files: stat reports the size without writing it.
    file31 = join(root, "provider-pack.tar");
    await writeFile(file31, "");
    await truncate(file31, 31 * MiB);
    file300 = join(root, "large-provider-pack.tar");
    await writeFile(file300, "");
    await truncate(file300, 300 * MiB);
  });
  afterAll(async () => {
    await rm(root, { recursive: true, force: true });
  });

  it("gives a 31 MiB upload with no configured timeout its size-based budget", async () => {
    expect(await stageThroughSandboxTarget({ sourcePath: file31 }))
      .toEqual({ minimumTimeoutMs: 91_000, rpcTimeoutMs: 91_000 + RPC_OVERHEAD_MS });
  });

  it("raises a smaller configured provider timeout to the size-based budget", async () => {
    expect(await stageThroughSandboxTarget({ sourcePath: file31, config: { timeoutMs: 60_000 } }))
      .toEqual({ minimumTimeoutMs: 91_000, rpcTimeoutMs: 91_000 + RPC_OVERHEAD_MS });
  });

  it.each([
    { label: "timeout", config: { timeoutMs: 600_000 } },
    { label: "bridge request timeout", config: { bridgeRequestTimeoutMs: 600_000 } },
  ])("keeps a larger configured $label", async ({ config }) => {
    expect(await stageThroughSandboxTarget({ sourcePath: file31, config }))
      .toEqual({ minimumTimeoutMs: 91_000, rpcTimeoutMs: 600_000 + RPC_OVERHEAD_MS });
  });

  it("gives an upload of unknown size the 60 s floor", async () => {
    expect(await stageThroughSandboxTarget({ sourcePath: join(root, "missing.bin") }))
      .toEqual({ minimumTimeoutMs: 60_000, rpcTimeoutMs: 60_000 + RPC_OVERHEAD_MS });
  });

  it("keeps the size-based budget of a 300 MiB upload", async () => {
    expect(await stageThroughSandboxTarget({ sourcePath: file300 }))
      .toEqual({ minimumTimeoutMs: 360_000, rpcTimeoutMs: 360_000 + RPC_OVERHEAD_MS });
  });
});
