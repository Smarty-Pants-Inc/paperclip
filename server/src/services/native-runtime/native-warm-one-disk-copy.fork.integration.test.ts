// RED: a warm turn with custody on leaves two whole server-disk copies of the
// conversation's saved state: failover-backups/warm/current (the private warm
// capture) and failover-backups/current (the custody copy), with equal
// completedAt. This drives the executor's own warm release path over real
// PostgreSQL and a real loopback S3 boundary; only the provider boundary
// (executeNativeSession) and remote command transport are fixtures. No backup
// code is mocked.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import {
  completionContracts,
  environmentLeases,
  environments,
  executionWorkspaces,
  heartbeatRuns,
  type Db,
} from "@paperclipai/db";
import type { NativeExecutionInput, NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createMaintenanceS3Boundary } from "../../__tests__/helpers/maintenance/s3-boundary.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import * as runtimeApi from "../../runtime-api.js";
import * as antigravityConnectionPolicy from "./antigravity-connection-policy.js";
import * as antigravityRelease from "./antigravity-release.js";
import * as assignedMcpModule from "./assigned-mcp-tools.js";
import * as codexRunnerModule from "./native-codex-runner.js";
import * as controllerRecovery from "./native-controller-recovery.js";
import * as executionDriverModule from "./native-runner-execution-driver.js";
import {
  PROVIDER_PACK_COMPATIBILITY,
  captureLegacyDurablePrpCheckpoint,
  readRunnerdArtifactBinding,
  DurablePrpControlPlane,
} from "../../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { canonicalNativeJson } from "./canonical.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { createStorageServiceFromConfig } from "../../storage/index.js";
import { loadConfig } from "../../config.js";
import { durableNativeHarnessStorage, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import {
  buildNativeHarnessBackupManifestStreamed,
  closeWarmNativeSessionsForEnvironment,
  executePaperclipNativeSession,
  nativeSessionWorkspaceScope,
  providerSessionIdentityFromDurableProviderState,
  scopedRunnerdStateRoot,
  stageWarmCustodyBackup,
  verifyRecoverableWarmNativeCheckpoint,
} from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";

const mockRunnerState = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>();
  return {
    ...actual,
    executeNativeSession: (...args: unknown[]) => mockRunnerState.execute(...args),
  };
});

function createSandboxExecution(input: {
  companyId: string; agentId: string; issueId: string; runId: string; cwd: string;
  normalizedSessionId: string; contractId: string; contractSha256: string; contract: Record<string, unknown>;
  revision: string;
}): NativeExecutionInputV1 {
  return {
    schema: "paperclip.native-execution-input.v1",
    binding: {
      companyId: input.companyId,
      agentId: input.agentId,
      issueId: input.issueId,
      runId: input.runId,
      executionWorkspaceId: input.runId,
    },
    provider: { kind: "pi_rpc", model: "example/model" },
    task: { identifier: input.issueId, title: "Warm one copy", description: null, prompt: "Finish the task.", workMode: "standard" },
    workspace: { cwd: input.cwd, repoUrl: null, repoRef: null, branchName: null },
    session: {
      normalizedSessionId: input.normalizedSessionId,
      driverKind: "pi_rpc",
      protocolVersion: 1,
      lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
    },
    completionContract: {
      id: input.contractId,
      sha256: input.contractSha256,
      schemaVersion: "paperclip.completion-contract.v1",
      contract: { ...input.contract, revision: input.revision },
    } as NativeExecutionInputV1["completionContract"],
    interactionResponses: [],
    credentialBindings: [],
  };
}

function makeIdlePiSandbox(identity: {
  runnerInstanceId: string;
  environmentLeaseId: string;
  normalizedSessionId: string;
  turnId: string;
  itemId: string;
}, currentRunId: () => string) {
  const runnerState = () => JSON.stringify({
    schema: "paperclip.runner.durable.state.v1",
    ...identity,
    runId: currentRunId(),
    lifecycle: "ready",
    nextSourceSeq: 2,
    ackedSourceSeq: 1,
    outbox: [],
    warmTransition: null,
    pendingTerminalDelivery: null,
    pendingProviderCleanup: null,
    processedCommands: {},
  });
  const providerState = JSON.stringify({
    schema: "paperclip.runner.codex-provider-state.v1",
    lifecycle: "session_open",
    threadId: "pi-thread-1",
    providerSessionId: "pi-thread-1",
    activeProviderTurnId: null,
    ambiguousTurnStartPending: false,
    config: { provider: "pi_rpc", driver: "pi_rpc" },
    pendingEvents: [],
    queuedEvents: [],
    toolBridge: { pending: {} },
  });
  const b64 = (value: string) => Buffer.from(value, "utf8").toString("base64");
  return {
    execute: vi.fn(async (input: { args?: string[] }) => {
      const script = input.args?.[1] ?? "";
      if (script.includes("base64 <") && script.includes("runner-state.json")) {
        return { exitCode: 0, stdout: `${b64(runnerState())}\n${b64(providerState)}\n`, stderr: "", timedOut: false };
      }
      return { exitCode: 0, stdout: "", stderr: "", timedOut: false };
    }),
    spawn: vi.fn(),
    syncIn: vi.fn(async () => undefined),
    syncOut: vi.fn(async (operations: Array<{ files?: Array<{ targetPath?: string }> }>) => {
      for (const operation of operations) {
        for (const file of operation.files ?? []) {
          if (!file.targetPath) continue;
          await mkdir(file.targetPath, { recursive: true });
          if (file.targetPath.endsWith("/runner")) {
            await writeFile(join(file.targetPath, "runner-state.json"), runnerState(), "utf8");
            await writeFile(join(file.targetPath, "codex-provider-state.json"), providerState, "utf8");
          } else {
            await writeFile(join(file.targetPath, "state.json"), JSON.stringify({ ok: true }), "utf8");
          }
        }
      }
    }),
  };
}

async function treeBytes(root: string): Promise<number> {
  let bytes = 0;
  for (const entry of await readdir(root, { recursive: true, withFileTypes: true })) {
    if (entry.isFile()) bytes += (await stat(join(entry.parentPath, entry.name))).size;
  }
  return bytes;
}

type DiskCopy = {
  directory: string;
  bytes: number;
  completedAt: string;
  lifecycle: string;
};

async function diskCopy(root: string, relativePath: string): Promise<DiskCopy | null> {
  const directory = join(root, relativePath);
  try {
    const manifest = JSON.parse(await readFile(join(directory, "manifest.json"), "utf8")) as { completedAt?: string };
    const runner = JSON.parse(await readFile(join(directory, "runner", "runner-state.json"), "utf8")) as { lifecycle?: string };
    return {
      directory: relativePath,
      bytes: await treeBytes(directory),
      completedAt: manifest.completedAt ?? "",
      lifecycle: runner.lifecycle ?? "",
    };
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw error;
  }
}

async function wholeDiskCopies(root: string): Promise<DiskCopy[]> {
  const copies: DiskCopy[] = [];
  for (const path of ["current", "previous", "warm/current", "warm/previous"]) {
    const copy = await diskCopy(root, path);
    if (copy) copies.push(copy);
  }
  return copies;
}

async function pendingBackupEntries(root: string): Promise<string[]> {
  try {
    return (await readdir(root, { recursive: true })).filter(entry => entry.split(/[\\/]/).some(part => part.startsWith(".pending-")));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
    throw error;
  }
}

describeEmbeddedPostgres("one server-disk copy of a warm conversation", () => {
  const fixture = nativeRestartFixture();
  const s3Hooks: { beforePut?: (key: string) => Promise<void> | void; failPut?: (key: string) => boolean } = {};
  let s3: ReturnType<typeof createMaintenanceS3Boundary>;
  let s3Port = 0;
  let closeS3: (() => Promise<void>) | undefined;
  const tempDirs: string[] = [];

  function stubStorageEnv() {
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${s3Port}`);
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "maintenance-test");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
    vi.stubEnv("AWS_ACCESS_KEY_ID", "owned-fixture");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "owned-fixture");
    vi.stubEnv("AWS_SESSION_TOKEN", undefined);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));
  }

  beforeAll(async () => {
    s3 = createMaintenanceS3Boundary({
      beforePut: key => s3Hooks.beforePut?.(key),
      failPut: key => s3Hooks.failPut?.(key) ?? false,
    });
    await new Promise<void>((resolve, reject) => {
      s3.server.once("error", reject);
      s3.server.listen(0, "127.0.0.1", () => { s3.server.off("error", reject); resolve(); });
    });
    const address = s3.server.address();
    if (!address || typeof address === "string") throw new Error("Expected loopback S3 endpoint");
    s3Port = address.port;
    stubStorageEnv();
    closeS3 = async () => {
      await new Promise<void>((resolve, reject) => {
        s3.server.close(error => error ? reject(error) : resolve());
        s3.server.closeAllConnections();
      });
    };
  }, 60_000);

  afterAll(async () => {
    await closeS3?.();
    expect(s3.snapshot().errors).toEqual([]);
    vi.unstubAllEnvs();
  });

  afterEach(async () => {
    delete s3Hooks.beforePut;
    delete s3Hooks.failPut;
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
    await Promise.all(tempDirs.splice(0).map(dir => rm(dir, { recursive: true, force: true })));
  });

  async function installPack(packRoot: string) {
    await mkdir(packRoot, { recursive: true });
    const sha = `sha256:${"a".repeat(64)}`;
    const payload = {
      compatibility: { pi_rpc: (PROVIDER_PACK_COMPATIBILITY as Record<string, unknown>).pi_rpc },
      pins: { nodeMinimum: "24.11.0" },
      target: { platform: "linux", architecture: "x64" },
      runnerSourceRevision: "b".repeat(40),
      distDigest: sha,
      artifacts: {
        nodeCommand: { path: "node_modules/node/bin/node", sha256: sha },
        productionLock: { path: "pnpm-lock.yaml", sha256: sha },
      },
      pi_rpc: {
        runtime: { path: "pi/runtime", sha256: sha },
        resources: { path: "pi/resources", sha256: sha },
      },
    };
    await writeFile(join(packRoot, "provider-pack.json"), JSON.stringify({
      schema: "paperclip-runner/remote-provider-pack/v1",
      digest: `sha256:${createHash("sha256").update(canonicalNativeJson(payload)).digest("hex")}`,
      payload,
    }));
  }

  async function runWarmTurn(options: {
    duringTurn?: (context: { backups: string; stateRoot: string; root: string; workspace: string }) => Promise<void>;
    waitForRelease?: (context: { db: Db; backups: string; leaseId: string; stateRoot: string; root: string }) => Promise<void>;
  } = {}) {
    stubStorageEnv();
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const seeded = await fixture.seedRun(randomUUID().slice(0, 8));
    const { db, issueId, runId, native, preparedProfile } = seeded;
    const root = await mkdtemp(join(runtimeRoot, "warm-one-copy-"));
    tempDirs.push(root);
    const stateDir = join(root, "state");
    const workspace = join(root, "work");
    await mkdir(stateDir, { recursive: true });
    await mkdir(workspace, { recursive: true });
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", stateDir);
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
    vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false");

    const fakeRunnerBinary = join(root, "fake-paperclip-runner");
    await writeFile(fakeRunnerBinary, Buffer.alloc(64));
    vi.spyOn(antigravityRelease, "antigravityReleasePending").mockReturnValue(false);
    vi.spyOn(antigravityConnectionPolicy, "antigravityConnectionRefusal").mockReturnValue(null);
    vi.spyOn(controllerRecovery, "resolveNativeControllerRecovery").mockResolvedValue({ kind: "no_prior_execution" });
    vi.spyOn(runtimeApi, "resolveLocalRuntimeApiUrl").mockReturnValue(fixture.current.apiUrl);
    vi.spyOn(codexRunnerModule, "resolveRemotePaperclipRunnerBinary").mockResolvedValue(fakeRunnerBinary);
    vi.spyOn(assignedMcpModule, "getAssignedMcpGateway").mockReturnValue({} as never);
    vi.spyOn(executionDriverModule, "prepareNativeRemoteRunner").mockResolvedValue(undefined);
    vi.spyOn(assignedMcpModule, "createAssignedMcpTools").mockImplementation(async () => ({
      definitions: () => [], has: () => false, execute: async () => ({}), close: vi.fn(),
    }) as unknown as Awaited<ReturnType<typeof assignedMcpModule.createAssignedMcpTools>>);

    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    if (!contract) throw new Error("Seed run has no completion contract");
    const execution = createSandboxExecution({
      companyId, agentId, issueId, runId, cwd: workspace,
      normalizedSessionId: native.normalizedSessionId,
      contractId: contract.id,
      contractSha256: contract.canonicalSha256,
      contract: contract.contractJson,
      revision: String(contract.revision),
    });
    const packRoot = join(root, "pack");
    await installPack(packRoot);

    const environmentId = randomUUID();
    const leaseId = randomUUID();
    const providerLeaseId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: `Warm box ${runId}`, driver: "sandbox" });
    await db.insert(executionWorkspaces).values({
      id: runId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "task_directory", name: `Warm workspace ${runId}`, providerType: "local_fs",
    });
    await db.insert(environmentLeases).values({
      id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
      status: "active", provider: "paperclip-sandbox", providerLeaseId, leasePolicy: "reuse_by_environment",
      executionWorkspaceId: runId,
      metadata: { remoteCwd: workspace, agentId },
    });
    await db.update(heartbeatRuns).set({
      driverKind: "pi_rpc",
      nativeSessionId: execution.session.normalizedSessionId,
      runnerInstanceId: native.runnerInstanceId,
      runnerProfileJson: {
        ...preparedProfile,
        nativeExecutionInput: execution,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind),
      },
    }).where(eq(heartbeatRuns.id, runId));

    const identity = {
      runnerInstanceId: native.runnerInstanceId,
      environmentLeaseId: native.environmentLeaseId,
      runId,
      normalizedSessionId: native.normalizedSessionId,
      turnId: native.turnId,
      itemId: native.itemId,
    };
    const warmSession = { close: vi.fn(async () => undefined) };
    mockRunnerState.execute.mockReset().mockImplementation(async (options: {
      input: NativeExecutionInput; onSession?: (session: unknown) => Promise<void>;
      controlPlane: {
        openRun: (input: unknown) => Promise<void>;
        completeRun: (input: unknown) => Promise<void>;
      };
    }) => {
      const stateRoot = scopedRunnerdStateRoot(options.input);
      await mkdir(join(stateRoot, "control-plane"), { recursive: true });
      await writeFile(join(stateRoot, "control-plane", "control-plane-state.json"), JSON.stringify({
        schema: "paperclip.runner.durable.control-plane-state.v1",
        identity,
        ackedSourceSeq: 1,
        commands: [],
        committedEvents: [],
        tickets: {},
      }), "utf8");
      await options.onSession?.(warmSession);
      await options.controlPlane.openRun({
        identity: { companyId, agentId, issueId, runId, sessionId: native.normalizedSessionId },
        backendKind: "mock", sourceInstanceId: native.runnerInstanceId,
      });
      const result = {
        ...CONTROL_PLANE_CONFORMANCE_RESULT,
        completionClaim: {
          ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim,
          contractRevision: execution.completionContract.contract.revision,
        },
      };
      await options.controlPlane.completeRun({
        result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: native.turnId,
      });
      return {
        result,
        terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
        turnId: native.turnId,
        normalizedSessionId: native.normalizedSessionId,
        providerSessionId: "pi-thread-1",
        driverKind: "pi_rpc",
        driverVersion: "1",
        nativeEventCount: 1,
        highestContiguousSourceSeq: 1,
        usage: null,
      };
    });

    const box = makeIdlePiSandbox(identity, () => runId);
    const target = {
      kind: "remote" as const,
      transport: "sandbox" as const,
      environmentId,
      remoteCwd: workspace,
      leaseId,
      providerKey: "paperclip-sandbox",
      reusableLeaseConfigured: true,
      sandboxLeaseAcquisition: { outcome: "created" as const, providerLeaseId },
      runner: box as never,
    };
    const stateRoot = scopedRunnerdStateRoot(execution);
    const backups = join(stateRoot, "failover-backups");
    const duringTurn = options.duringTurn?.({ backups, stateRoot, root, workspace });
    const outcome = await executePaperclipNativeSession({
      db,
      execution,
      runnerInstanceId: native.runnerInstanceId,
      useRunnerd: true,
      runnerRemoteProviderPackPath: packRoot,
      runnerRemoteBinaryPath: fakeRunnerBinary,
      runnerIngressAuthorized: true,
      toolRefreshOnResume: true,
      runnerEnvironment: {
        PAPERCLIP_NATIVE_MCP_URL: "https://control.paperclip.test/mcp/gateways/gw_pi",
        PAPERCLIP_NATIVE_MCP_NAME: "paperclip",
        PAPERCLIP_NATIVE_MCP_TOKEN: "tok_pi_v1",
      },
      runnerExecutionTarget: target as never,
    });
    expect(outcome).toMatchObject({ exitCode: 0, timedOut: false });
    await duringTurn;

    if (options.waitForRelease) {
      await options.waitForRelease({ db, backups, leaseId, stateRoot, root });
    } else {
      // The custody publication records the lease stamp and the warm release
      // removes its pending directory once publication has finished.
      await vi.waitFor(async () => {
        expect(await diskCopy(backups, "current")).not.toBeNull();
        const [lease] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases)
          .where(eq(environmentLeases.id, leaseId));
        expect(lease?.metadata?.nativeHarnessBackup).toBeTruthy();
        expect(await pendingBackupEntries(backups)).toEqual([]);
      }, { timeout: 15_000 });
    }

    return { db, execution, identity, environmentId, leaseId, providerLeaseId, stateRoot, backups, workspace, root, issueId, runId, native, preparedProfile };
  }

  async function settleTurnForRecovery(result: Awaited<ReturnType<typeof runWarmTurn>>) {
    const { db, execution, identity, issueId, runId, native, preparedProfile, leaseId, root, environmentId, providerLeaseId } = result;
    await closeWarmNativeSessionsForEnvironment({ db, environmentId, ownerRunId: runId, reason: "warm copy selection check" });
    const artifact = { version: "0.0.0-test", digest: `sha256:${"a".repeat(64)}` };
    const plane = new DurablePrpControlPlane({
      stateDirectory: join(root, "recovery-control-plane"), identity, expectedRunnerVersion: artifact.version,
      expectedRunnerDigest: artifact.digest,
    });
    plane.queueCommand("turn.start", {});
    const control = {
      ...plane.store.state,
      ackedSourceSeq: 1,
      commands: plane.store.state.commands.map(command => ({ ...command, status: "completed" })),
      committedEvents: [{
        eventType: "run.terminal", sourceSeq: 1, sourceEventId: randomUUID(), priority: 0,
        deliveryCount: 1, logicalEffectCount: 1, envelope: identity,
      }],
    };
    const durable = captureLegacyDurablePrpCheckpoint(JSON.stringify(control), {
      runId, runnerInstanceId: native.runnerInstanceId, normalizedSessionId: native.normalizedSessionId,
    }, artifact);
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId: execution.binding.companyId, issueId, runId }, durable));
    const finishedAt = new Date();
    await db.update(environmentLeases).set({
      status: "released", releasedAt: finishedAt, cleanupStatus: "success",
    }).where(eq(environmentLeases.id, leaseId));
    await db.update(heartbeatRuns).set({
      status: "succeeded", createdAt: new Date(+finishedAt - 1000), startedAt: new Date(+finishedAt - 1000), finishedAt,
      runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: execution.session.normalizedSessionId,
      runnerInstanceId: native.runnerInstanceId, driverKind: "pi_rpc", sessionIdAfter: "pi-thread-1", nativePhase: "committed",
      runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution },
    }).where(eq(heartbeatRuns.id, runId));
    return {
      db, companyId: execution.binding.companyId, environmentId, agentId: execution.binding.agentId,
      issueId, executionWorkspaceId: runId, currentRunId: randomUUID(), leaseId, providerLeaseId,
    };
  }

  it("keeps one whole server-disk copy of a warm turn with custody on", async () => {
    const result = await runWarmTurn();
    const copies = await wholeDiskCopies(result.backups);
    const report = {
      serverDiskCopies: copies,
      bytesWrittenPerTurn: copies.reduce((sum, copy) => sum + copy.bytes, 0),
      duplicateBytes: copies.length > 1 ? copies.reduce((sum, copy) => sum + copy.bytes, 0) - Math.max(...copies.map(copy => copy.bytes)) : 0,
      sameCompletedAt: copies.length > 1 && copies.every(copy => copy.completedAt === copies[0]!.completedAt),
    };
    console.info("warm turn server-disk report", JSON.stringify(report));
    expect({ serverDiskCopies: copies.map(copy => copy.directory), bytesWrittenPerTurn: report.bytesWrittenPerTurn }).toEqual({
      serverDiskCopies: ["current"],
      bytesWrittenPerTurn: expect.any(Number) as number,
    });
    expect(copies).toEqual([
      expect.objectContaining({ directory: "current", lifecycle: "suspended", completedAt: expect.any(String) as string }),
    ]);
  }, 120_000);

  it("custody publish fails once: writes the warm copy and keeps it recoverable", async () => {
    let failedPut = false;
    s3Hooks.failPut = key => {
      if (failedPut || !key.includes("/native-harness-backups/")) return false;
      failedPut = true;
      return true;
    };
    const result = await runWarmTurn({
      waitForRelease: async ({ backups }) => {
        await vi.waitFor(async () => {
          expect(failedPut).toBe(true);
          expect(await diskCopy(backups, "warm/current")).toMatchObject({ lifecycle: "ready" });
          expect(await pendingBackupEntries(backups)).toEqual([]);
        }, { timeout: 15_000 });
      },
    });
    expect(await wholeDiskCopies(result.backups)).toEqual([
      expect.objectContaining({ directory: "warm/current", lifecycle: "ready" }),
    ]);
    expect(await verifyRecoverableWarmNativeCheckpoint(await settleTurnForRecovery(result))).toBe(true);
  }, 120_000);

  it("custody verify fails on a checksum mismatch: writes the warm copy and keeps it recoverable", async () => {
    let putReached!: () => void;
    let releasePut!: () => void;
    const reached = new Promise<void>(resolve => { putReached = resolve; });
    const released = new Promise<void>(resolve => { releasePut = resolve; });
    let held = false;
    s3Hooks.beforePut = async key => {
      if (held || !key.includes("/native-harness-backups/")) return;
      held = true;
      putReached();
      await released;
    };
    const pendingRootRef: { backups: string } = { backups: "" };
    const corruptCustodyCapture = (async () => {
      await reached;
      let pendingName = "";
      await vi.waitFor(async () => {
        pendingName = (await readdir(join(pendingRootRef.backups))).find(name => name.startsWith(".pending-custody-")) ?? "";
        expect(pendingName).not.toBe("");
      }, { timeout: 10_000 });
      const payload = join(pendingRootRef.backups, pendingName, "runner", "codex-provider-state.json");
      await writeFile(payload, `${await readFile(payload, "utf8")} `, "utf8");
      releasePut();
    })();
    const result = await runWarmTurn({
      duringTurn: ({ backups }) => { pendingRootRef.backups = backups; return corruptCustodyCapture; },
      waitForRelease: async ({ db, backups, leaseId }) => {
        await vi.waitFor(async () => {
          const [lease] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases)
            .where(eq(environmentLeases.id, leaseId));
          const stamp = lease?.metadata?.nativeHarnessBackup;
          const current = await diskCopy(backups, "current");
          const warm = await diskCopy(backups, "warm/current");
          expect(await pendingBackupEntries(backups)).toEqual([]);
          expect(Boolean(stamp) || (current === null && warm !== null)).toBe(true);
        }, { timeout: 15_000 });
      },
    });
    await corruptCustodyCapture;
    expect(await wholeDiskCopies(result.backups)).toEqual([
      expect.objectContaining({ directory: "warm/current", lifecycle: "ready" }),
    ]);
    expect(await verifyRecoverableWarmNativeCheckpoint(await settleTurnForRecovery(result))).toBe(true);
  }, 120_000);

  it("custody off: keeps the warm copy and still uses it", async () => {
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const seeded = await fixture.seedRun(randomUUID().slice(0, 8));
    const { db, issueId, runId, native } = seeded;
    const root = await mkdtemp(join(runtimeRoot, "warm-used-"));
    tempDirs.push(root);
    const stateDir = join(root, "state");
    const workspace = join(root, "work");
    await mkdir(stateDir, { recursive: true });
    await mkdir(workspace, { recursive: true });
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", stateDir);
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
    vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false");

    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    if (!contract) throw new Error("Seed run has no completion contract");
    const execution = createSandboxExecution({
      companyId, agentId, issueId, runId, cwd: workspace,
      normalizedSessionId: native.normalizedSessionId,
      contractId: contract.id,
      contractSha256: contract.canonicalSha256,
      contract: contract.contractJson,
      revision: String(contract.revision),
    });
    const environmentId = randomUUID();
    const leaseId = randomUUID();
    const providerLeaseId = randomUUID();
    const identity = {
      runnerInstanceId: native.runnerInstanceId,
      environmentLeaseId: native.environmentLeaseId,
      runId,
      normalizedSessionId: native.normalizedSessionId,
      turnId: native.turnId,
      itemId: native.itemId,
    };
    const runnerState = {
      schema: "paperclip.runner.durable.state.v1",
      ...identity,
      lifecycle: "ready",
      nextSourceSeq: 2,
      ackedSourceSeq: 1,
      outbox: [],
      warmTransition: null,
      pendingTerminalDelivery: null,
      pendingProviderCleanup: null,
      processedCommands: {},
    };
    const providerState = {
      schema: "paperclip.runner.codex-provider-state.v1",
      lifecycle: "session_open",
      threadId: "pi-thread-1",
      providerSessionId: "pi-thread-1",
      activeProviderTurnId: null,
      ambiguousTurnStartPending: false,
      config: { provider: "pi_rpc", driver: "pi_rpc" },
      pendingEvents: [],
      queuedEvents: [],
      toolBridge: { pending: {} },
    };
    const stateRoot = scopedRunnerdStateRoot(execution);
    const warmRoot = join(stateRoot, "failover-backups", "warm", "current");
    await mkdir(join(warmRoot, "runner"), { recursive: true });
    await writeFile(join(warmRoot, "runner", "runner-state.json"), JSON.stringify(runnerState), "utf8");
    await writeFile(join(warmRoot, "runner", "codex-provider-state.json"), JSON.stringify(providerState), "utf8");
    const providerSessionIdentity = providerSessionIdentityFromDurableProviderState({ execution, providerState });
    const completedAt = new Date().toISOString();
    const artifact = { version: "0.0.0-test", digest: `sha256:${"a".repeat(64)}` };
    const plane = new DurablePrpControlPlane({
      stateDirectory: join(root, "control-plane-store"), identity, expectedRunnerVersion: artifact.version,
      expectedRunnerDigest: artifact.digest,
    });
    plane.queueCommand("turn.start", {});
    const control = {
      ...plane.store.state,
      ackedSourceSeq: 1,
      commands: plane.store.state.commands.map(command => ({ ...command, status: "completed" })),
      committedEvents: [{
        eventType: "run.terminal", sourceSeq: 1, sourceEventId: randomUUID(), priority: 0,
        deliveryCount: 1, logicalEffectCount: 1, envelope: identity,
      }],
    };
    const durable = captureLegacyDurablePrpCheckpoint(JSON.stringify(control), {
      runId, runnerInstanceId: native.runnerInstanceId, normalizedSessionId: native.normalizedSessionId,
    }, artifact);
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId }, durable));
    const manifest = await buildNativeHarnessBackupManifestStreamed({
      backupRoot: warmRoot, execution, runnerInstanceId: native.runnerInstanceId,
      providerSessionIdentity, sourceProviderLeaseId: providerLeaseId, completedAt,
    });
    await writeFile(join(warmRoot, "manifest.json"), JSON.stringify(manifest), "utf8");
    await db.insert(environments).values({ id: environmentId, name: `Warm used ${runId}`, driver: "sandbox" });
    await db.insert(executionWorkspaces).values({
      id: runId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "task_directory", name: `Warm used ${runId}`, providerType: "local_fs",
    });
    await db.insert(environmentLeases).values({
      id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
      status: "released", releasedAt: new Date(), cleanupStatus: "success",
      provider: "paperclip-sandbox", providerLeaseId, leasePolicy: "reuse_by_environment",
      executionWorkspaceId: runId, metadata: { remoteCwd: workspace, agentId },
    });
    const finishedAt = new Date();
    await db.update(heartbeatRuns).set({
      status: "succeeded", createdAt: new Date(+finishedAt - 1000), startedAt: new Date(+finishedAt - 1000), finishedAt,
      runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: execution.session.normalizedSessionId,
      runnerInstanceId: native.runnerInstanceId, driverKind: "pi_rpc", sessionIdAfter: "pi-thread-1", nativePhase: "committed",
      runnerProfileJson: { ...seeded.preparedProfile, nativeExecutionInput: execution },
    }).where(eq(heartbeatRuns.id, runId));

    const input = {
      db, companyId, environmentId, agentId, issueId, executionWorkspaceId: runId,
      currentRunId: randomUUID(), leaseId, providerLeaseId,
    };
    expect(await verifyRecoverableWarmNativeCheckpoint(input)).toBe(true);
    expect(await diskCopy(join(stateRoot, "failover-backups"), "warm/current")).toMatchObject({ lifecycle: "ready" });

    // Same completedAt custody copy wins over the private warm copy, as before.
    await stageWarmCustodyBackup({
      captureRoot: warmRoot, backupRoot: join(stateRoot, "failover-backups", "current"), execution,
      runnerInstanceId: native.runnerInstanceId, providerSessionIdentity, sourceProviderLeaseId: providerLeaseId, completedAt,
    });
    expect(await verifyRecoverableWarmNativeCheckpoint(input)).toBe(false);

    // With custody off the private warm copy is still kept and used.
    await rm(join(stateRoot, "failover-backups", "current"), { recursive: true, force: true });
    expect(await verifyRecoverableWarmNativeCheckpoint(input)).toBe(true);
    expect(await diskCopy(join(stateRoot, "failover-backups"), "warm/current")).toMatchObject({ lifecycle: "ready" });
  }, 120_000);

  it("restores the custody save from AWS unchanged", async () => {
    const result = await runWarmTurn();
    const storage = durableNativeHarnessStorage();
    expect(storage).not.toBeNull();
    const scopeDigest = createHash("sha256").update(canonicalNativeJson({
      schema: "paperclip.native-session-scope.v2",
      companyId: result.execution.binding.companyId,
      agentId: result.execution.binding.agentId,
      workspace: nativeSessionWorkspaceScope(result.execution),
      provider: { driverKind: "pi_rpc", identity: { kind: "pi_rpc" } },
      normalizedSessionId: result.execution.session.normalizedSessionId,
    })).digest("hex");
    const restoreRoot = join(result.stateRoot, "restored");
    await mkdir(restoreRoot, { recursive: true });
    expect(await restoreDurableNativeHarnessBackup({
      db: result.db, storage: storage!, companyId: result.execution.binding.companyId,
      scopeDigest, backupRoot: restoreRoot, replaceLocal: true,
    })).toBe(true);
    expect(s3.snapshot().objects.length).toBeGreaterThanOrEqual(1);
    expect(s3.snapshot().errors).toEqual([]);
    expect(await diskCopy(restoreRoot, "current")).toEqual(
      await diskCopy(result.backups, "current"),
    );
  }, 120_000);
});
