import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents,
  companies,
  companyMemberships,
  completionContracts,
  createDb,
  environmentLeases,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { QUALIFIED_ACPX_PROFILES, type NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";

const fixture = vi.hoisted(() => ({
  bundledPackManifestPath: "",
  bundledRunnerBinary: "",
  execute: vi.fn(),
}));

vi.mock("../../vendor/paperclip-runner/index.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>()),
  bundledRemoteProviderPackManifestPath: () => fixture.bundledPackManifestPath,
  executeNativeSession: async () => {
    throw new Error("unexpected native provider execution");
  },
}));

vi.mock("../../runtime-api.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../runtime-api.js")>()),
  resolveLocalRuntimeApiUrl: () => "http://127.0.0.1:3100",
}));

vi.mock("./native-codex-runner.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./native-codex-runner.js")>()),
  resolveRemotePaperclipRunnerBinary: async () => fixture.bundledRunnerBinary,
  resolvePaperclipRunnerBinary: () => fixture.bundledRunnerBinary,
  resolvePaperclipRunnerBinaryAsync: async () => fixture.bundledRunnerBinary,
  verifiedBundledRemoteRunnerBinary: async () => fixture.bundledRunnerBinary,
}));

import { executePaperclipNativeSession, scopedRunnerdStateRoot } from "./native-session-executor.js";

function buildPackManifest(revision: string, overrides?: { proxyChar?: string; nodeChar?: string }) {
  const digest = "sha256:" + "a".repeat(64);
  const artifacts = Object.fromEntries(Object.entries({
    grokLauncher: "dist/providers/grok/launcher.cjs",
    nodeCommand: "node_modules/node/bin/node",
    productionLock: "pnpm-lock.yaml",
    opencodeCommand: "node_modules/.bin/opencode",
    opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
    opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs",
    acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs",
  }).map(([key, path]) => [key, {
    path,
    sha256: key === "opencodeProxy" && overrides?.proxyChar ? "sha256:" + overrides.proxyChar.repeat(64)
      : key === "nodeCommand" && overrides?.nodeChar ? "sha256:" + overrides.nodeChar.repeat(64)
      : digest,
  }])) as Record<
    "grokLauncher" | "nodeCommand" | "productionLock" | "opencodeCommand" |
    "opencodeExecutable" | "opencodeProxy" | "acpxSidecar",
    { path: string; sha256: string }
  >;
  const payload = {
    compatibility: { opencode: 1, acpx: 1 },
    contractDigest: digest,
    target: { platform: "linux", architecture: "x64" },
    runnerSourceRevision: revision.repeat(40),
    pins: {
      nodeMinimum: "24.11.0",
      codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion,
      opencode: "1.18.34",
      acpx: "0.22.0",
      grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion,
      claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion,
      codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion,
    },
    acpxProfileDigests: Object.fromEntries(["grok", "claude", "codex"].map(agent =>
      [agent, QUALIFIED_ACPX_PROFILES[agent as "grok" | "claude" | "codex"].commandDigest])),
    distDigest: digest,
    artifacts,
    bridgeDigest: "sha256:" + createHash("sha256")
      .update(artifacts.opencodeProxy!.sha256 + "\n" + digest + "\n" + digest).digest("hex"),
  };
  return {
    schema: "paperclip-runner/remote-provider-pack/v1",
    payload,
    digest: "sha256:" + createHash("sha256").update(canonicalProviderPackJson(payload)).digest("hex"),
  };
}

describe("provider pack refusal detail on a failed run", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  const companyId = randomUUID();
  const agentId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("provider-pack-failure-detail-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Pack refusal detail", issuePrefix: "PPF" });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "OpenCode agent",
      status: "active",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "opencode", model: "test-model" },
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: "board-user",
      status: "active",
      membershipRole: "member",
    });
    root = await mkdtemp(join(tmpdir(), "provider-pack-failure-detail-"));
  });

  afterAll(async () => {
    await rm(root, { recursive: true, force: true });
    await temporary?.cleanup();
  });

  type PackManifest = ReturnType<typeof buildPackManifest>;

  async function runPackRefusalScenario(input: {
    title: string;
    prompt: string;
    installedManifest: PackManifest;
    deployedManifest: PackManifest;
    admittedReceipt?: PackManifest;
    priorResultProviderPackFailure?: unknown;
    injectCoordinatorProviderPackFailure?: unknown;
  }) {
    fixture.bundledPackManifestPath = join(root, "provider-pack.json");
    fixture.bundledRunnerBinary = join(root, "linux-paperclip-runnerd");
    await writeFile(fixture.bundledPackManifestPath, JSON.stringify(input.deployedManifest));
    const daemon = Buffer.alloc(64);
    daemon.set([0x7f, 0x45, 0x4c, 0x46, 2, 1]);
    daemon.writeUInt16LE(62, 18);
    await writeFile(fixture.bundledRunnerBinary, daemon);

    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: input.title,
      status: "in_progress",
      workMode: "standard",
      assigneeAgentId: agentId,
      createdByUserId: "board-user",
      responsibleUserId: "board-user",
    });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const runId = randomUUID();
    const environmentLeaseId = randomUUID();
    const [run] = await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: issueId,
      responsibleUserId: "board-user",
      invocationSource: "automation",
      triggerDetail: "system",
      contextSnapshot: { issueId, wakeCommentId: "original-message" },
      ...(input.priorResultProviderPackFailure !== undefined
        ? { resultJson: { providerPackFailure: input.priorResultProviderPackFailure } }
        : {}),
    }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const identity = {
      runId,
      runnerInstanceId: native.runnerInstanceId,
      environmentLeaseId,
      turnId: `turn-${runId}`,
      itemId: `item-${runId}`,
    };
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: { kind: "opencode", model: "test-model" },
      task: { identifier: issueId, title: issue.title, description: null, prompt: input.prompt, workMode: "standard" },
      workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
      session: {
        normalizedSessionId: native.normalizedSessionId,
        driverKind: "opencode_server",
        protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      },
      completionContract: {
        id: contract!.id,
        sha256: contract!.canonicalSha256,
        schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }),
      },
      interactionResponses: [],
      credentialBindings: [],
    };
    await db.update(heartbeatRuns).set({
      runnerProfileJson: {
        nativeExecutionInput: execution,
        sessionCheckpoint: { providerSessionId: "saved-session" },
        ...(input.admittedReceipt ? {
          nativeProviderPackAdmission: {
            schema: "paperclip.native-provider-pack-admission.v1",
            stage: "session_admitted",
            authority: "core_verified_selection",
            companyId,
            agentId,
            runId,
            sessionId: native.normalizedSessionId,
            runnerInstanceId: native.runnerInstanceId,
            runnerEnvironmentLeaseId: environmentLeaseId,
            providerPackDigest: input.admittedReceipt.digest,
            opencodeProxySha256: input.admittedReceipt.payload.artifacts.opencodeProxy.sha256,
            sourceRevision: input.admittedReceipt.payload.runnerSourceRevision,
          },
          nativeProviderPackAdmissionState: {
            schema: "paperclip.native-provider-pack-admission-state.v1",
            state: "verified",
            admissionEpoch: randomUUID(),
          },
        } : {}),
      },
    }).where(eq(heartbeatRuns.id, runId));
    const scopedRoot = scopedRunnerdStateRoot(execution);
    await mkdir(join(scopedRoot, "control-plane"), { recursive: true });
    await writeFile(join(scopedRoot, "control-plane", "control-plane-state.json"), JSON.stringify({
      schema: "paperclip.runner.durable.control-plane-state.v1",
      identity: { ...identity, normalizedSessionId: native.normalizedSessionId },
    }));

    const leaseOwner = "recovered-controller";
    const controller = await currentNativeControllerIdentity();
    await db.insert(nativeRunFinalizations).values({
      runId,
      companyId,
      issueId,
      phase: "observed",
      attempt: 1,
      leaseOwner,
      controllerBootId: controller.bootId,
      controllerPid: controller.pid,
      controllerProcessStartedAt: controller.processStartedAt,
      controllerGeneration: 2,
      leaseExpiresAt: new Date(Date.now() + 20 * 60_000),
    });
    await db.insert(environmentLeases).values({
      id: environmentLeaseId,
      companyId,
      issueId,
      heartbeatRunId: runId,
      provider: "daytona",
      providerLeaseId: "sandbox-own",
      status: "active",
      metadata: { driver: "sandbox" },
    });

    const remoteCwd = "/workspace";
    const workspacePackRoot = `${remoteCwd}/.paperclip-runtime/paperclip-runner/provider-pack`;
    let injectedCoordinatorFailure = false;
    fixture.execute.mockImplementation(async (request: { command: string; args?: string[] }) => {
      const args = request.args ?? [];
      if (args[2] === "paperclip-runner-recovery-check") return { exitCode: 45, timedOut: false, stderr: "", stdout: "" };
      if (args[0] === "--build-metadata") {
        if (input.injectCoordinatorProviderPackFailure !== undefined && !injectedCoordinatorFailure) {
          injectedCoordinatorFailure = true;
          await db.update(nativeRunFinalizations).set({
            failureDetail: { providerPackFailure: input.injectCoordinatorProviderPackFailure },
          }).where(eq(nativeRunFinalizations.runId, runId));
        }
        return {
          exitCode: 0,
          timedOut: false,
          stderr: "",
          stdout: JSON.stringify({
            schema: "paperclip-runner/runnerd-build-metadata/v1",
            binaryName: "paperclip-runnerd",
            packageName: "@paperclipai/paperclip-runner",
            binaryContractVersion: 2,
            durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"],
            prpTransportModes: ["listen_ws"],
            providerPacks: [
              { root: workspacePackRoot, manifest: null, immutable: false },
              { root: "/opt/paperclip-runner/provider-pack", manifest: input.installedManifest, immutable: true },
            ],
          }),
        };
      }
      if (request.command === `${workspacePackRoot}/node_modules/node/bin/node`) {
        return {
          exitCode: 127,
          timedOut: false,
          signal: null,
          stdout: "",
          stderr: `env: '${request.command}': No such file or directory\n`,
        };
      }
      if (args[1]?.startsWith("const os=require")) {
        return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({ home: "/home/runtime-account", uid: 1000 }) };
      }
      if (args[1]?.includes("base64")) {
        return {
          exitCode: 0,
          timedOut: false,
          stderr: "",
          stdout: Buffer.from(JSON.stringify({
            ...identity,
            normalizedSessionId: native.normalizedSessionId,
            lifecycle: "suspended",
            outbox: [],
            pendingTerminalDelivery: null,
            pendingProviderCleanup: null,
            warmTransition: null,
          })).toString("base64"),
        };
      }
      if (args[1]?.includes("cat --")) {
        return {
          exitCode: 0,
          timedOut: false,
          stderr: "",
          stdout: `nonce\n123\n2026-09-19T10:00:00.000Z\n${identity.runnerInstanceId}\nlinux:abcd-1234:100\n`,
        };
      }
      return { exitCode: 0, timedOut: false, stderr: "", stdout: "" };
    });

    await executePaperclipNativeSession({
      db,
      execution,
      runnerInstanceId: native.runnerInstanceId,
      useRunnerd: true,
      runnerIngressAuthorized: true,
      leaseOwner,
      restartRecovery: {
        kind: "reattach_remote_runner",
        runId,
        leaseOwner,
        controllerGeneration: 2,
        providerAttempt: 2,
        restartKind: "hard",
        recoveryRequestId: null,
        remote: { providerLeaseId: "sandbox-own", remoteCwd },
      },
      runnerExecutionTarget: {
        kind: "remote",
        transport: "sandbox",
        remoteCwd,
        environmentId: randomUUID(),
        leaseId: environmentLeaseId,
        providerKey: "daytona",
        effectiveCapabilities: { runnerWebSocketIngress: true },
        runner: { execute: fixture.execute },
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "sandbox-own" },
      } as never,
      onEvent: async event => {
        await appendHeartbeatRunEvent(db, { ...event, companyId, agentId, runId });
      },
      onSpanEvent: async event => {
        await appendHeartbeatRunEvent(db, { ...event, companyId, agentId, runId });
      },
    }).catch(() => undefined);

    const [failedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const events = await db.select().from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "run.performance.span")));
    const span = events.map(row => row.payload as Record<string, unknown>)
      .find(payload => payload.span === "provider_pack.compatibility"
        && payload.outcome === "failed" && payload.check === "exact_identity");
    return { failedRun, coordinator, span };
  }

  it("records the failed check and both pack digests on the run and a run event", async () => {
    const installedManifest = buildPackManifest("a", { nodeChar: "1", proxyChar: "2" });
    const deployedManifest = buildPackManifest("b", { nodeChar: "3", proxyChar: "4" });
    const { failedRun, coordinator, span } = await runPackRefusalScenario({
      title: "Attach the remote runner",
      prompt: "Attach the remote runner.",
      installedManifest,
      deployedManifest,
    });

    expect(failedRun).toMatchObject({
      status: "failed",
      errorCode: "runner_remote_provider_artifact_incompatible",
    });
    expect(failedRun!.error).toContain("exact_identity");
    expect(failedRun!.error).toContain(installedManifest.digest);
    expect(failedRun!.error).toContain(deployedManifest.digest);
    expect(failedRun!.resultJson).toMatchObject({
      providerPackFailure: {
        check: "exact_identity",
        installedDigest: installedManifest.digest,
        expectedDigest: deployedManifest.digest,
      },
    });
    expect(coordinator?.failureDetail).toMatchObject({
      providerPackFailure: {
        check: "exact_identity",
        installedDigest: installedManifest.digest,
        expectedDigest: deployedManifest.digest,
      },
    });
    expect(span).toMatchObject({
      check: "exact_identity",
      installedDigest: installedManifest.digest,
      expectedDigest: deployedManifest.digest,
    });
  }, 120_000);

  it("reports the admission receipt digest the exact_identity check compared on a retained reattach", async () => {
    const admittedManifest = buildPackManifest("a", { nodeChar: "1", proxyChar: "2" });
    const deployedManifest = buildPackManifest("b", { nodeChar: "3", proxyChar: "4" });
    const { failedRun, coordinator, span } = await runPackRefusalScenario({
      title: "Reattach the retained session",
      prompt: "Reattach the retained session.",
      installedManifest: deployedManifest,
      deployedManifest,
      admittedReceipt: admittedManifest,
    });

    expect(failedRun).toMatchObject({
      status: "failed",
      errorCode: "runner_remote_provider_artifact_incompatible",
    });
    expect(failedRun!.error).toContain("exact_identity");
    expect(failedRun!.error).toContain(`installedDigest=${deployedManifest.digest}`);
    expect(failedRun!.error).toContain(`expectedDigest=${admittedManifest.digest}`);
    expect(failedRun!.error).not.toContain(`expectedDigest=${deployedManifest.digest}`);
    expect(failedRun!.resultJson).toMatchObject({
      providerPackFailure: {
        check: "exact_identity",
        installedDigest: deployedManifest.digest,
        expectedDigest: admittedManifest.digest,
      },
    });
    expect(coordinator?.failureDetail).toMatchObject({
      providerPackFailure: {
        check: "exact_identity",
        installedDigest: deployedManifest.digest,
        expectedDigest: admittedManifest.digest,
      },
    });
    expect(span).toMatchObject({
      check: "exact_identity",
      installedDigest: deployedManifest.digest,
      expectedDigest: admittedManifest.digest,
    });
  }, 120_000);

  it("keeps an earlier provider pack failure already held by the run result and coordinator detail", async () => {
    const admittedManifest = buildPackManifest("a", { nodeChar: "1", proxyChar: "2" });
    const deployedManifest = buildPackManifest("b", { nodeChar: "3", proxyChar: "4" });
    const earlier = {
      check: "manifest_digest",
      installedDigest: "sha256:" + "c".repeat(64),
      expectedDigest: "sha256:" + "d".repeat(64),
    };
    const earlierCoordinator = {
      check: "contract_digest",
      installedDigest: "sha256:" + "e".repeat(64),
      expectedDigest: "sha256:" + "f".repeat(64),
    };
    const { failedRun, coordinator, span } = await runPackRefusalScenario({
      title: "Keep the earlier pack refusal",
      prompt: "Keep the earlier pack refusal.",
      installedManifest: deployedManifest,
      deployedManifest,
      admittedReceipt: admittedManifest,
      priorResultProviderPackFailure: earlier,
      injectCoordinatorProviderPackFailure: earlierCoordinator,
    });

    expect(failedRun).toMatchObject({
      status: "failed",
      errorCode: "runner_remote_provider_artifact_incompatible",
    });
    expect(failedRun!.resultJson).toMatchObject({ providerPackFailure: earlier });
    expect(coordinator?.failureDetail).toMatchObject({ providerPackFailure: earlierCoordinator });
    expect(span).toMatchObject({
      check: "exact_identity",
      installedDigest: deployedManifest.digest,
      expectedDigest: admittedManifest.digest,
    });
  }, 120_000);
});
