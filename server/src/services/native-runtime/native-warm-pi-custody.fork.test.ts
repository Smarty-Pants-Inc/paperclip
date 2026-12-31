import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { environmentLeases, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { PROVIDER_PACK_COMPATIBILITY, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import * as runtimeApi from "../../runtime-api.js";
import * as antigravityConnectionPolicy from "./antigravity-connection-policy.js";
import * as antigravityRelease from "./antigravity-release.js";
import { antigravityExecution } from "./antigravity.test-fixture.js";
import * as assignedMcpModule from "./assigned-mcp-tools.js";
import * as codexRunnerModule from "./native-codex-runner.js";
import * as controllerRecovery from "./native-controller-recovery.js";
import { canonicalNativeJson } from "./canonical.js";
import * as executionDriverModule from "./native-runner-execution-driver.js";
import {
  executePaperclipNativeSession,
  scopedRunnerdStateRoot,
  verifyNativeHarnessBackupStreamed,
} from "./native-session-executor.js";

const mockRunnerState = vi.hoisted(() => ({
  execute: vi.fn(),
}));

vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>();
  return {
    ...actual,
    executeNativeSession: (...args: unknown[]) => mockRunnerState.execute(...args),
  };
});

const tempDirs: string[] = [];

// Production serves the run_paperclip_script tool switched off; run this suite in that mode.
// The afterEach below unstubs every env, so the stub is set before each test.
beforeEach(() => { vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false"); });

afterEach(async () => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  await Promise.all(tempDirs.splice(0).map(dir => rm(dir, { recursive: true, force: true })));
});

type LeaseRecord = {
  id: string;
  companyId: string;
  heartbeatRunId: string;
  provider: string;
  providerLeaseId: string;
  metadata: Record<string, unknown>;
};

function extractMatchedLeaseId(condition: unknown, knownIds: readonly string[]): string | null {
  const visited = new Set<unknown>();
  const stack: unknown[] = [condition];
  while (stack.length > 0) {
    const current = stack.pop();
    if (!current || visited.has(current)) continue;
    if (typeof current === "string") {
      if (knownIds.includes(current)) return current;
      continue;
    }
    if (typeof current !== "object") continue;
    visited.add(current);
    if (Array.isArray(current)) {
      for (const item of current) stack.push(item);
      continue;
    }
    for (const value of Object.values(current as Record<string, unknown>)) {
      stack.push(value);
    }
  }
  return null;
}

function createSharedSandboxDb(initialLeases: LeaseRecord[]) {
  const leasesById = new Map<string, LeaseRecord>(initialLeases.map(row => [row.id, row]));
  const updatedLeaseIds: string[] = [];
  let currentExecution: NativeExecutionInput | null = null;
  let previousExecution: NativeExecutionInput | undefined;
  let currentLeaseId = initialLeases[0]!.id;
  let coordinator: Record<string, unknown> = {};

  const setActiveTurn = (
    execution: NativeExecutionInput,
    leaseId: string,
    previous?: NativeExecutionInput,
  ) => {
    currentExecution = execution;
    previousExecution = previous;
    currentLeaseId = leaseId;
    coordinator = {
      runId: execution.binding.runId,
      companyId: execution.binding.companyId,
      issueId: execution.binding.issueId,
      attempt: 0,
      phase: "observed",
      leaseOwner: null,
      leaseExpiresAt: null,
      resultId: null,
      controllerBootId: null,
      controllerGeneration: 0,
      failureDetail: null,
    };
  };

  const makeChain = (rows: unknown[], onWhere?: (condition: unknown) => unknown[]) => {
    let resolvedRows = rows;
    const chain: Record<string, unknown> = {
      where: (condition: unknown) => {
        if (onWhere) resolvedRows = onWhere(condition);
        return chain;
      },
      innerJoin: () => chain,
      leftJoin: () => chain,
      orderBy: () => chain,
      for: () => chain,
      limit: () => chain,
      then: (resolve: (v: unknown) => unknown, reject?: (e: unknown) => unknown) =>
        Promise.resolve(resolvedRows).then(resolve, reject),
    };
    return chain;
  };

  const db = {
    execute: async () => [],
    transaction: async (fn: (tx: unknown) => Promise<unknown>) => fn(db),
    select: (fields?: Record<string, unknown>) => ({
      from: (table: unknown) => {
        const execution = currentExecution!;
        if (table === nativeRunFinalizations) return makeChain([coordinator]);
        if (table === heartbeatRuns) {
          if (
            previousExecution &&
            fields?.status === heartbeatRuns.status &&
            fields?.runnerProfileJson === heartbeatRuns.runnerProfileJson &&
            !fields?.nativeIssueId
          ) {
            return makeChain([{
              status: "succeeded",
              runnerProfileJson: { nativeExecutionInput: previousExecution },
            }]);
          }
          if (fields?.runId === heartbeatRuns.id || fields?.run === heartbeatRuns) {
            return makeChain([]);
          }
          return makeChain([{
            id: execution.binding.runId,
            runId: execution.binding.runId,
            companyId: execution.binding.companyId,
            agentId: execution.binding.agentId,
            nativeIssueId: execution.binding.issueId,
            nativeSessionId: execution.session.normalizedSessionId,
            runnerInstanceId: `runner-${execution.binding.issueId.replace(/^issue-/, "")}`,
            completionContractId: execution.completionContract.id,
            completionContractSha256: execution.completionContract.sha256,
            agentStatus: "active",
            assigneeAgentId: execution.binding.agentId,
            issueAssigneeAgentId: execution.binding.agentId,
            issueExecutionRunId: execution.binding.runId,
            runtimeMode: "native",
            status: "running",
            resultJson: {},
            runnerProfileJson: {},
            contextSnapshot: null,
          }]);
        }
        if (table === environmentLeases) {
          const defaultRow = leasesById.get(currentLeaseId);
          return makeChain(defaultRow ? [defaultRow] : [], condition => {
            const matchedId = extractMatchedLeaseId(condition, [...leasesById.keys()]);
            const row = matchedId ? leasesById.get(matchedId) : defaultRow;
            return row ? [row] : [];
          });
        }
        if (table === issues) {
          return makeChain([{ id: execution.binding.issueId, companyId: execution.binding.companyId, conversationAgentId: null }]);
        }
        return makeChain([]);
      },
    }),
    insert: () => ({
      values: () => ({
        onConflictDoNothing: () => ({ returning: async () => [] }),
        onConflictDoUpdate: () => ({ returning: async () => [] }),
        returning: async () => [],
      }),
    }),
    update: (table: unknown) => ({
      set: (values: Record<string, unknown>) => ({
        where: (condition: unknown) => ({
          returning: async () => {
            if (table === nativeRunFinalizations) {
              Object.assign(coordinator, values);
              return [coordinator];
            }
            if (table === environmentLeases) {
              const matchedId = extractMatchedLeaseId(condition, [...leasesById.keys()]);
              if (!matchedId) return [];
              const existing = leasesById.get(matchedId);
              if (!existing) return [];
              if (values.metadata && typeof values.metadata === "object") {
                existing.metadata = values.metadata as Record<string, unknown>;
              }
              updatedLeaseIds.push(matchedId);
              return [{ id: matchedId }];
            }
            return [{ id: currentExecution!.binding.runId }];
          },
        }),
      }),
    }),
  };

  return {
    db: db as unknown as Db,
    leasesById,
    updatedLeaseIds,
    setActiveTurn,
  };
}

function createSandboxExecution(cwd: string, suffix: string, runId: string): NativeExecutionInput {
  const base = antigravityExecution({
    runId,
    issueId: `issue-${suffix}`,
    workspaceId: `workspace-${suffix}`,
    sessionId: `session-${suffix}`,
  });
  const instructionsRoot = join(cwd, "instructions");
  if (!("runtimeContext" in base) || base.provider.kind !== "acpx") {
    throw new Error("Expected antigravityExecution fixture to include acpx runtimeContext");
  }
  return {
    ...base,
    provider: { kind: "pi_rpc", model: "example/model" },
    workspace: { ...base.workspace, cwd },
    runtimeContext: {
      ...base.runtimeContext,
      instructions: {
        ...base.runtimeContext.instructions,
        bundle: {
          ...base.runtimeContext.instructions.bundle,
          rootPath: instructionsRoot,
        },
      },
    },
    session: {
      ...base.session,
      driverKind: "pi_rpc",
      protocolVersion: 1,
      lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
    },
  } as unknown as NativeExecutionInput;
}

// The retained box: its live Runner holds one settled, idle Pi turn (the turn that last completed on it).
function makeIdlePiSandbox(identity: { runnerInstanceId: string; normalizedSessionId: string }, currentRunId: () => string) {
  const runnerState = () => JSON.stringify({
    schema: "paperclip.runner.durable.state.v1", runnerInstanceId: identity.runnerInstanceId,
    normalizedSessionId: identity.normalizedSessionId, runId: currentRunId(), lifecycle: "ready",
    nextSourceSeq: 2, ackedSourceSeq: 1, outbox: [], warmTransition: null, pendingTerminalDelivery: null,
    pendingProviderCleanup: null, processedCommands: {},
  });
  const providerState = JSON.stringify({
    schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "session_open", threadId: "pi-thread-1",
    providerSessionId: "pi-thread-1", activeProviderTurnId: null, ambiguousTurnStartPending: false,
    config: { provider: "pi_rpc", driver: "pi_rpc" }, pendingEvents: [], queuedEvents: [], toolBridge: { pending: {} },
  });
  const idleReads: string[] = [];
  const b64 = (value: string) => Buffer.from(value, "utf8").toString("base64");
  const transcriptRelative = join("pi-sessions",
    createHash("sha256").update(identity.normalizedSessionId).digest("hex"), "session.jsonl");
  const transcript = () => [
    JSON.stringify({ type: "session", version: 3, id: "pi-thread-1" }),
    JSON.stringify({ type: "message", message: { role: "assistant", content: `turn ${currentRunId()}` } }),
  ].join("\n") + "\n";
  return {
    idleReads,
    execute: vi.fn(async (input: { args?: string[] }) => {
      const script = input.args?.[1] ?? "";
      if (script.includes("base64 <") && script.includes("runner-state.json")) {
        idleReads.push(currentRunId());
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
            const transcriptPath = join(file.targetPath, transcriptRelative);
            await mkdir(join(file.targetPath, "pi-sessions",
              createHash("sha256").update(identity.normalizedSessionId).digest("hex")), { recursive: true });
            await writeFile(transcriptPath, transcript(), "utf8");
          } else {
            await writeFile(join(file.targetPath, "state.json"), JSON.stringify({ ok: true }), "utf8");
          }
        }
      }
    }),
  };
}

// Two completed warm Pi turns on one retained sandbox with the warm checkpoint on: each turn's settled idle
// state is saved as the restorable custody copy while the box stays warm, so a box loss before a clean close
// still restores the latest completed turn.
describe("warm Pi custody on a retained sandbox", () => {
  it("saves the custody copy of each completed turn on one retained box before close", async () => {
    const root = await mkdtemp(join(tmpdir(), "paperclip-pi-custody-"));
    tempDirs.push(root);
    await mkdir(join(root, "state"), { recursive: true });
    await mkdir(join(root, "instructions"), { recursive: true });
    await writeFile(join(root, "instructions", "AGENTS.md"), "# instructions\n", "utf8");
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(root, "state"));
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
    const fakeRunnerBinary = join(root, "fake-paperclip-runner");
    await writeFile(fakeRunnerBinary, Buffer.alloc(64));
    vi.spyOn(antigravityRelease, "antigravityReleasePending").mockReturnValue(false);
    vi.spyOn(antigravityConnectionPolicy, "antigravityConnectionRefusal").mockReturnValue(null);
    vi.spyOn(controllerRecovery, "resolveNativeControllerRecovery").mockResolvedValue({ kind: "no_prior_execution" });
    vi.spyOn(runtimeApi, "resolveLocalRuntimeApiUrl").mockReturnValue("http://127.0.0.1:3100");
    vi.spyOn(codexRunnerModule, "resolveRemotePaperclipRunnerBinary").mockResolvedValue(fakeRunnerBinary);
    vi.spyOn(assignedMcpModule, "getAssignedMcpGateway").mockReturnValue({} as never);
    vi.spyOn(executionDriverModule, "prepareNativeRemoteRunner").mockResolvedValue(undefined);
    vi.spyOn(assignedMcpModule, "createAssignedMcpTools").mockImplementation(async () => ({
      definitions: () => [], has: () => false, execute: async () => ({}), close: vi.fn(),
    }) as unknown as Awaited<ReturnType<typeof assignedMcpModule.createAssignedMcpTools>>);

    const packRoot = join(root, "pack");
    await mkdir(packRoot, { recursive: true });
    const sha = `sha256:${"a".repeat(64)}`;
    const payload = {
      compatibility: { pi_rpc: (PROVIDER_PACK_COMPATIBILITY as Record<string, unknown>).pi_rpc },
      pins: { nodeMinimum: "24.11.0" }, target: { platform: "linux", architecture: "x64" },
      runnerSourceRevision: "b".repeat(40), distDigest: sha,
      artifacts: { nodeCommand: { path: "node_modules/node/bin/node", sha256: sha }, productionLock: { path: "pnpm-lock.yaml", sha256: sha } },
      pi_rpc: { runtime: { path: "pi/runtime", sha256: sha }, resources: { path: "pi/resources", sha256: sha } },
    };
    await writeFile(join(packRoot, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
      digest: `sha256:${createHash("sha256").update(canonicalNativeJson(payload)).digest("hex")}`, payload }));
    const suffix = "pi-custody";
    const turn1 = createSandboxExecution(root, suffix, `run-${suffix}-1`);
    const turn2 = createSandboxExecution(root, suffix, `run-${suffix}-2`);
    const warmSession = { close: vi.fn(async () => undefined) };
    const observedExistingSessions: unknown[] = [];
    mockRunnerState.execute.mockReset().mockImplementation(async (options: {
      input: NativeExecutionInput; existingSession?: unknown; onSession?: (session: unknown) => Promise<void>;
    }) => {
      observedExistingSessions.push(options.existingSession);
      const stateRoot = scopedRunnerdStateRoot(options.input);
      await mkdir(join(stateRoot, "control-plane"), { recursive: true });
      const identity = {
        companyId: options.input.binding.companyId, agentId: options.input.binding.agentId,
        issueId: options.input.binding.issueId, runId: options.input.binding.runId,
        sessionId: options.input.session.normalizedSessionId, normalizedSessionId: options.input.session.normalizedSessionId,
        executionWorkspaceId: options.input.binding.executionWorkspaceId, runnerInstanceId: `runner-${suffix}`,
        environmentLeaseId: options.input.binding.executionWorkspaceId,
      };
      await writeFile(join(stateRoot, "control-plane", "control-plane-state.json"), JSON.stringify({
        schema: "paperclip.runner.durable.control-plane-state.v1", identity,
        commands: [{ status: "completed" }], committedEvents: [{ eventType: "run.terminal", envelope: identity }],
      }), "utf8");
      await options.onSession?.(warmSession);
      return {
        result: { summary: "done" }, terminal: { runTerminalState: "succeeded" },
        turnId: `turn-${options.input.binding.runId}`, normalizedSessionId: options.input.session.normalizedSessionId,
        providerSessionId: "provider-session-1", driverKind: "pi_rpc", driverVersion: "1",
        nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null,
      };
    });
    const sharedDb = createSharedSandboxDb([
      { id: "lease-1", companyId: turn1.binding.companyId, heartbeatRunId: turn1.binding.runId,
        provider: "paperclip-sandbox", providerLeaseId: "sbx-pi-1", metadata: {} },
      { id: "lease-2", companyId: turn2.binding.companyId, heartbeatRunId: turn2.binding.runId,
        provider: "paperclip-sandbox", providerLeaseId: "sbx-pi-1", metadata: {} },
    ]);
    let activeRunId = turn1.binding.runId;
    const box = makeIdlePiSandbox({ runnerInstanceId: `runner-${suffix}`,
      normalizedSessionId: turn1.session.normalizedSessionId ?? "" }, () => activeRunId);
    const target = (leaseId: string, outcome: "created" | "resumed") => ({
      kind: "remote" as const, transport: "sandbox" as const, environmentId: "env-pi-sandbox", remoteCwd: "/workspace",
      leaseId, reusableLeaseConfigured: true, sandboxLeaseAcquisition: { outcome, providerLeaseId: "sbx-pi-1" },
      runner: box as never,
    });
    const shared = {
      runnerInstanceId: `runner-${suffix}`, useRunnerd: true, runnerRemoteProviderPackPath: packRoot,
      runnerRemoteBinaryPath: fakeRunnerBinary, runnerIngressAuthorized: true, toolRefreshOnResume: true,
      runnerEnvironment: { PAPERCLIP_NATIVE_MCP_URL: "https://control.paperclip.test/mcp/gateways/gw_pi",
        PAPERCLIP_NATIVE_MCP_NAME: "paperclip", PAPERCLIP_NATIVE_MCP_TOKEN: "tok_pi_v1" },
    };
    // The custody copy is the settled idle capture published as the session's restorable backup.
    const custodyRunId = async (execution: NativeExecutionInput) => {
      try {
        const saved = JSON.parse(await readFile(join(scopedRunnerdStateRoot(execution), "failover-backups", "current",
          "runner", "runner-state.json"), "utf8")) as { runId?: string; lifecycle?: string };
        return saved.lifecycle === "suspended" ? saved.runId : undefined;
      } catch { return undefined; }
    };

    sharedDb.setActiveTurn(turn1, "lease-1");
    await executePaperclipNativeSession({ ...shared, runnerExecutionTarget: target("lease-1", "created") as never,
      db: sharedDb.db, execution: turn1 } as never);
    await vi.waitFor(async () => expect(await custodyRunId(turn1)).toBe(turn1.binding.runId), { timeout: 8_000 });
    expect(sharedDb.updatedLeaseIds).toContain("lease-1");
    expect(box.idleReads).toContain(turn1.binding.runId);

    // A completed warm turn publishes the ready warm/current tree and then the suspended custody current tree.
    // The unchanged session transcript must be one inode (nlink >= 2) in both, not a second full write.
    const stateRoot1 = scopedRunnerdStateRoot(turn1);
    const warmCurrent1 = join(stateRoot1, "failover-backups", "warm", "current");
    const custodyCurrent1 = join(stateRoot1, "failover-backups", "current");
    const transcriptRelative = join("runner", "pi-sessions",
      createHash("sha256").update(turn1.session.normalizedSessionId ?? "").digest("hex"), "session.jsonl");
    const warmTranscript1 = await stat(join(warmCurrent1, transcriptRelative));
    const custodyTranscript1 = await stat(join(custodyCurrent1, transcriptRelative));
    expect(warmTranscript1.ino).toBe(custodyTranscript1.ino);
    expect(warmTranscript1.nlink).toBeGreaterThanOrEqual(2);
    // Only runner-state.json (ready vs suspended) and manifest.json differ between the two trees.
    const warmRunner1 = JSON.parse(await readFile(join(warmCurrent1, "runner", "runner-state.json"), "utf8")) as { lifecycle?: string };
    const custodyRunner1 = JSON.parse(await readFile(join(custodyCurrent1, "runner", "runner-state.json"), "utf8")) as { lifecycle?: string };
    expect(warmRunner1.lifecycle).toBe("ready");
    expect(custodyRunner1.lifecycle).toBe("suspended");
    expect((await stat(join(warmCurrent1, "runner", "runner-state.json"))).ino)
      .not.toBe((await stat(join(custodyCurrent1, "runner", "runner-state.json"))).ino);
    expect(await verifyNativeHarnessBackupStreamed({ root: stateRoot1, execution: turn1,
      runnerInstanceId: `runner-${suffix}` }, [warmCurrent1])).not.toBeNull();
    expect(await verifyNativeHarnessBackupStreamed({ root: stateRoot1, execution: turn1,
      runnerInstanceId: `runner-${suffix}` }, [custodyCurrent1])).not.toBeNull();
    // Removing the custody tree leaves the warm tree whole and its transcript readable.
    const transcriptBytes1 = await readFile(join(warmCurrent1, transcriptRelative), "utf8");
    await rm(custodyCurrent1, { recursive: true, force: true });
    expect(await verifyNativeHarnessBackupStreamed({ root: stateRoot1, execution: turn1,
      runnerInstanceId: `runner-${suffix}` }, [warmCurrent1])).not.toBeNull();
    expect(await readFile(join(warmCurrent1, transcriptRelative), "utf8")).toBe(transcriptBytes1);

    activeRunId = turn2.binding.runId;
    sharedDb.setActiveTurn(turn2, "lease-2", turn1);
    await executePaperclipNativeSession({ ...shared, runnerExecutionTarget: target("lease-2", "resumed") as never,
      db: sharedDb.db, execution: turn2 } as never);
    // The same live box served turn 2; nothing has closed it.
    expect(observedExistingSessions[1]).toBe(warmSession);
    expect(warmSession.close).not.toHaveBeenCalled();
    // Turn 2's own idle custody copy is saved while the box stays warm, before any close.
    await vi.waitFor(async () => expect(await custodyRunId(turn2)).toBe(turn2.binding.runId), { timeout: 8_000 });
    expect(sharedDb.updatedLeaseIds).toContain("lease-2");
    expect(box.idleReads).toContain(turn2.binding.runId);
    expect(warmSession.close).not.toHaveBeenCalled();

    // Turn 2 rotated both trees; both the new warm copy and custody copy still verify whole.
    const stateRoot2 = scopedRunnerdStateRoot(turn2);
    const warmCurrent2 = join(stateRoot2, "failover-backups", "warm", "current");
    const custodyCurrent2 = join(stateRoot2, "failover-backups", "current");
    expect(await verifyNativeHarnessBackupStreamed({ root: stateRoot2, execution: turn2,
      runnerInstanceId: `runner-${suffix}` }, [warmCurrent2])).not.toBeNull();
    expect(await verifyNativeHarnessBackupStreamed({ root: stateRoot2, execution: turn2,
      runnerInstanceId: `runner-${suffix}` }, [custodyCurrent2])).not.toBeNull();
    // Removing the warm tree leaves the custody copy whole and selectable.
    const transcriptBytes2 = await readFile(join(custodyCurrent2, transcriptRelative), "utf8");
    await rm(warmCurrent2, { recursive: true, force: true });
    expect(await verifyNativeHarnessBackupStreamed({ root: stateRoot2, execution: turn2,
      runnerInstanceId: `runner-${suffix}` }, [custodyCurrent2])).not.toBeNull();
    expect(await readFile(join(custodyCurrent2, transcriptRelative), "utf8")).toBe(transcriptBytes2);

    // The box is then lost. A replacement box restores the verified backup selected for the session's next
    // turn (restoreVerifiedHarnessBackup). That selection must be turn 2's settled custody copy, hash-intact.
    // Staging it onto a real replacement box runs inside the Runner launch, which this harness mocks.
    const turn3 = createSandboxExecution(root, suffix, `run-${suffix}-3`);
    const selected = await verifyNativeHarnessBackupStreamed({ root: scopedRunnerdStateRoot(turn3), execution: turn3,
      runnerInstanceId: `runner-${suffix}` });
    expect(selected).not.toBeNull();
    const restorable = JSON.parse(await readFile(join(selected!.root, "runner", "runner-state.json"), "utf8")) as Record<string, unknown>;
    expect(restorable).toMatchObject({ runId: turn2.binding.runId, lifecycle: "suspended" });
  });
});
