import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import {
  executePaperclipNativeSession,
  scopedRunnerdStateRoot,
  verifyNativeHarnessBackupStreamed,
} from "./native-session-executor.js";
import { createSandboxExecution, createSharedSandboxDb, makeIdlePiSandbox, prepareWarmPiCustody } from "./native-warm-pi-custody.fork.test-support.js";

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

// Two completed warm Pi turns on one retained sandbox with the warm checkpoint on: each turn's settled idle
// state is saved as the restorable custody copy while the box stays warm, so a box loss before a clean close
// still restores the latest completed turn.
describe("warm Pi custody on a retained sandbox", () => {
  it("saves the custody copy of each completed turn on one retained box before close", async () => {
    const root = await mkdtemp(join(tmpdir(), "paperclip-pi-custody-"));
    tempDirs.push(root);
    const { packRoot, fakeRunnerBinary } = await prepareWarmPiCustody(root);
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
