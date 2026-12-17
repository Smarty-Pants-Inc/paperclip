import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { completionContracts, environmentLeases, environments, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./native-restart.js";
import { createLocalSandboxPiBox, localSandboxPiBoxUnavailable } from "./local-sandbox-pi-box.js";
import { createRunnerdBackend } from "../../services/native-runtime/native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "../../services/native-runtime/native-session-resume.js";

// The local box helper's own proof: the executor launches this checkout's runnerd on the box through the sandbox target, reaches it
// through the box's TLS ingress, and the box's Pi proxy (the fake app server) opens the thread. Synthetic ids only.
if (localSandboxPiBoxUnavailable) process.stdout.write(`LOCAL_SANDBOX_PI_BOX skipped: ${localSandboxPiBoxUnavailable}\n`);
const suite = localSandboxPiBoxUnavailable ? describe.skip : describeEmbeddedPostgres;
suite("a local sandbox box running a real Runner and a Pi proxy", () => {
  const environment = nativeRestartFixture();

  it("launches the Runner on the box, reaches it through the ingress, and opens the Pi thread", async () => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, issueId, runId, native } = await environment.seedRun(randomUUID());
    const box = await createLocalSandboxPiBox({ remoteCwd: join(runtimeRoot, runId) });
    process.stdout.write(`RUNNERD_UNDER_TEST sha256=${box.runnerdSha256} path=${box.runnerBinary}\n`);
    try {
      const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      const execution: NativeExecutionInputV1 = {
        schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
        provider: { kind: "pi_rpc", model: "example/model" },
        workspace: { cwd: box.remoteCwd, repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
        task: { identifier: issueId, title: "Local box", prompt: "First", description: null, workMode: "standard" },
        completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
        interactionResponses: [], credentialBindings: [],
      };
      await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { nativeExecutionInput: execution,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", "pi_rpc") } }).where(eq(heartbeatRuns.id, runId));
      const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
      await db.insert(environments).values({ id: environmentId, name: `Local box ${environmentId}`, driver: "sandbox" });
      await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId, status: "active",
        provider: "boat", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd: box.remoteCwd } });
      const logs: string[] = [];
      const backend = await createRunnerdBackend({ db, execution, runnerInstanceId: native.runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: box.runnerBinary, runnerRemoteProviderPackPath: box.providerPackPath,
        runnerExecutionTarget: box.target({ environmentId, leaseId, providerLeaseId, outcome: "created" }),
        onLog: async (_stream: string, line: string) => { logs.push(line); } } as never);
      await box.phase("open");
      const session = await backend.openSession({ identity: { companyId, issueId, agentId, runId, sessionId: native.normalizedSessionId }, workingDirectory: box.remoteCwd })
        .catch((error: Error) => { throw new Error(`${error.message}\n${logs.join("").slice(-4_000)}\nsent=${box.sent.map(entry => entry.label).join(",")}`); });
      expect(box.sent.map(entry => entry.label)).toContain("paperclip-runner-launch");
      expect((await box.calls("thread/start")).open).toBe(1);
      expect(await box.callsByProcess("thread/start")).toEqual([1]);
      expect(box.liveProcesses().length, "the Runner and the Pi proxy run on the box").toBeGreaterThan(0);
      // The cut: every process of the box at once, no file removed, and nothing runs there until the box is restored.
      const runnerState = join(box.runtime, "sessions", createHash("sha256").update(native.normalizedSessionId).digest("hex"), "runner");
      await box.cut();
      expect(box.liveProcesses()).toEqual([]);
      expect(existsSync(join(runnerState, "runner-process.identity"))).toBe(true);
      expect(existsSync(join(runnerState, "runner-state.json"))).toBe(true);
      const piSession = join(runnerState, "pi-sessions", createHash("sha256").update(native.normalizedSessionId).digest("hex"), "session.jsonl");
      // The Pi session file is the provider's own thread: its header names the thread the session opened.
      expect(JSON.parse((await readFile(piSession, "utf8")).split("\n")[0]!)).toMatchObject({ type: "session", version: 3,
        id: (await session.snapshot()).sessionId });
      const target = box.target({ environmentId, leaseId, providerLeaseId });
      expect((await target.runner!.execute({ command: "true" })).exitCode).toBe(255);
      box.restore();
      expect((await target.runner!.execute({ command: "true" })).exitCode).toBe(0);
      // The session's Runner died with the cut: its close can only end in failure once the box is closed below, so it is
      // started, never awaited.
      void session.close({ reason: "local box proof" }).catch(() => undefined);
    } finally {
      await box.close();
    }
  }, 120_000);
});
