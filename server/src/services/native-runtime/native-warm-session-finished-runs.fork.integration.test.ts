import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { hash, ingress, installProvider, sandbox, unseal } from "../../__tests__/helpers/warm-pi-sandbox.fork.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, readNativeSessionIdleWork } from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

async function collect(): Promise<void> {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  for (let round = 0; round < 4; round += 1) { gc(); await new Promise<void>(resolve => setImmediate(resolve)); }
}

const RUNS = 9;
/** The session's attachment registry keeps its newest four runs on purpose. */
const KEPT_ON_PURPOSE = 4;

// Fork. The server's own executor, the real Runner daemon and a real database; the sandbox is a local folder. Each run
// attaches to the live Runner of the run before it and takes over the session's tools from it.
describeEmbeddedPostgres("a warm session with many runs", () => {
  const environment = nativeRestartFixture();

  realProcessIt("lets its finished runs go, and each run's record stays readable", async () => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId: firstRunId, issueId, native, preparedProfile } = await environment.seedRun(randomUUID());
    const workspace = join(runtimeRoot, firstRunId), remoteCwd = join(workspace, "box");
    const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner"), pack = join(runtime, "provider-pack");
    const session = hash(native.normalizedSessionId);
    await mkdir(workspace, { recursive: true });
    await installProvider(pack, workspace, join(runtime, "sessions", session, "runner", "pi-sessions", session, "session.jsonl"), false, "");
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Finish only the fixture.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const first = buildNativeExecutionInput({ companyId, agentId, runId: firstRunId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Finish the fixture.", workspace: { id: firstRunId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await writeFile(join(workspace, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Finished.", completionClaim: { contractRevision: first.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: first.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID(), providerKey = "test-container";
    await db.insert(environments).values({ id: environmentId, name: `Box ${firstRunId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: firstRunId, issueId,
      provider: providerKey, providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
    // Each run.attach must keep the exact listener address that the first run negotiated with the Runner.
    const tunnel = await ingress(workspace, PAPERCLIP_RUNNER_INGRESS_PORT);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey, environmentId, leaseId, remoteCwd,
      runner: sandbox(tunnel.runnerPort, false, false, () => false, async () => {}, async () => {}),
      effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true,
        persistentProcessSessions: false, independentControlCommands: true, incrementalSessionOutput: false,
        concurrentSyncOperations: false, duplexCommandStream: false },
      sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
      async getRunnerIngressEndpoint({ path }) {
        const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
          generation: providerLeaseId, refresh: async () => endpoint, close: async () => {} };
        return endpoint;
      } };
    const profile = (execution: typeof first) => ({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } });
    const loadedByRun: WeakRef<object>[] = [], runIds: string[] = [];
    const run = async (execution: typeof first, runnerInstanceId: string) => {
      // What a run loads on the server is reached through the callbacks it hands to the executor.
      const loaded = { thread: new Array(50_000).fill("comment") };
      loadedByRun.push(new WeakRef(loaded));
      runIds.push(execution.binding.runId);
      expect(await executePaperclipNativeSession({ db, execution, useRunnerd: true, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack,
        runnerEnvironment: { PATH: process.env.PATH! }, runnerExecutionTarget: target, turnTimeoutMs: 30_000,
        onLog: async () => { void loaded; } })).toMatchObject({ exitCode: 0, timedOut: false });
      await finalizeNativeRun({ db, runId: execution.binding.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    };
    try {
      await db.update(heartbeatRuns).set({ ...profile(first), startedAt: new Date() }).where(eq(heartbeatRuns.id, firstRunId));
      await run(first, native.runnerInstanceId);
      while (runIds.length < RUNS) {
        const runId = randomUUID();
        const [next] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
          nativeIssueId: issueId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
          nativeSessionId: native.normalizedSessionId, startedAt: new Date() }).returning();
        await db.update(issues).set({ executionRunId: runId, status: "in_progress" }).where(eq(issues.id, issueId));
        const prepared = await prepareNativeHeartbeatRun({ db, run: next!, issue: { id: issueId, title: issue!.title,
          description: null, reviewPolicy: null }, environmentLeaseId: native.environmentLeaseId });
        await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
        const execution = { ...first, binding: { ...first.binding, runId, executionWorkspaceId: runId } };
        await db.update(heartbeatRuns).set(profile(execution)).where(eq(heartbeatRuns.id, runId));
        await run(execution, prepared.runnerInstanceId);
      }
      expect(readNativeSessionIdleWork()).toBe("present");
      await collect();
      const inMemory = loadedByRun.flatMap((loaded, index) => loaded.deref() ? [index + 1] : []);
      console.log(`OBS runs in memory after ${RUNS}: ${inMemory.join(", ")}`);
      // Run 1 opened the session, whose own handles live in its scope.
      expect(inMemory.filter(run => run > 1 && run <= RUNS - KEPT_ON_PURPOSE)).toEqual([]);
      // The session ends in good order, so the records below are read after its close.
      expect(await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "the talk is over" })).toMatchObject({ closed: 1, busy: 0, failed: 0 });
      expect(readNativeSessionIdleWork()).toBe("none");
    } finally {
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
      await tunnel.close();
      vi.unstubAllEnvs();
      await unseal(workspace);
    }
    // The hand-overs and the close took nothing from any run's saved record.
    for (const runId of runIds) {
      const events = await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
      expect(events.map(event => event.type)).toEqual(expect.arrayContaining(["turn.started", "turn.completed"]));
    }
  }, 240_000);
});
