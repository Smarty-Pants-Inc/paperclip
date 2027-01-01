// A warm Pi session with the real Runner and the real S3 client: the save of its idle state and the one of its close are
// each sent to the store, and neither is fetched again. The store is an HTTP server on the loopback interface that counts what it hands out.
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { completionContracts, environmentLeases, environments, heartbeatRuns, issues, nativeHarnessBackups } from "@paperclipai/db";
import { CHECKED_BUCKET, CheckedObjectStore } from "../../__tests__/helpers/checked-object-store.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { hash, ingress, installProvider, sandbox, unseal } from "../../__tests__/helpers/warm-pi-sandbox.fork.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { durableNativeHarnessStorage, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, readNativeSessionIdleWork } from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

describeEmbeddedPostgres("a warm close and the saved conversation in the store", () => {
  const environment = nativeRestartFixture();
  realProcessIt("sends its saves and fetches none of them again", async () => {
    const store = new CheckedObjectStore();
    await store.start();
    for (const [name, value] of Object.entries({ PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      PAPERCLIP_STORAGE_S3_ENDPOINT: store.endpoint, PAPERCLIP_STORAGE_S3_BUCKET: CHECKED_BUCKET, AWS_ACCESS_KEY_ID: "fixture",
      AWS_SECRET_ACCESS_KEY: "fixture", PAPERCLIP_SECRETS_MASTER_KEY: "51".repeat(32), PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT: "true" })) vi.stubEnv(name, value);
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(randomUUID());
    const workspace = join(runtimeRoot, runId), remoteCwd = join(workspace, "box");
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner"), pack = join(runtime, "provider-pack");
    const history = join("pi-sessions", hash(native.normalizedSessionId), "session.jsonl");
    await installProvider(pack, workspace, join(runtime, "sessions", hash(native.normalizedSessionId), "runner", history), false, "");
    const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Finish only the fixture.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Finish the fixture.", workspace: { id: runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await writeFile(join(workspace, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Finished.", completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.insert(environments).values({ id: environmentId, name: `Box ${runId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "test-container", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } }).where(eq(heartbeatRuns.id, runId));
    const tunnel = await ingress(workspace, 0);
    const failures: string[] = [];
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey: "test-container", environmentId, leaseId, remoteCwd,
      runner: sandbox(tunnel.runnerPort, false, false, () => false, async () => {}, async () => {}),
      effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false,
        independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false },
      sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
      async getRunnerIngressEndpoint({ path }) {
        const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
          generation: providerLeaseId, refresh: async () => endpoint, close: async () => {} };
        return endpoint;
      } };
    const saves = () => db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, runId));
    try {
      expect(await executePaperclipNativeSession({ db, execution, useRunnerd: true, runnerInstanceId: native.runnerInstanceId,
        runnerIngressAuthorized: true, runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack,
        runnerEnvironment: { PATH: process.env.PATH! }, runnerExecutionTarget: target, turnTimeoutMs: 30_000,
        onLog: async (stream, line) => { if (stream === "stderr" && line.includes("remote checkpoint failed")) failures.push(line.trim()); },
      })).toMatchObject({ exitCode: 0, timedOut: false });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      // The idle session saves the state that another server may resume from, and saves again when it closes.
      await waitForCondition("the idle save", async () => (await db.select().from(environmentLeases)
        .where(eq(environmentLeases.id, leaseId)))[0]?.metadata?.nativeHarnessBackup != null, 30_000);
      expect((await saves()).map(row => row.status)).toEqual(["current"]);
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "the end of the fixture" });
      await waitForCondition("the end of the session", () => readNativeSessionIdleWork() === "none", 20_000);
      const rows = await saves();
      expect(rows.map(row => row.status).sort()).toEqual(["current", "superseded"]);
      expect(failures).toEqual([]);
      const ofSaves = store.log.filter(({ key }) => key.includes("/native-harness-backups/"));
      expect(ofSaves.map(({ request }) => request).sort()).toEqual([...rows.map(() => "HEAD version sum"), ...rows.map(() => "PUT sum")]);
      const [current] = rows.filter(row => row.status === "current");
      expect(await restoreDurableNativeHarnessBackup({ db, storage: durableNativeHarnessStorage()!, companyId, scopeDigest: current!.scopeDigest,
        backupRoot: join(workspace, "restored") })).toBe(true);
    } finally {
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
      await tunnel.close();
      await store.stop();
      vi.unstubAllEnvs();
      await unseal(workspace);
    }
  }, 90_000);
});
