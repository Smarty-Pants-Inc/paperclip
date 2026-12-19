import { execFileSync, spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { chmod, cp, mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { completionContracts, environmentLeases, environments, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createRunnerTestTlsTunnel } from "../../__tests__/helpers/docker-command-runner.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { materializeAsset } from "./runtime-context.js";
import { canonicalNativeJson } from "./canonical.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, idleWarmNativeSessionOwners,
  scopedRunnerdStateRoot, sha256DirectoryTree } from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";

// Run the sandbox's actual commands in a disposable directory and connect the Runner over loopback TLS.
function localBox(root: string): CommandManagedRuntimeRunner {
  const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => {
    for (const op of operations) {
      for (const file of op.files) {
        await mkdir(dirname(file.targetPath), { recursive: true });
        await cp(file.sourcePath, file.targetPath, { recursive: true });
        if (file.mode !== undefined) await chmod(file.targetPath, file.mode);
      }
      for (const step of op.postUploadCommands ?? []) execFileSync("sh", ["-ec", step.command], { cwd: step.cwd ?? root, timeout: step.timeoutMs });
    }
    return { operations: operations.map(op => ({ operationId: op.operationId, filesTransferred: op.files.length, bytesTransferred: 0 })) };
  };
  return {
    syncIn: transfer, syncOut: transfer,
    async execute({ command, args, cwd, env, stdin, timeoutMs }) {
      const startedAt = new Date().toISOString();
      const result = spawnSync(command, args ?? [], { cwd: cwd ?? root, env: { PATH: process.env.PATH, HOME: root, TMPDIR: root, ...env },
        input: stdin, timeout: timeoutMs, encoding: "utf8", maxBuffer: 16 * 1024 * 1024 });
      if (result.error) throw result.error;
      return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal, timedOut: false, stdout: result.stdout, stderr: result.stderr };
    },
  };
}

async function localProvider(root: string, report: string) {
  const digest = (bytes: string | Buffer) => `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
  const pack = join(root, "test-provider");
  for (const dir of ["dist/cli", "pi/runtime", "pi/resources", "node_modules/node/bin"]) await mkdir(join(pack, dir), { recursive: true });
  await writeFile(join(pack, "dist/cli/pi-rpc-command.sh"), `#!/bin/sh\nexec '${fakeCodexAppServer}' --state-file '${root}/provider.json' --call-log '${root}/calls' --terminal-result-file '${report}' --durable-turn-ids\n`, { mode: 0o755 });
  const file = async (path: string, text: string) => {
    await writeFile(join(pack, path), text, { mode: 0o755 });
    return { path, sha256: digest(text) };
  };
  const tree = (path: string) => ({ path, sha256: sha256DirectoryTree(join(pack, path)) });
  const payload = { compatibility: { pi_rpc: (PROVIDER_PACK_COMPATIBILITY as Record<string, unknown>).pi_rpc },
    pins: { nodeMinimum: "24.11.0" }, target: { platform: process.platform, architecture: process.arch },
    runnerSourceRevision: "b".repeat(40), distDigest: tree("dist").sha256,
    artifacts: { nodeCommand: await file("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`),
      productionLock: await file("pnpm-lock.yaml", "test\n") }, pi_rpc: { runtime: tree("pi/runtime"), resources: tree("pi/resources") } };
  await writeFile(join(pack, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
    digest: digest(canonicalNativeJson(payload)), payload }));
  return pack;
}

describeEmbeddedPostgres("a held Runner after a second warm checkpoint", () => {
  const fixture = nativeRestartFixture();
  realProcessIt.each(["saved", "forced"])("records the second turn's close on the retained process: %s", async mode => {
    const { companyId, agentId, runtimeRoot, apiUrl } = fixture.current;
    const { db, runId: first, native, issueId } = await fixture.seedRun(randomUUID());
    const root = join(runtimeRoot, first), remoteCwd = join(root, "box");
    await mkdir(remoteCwd, { recursive: true });
    const key = join(root, "test.key"), cert = join(root, "test.pem"), report = join(root, "result.json");
    execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
      "-days", "1", "-subj", "/CN=localhost", "-addext", "basicConstraints=critical,CA:FALSE",
      "-addext", "subjectAltName=IP:127.0.0.1"], { stdio: "ignore" });
    const provider = await localProvider(root, report);
    const environmentId = randomUUID(), providerLeaseId = randomUUID(), second = randomUUID();
    await db.insert(environments).values({ id: environmentId, driver: "sandbox", name: `Local ${first}` });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const completion = { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
      contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"];
    await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
      completionClaim: { contractRevision: completion.contract.revision, objectiveSatisfied: true,
        criteria: completion.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", content: Buffer.from("Complete the task.\n"), mode: 0o444 }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const tunnel = await createRunnerTestTlsTunnel({ key, cert, port: Number(new URL(apiUrl).port) });
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(root, "state"));
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
    const close = () => closeWarmNativeSessionsForEnvironment({ db, environmentId, providerLeaseId,
      reason: "warm window ended", forceStopUnsettled: mode === "forced" });
    const identity = join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions",
      createHash("sha256").update(native.normalizedSessionId).digest("hex"), "runner/runner-process.identity");
    let processMarker: string | undefined;
    try {
      for (const runId of [first, second]) {
        const leaseId = randomUUID();
        if (runId === second) {
          const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
            nativeIssueId: issueId, nativeSessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
            completionContractId: contract!.id, invocationSource: "assignment", contextSnapshot: { issueId } }).returning();
          await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
          await prepareNativeHeartbeatRun({ db, run: run!, issue: { id: issueId, title: "Keep a warm session", description: null,
            reviewPolicy: null }, environmentLeaseId: leaseId });
          await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
        }
        await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, issueId, heartbeatRunId: runId,
          provider: "fixture", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
        const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: "example/model",
          workspace: { id: runId, cwd: root, repoUrl: null, repoRef: null, branchName: null }, taskPrompt: "Finish the turn.",
          issue: { id: issueId, identifier: issueId, title: "Keep a warm session", description: null, workMode: "standard" },
          normalizedSessionId: native.normalizedSessionId, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 120_000 },
          completionContract: completion, runtimeContext });
        await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { nativeExecutionInput: execution,
          nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", "pi_rpc") } }).where(eq(heartbeatRuns.id, runId));
        const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", remoteCwd, environmentId,
          leaseId, providerKey: "fixture", runner: localBox(remoteCwd), reusableLeaseConfigured: true,
          sandboxLeaseAcquisition: { outcome: runId === first ? "created" : "resumed", providerLeaseId } };
        const result = await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId,
          useRunnerd: true, runnerExecutionTarget: target, runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(),
          runnerRemoteProviderPackPath: provider, runnerPublicUrl: `wss://127.0.0.1:${tunnel.port}`, runnerCaBundlePath: cert,
          runnerIngressAuthorized: true, toolRefreshOnResume: true, turnTimeoutMs: 20_000 });
        expect(result.exitCode).toBe(0);
        expect(idleWarmNativeSessionOwners().some(owner => owner.runId === runId)).toBe(true);
        const marker = await readFile(identity, "utf8");
        if (runId === first) processMarker = marker;
        else expect(marker).toBe(processMarker);
        const saved = join(scopedRunnerdStateRoot(execution), "failover-backups/current/runner/runner-state.json");
        await waitForCondition("the warm custody copy names this turn", async () => {
          const state = await readFile(saved, "utf8").catch(() => null);
          return state !== null && JSON.parse(state).runId === runId;
        });
        await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        if (runId === first) await db.update(environmentLeases).set({ status: "expired", releasedAt: new Date(), cleanupStatus: "success" }).where(eq(environmentLeases.id, leaseId));
      }
      const calls = (await readFile(join(root, "calls"), "utf8")).split("\n");
      expect(calls.filter(call => call === "turn/start")).toHaveLength(2);
      expect(await close()).toMatchObject({ closed: 1, failed: 0 });
      const [row] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second));
      const owner = { controllerBootId: row!.controllerBootId, controllerGeneration: row!.controllerGeneration };
      if (mode === "saved") {
        expect(row!.failureDetail).toMatchObject({ warmSessionClosed: owner });
        expect(row!.failureDetail?.warmSessionEnded).toBeUndefined();
      } else {
        expect(row!.failureDetail).toMatchObject({ warmSessionEnded: { ...owner, disposition: "ended_not_saved" } });
        expect(row!.failureDetail?.warmSessionClosed).toBeUndefined();
      }
    } finally {
      await close();
      vi.unstubAllEnvs();
      await tunnel.close();
      execFileSync("chmod", ["-R", "u+w", remoteCwd]);
    }
  }, 100_000);
});
