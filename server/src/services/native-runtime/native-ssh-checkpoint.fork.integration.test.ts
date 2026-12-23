import { fork } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { buildSshEnvLabFixtureConfig, runSshCommand, shellQuote, startSshEnvLabFixture, stopSshEnvLabFixture } from "@paperclipai/adapter-utils/ssh";
import { environmentLeases, environments, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { nativeRestartFixture } from "../../__tests__/helpers/native-restart-fixture.js";
import { recoveryPostgresSupport } from "../../__tests__/helpers/recovery-postgres.js";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { ensureNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import type { executePaperclipNativeSession } from "./native-session-executor.js";
import { buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const target = resolve(import.meta.dirname, "../../../../packages/paperclip-runner/runner/target");
const binaries = ["release", "debug"].map(mode => join(target, mode)).find(dir =>
  existsSync(join(dir, "paperclip-runnerd")) && existsSync(join(dir, "fake-codex-app-server")));
const sshd = "/usr/sbin/sshd";
const runtimePath = `${dirname(process.execPath)}:/usr/local/bin:/usr/bin:/bin`;

async function startHost(root: string) {
  // SSH sets HOME from passwd. Keep runnerd's cache and its eviction policy inside this test.
  const home = join(root, "ssh-home");
  await mkdir(home);
  const settings = shellQuote(`SetEnv=HOME=${home} PATH=${runtimePath}`);
  await writeFile(join(root, "sshd"), `#!/bin/sh\nexec ${sshd} -o PermitUserRC=no -o ${settings} "$@"\n`, { mode: 0o700 });
  const path = process.env.PATH;
  try {
    process.env.PATH = `${root}:${path}`;
    return await startSshEnvLabFixture({ statePath: join(root, "lab", "state.json") });
  } finally { process.env.PATH = path; }
}

async function runInNewController(connectionString: string, home: string,
  options: Omit<Parameters<typeof executePaperclipNativeSession>[0], "db">) {
  const worker = fork(resolve(import.meta.dirname, "../../__tests__/helpers/native-ssh-checkpoint.fork.test-worker.ts"), [], {
    cwd: resolve(import.meta.dirname, "../../.."), execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
    env: { PATH: runtimePath, HOME: home, PAPERCLIP_HOME: home, PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT: process.env.PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT },
    timeout: 120_000,
  });
  const exited = once(worker, "exit");
  let result: unknown;
  worker.once("message", message => { result = message; });
  worker.send({ connectionString, options });
  expect(await exited).toEqual([0, null]);
  return result;
}

// The native CI lane builds both release binaries before running this file.
describe.skipIf(!recoveryPostgresSupport.supported || process.platform !== "linux" || !existsSync(sshd) || !binaries)("native SSH checkpoint", () => {
  const environment = nativeRestartFixture();
  it("keeps one provider thread across two per-turn controllers on the same task", async () => {
    const { temporary, companyId, agentId, runtimeRoot, paperclipHome } = environment.current;
    const { db, issueId, runId, native, preparedProfile } = await environment.seedRun("SSH-CHECKPOINT");
    // The isolated home fixture reclaims read-only instruction trees after sshd stops.
    const host = await startHost(paperclipHome);
    try {
      const config = await buildSshEnvLabFixtureConfig(host);
      await runSshCommand(config, `test "$HOME" = ${shellQuote(join(paperclipHome, "ssh-home"))}`);
      const remoteCwd = host.workspaceDir;
      const environmentId = randomUUID();
      const { username, port, remoteWorkspacePath } = config;
      const providerLeaseId = `ssh://${username}@${config.host}:${port}${remoteWorkspacePath}`;
      const binding = { host: config.host, port, username, remoteWorkspacePath, providerLeaseId };
      await db.insert(environments).values({ id: environmentId, name: "SSH checkpoint", driver: "ssh" });
      const lease = async (heartbeatRunId: string) => {
        const leaseId = randomUUID();
        await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId, issueId,
          provider: "ssh", providerLeaseId, leasePolicy: "ephemeral", metadata: { ...binding, driver: "ssh", remoteCwd } });
        return { kind: "remote" as const, transport: "ssh" as const, environmentId, leaseId, sshLeaseBinding: binding,
          remoteCwd, spec: { ...config, remoteCwd, useHostAuth: false } };
      };
      const codex = join(runtimeRoot, "fixture-codex");
      await writeFile(codex, `#!/bin/sh
if [ "$1" = --version ]; then echo 'codex-cli 0.999.0'; exit 0; fi
exec ${shellQuote(join(binaries!, "fake-codex-app-server"))} --state-file-in-codex-home --require-existing-resume-state \\
  --durable-turn-ids --call-log "$PWD/provider-calls.log" "$@"
`, { mode: 0o700 });
      const options = { useRunnerd: true, runnerIngressAuthorized: true, runnerRemoteBinaryPath: join(binaries!, "paperclip-runnerd"),
        runnerRemoteCodexPath: codex, runnerEnvironment: { PATH: runtimePath } };
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      const issue = { id: issueId, identifier: task!.identifier!, title: task!.title, description: null, workMode: "standard" as const };
      const { row: bound, contract } = await ensureNativeCompletionContract({ db, companyId, issue, actorId: agentId });
      const runtimeContext = nativeRuntimeContextFixture();
      runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Complete the task.\n") }]);
      runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
      const { normalizedSessionId } = native;
      const first = buildNativeExecutionInput({ companyId, agentId, issue, runId, normalizedSessionId, runtimeContext,
        taskPrompt: "Complete the first turn.", workspace: { id: randomUUID(), cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null },
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
        completionContract: { id: bound.id, sha256: bound.canonicalSha256, schemaVersion: bound.schemaVersion, contract } });
      const fingerprint = nativeToolContractFingerprintForTarget("remote", first.provider.kind);
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...preparedProfile, nativeExecutionInput: first,
        nativeToolContractFingerprint: fingerprint } }).where(eq(heartbeatRuns.id, runId));
      const initial = await lease(runId);
      const result = await runInNewController(temporary.connectionString, paperclipHome, { ...options,
        execution: first, runnerInstanceId: native.runnerInstanceId, runnerExecutionTarget: initial });
      // A result can be accepted even though the provider checkpoint failed. Check the follow-up too.
      expect.soft(result).toEqual({ exitCode: 0, cleanup: null });
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const session = createHash("sha256").update(normalizedSessionId).digest("hex");
      const history = async () => JSON.parse(await readFile(join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions",
        session, "filesystem/codex-home/fake-codex-state.json"), "utf8"));
      const saved = await history();
      expect(saved.nextTurn).toBe(1);
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, initial.leaseId));

      const id = randomUUID();
      const [run] = await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, nativeSessionId: normalizedSessionId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId } }).returning();
      await db.update(issues).set({ executionRunId: id, status: "in_progress" }).where(eq(issues.id, issueId));
      const next = await lease(id);
      const prepared = await prepareNativeHeartbeatRun({ db, run: run!, issue: { ...issue, reviewPolicy: null }, environmentLeaseId: next.leaseId });
      await db.insert(nativeRunFinalizations).values({ runId: id, companyId, issueId, phase: "observed" });
      const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      const previousRun = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId,
        currentRunId: id, beforeCreatedAt: row!.createdAt });
      expect(row!.completionContractId).toBe(bound.id);
      const continuation = buildNativeExecutionWithCheckpoint({ normalizedSessionId, previousRun, executionTargetKind: "remote",
        assignedRemoteRoot: remoteCwd, buildExecution: selected => ({ ...first, binding: { ...first.binding, runId: id },
          session: { ...first.session, normalizedSessionId: selected.normalizedSessionId }, task: { ...first.task, prompt: "Continue." } }) });
      expect(continuation.checkpoint).not.toBeNull();
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...row!.runnerProfileJson, nativeExecutionInput: continuation.execution,
        nativeToolContractFingerprint: fingerprint, sessionCheckpoint: continuation.checkpoint } }).where(eq(heartbeatRuns.id, id));
      expect(await runInNewController(temporary.connectionString, paperclipHome, { ...options, execution: continuation.execution,
        runnerInstanceId: prepared.runnerInstanceId, runnerExecutionTarget: next })).toEqual({ exitCode: 0, cleanup: null });
      await finalizeNativeRun({ db, runId: id, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      expect(await history()).toMatchObject({ threadId: saved.threadId, nextTurn: 2 });
      const calls = (await readFile(join(remoteCwd, "provider-calls.log"), "utf8")).split("\n");
      expect(calls.filter(method => method === "thread/start")).toHaveLength(1);
      expect(calls.filter(method => method === "turn/start")).toHaveLength(2);
    } finally { await stopSshEnvLabFixture(host); }
  }, 300_000);
});
