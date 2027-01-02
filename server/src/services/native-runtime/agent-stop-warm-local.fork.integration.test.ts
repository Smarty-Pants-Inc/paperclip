import { randomUUID } from "node:crypto";
import { mkdir, realpath, writeFile } from "node:fs/promises";
import { registerHooks } from "node:module";
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { buildSshEnvLabFixtureConfig, shellQuote, startSshEnvLabFixture, stopSshEnvLabFixture } from "@paperclipai/adapter-utils/ssh";
import { companies, environmentLeases, environments, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary, resolveCodexCommand } from "../../vendor/paperclip-runner/index.js";
import { ensureNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { closeIdleWarmNativeSessionsForRestart, closeLocalWarmNativeSessionsOfAgents,
  executePaperclipNativeSession, idleWarmNativeSessionOwners } from "./native-session-executor.js";
import { buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { warmSessionOwnerClosed } from "./native-restart-recovery.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// The controller, local and SSH Runners, coordinator and database are real. Only the provider is a fixture.
describeEmbeddedPostgres("stopping an agent after a local turn", () => {
  const fixture = nativeRestartFixture();
  const path = `${dirname(process.execPath)}:/usr/local/bin:/usr/bin:/bin`;
  let provider: string;
  let hooks: ReturnType<typeof registerHooks>;
  beforeEach(async () => {
    const root = join(fixture.current.runtimeRoot, randomUUID());
    await mkdir(root);
    const manifest = join(root, "package.json");
    provider = join(root, "codex");
    await writeFile(manifest, JSON.stringify({ name: "@openai/codex", bin: { codex: "codex" } }));
    await writeFile(provider, `#!/bin/sh
if [ "$1" = --version ]; then echo 'codex-cli 0.999.0'; exit 0; fi
exec ${shellQuote(fakeCodexAppServer)} --state-file-in-codex-home --require-existing-resume-state --durable-turn-ids "$@"
`, { mode: 0o700 });
    hooks = registerHooks({ resolve: (name, context, next) => name === "@openai/codex/package.json"
      ? { shortCircuit: true, url: pathToFileURL(manifest).href } : next(name, context) });
    expect(resolveCodexCommand()).toBe(await realpath(provider));
  });
  afterEach(async () => {
    hooks?.deregister();
    await closeIdleWarmNativeSessionsForRestart();
  });

  const owners = () => idleWarmNativeSessionOwners().map(o => o.runId);
  const stop = (db: Db, companyId = fixture.current.companyId) => closeLocalWarmNativeSessionsOfAgents({
    db, companyId, agentIds: [fixture.current.agentId], reason: "agent stopped",
  });

  async function turn(label: string, options: {
    db?: Db;
    ssh?: Awaited<ReturnType<typeof startSshEnvLabFixture>>;
    collect?: () => Promise<void>;
  } = {}) {
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const { db, issueId, runId, native, preparedProfile } = await fixture.seedRun(label, options.db);
    const { normalizedSessionId } = native;
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    const issue = { id: issueId, identifier: task!.identifier!, title: task!.title, description: null, workMode: "standard" as const };
    const { row, contract } = await ensureNativeCompletionContract({ db, companyId, issue, actorId: agentId });
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Complete the task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const execution = buildNativeExecutionInput({ companyId, agentId, issue, runId, normalizedSessionId, runtimeContext,
      taskPrompt: "Complete the task.", workspace: { id: randomUUID(), cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null },
      lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 },
      completionContract: { id: row.id, sha256: row.canonicalSha256, schemaVersion: row.schemaVersion, contract } });
    const fingerprint = nativeToolContractFingerprintForTarget(options.ssh ? "remote" : "local", execution.provider.kind);
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: fingerprint } }).where(eq(heartbeatRuns.id, runId));
    const local = { db, useRunnerd: true, runnerEnvironment: { PATH: path } };
    const result = await executePaperclipNativeSession({ ...local, execution, runnerInstanceId: native.runnerInstanceId,
      instructionWorkingCopy: options.collect && { runId, hasChanges: async () => false, collectStopped: options.collect },
      ...(options.ssh && { runnerExecutionTarget: await sshTarget(db, runId, issueId, options.ssh),
        runnerIngressAuthorized: true, runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteCodexPath: provider }) });
    expect(result.exitCode).toBe(0);
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect(owners()).toContain(runId);
    return { db, runId, async continueTurn() {
      const id = randomUUID();
      const [run] = await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, nativeSessionId: normalizedSessionId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId } }).returning();
      await db.update(issues).set({ executionRunId: id, status: "in_progress" }).where(eq(issues.id, issueId));
      const prepared = await prepareNativeHeartbeatRun({ db, run: run!, issue: { ...issue, reviewPolicy: null }, environmentLeaseId: native.environmentLeaseId });
      await db.insert(nativeRunFinalizations).values({ runId: id, companyId, issueId, phase: "observed" });
      const previousRun = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId,
        currentRunId: id, beforeCreatedAt: run!.createdAt });
      const next = buildNativeExecutionWithCheckpoint({ normalizedSessionId, previousRun, executionTargetKind: "local",
        buildExecution: selected => ({ ...execution, binding: { ...execution.binding, runId: id },
          session: { ...execution.session, normalizedSessionId: selected.normalizedSessionId }, task: { ...execution.task, prompt: "Continue." } }) });
      expect(next.checkpoint).not.toBeNull();
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...current!.runnerProfileJson, nativeExecutionInput: next.execution,
        nativeToolContractFingerprint: fingerprint, sessionCheckpoint: next.checkpoint } }).where(eq(heartbeatRuns.id, id));
      const follow = await executePaperclipNativeSession({ ...local, execution: next.execution, runnerInstanceId: prepared.runnerInstanceId });
      expect(follow.exitCode).toBe(0);
      await finalizeNativeRun({ db, runId: id, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      expect(owners()).toContain(id);
      return id;
    } };
  }

  async function sshTarget(db: Db, runId: string, issueId: string, host: Awaited<ReturnType<typeof startSshEnvLabFixture>>) {
    const config = await buildSshEnvLabFixtureConfig(host);
    const remoteCwd = host.workspaceDir;
    const environmentId = randomUUID(), leaseId = randomUUID();
    const { username, port, remoteWorkspacePath } = config;
    const providerLeaseId = `ssh://${username}@${config.host}:${port}${remoteWorkspacePath}`;
    const binding = { host: config.host, port, username, remoteWorkspacePath, providerLeaseId };
    await db.insert(environments).values({ id: environmentId, name: "SSH control", driver: "ssh" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId: fixture.current.companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "ssh", providerLeaseId, leasePolicy: "ephemeral", metadata: { ...binding, driver: "ssh", remoteCwd } });
    return { kind: "remote" as const, transport: "ssh" as const, environmentId, leaseId, sshLeaseBinding: binding,
      remoteCwd, spec: { ...config, remoteCwd, useHostAuth: false } };
  }

  realProcessIt("does not close an agent when a different company names its ID", async () => {
    const { db, runId } = await turn("company");
    const other = randomUUID();
    await db.insert(companies).values({ id: other, name: "Another company", issuePrefix: "OTH" });
    expect((await stop(db, other)).closed).toBe(0);
    expect(owners()).toContain(runId);
    expect((await stop(db)).closed).toBe(1);
  });

  realProcessIt("leaves an SSH workspace warm when the same agent also has a local Runner", async () => {
    const root = fixture.current.paperclipHome;
    const home = join(root, "ssh-home");
    await mkdir(home);
    await writeFile(join(root, "sshd"), `#!/bin/sh\nexec /usr/sbin/sshd -o PermitUserRC=no -o ${shellQuote(`SetEnv=HOME=${home} PATH=${path}`)} "$@"\n`, { mode: 0o700 });
    const original = process.env.PATH;
    process.env.PATH = `${root}:${original}`;
    const host = await startSshEnvLabFixture({ statePath: join(root, "lab", "state.json") }).finally(() => { process.env.PATH = original; });
    try {
      const local = await turn("local");
      const ssh = await turn("ssh", { db: local.db, ssh: host });
      await stop(local.db);
      expect(owners()).not.toContain(local.runId);
      expect(owners()).toContain(ssh.runId);
    } finally {
      try { await closeIdleWarmNativeSessionsForRestart(); } finally { await stopSshEnvLabFixture(host); }
    }
  });

  realProcessIt("rechecks the owner after waiting for another save of the same agent", async () => {
    let started!: () => void, finish!: () => void;
    const saving = new Promise<void>(resolve => { started = resolve; });
    const release = new Promise<void>(resolve => { finish = resolve; });
    const first = await turn("first", { collect: async () => { started(); await release; } });
    const second = await turn("second", { db: first.db });
    const closing = stop(first.db);
    try {
      await Promise.race([saving, closing.then(() => { throw Error("First save did not start"); })]);
      const successor = await second.continueTurn();
      finish();
      await closing;
      expect(owners()).toContain(successor);
    } finally { finish(); await closing; }
  });

  realProcessIt("records the close for the next start while the old controller is alive", async () => {
    const { db, runId } = await turn("receipt");
    const owner = async () => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const thread = (run!.runnerProfileJson?.sessionCheckpoint as { providerSessionId: string }).providerSessionId;
    // A new module instance has its own boot ID. It must decide from the stored coordinator, not the old controller's memory.
    vi.resetModules();
    const { predecessorWarmOwner } = await import("./native-restart-recovery.js");
    const next = { ...run!, id: randomUUID(), createdAt: new Date() };
    const waiting = () => predecessorWarmOwner(db, next, thread, new Date());
    expect((await waiting())?.runId).toBe(runId);
    await stop(db);
    expect.soft(warmSessionOwnerClosed(await owner())).toBe(true);
    expect(await waiting()).toBeNull();
  });
});
