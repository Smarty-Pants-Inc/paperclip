// Fork suite: restoring a saved workspace onto a new box must not silently open a fresh native
// session. Real Postgres, a real local disk snapshot, real remote workspace preparation/restore,
// and the production checkpoint selector/builder. A prior native run exists with its provider
// checkpoint bound to the old Runner root; the new allocation restores the same files under a new
// root. On the base the builder refuses the checkpoint and rotates to a fresh session id (RED).
import { createHash, randomUUID } from "node:crypto";
import { buildNativeHarnessBackupManifest, prepareNativeWorkspaceRebind, scopedRunnerdStateRoot, verifyNativeHarnessBackupStreamed, workspaceRebindSchemas } from "./native-session-executor.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup, verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { publishNativeHarnessBackup } from "./native-harness-backup-publication.js";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { eq, sql } from "drizzle-orm";
import { readNativeWorkspaceRebind } from "./native-workspace-root-remap.js";
import {
  agents, applyPendingMigrations, closeRegisteredClients, companies, createDb,
  environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues, workspaceOperations, nativeRunFinalizations,
} from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { type EnvironmentLease, nativeFinalizationResultSchema } from "@paperclipai/shared";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import type { StorageService } from "../../storage/types.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace } from "../remote-workspaces.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import {
  buildNativeExecutionWithCheckpoint,
  findNativeSessionResumeRun,
  nativeToolContractFingerprintForTarget,
} from "./native-session-resume.js";

const exec = promisify(execFile);
const suite = recoveryPostgresSupport.supported ? describe : describe.skip;

suite("a saved workspace restored onto a new box keeps its prior native session (fork)", () => {
  let db: ReturnType<typeof createDb>, root: string, storage: StorageService, databaseUrl: string;
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | undefined;
  let ids: {
    company: string; agent: string; issue: string; environment: string;
    run: string; lease: string;
  };

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("restored-workspace-session-");
    databaseUrl = temporary.connectionString;
    await applyPendingMigrations(databaseUrl);
    db = createDb(databaseUrl);
  }, 120_000);

  afterAll(async () => {
    try { if (databaseUrl) await closeRegisteredClients(databaseUrl); }
    finally { await temporary?.cleanup(); }
  });

  beforeEach(async () => {
    vi.stubEnv("DATABASE_URL", databaseUrl);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pc-restored-workspace-")));
    storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, "objects"))), provider: "s3" };
    ids = Object.fromEntries(["company", "agent", "issue", "environment", "run", "lease"].map(key => [key, randomUUID()])) as typeof ids;
    await db.insert(companies).values({ id: ids.company, name: "Restored workspace proof", issuePrefix: `R${ids.run.slice(0, 6)}` });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "Native worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `Sandbox ${ids.environment}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Restore this saved workspace on a new box", status: "in_progress", assigneeAgentId: ids.agent });
    await db.insert(heartbeatRuns).values({ id: ids.run, companyId: ids.company, agentId: ids.agent, issueId: ids.issue,
      nativeIssueId: ids.issue, runtimeMode: "native", status: "running",
      createdAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId: ids.issue } });
    await db.insert(environmentLeases).values({ id: ids.lease, companyId: ids.company, environmentId: ids.environment,
      heartbeatRunId: ids.run, issueId: ids.issue, provider: "daytona", providerLeaseId: `allocation-${ids.lease}`, status: "active" });
  });

  afterEach(async () => {
    vi.unstubAllEnvs();
  });

  async function transfer(operations: Parameters<NonNullable<CommandManagedRuntimeRunner["syncIn"]>>[0]) {
    const results = [];
    for (const operation of operations) {
      let bytes = 0;
      for (const file of operation.files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
        if (file.kind === "file") bytes += (await fs.stat(file.targetPath)).size;
      }
      results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: bytes });
    }
    return { operations: results };
  }

  /** An independent sandbox directory with a command runner, as a remote sandbox target. */
  async function target(name: string, leaseId: string): Promise<Extract<AdapterExecutionTarget, { transport: "sandbox" }>> {
    const remoteCwd = path.join(root, name);
    await fs.mkdir(remoteCwd);
    const runner: CommandManagedRuntimeRunner = {
      execute: async input => {
        try {
          const result = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd,
            env: { ...process.env, ...input.env }, timeout: input.timeoutMs, maxBuffer: 4 * 1024 * 1024 });
          return { exitCode: 0, stdout: result.stdout, stderr: result.stderr, timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
        } catch (error) {
          const failed = error as { code?: number; stdout?: string; stderr?: string };
          return { exitCode: typeof failed.code === "number" ? failed.code : 1, stdout: failed.stdout ?? "", stderr: failed.stderr ?? "",
            timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
        }
      },
      syncIn: async operations => transfer(operations),
      syncOut: async operations => transfer(operations),
    };
    return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: "daytona", leaseId,
      sandboxId: `allocation-${leaseId}`, timeoutMs: 300_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
  }

  const lease = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]! as EnvironmentLease;
  const workspace = async (id: string) => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, id)))[0]!;

  function execution(provider: "codex" | "pi_rpc", input: { runId: string; sessionId: string; workspaceId: string; cwd: string; companyId: string; agentId: string; issueId: string }) {
    return buildNativeExecutionInput({
      companyId: input.companyId, runId: input.runId, agentId: input.agentId,
      normalizedSessionId: input.sessionId, provider, model: provider === "pi_rpc" ? "fixture/model" : undefined, taskPrompt: "Continue the restored work",
      issue: { id: input.issueId, identifier: "RWP-1", title: "Restore this saved workspace on a new box", description: null, workMode: "standard" },
      workspace: { id: input.workspaceId, cwd: input.cwd, repoUrl: null, repoRef: null, branchName: null },
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "1",
        contract: { revision: "1", objective: "Continue the restored work", criteria: [{ id: "objective", requirement: "Continue the restored work" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    });
  }

  it.each(["pi_rpc", "codex"] as const)("(d) restores under the new box and preserves the %s conversation", async provider => {
    const sessionId = randomUUID(), threadId = randomUUID(), providerSessionId = randomUUID();
    const reserved = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId: ids.run,
      agentId: ids.agent, environmentId: ids.environment, projectId: null, projectWorkspaceId: null, existingWorkspaceId: null,
      source: { kind: "empty" } });

    const firstBox = await target("box-old", ids.lease);
    const first = await prepareRemoteWorkspace({ db, storage, workspace: reserved, runId: ids.run, lease: await lease(ids.lease), target: firstBox });
    await fs.writeFile(path.join(first.remoteRoot, "notes.txt"), "step 1\n");
    const saved = await saveRemoteWorkspace({ db, storage, workspace: await workspace(reserved.id),
      runId: ids.run, lease: await lease(ids.lease), target: firstBox, assertOwned: async () => undefined });
    expect(saved.snapshotId).toBeTruthy();

    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ids.run));
    expect(source!.runnerProfileJson?.remoteWorkspace).toMatchObject({ state: "saved", snapshotId: saved.snapshotId, remoteCwd: first.remoteRoot });
    const previousExecution = execution(provider, { runId: ids.run, sessionId, workspaceId: reserved.id, cwd: first.remoteRoot,
      companyId: ids.company, agentId: ids.agent, issueId: ids.issue });
    await db.update(heartbeatRuns).set({
      status: "succeeded", finishedAt: new Date(), nativeSessionId: sessionId,
      runnerProfileJson: {
        ...source!.runnerProfileJson,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", provider),
        nativeExecutionInput: previousExecution,
        sessionCheckpoint: {
          backendKind: "runner", driverKind: previousExecution.session.driverKind, sessionId: threadId, providerSessionId,
          workingDirectory: first.remoteRoot, cursor: "42",
          identity: { runId: ids.run, sessionId, companyId: ids.company, issueId: ids.issue, agentId: ids.agent },
          semanticResult: { reportedWorkDisposition: "done", summary: "old work" },
          terminal: { schema: nativeFinalizationResultSchema.shape.terminal.shape.schema.value,
            turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
          activeTurnId: null, terminalTurns: [{ turnId: "old-turn", state: "completed" }], pendingRuntimeRequests: [],
          lineage: [{ threadId }], goal: null,
        },
      },
    }).where(eq(heartbeatRuns.id, ids.run));
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, ids.lease));

    const currentRunId = randomUUID();
    const secondLeaseId = randomUUID();
    const currentCreatedAt = new Date();
    await db.insert(heartbeatRuns).values({ id: currentRunId, companyId: ids.company, agentId: ids.agent, issueId: ids.issue,
      status: "running", createdAt: currentCreatedAt, contextSnapshot: { issueId: ids.issue } });
    const [secondLease] = await db.insert(environmentLeases).values({ id: secondLeaseId, companyId: ids.company,
      environmentId: ids.environment, heartbeatRunId: currentRunId, issueId: ids.issue, provider: "daytona",
      providerLeaseId: `allocation-${secondLeaseId}`, status: "active" }).returning();
    const claimed = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId: currentRunId,
      agentId: ids.agent, environmentId: ids.environment, projectId: null, projectWorkspaceId: null,
      existingWorkspaceId: reserved.id, source: { kind: "empty" } });

    // The new box has a different base; preparation restores the committed snapshot under a new root.
    const secondBox = await target("box-new", secondLeaseId);
    const expectedRoot = path.join(secondBox.remoteCwd, ".paperclip-workspaces", path.basename(first.remoteRoot));
    const prepared = await prepareRemoteWorkspace({ db, storage, workspace: claimed, runId: currentRunId,
      lease: secondLease as EnvironmentLease, target: secondBox });
    expect(prepared.remoteRoot).toBe(expectedRoot);
    expect(prepared.remoteRoot).not.toBe(first.remoteRoot);
    expect(await fs.readFile(path.join(prepared.remoteRoot, "notes.txt"), "utf8")).toBe("step 1\n");

    const selected = await findNativeSessionResumeRun(db, {
      companyId: ids.company, agentId: ids.agent, issueId: ids.issue,
      normalizedSessionId: sessionId, currentRunId, beforeCreatedAt: currentCreatedAt,
    });
    expect(selected?.id).toBe(ids.run);

    const readMove = () => readNativeWorkspaceRebind(db, { previousRun: selected!, companyId: ids.company,
      agentId: ids.agent, issueId: ids.issue, runId: currentRunId, remoteCwd: secondBox.remoteCwd, leaseId: secondLeaseId });
    if (provider === "pi_rpc") {
      await expect(readMove()).rejects.toMatchObject({ code: "native_checkpoint_resume_refused", reason: "pi_workspace_root_changed",
        message: expect.stringContaining("conversation was kept") });
      const [prior] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ids.run));
      expect(prior!.runnerProfileJson!.sessionCheckpoint).toEqual(selected!.runnerProfileJson.sessionCheckpoint);
      return;
    }
    for (const workingDirectory of [undefined, "."]) {
      const previousRun = { ...selected!, runnerProfileJson: { ...selected!.runnerProfileJson,
        sessionCheckpoint: { ...selected!.runnerProfileJson.sessionCheckpoint as object, workingDirectory } } };
      await expect(readNativeWorkspaceRebind(db, { previousRun, companyId: ids.company, agentId: ids.agent, issueId: ids.issue,
        runId: currentRunId, remoteCwd: secondBox.remoteCwd, leaseId: secondLeaseId })).rejects.toMatchObject({ reason: "workspace_rebind_unproven" });
    }
    const [unselected] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, currentRunId));
    expect(unselected!.nativeIssueId).toBeNull();
    const workspaceRebind = await readMove();
    expect(workspaceRebind).toMatchObject({ snapshotId: saved.snapshotId, sourceRunId: ids.run, runId: currentRunId });
    const op = workspaceRebind!.saveOperationId;
    const [save] = await db.select().from(workspaceOperations).where(eq(workspaceOperations.id, op));
    for (const value of [sql`jsonb_set(metadata, '{manifestDigest}', to_jsonb(repeat('0',64)))`, sql`metadata - 'manifestDigest'`]) {
      await db.update(workspaceOperations).set({ metadata: value }).where(eq(workspaceOperations.id, op));
      await expect(readMove()).rejects.toMatchObject({ code: "native_checkpoint_resume_refused", reason: "workspace_rebind_unproven" });
      await db.update(workspaceOperations).set({ metadata: save!.metadata }).where(eq(workspaceOperations.id, op));
      expect(await readMove()).toEqual(workspaceRebind);
    }
    const initial = (await workspace(reserved.id)).metadata!;
    const changeWriter = async (changed: boolean) => {
      await db.update(executionWorkspaces).set({ metadata: changed
        ? sql`jsonb_set(metadata, '{remoteWorkspace,writerRunId}', to_jsonb(${randomUUID()}::text))` : initial })
        .where(eq(executionWorkspaces.id, reserved.id));
    };
    await changeWriter(true);
    await expect(readMove()).rejects.toMatchObject({ reason: "workspace_rebind_unproven" });
    await changeWriter(false);
    expect(await readMove()).toEqual(workspaceRebind);
    const built = buildNativeExecutionWithCheckpoint({
      previousRun: selected!, workspaceRebind,
      normalizedSessionId: sessionId,
      executionTargetKind: "remote",
      assignedRemoteRoot: prepared.remoteRoot,
      buildExecution: ({ normalizedSessionId }) => execution(provider, { runId: currentRunId, sessionId: normalizedSessionId,
        workspaceId: reserved.id, cwd: prepared.remoteRoot, companyId: ids.company, agentId: ids.agent, issueId: ids.issue }),
    });
    // RED on the base: the saved checkpoint names the old root, so the builder refuses it and
    // rotates normalizedSessionId to a fresh UUID. A guard that keeps the prior session passes.
    expect(built.checkpoint, "the restored workspace on a new box silently started a fresh native session").not.toBeNull();
    expect(built.normalizedSessionId).toBe(sessionId);
    expect(built.checkpoint).toMatchObject({ workingDirectory: expectedRoot, sessionId: threadId, providerSessionId, providerRecoveryPolicy: "same_session_only" });
    const move = workspaceRebind!, runnerInstanceId = randomUUID(), bootId = randomUUID();
    const scopeDigest = path.basename(scopedRunnerdStateRoot(previousExecution));
    const backupRoot = path.join(root, "failover-backups"), current = path.join(backupRoot, "current");
    const hashes = async (base: string) => Promise.all(["runner/pi-sessions/control/session.jsonl", "runner/run-log/1", "runner/run-log/2"]
      .map(async file => createHash("sha256").update(await fs.readFile(path.join(base, file))).digest("hex")));
    await fs.mkdir(path.join(current, "runner/pi-sessions/control"), { recursive: true });
    await fs.mkdir(path.join(current, "runner/run-log"));
    await fs.mkdir(path.join(current, "codex-home"));
    await fs.writeFile(path.join(current, "runner/pi-sessions/control/session.jsonl"), JSON.stringify({ type: "session", cwd: first.remoteRoot }) + "\n");
    for (const part of [1, 2]) await fs.writeFile(path.join(current, `runner/run-log/${part}`), `${first.remoteRoot}/step-${part}`);
    const runner = { schema: workspaceRebindSchemas.runner, runId: ids.run, lifecycle: "suspended", runnerInstanceId, normalizedSessionId: sessionId };
    const state = { schema: workspaceRebindSchemas.provider, lifecycle: "session_open", threadId, providerSessionId,
      activeProviderTurnId: null, config: { provider: "codex", driver: "codex_app_server", cwd: first.remoteRoot },
      goal: { objective: `${first.remoteRoot}/not-a-path-field` } };
    const write = (name: string, value: unknown) => fs.writeFile(path.join(current, name), JSON.stringify(value));
    await write("runner/runner-state.json", runner);
    await write("runner/codex-provider-state.json", state);
    const manifest = buildNativeHarnessBackupManifest({ backupRoot: current, execution: previousExecution, runnerInstanceId,
      providerSessionIdentity: { providerSessionId: threadId, providerBackendSessionId: providerSessionId, providerSessionIdentity: null },
      sourceProviderLeaseId: move.saved.providerLeaseId });
    await write("manifest.json", manifest);
    const original = await fs.readFile(path.join(current, "manifest.json")), trace = await hashes(current);
    await db.insert(nativeRunFinalizations).values({ companyId: ids.company, issueId: ids.issue, runId: ids.run,
      phase: "observed", controllerBootId: bootId, controllerGeneration: 1, leaseOwner: "writer", leaseExpiresAt: new Date(Date.now() + 120_000) });
    const owner = await nativeHarnessBackupOwner(db, { companyId: ids.company, issueId: ids.issue, runId: ids.run, bootId });
    await persistNativeHarnessBackup({ db, storage, owner, scopeDigest, root: current });
    await db.update(heartbeatRuns).set({ runnerInstanceId, nativeSessionId: sessionId, nativeIssueId: ids.issue, runtimeMode: "native",
      runnerProfileJson: sql`runner_profile_json || ${JSON.stringify({ workspaceRebind: move, sessionCheckpoint: built.checkpoint })}::jsonb` })
      .where(eq(heartbeatRuns.id, currentRunId));
    const restoredRoot = path.join(root, "cache-loss", "failover-backups");
    const restore = (dir: string) => restoreDurableNativeHarnessBackup({ db, storage, companyId: ids.company, scopeDigest, backupRoot: dir });
    expect(await restore(restoredRoot)).toBe(true);
    const rebind = (dir: string, proof = move) => prepareNativeWorkspaceRebind({ db, root: path.dirname(dir), execution: built.execution, runnerInstanceId, move: proof });
    await expect(rebind(restoredRoot, { ...move, manifestDigest: "0".repeat(64) })).rejects.toMatchObject({ code: "native_checkpoint_resume_refused" });
    for (const key of ["sessionId", "providerSessionId"]) {
      const setCheckpoint = (id: string) => db.update(heartbeatRuns).set({ runnerProfileJson:
        sql`jsonb_set(runner_profile_json, array['sessionCheckpoint', ${key}::text], to_jsonb(${id}::text))` }).where(eq(heartbeatRuns.id, currentRunId));
      await setCheckpoint(randomUUID());
      await expect(rebind(restoredRoot)).rejects.toMatchObject({ reason: "workspace_rebind_unproven" });
      await setCheckpoint(key === "sessionId" ? threadId : providerSessionId);
    }
    await changeWriter(true);
    await expect(rebind(restoredRoot)).rejects.toMatchObject({ reason: "workspace_rebind_unproven" });
    await changeWriter(false);
    expect(await fs.readdir(restoredRoot)).toEqual(["current"]);
    expect(await fs.readFile(path.join(restoredRoot, "current/manifest.json"))).toEqual(original);
    await fs.mkdir(path.join(restoredRoot, "previous"));
    await fs.writeFile(path.join(restoredRoot, "previous/kept"), "prior");
    await rebind(restoredRoot);
    const selectedBackup = await verifyNativeHarnessBackupStreamed({ root: path.dirname(restoredRoot), execution: built.execution, runnerInstanceId });
    expect(await hashes(path.join(restoredRoot, "current"))).toEqual(trace);
    expect(selectedBackup, "the stored backup still binds the old execution cwd").not.toBeNull();
    expect(await fs.readFile(path.join(restoredRoot, "previous/manifest.json"))).toEqual(original);
    const receipt = `current/runner/workspace-rebindings/${currentRunId}.json`;
    const firstReceipt = await fs.readFile(path.join(restoredRoot, receipt));
    expect(JSON.parse(firstReceipt.toString())).toMatchObject({ old: { workingDirectory: first.remoteRoot }, next: { workingDirectory: expectedRoot },
      runId: currentRunId, sourceRunId: ids.run, manifestDigest: move.manifestDigest, archive: `rebind-history/${currentRunId}` });
    expect(await fs.readFile(path.join(restoredRoot, `rebind-history/${currentRunId}/kept`), "utf8")).toBe("prior");
    const reboundState = JSON.parse(await fs.readFile(path.join(restoredRoot, "current/runner/codex-provider-state.json"), "utf8"));
    expect(reboundState).toEqual({ ...state, config: { ...state.config, cwd: expectedRoot } });
    // An ordinary restore sees the exact local derivative of the durable row. Nothing rotates.
    const inode = (await fs.stat(path.join(restoredRoot, receipt))).ino;
    expect(await restore(restoredRoot)).toBe(true);
    await rebind(restoredRoot);
    expect((await fs.stat(path.join(restoredRoot, receipt))).ino).toBe(inode);
    // Empty controller: restore the untouched archive, then replay the recorded move exactly once.
    const lost = path.join(root, "new-controller", "failover-backups");
    expect(await restore(lost)).toBe(true);
    expect(await fs.readFile(path.join(lost, "current/manifest.json"))).toEqual(original);
    const [readBack] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, currentRunId));
    await rebind(lost, readBack!.runnerProfileJson!.workspaceRebind as typeof move);
    expect(await fs.readFile(path.join(lost, receipt))).toEqual(firstReceipt);
    expect(await hashes(path.join(lost, "current"))).toEqual(trace);
    // The next ordinary capture starts with the staged files, not a reconstructed receipt.
    const capture = path.join(root, "next-save", "pending");
    await fs.cp(path.join(lost, "current"), capture, { recursive: true });
    await fs.writeFile(path.join(capture, "runner/runner-state.json"), JSON.stringify({ ...runner, runId: currentRunId }));
    const normal = buildNativeHarnessBackupManifest({ backupRoot: capture, execution: built.execution, runnerInstanceId,
      providerSessionIdentity: manifest.providerSessionIdentity, sourceProviderLeaseId: move.restored.providerLeaseId });
    await fs.writeFile(path.join(capture, "manifest.json"), JSON.stringify(normal));
    await db.insert(nativeRunFinalizations).values({ companyId: ids.company, issueId: ids.issue, runId: currentRunId,
      phase: "observed", controllerBootId: bootId, controllerGeneration: 1, leaseOwner: "writer", leaseExpiresAt: new Date(Date.now() + 120_000) });
    const nextOwner = await nativeHarnessBackupOwner(db, { companyId: ids.company, issueId: ids.issue, runId: currentRunId, bootId });
    await persistNativeHarnessBackup({ db, storage, owner: nextOwner, scopeDigest, root: capture });
    await publishNativeHarnessBackup({ db, companyId: ids.company, scopeDigest, backupRoot: path.dirname(capture), pendingRoot: capture });
    expect(await fs.readFile(path.join(path.dirname(capture), receipt))).toEqual(firstReceipt);
    expect(await verifyDurableNativeHarnessBackup({ db, storage, companyId: ids.company, scopeDigest,
      manifestSha256: `sha256:${createHash("sha256").update(original).digest("hex")}` })).toBe(true);
    const again = path.join(root, "second-move", "failover-backups");
    expect(await restore(again)).toBe(true);
    expect(await fs.readFile(path.join(again, receipt))).toEqual(firstReceipt);
    await fs.writeFile(path.join(expectedRoot, "notes.txt"), "step 2\n");
    await saveRemoteWorkspace({ db, storage, workspace: await workspace(reserved.id), runId: currentRunId,
      lease: await lease(secondLeaseId), target: secondBox, assertOwned: async () => undefined });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(),
      runnerProfileJson: sql`runner_profile_json || ${JSON.stringify({ nativeExecutionInput: built.execution })}::jsonb` })
      .where(eq(heartbeatRuns.id, currentRunId));
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, secondLeaseId));
    const runId = randomUUID(), leaseId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: ids.company, agentId: ids.agent, issueId: ids.issue,
      status: "running" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId: ids.company, environmentId: ids.environment,
      heartbeatRunId: runId, issueId: ids.issue, provider: "daytona", providerLeaseId: `allocation-${leaseId}`, status: "active" });
    const third = await target("box-third", leaseId);
    const nextWorkspace = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId,
      agentId: ids.agent, environmentId: ids.environment, projectId: null, projectWorkspaceId: null,
      existingWorkspaceId: reserved.id, source: { kind: "empty" } });
    await prepareRemoteWorkspace({ db, storage, workspace: nextWorkspace, runId, lease: await lease(leaseId), target: third });
    const [second] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, currentRunId));
    const nextMove = await readNativeWorkspaceRebind(db, { previousRun: second!, companyId: ids.company,
      agentId: ids.agent, issueId: ids.issue, runId, remoteCwd: third.remoteCwd, leaseId });
    const nextExecution = execution(provider, { runId, sessionId, workspaceId: reserved.id, cwd: third.remoteCwd,
      companyId: ids.company, agentId: ids.agent, issueId: ids.issue });
    await db.update(heartbeatRuns).set({ runnerInstanceId, nativeSessionId: sessionId, nativeIssueId: ids.issue, runtimeMode: "native",
      runnerProfileJson: sql`runner_profile_json || ${JSON.stringify({ workspaceRebind: nextMove, sessionCheckpoint: {
        ...built.checkpoint, identity: { ...built.checkpoint!.identity, runId }, workingDirectory: third.remoteCwd,
      } })}::jsonb` })
      .where(eq(heartbeatRuns.id, runId));
    await prepareNativeWorkspaceRebind({ db, root: path.dirname(again), execution: nextExecution, runnerInstanceId, move: nextMove! });
    expect(await fs.readFile(path.join(again, receipt))).toEqual(firstReceipt);
    const secondReceipt = JSON.parse(await fs.readFile(path.join(again, `current/runner/workspace-rebindings/${runId}.json`), "utf8"));
    expect(secondReceipt).toMatchObject({ old: { workingDirectory: expectedRoot }, next: { workingDirectory: third.remoteCwd } });
    expect(await hashes(path.join(again, "current"))).toEqual(trace);
    expect(await fs.readFile(path.join(again, "previous/manifest.json"), "utf8")).toBe(JSON.stringify(normal));
  }, 120_000);
});
