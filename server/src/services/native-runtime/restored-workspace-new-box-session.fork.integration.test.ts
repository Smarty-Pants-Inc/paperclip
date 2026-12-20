// Fork suite: restoring a saved workspace onto a new box must not silently open a fresh native
// session. Real Postgres, a real local disk snapshot, real remote workspace preparation/restore,
// and the production checkpoint selector/builder. A prior native run exists with its provider
// checkpoint bound to the old Runner root; the new allocation restores the same files under a new
// root. On the base the builder refuses the checkpoint and rotates to a fresh session id (RED).
import { randomUUID } from "node:crypto";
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
  environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues, workspaceOperations,
} from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { EnvironmentLease } from "@paperclipai/shared";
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
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Continue the restored work", criteria: [{ id: "objective", requirement: "Continue the restored work" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    });
  }

  it.each(["pi_rpc", "codex"] as const)("(d) restores under the new box and preserves the %s conversation", async provider => {
    const sessionId = randomUUID();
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
          backendKind: "runner", driverKind: previousExecution.session.driverKind, sessionId, providerSessionId: sessionId,
          workingDirectory: first.remoteRoot, cursor: "42",
          identity: { runId: ids.run, sessionId, companyId: ids.company, issueId: ids.issue, agentId: ids.agent },
          semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "old work" },
          terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
          activeTurnId: null, terminalTurns: [{ turnId: "old-turn", state: "completed" }], pendingRuntimeRequests: [],
          lineage: [{ threadId: sessionId }], goal: null,
        },
      },
    }).where(eq(heartbeatRuns.id, ids.run));
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, ids.lease));

    const currentRunId = randomUUID();
    const secondLeaseId = randomUUID();
    const currentCreatedAt = new Date();
    await db.insert(heartbeatRuns).values({ id: currentRunId, companyId: ids.company, agentId: ids.agent, issueId: ids.issue,
      nativeIssueId: ids.issue, runtimeMode: "native", status: "running", createdAt: currentCreatedAt, contextSnapshot: { issueId: ids.issue } });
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
    const workspaceRebind = await readMove();
    expect(workspaceRebind).toMatchObject({ snapshotId: saved.snapshotId, sourceRunId: ids.run, runId: currentRunId });
    const built = buildNativeExecutionWithCheckpoint({
      previousRun: { ...selected!, workspaceRebind },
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
    expect(built.checkpoint).toMatchObject({ workingDirectory: expectedRoot, providerSessionId: sessionId, providerRecoveryPolicy: "same_session_only" });
    const op = workspaceRebind!.saveOperationId;
    for (const value of [sql`jsonb_set(metadata, '{manifestDigest}', to_jsonb(repeat('0',64)))`, sql`metadata - 'manifestDigest'`]) {
      await db.update(workspaceOperations).set({ metadata: value }).where(eq(workspaceOperations.id, op));
      await expect(readMove()).rejects.toMatchObject({ code: "native_checkpoint_resume_refused", reason: "workspace_rebind_unproven" });
    }
  }, 120_000);
});
