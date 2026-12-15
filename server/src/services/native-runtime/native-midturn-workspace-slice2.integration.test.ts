import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { cp, mkdir, mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import {
  environmentLeases,
  environments,
  executionWorkspaces,
  heartbeatRunEvents,
  heartbeatRuns,
} from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import {
  prepareRemoteWorkspace,
  reserveRemoteWorkspace,
  resolveMidTurnCanonicalRemoteRoot,
} from "../remote-workspaces.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import {
  nativeToolContractFingerprintForTarget,
  rebindNativeSessionCheckpoint,
} from "./native-session-resume.js";
import { abandonMidTurnLostWorkspaceEpoch } from "./native-midturn-workspace.js";

const execFileAsync = promisify(execFile);

function createLocalSandboxRunner() {
  return {
    execute: async (input: { command: string; args?: string[]; env?: Record<string, string>; cwd?: string }) => {
      try {
        const res = await execFileAsync(input.command, input.args ?? [], {
          cwd: input.cwd,
          env: { ...process.env, ...input.env },
          maxBuffer: 16 * 1024 * 1024,
        });
        return { exitCode: 0, stdout: res.stdout, stderr: res.stderr };
      } catch (err) {
        const e = err as { code?: number; stdout?: string; stderr?: string };
        return { exitCode: typeof e.code === "number" ? e.code : 1, stdout: e.stdout ?? "", stderr: e.stderr ?? "" };
      }
    },
    syncIn: async (ops: Array<{ files: Array<{ sourcePath: string; targetPath: string }> }>) => {
      for (const op of ops) {
        for (const f of op.files) {
          await mkdir(path.dirname(f.targetPath), { recursive: true });
          await cp(f.sourcePath, f.targetPath, { recursive: true });
        }
      }
    },
    syncOut: async (ops: Array<{ files: Array<{ sourcePath: string; targetPath: string }> }>) => {
      for (const op of ops) {
        for (const f of op.files) {
          await mkdir(path.dirname(f.targetPath), { recursive: true });
          await cp(f.sourcePath, f.targetPath, { recursive: true });
        }
      }
    },
  };
}

describeEmbeddedPostgres("Slice 2: §2 mid-turn workspace epoch abandonment & canonical absolute remoteRoot (Gates 3 & 15)", () => {
  const environment = nativeRestartFixture();
  const tempDirs: string[] = [];
  afterEach(async () => {
    vi.unstubAllEnvs();
    for (const dir of tempDirs.splice(0)) await rm(dir, { recursive: true, force: true });
  });

  it("resolveMidTurnCanonicalRemoteRoot requires exact full absolute equality under targetBase/.paperclip-workspaces", () => {
    const wsId = randomUUID();
    const leaseId = randomUUID();
    const base = "/home/user/paperclip-workspace";
    const valid = `${base}/.paperclip-workspaces/${wsId}-1-${leaseId}`;

    expect(resolveMidTurnCanonicalRemoteRoot(wsId, base, valid)).toBe(valid);
    // Moved base MUST fail (never weaken cwd guard to basename-only equality).
    expect(() => resolveMidTurnCanonicalRemoteRoot(wsId, "/var/tmp/other/ws", valid))
      .toThrow("remote_workspace_midturn_root_mismatch");
    // Wrong workspace id MUST fail.
    expect(() => resolveMidTurnCanonicalRemoteRoot(randomUUID(), base, valid))
      .toThrow("remote_workspace_midturn_root_mismatch");
    // Traversal / non-canonical MUST fail.
    expect(() => resolveMidTurnCanonicalRemoteRoot(wsId, base, `${base}/.paperclip-workspaces/../${wsId}`))
      .toThrow("remote_workspace_midturn_root_mismatch");
  });

  it("abandonMidTurnLostWorkspaceEpoch rejects stopped box, abandons destroyed dirty B idempotently, and prepareRemoteWorkspace preserves A's exact remoteRoot so rebind succeeds", async () => {
    const f = await environment.seedRun(randomUUID());
    const { db, issueId } = f;
    const { companyId, agentId } = environment.current;
    const envId = randomUUID();
    const workspaceId = randomUUID();
    const normalizedSessionId = randomUUID();
    const runnerInstanceId = randomUUID();
    const piSessionId = randomUUID();
    const runAId = randomUUID();
    const runBId = randomUUID();
    const runCId = randomUUID();
    const leaseBId = randomUUID();
    const leaseCId = randomUUID();
    const boxB1 = `bx_lost_${randomUUID().slice(0, 8)}`;
    const boxB3 = `bx_new_${randomUUID().slice(0, 8)}`;
    const scratch = await mkdtemp(path.join(os.tmpdir(), "midturn-slice2-"));
    tempDirs.push(scratch);
    const remoteBase = path.join(scratch, "box-home");
    await mkdir(remoteBase, { recursive: true });
    const remoteRootA = path.posix.join(remoteBase, ".paperclip-workspaces", `${workspaceId}-1-${randomUUID()}`);
    const now = new Date();

    await db.insert(environments).values({
      id: envId,
      name: `env-${envId.slice(0, 8)}`,
      driver: "sandbox",
      status: "active",
      config: {},
    });

    const execFor = (runId: string) => buildNativeExecutionInput({
      companyId,
      runId,
      issue: { id: issueId, identifier: "SL2-1", title: "Slice 2", description: "Test", workMode: "standard" },
      taskPrompt: "Continue",
      agentId,
      workspace: { id: workspaceId, cwd: remoteRootA, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId,
      provider: "pi_rpc",
      completionContract: {
        id: "70000000-0000-4000-8000-000000000007",
        sha256: `sha256:${"a".repeat(64)}`,
        schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Slice 2", criteria: [{ id: "objective", requirement: "Done" }] },
      },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    const execA = execFor(runAId);
    const execC = execFor(runCId);
    const fingerprint = nativeToolContractFingerprintForTarget("remote", "pi_rpc");

    await db.insert(heartbeatRuns).values([
      {
        id: runAId,
        companyId,
        agentId,
        status: "succeeded",
        runtimeMode: "native",
        driverKind: "pi_rpc",
        nativeIssueId: issueId,
        nativeSessionId: normalizedSessionId,
        runnerInstanceId,
        sessionIdAfter: piSessionId,
        createdAt: new Date(now.getTime() - 120_000),
        finishedAt: new Date(now.getTime() - 90_000),
        runnerProfileJson: {
          nativeExecutionInput: execA,
          nativeToolContractFingerprint: fingerprint,
          sessionCheckpoint: {
            schema: "paperclip.native-session-checkpoint.v1",
            driverKind: "pi_rpc",
            sessionId: piSessionId,
            providerSessionId: piSessionId,
            workingDirectory: remoteRootA,
            identity: { companyId, issueId, agentId, runId: runAId, sessionId: normalizedSessionId },
          },
        },
      },
      {
        id: runBId,
        companyId,
        agentId,
        status: "failed",
        errorCode: "native_runner_process_exited",
        runtimeMode: "native",
        driverKind: "pi_rpc",
        nativeIssueId: issueId,
        nativeSessionId: normalizedSessionId,
        runnerInstanceId,
        createdAt: new Date(now.getTime() - 60_000),
        finishedAt: new Date(now.getTime() - 30_000),
        runnerProfileJson: {},
      },
      {
        id: runCId,
        companyId,
        agentId,
        status: "running",
        runtimeMode: "native",
        driverKind: "pi_rpc",
        nativeIssueId: issueId,
        nativeSessionId: normalizedSessionId,
        runnerInstanceId,
        createdAt: new Date(now.getTime() - 5_000),
        runnerProfileJson: {},
      },
    ]);

    await db.insert(heartbeatRunEvents).values({
      companyId,
      runId: runBId,
      agentId,
      seq: 1,
      eventType: "turn.started",
      stream: "system",
      level: "info",
    });

    // Initially give B a STOPPED (not destroyed) receipt -> abandonment MUST refuse!
    await db.insert(environmentLeases).values({
      id: leaseBId,
      companyId,
      environmentId: envId,
      issueId,
      heartbeatRunId: runBId,
      provider: "sandbox",
      providerLeaseId: boxB1,
      leasePolicy: "reuse_by_environment",
      status: "released",
      releasedAt: new Date(now.getTime() - 30_000),
      cleanupStatus: "success",
      metadata: {
        remoteExecutionTermination: {
          schema: "paperclip.remote-termination.v1",
          companyId,
          runId: runBId,
          leaseId: leaseBId,
          provider: "sandbox",
          providerLeaseId: boxB1,
          state: "stopped",
          confirmedAt: new Date(now.getTime() - 30_000).toISOString(),
        },
      },
    });

    await db.insert(executionWorkspaces).values({
      id: workspaceId,
      companyId,
      sourceIssueId: issueId,
      mode: "isolated_workspace",
      strategyType: "sandbox",
      name: "slice2-ws",
      cwd: `/workspaces/${workspaceId}`,
      providerType: "sandbox",
      providerRef: remoteRootA,
      status: "active",
      metadata: {
        remoteWorkspace: {
          schema: "paperclip.remote-workspace.v1",
          epoch: 1,
          dirty: true,
          source: { kind: "empty" },
          snapshotId: null,
          writerRunId: runBId,
          location: {
            environmentId: envId,
            leaseId: leaseBId,
            providerLeaseId: boxB1,
            remoteCwd: remoteRootA,
          },
        },
      },
    });

    // 1. Stopped box MUST NOT be abandoned.
    expect(await abandonMidTurnLostWorkspaceEpoch(db, {
      companyId, issueId, workspaceId, lostRunId: runBId,
    })).toEqual({ abandoned: false, alreadyAbandoned: false, reason: "destroyed_termination_receipt_absent" });

    // 2. Flip B's lease to provider-confirmed DESTROYED receipt -> abandonment succeeds & advances epoch 1 -> 2.
    await db.update(environmentLeases).set({
      status: "expired",
      metadata: {
        remoteExecutionTermination: {
          schema: "paperclip.remote-termination.v1",
          companyId,
          runId: runBId,
          leaseId: leaseBId,
          provider: "sandbox",
          providerLeaseId: boxB1,
          state: "destroyed",
          confirmedAt: new Date(now.getTime() - 30_000).toISOString(),
        },
      },
    }).where(eq(environmentLeases.id, leaseBId));

    const firstAbandon = await abandonMidTurnLostWorkspaceEpoch(db, {
      companyId, issueId, workspaceId, lostRunId: runBId,
    });
    expect(firstAbandon).toEqual({
      abandoned: true,
      alreadyAbandoned: false,
      abandonedEpoch: 1,
      epoch: 2,
      snapshotId: null,
    });

    // 3. Replay MUST be idempotent (epoch stays 2, never bumps to 3!).
    const replayAbandon = await abandonMidTurnLostWorkspaceEpoch(db, {
      companyId, issueId, workspaceId, lostRunId: runBId,
    });
    expect(replayAbandon).toEqual({
      abandoned: false,
      alreadyAbandoned: true,
      epoch: 2,
      snapshotId: null,
    });

    // 4. Reserve workspace for C on brand-new box B3, prepare with midTurnLossRestore preserving remoteRootA!
    vi.stubEnv("DATABASE_URL", environment.current.temporary.connectionString);
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));
    const [leaseC] = await db.insert(environmentLeases).values({
      id: leaseCId,
      companyId,
      environmentId: envId,
      issueId,
      heartbeatRunId: runCId,
      provider: "sandbox",
      providerLeaseId: boxB3,
      leasePolicy: "reuse_by_environment",
      status: "active",
      metadata: {},
    }).returning();

    const reserved = await reserveRemoteWorkspace({
      db,
      companyId,
      issueId,
      runId: runCId,
      agentId,
      environmentId: envId,
      projectId: null,
      projectWorkspaceId: null,
      existingWorkspaceId: workspaceId,
      source: { kind: "empty" },
    });
    expect(readRemoteWorkspaceAuthority(reserved.metadata)).toMatchObject({
      epoch: 3,
      dirty: false,
      writerRunId: runCId,
      location: null,
    });

    const storage = createStorageService(createLocalDiskStorageProvider(path.join(scratch, "objects")));
    const prepared = await prepareRemoteWorkspace({
      db,
      workspace: reserved,
      runId: runCId,
      lease: leaseC as never,
      storage,
      target: {
        kind: "remote",
        transport: "sandbox",
        remoteCwd: remoteBase,
        providerKey: "sandbox",
        runner: createLocalSandboxRunner() as never,
      },
      midTurnLossRestore: { canonicalRemoteRoot: remoteRootA },
    });

    // Gate 3 + Gate 15 GREEN: prepared at A's exact canonical absolute remoteRootA!
    expect(prepared.remoteRoot).toBe(remoteRootA);
    expect(prepared.workspace.providerRef).toBe(remoteRootA);

    const [runA] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runAId));
    const rebound = rebindNativeSessionCheckpoint({
      previousRun: runA!,
      currentExecution: execC,
      executionTargetKind: "remote",
      assignedRemoteRoot: prepared.remoteRoot,
    });
    expect(rebound?.providerSessionId).toBe(piSessionId);
  }, 60_000);
});
