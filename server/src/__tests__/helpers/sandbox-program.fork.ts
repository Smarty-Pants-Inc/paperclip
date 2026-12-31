import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { environmentRuntimeService, type EnvironmentDriverExecuteInput, type EnvironmentRuntimeService } from "../../services/environment-runtime.js";
import { programAccess } from "../../services/sandbox-program-checks.fork.js";
import { wall } from "../../services/sandbox-program.fork.js";
import { agents, authUsers, companies, companyMemberships, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues, nativeRunFinalizations, plugins, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { crossProcessWorkEnabled } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { environmentService, toEnvironmentLease } from "../../services/environments.js";
import { PaperclipRunnerToolAuthority } from "../../services/native-runtime/paperclip-runner-tool-authority.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace } from "../../services/remote-workspaces.js";
import { getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "../../services/remote-workspace-snapshot-storage.js";
import { restoreRemoteWorkspaceArchive } from "../../services/remote-workspace-snapshot-archive.js";

const exec = promisify(execFile);
const noWall = "import os,sys\nos.chdir(sys.argv[2]); os.write(int(sys.argv[3]),b'1'); os.close(int(sys.argv[3])); os.execv('/bin/sh',['/bin/sh',sys.argv[1]])";
export type Box = { companyId: string; agentId: string; issueId: string; environmentId: string; providerLeaseId: string };
type Lease = typeof environmentLeases.$inferSelect;

// Test provider only. All guest paths, HOME, storage and the database are disposable.
export function fixtureAccess(db: Db, root: string, onLook?: (id: string) => Promise<void>, onDeadline?: (deadline: number) => void) {
  const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, "storage"))), provider: "s3" as const };
  async function target(row: Lease) {
    const home = path.join(root, row.providerLeaseId!), remoteCwd = String(row.metadata!.remoteCwd);
    const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => ({ operations: await Promise.all(operations.map(async op => {
      for (const file of op.files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
      }
      return { operationId: op.operationId, filesTransferred: op.files.length, bytesTransferred: 0 };
    })) });
    const runner: CommandManagedRuntimeRunner = { syncIn: transfer, syncOut: transfer, async execute(input) {
      let args = input.args ?? [];
      if (args[0] === "--paperclip-program-v1") {
        if (!input.bypassSession || input.sandboxProgramDeadline === undefined || !input.cwd?.startsWith(home + "/")) throw new Error("program not bound");
        onDeadline?.(input.sandboxProgramDeadline);
        args = args.slice(1);
        // Not every host lets an ordinary user build the wall. It has a play of
        // its own on a real sandbox; everything else is tested without it.
        if (process.env.SANDBOX_PROGRAM_WALL !== "real") args = args.map(arg => arg.replace(JSON.stringify(wall),
          JSON.stringify(process.env.SANDBOX_PROGRAM_WALL === "impossible" ? "import sys; sys.exit(1)" : noWall)));
        if (args[3]?.includes("def read(key")) await onLook?.(row.providerLeaseId!);
      }
      // A provider returns nonzero command results to the workspace transport;
      // only a transport failure rejects the RPC.
      const result = await exec(input.command, args, { cwd: input.cwd ?? remoteCwd, timeout: input.timeoutMs,
        env: { PATH: process.env.PATH, HOME: home, TMPDIR: root, ...input.env }, maxBuffer: 4 * 1024 * 1024 })
        .then(output => ({ ...output, exitCode: 0 }), (error: unknown) => {
          const failure = error as { code?: number; stdout: string; stderr: string };
          if (typeof failure.code !== "number") throw error;
          return { stdout: failure.stdout, stderr: failure.stderr, exitCode: failure.code };
        });
      return { ...result, pid: process.pid, startedAt: new Date().toISOString(), signal: null, timedOut: false };
    } };
    const runtime = {
      supportsSync: () => true,
      syncIn: ({ operations }: { operations: Parameters<typeof transfer>[0] }) => transfer(operations),
      syncOut: ({ operations }: { operations: Parameters<typeof transfer>[0] }) => transfer(operations),
      execute: (input: EnvironmentDriverExecuteInput) => {
        if (input.lease.id !== row.id || input.lease.providerLeaseId !== row.providerLeaseId) throw new Error("different box");
        return runner.execute({ command: input.command, args: input.args, cwd: input.cwd, timeoutMs: input.timeoutMs,
          env: input.env, bypassSession: input.bypassSession, sandboxProgramDeadline: input.lease.metadata?.sandboxProgramCheck as number | undefined });
      },
    };
    const resolved = await programAccess(db, runtime as unknown as EnvironmentRuntimeService).target(row);
    if (!resolved) throw new Error("No sandbox target");
    return resolved;
  }
  return { storage, target };
}

export async function startTurn(db: Db, root: string, prior?: Box, warm = true, launchReply?: "refused" | "lost" | "notSent",
  runtime?: (box: Box) => EnvironmentRuntimeService) {
  const box = prior ?? { companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID(), environmentId: randomUUID(), providerLeaseId: randomUUID() };
  const { companyId, issueId, agentId, environmentId, providerLeaseId } = box;
  // Only a named environment may leave a program running; each made-up box is named here.
  process.env.PAPERCLIP_STILL_RUNNING_ENVIRONMENTS = [...new Set([...(process.env.PAPERCLIP_STILL_RUNNING_ENVIRONMENTS ?? "").split(",").filter(Boolean), environmentId])].join(",");
  const prefix = `T${companyId.slice(0, 7)}`, runId = randomUUID();
  const allocation = path.join(root, providerLeaseId, "task");
  if (!prior) {
    await fs.mkdir(allocation, { recursive: true });
    const user = randomUUID();
    await db.insert(authUsers).values({ id: user, name: "Owner", email: `${user}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: prefix, issuePrefix: prefix, defaultResponsibleUserId: user });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active", membershipRole: "owner" });
    // The receiving executor below is a stand-in. No model or external adapter.
    await db.insert(agents).values({ id: agentId, companyId, name: "fixture", status: "active", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", ""], cwd: root }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    await db.insert(environments).values({ id: environmentId, name: prefix, driver: "sandbox", config: runtime ? { provider: "test", reuseLease: true } : {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Test", status: "in_progress", assigneeAgentId: agentId, identifier: `${prefix}-1` });
  }
  const [old] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.providerLeaseId, providerLeaseId), eq(environmentLeases.status, "retained")));
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running", contextSnapshot: { issueId } });
  const [task] = await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId)).returning();
  const { target, storage } = fixtureAccess(db, root);
  const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, runId, agentId, environmentId,
    projectId: null, projectWorkspaceId: null, existingWorkspaceId: task!.executionWorkspaceId, source: { kind: "empty" } });
  const service = environmentService(db);
  const acquired = runtime ? (await runtime(box).acquireRunLease({ companyId, agentId, issueId, heartbeatRunId: runId,
    environment: (await service.getById(environmentId))!, adapterType: "paperclip_runner", warmRunnerIdleTimeoutMs: 60000,
    persistedExecutionWorkspace: { id: workspace.id, mode: "isolated_workspace" } })).lease
    : await service.acquireLease({ companyId, environmentId, heartbeatRunId: runId,
    issueId, provider: "test", providerLeaseId, replacesReusableLeaseId: old?.id, executionWorkspaceId: workspace.id, leasePolicy: "reuse_by_environment",
    metadata: { agentId, driver: "sandbox", provider: "test", sandboxProviderPlugin: true, pluginId: "stand-in", remoteCwd: allocation,
      ...(old ? { sandboxLeaseAcquisition: { outcome: "resumed" } } : {}),
      ...(warm ? { warmSandboxIdleTimeoutMs: 1000 } : {}) } });
  const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, acquired.id));
  const remote = await target(lease!);
  const prepared = await prepareRemoteWorkspace({ db, storage, workspace, runId, lease: toEnvironmentLease(lease!), target: remote });
  const workspaceRoot = prepared.remoteRoot;
  const programRunner: Pick<CommandManagedRuntimeRunner, "execute"> = { async execute(input) {
    if (launchReply === "refused") return { exitCode: 125, timedOut: false, stdout: "", stderr: "paperclip_program_refused",
      pid: null, signal: null, startedAt: new Date().toISOString() };
    if (launchReply === "notSent") throw new Error("stopped before launch RPC");
    const result = await remote.runner!.execute(input);
    if (launchReply === "lost") throw new Error("transport lost after launch");
    return result;
  } };
  const binding = { companyId, agentId, runId, issueId, executionTargetKind: "remote" as const, workspaceRoot,
    ...(warm ? { programRunner, programLeaseId: lease!.id } : {}) };
  const authority = new PaperclipRunnerToolAuthority(db, binding);
  const end = new Date(Date.now() + 4 * 3600000).toISOString();
  return { box, runId, workspaceRoot, leaseId: lease!.id, workspaceId: workspace.id, authority, runner: remote.runner!,
    declare: (name: string, nextCheckAt = end) => authority.execute({ tool: "set_task_monitor", callId: randomUUID(),
      arguments: { idempotencyKey: `start-${name}`, monitor: { serviceName: "still-running", notes: name, nextCheckAt } } }),
    async finish(failedAtOpening = false) {
      const saved = await saveRemoteWorkspace({ db, storage, workspace: prepared.workspace, runId, lease: prepared.lease,
        target: remote, assertOwned: async () => {} });
      await db.update(heartbeatRuns).set({ status: failedAtOpening ? "failed" : "succeeded", finishedAt: new Date(),
        ...(failedAtOpening ? { errorCode: "native_turn_start_refused" } : {}) }).where(eq(heartbeatRuns.id, runId));
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null, executionWorkspaceId: workspace.id }).where(eq(issues.id, issueId));
      if (failedAtOpening) {
        // The ordinary terminal-run policy requests a stop even on failed
        // openings. Exercise the actual resource disposition, not a row edit.
        const releases = await environmentRuntimeService(db).releaseRunLeases(runId, "failed", undefined, "stop_and_retain");
        if (releases[0]?.providerResourceDisposition !== "keep_running") throw new Error("failed opening stopped the program");
      } else if (!await service.releaseLease(lease!.id, "retained", { cleanupStatus: "success" })) throw new Error("lease handoff failed");
      return saved;
    } };
}

// Use a real registered provider identity for targeted stop-only RPCs.
export async function stopProvider(db: Db) {
  const pluginId = randomUUID();
  await db.insert(plugins).values({ id: pluginId, pluginKey: `test.${pluginId}`, packageName: `test-${pluginId}`,
    version: "1.0.0", apiVersion: 1, categories: ["automation"], status: "ready", manifestJson: {
      id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Fixture", description: "Test provider", author: "Fixture",
      categories: ["automation"], capabilities: ["environment.drivers.register"], entrypoints: { worker: "unused" },
      environmentDrivers: [{ driverKey: "test", kind: "sandbox_provider", displayName: "Boxes", supportsReusableLeases: true, configSchema: { type: "object" } }],
    } });
  return {
    pluginId,
    async bind(t: Awaited<ReturnType<typeof startTurn>>) {
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pluginId })}::jsonb` })
        .where(eq(environmentLeases.id, t.leaseId));
    },
    async recordClose(t: Awaited<ReturnType<typeof startTurn>>) {
      // An exact close receipt on a different controller; not a live writer.
      const boot = randomUUID();
      await db.insert(nativeRunFinalizations).values({ companyId: t.box.companyId, runId: t.runId, issueId: t.box.issueId, phase: "committed",
        controllerBootId: boot, failureDetail: { warmSessionClosed: { controllerBootId: boot } } });
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ leaseController: { bootId: boot } })}::jsonb` })
        .where(eq(environmentLeases.id, t.leaseId));
    },
  };
}

// Twice detached, twice a session leader. Without a subreaper, neither
// killing the shell's group nor ending its session contains this writer.
export function daemonScript(mode: "exit" | "write" | "wait", interval = .002) {
  return `python3 - <<'PY'
import os, time, signal
for _ in range(2):
    if os.fork(): os._exit(0)
    os.setsid()
signal.signal(signal.SIGTERM, signal.SIG_IGN)
with open('daemon','x') as f: print(os.getpid(),file=f)
until = time.time()+60
while os.path.exists('daemon') and time.time()<until:
    ${mode === "write" ? "with open(os.environ['TASK_FOLDER']+'/changes','a') as f: print('line changing',file=f)" : "pass"}
    time.sleep(${interval})
PY
while [ ! -s daemon ]; do sleep .01; done
${mode === "exit" ? "exit 7" : "sleep 60"}\n`;
}

// Model the durable attempt counter used by native-run-finalizer. Exercise
// actual refused captures, including a reopened save on each subsequent try.
export async function finishWriter(db: Db, turn: Awaited<ReturnType<typeof startTurn>>, waiting = false) {
  const { companyId, issueId } = turn.box;
  await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: turn.runId, phase: "observed" });
  if (!waiting) {
    await assert.rejects(turn.finish(), /remote_workspace_archive_changed/);
    await db.update(nativeRunFinalizations).set({ failureDetail: { workspaceFinalizeAttempt: 1 } })
      .where(eq(nativeRunFinalizations.runId, turn.runId));
  }
  await turn.finish();
  await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, turn.runId));
}

// Shared-work dispatch requires the real database-backed controller marker,
// including in a stand-in process. Never bypass the queue's admission gate.
export async function openProgramController(db: Db) {
  if (!crossProcessWorkEnabled()) return async () => {};
  const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
  const starts = createRunStartHandover({ db, coordinator, canDispatch: () => true, crossProcessWork: true });
  registerRunStartHandover(starts);
  await starts.ready;
  await starts.begin();
  assert.ok(starts.isReady());
  return async () => { await starts.stop(); registerRunStartHandover(null); await coordinator.stop(); };
}

// Receive the ordinary queue's claimed turn at the executor boundary. A process
// adapter itself cannot run on a remote folder; don't try to start a provider.
export function receiver(db: Db, root: string) {
  return heartbeatService(db, { async beforeRunAttempt(id) {
    const [run] = await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, id)).returning();
    const context = run!.contextSnapshot!;
    await fs.appendFile(path.join(root, `${run!.agentId}.calls`), `${context.monitorNotes}\n`);
    await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.executionRunId, id));
  } });
}

export async function restoreSaved(db: Db, root: string, workspaceId: string) {
  const [folder] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
  const saved = readRemoteWorkspaceAuthority(folder!.metadata)!;
  const archivePath = path.join(root, randomUUID()), targetDir = path.join(root, randomUUID());
  const reference = (await getWorkspaceSnapshot(db, { companyId: folder!.companyId, workspaceId, snapshotId: saved.snapshotId! }))!;
  await loadWorkspaceSnapshotArchive({ storage: fixtureAccess(db, root).storage, targetPath: archivePath, bypassCache: true, reference });
  await restoreRemoteWorkspaceArchive({ archivePath, targetDir, expectedManifestDigest: reference.manifestDigest! });
  return { saved, targetDir };
}
