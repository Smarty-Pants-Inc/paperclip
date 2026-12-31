// Fork: a late cleanup receipt must not make a replaced allocation the task's next sandbox.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect } from "vitest";
import { createDb, environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns,
  issues, plugins } from "@paperclipai/db";
import type { Environment, EnvironmentLease, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { environmentService } from "../services/environments.js";
import { heartbeatService } from "../services/heartbeat.js";
import { keepReplacedReusableSandboxLease } from "../services/reusable-sandbox-resume-replacement.js";
import { prepareSandboxStopAndRetain, prepareSupersededWarmSandboxStop } from "../services/sandbox-stop-and-retain.js";
import { releasableRetainedOrphanCondition } from "../services/environment-retained-orphan-settlement.js";
import { releaseAbandonedWorkspaceFiles } from "../services/remote-workspace-abandoned-files-hold.js";
import { REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA } from "../services/remote-workspace-epoch-abandonment.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { buildNativeHarnessBackupManifest } from "../services/native-runtime/native-session-executor.js";
import { createNativeHarnessBackupStamp, nativeHarnessStateBase } from "../services/native-runtime/native-harness-backup-stamp.js";
import { REPLACE_BEFORE_REUSE_KEY, REPLACE_BEFORE_REUSE_SCHEMA } from "../services/native-runtime/predecessor-retirement.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "./helpers/native-restart.js";

describeEmbeddedPostgres("messages after sandbox replacement", () => {
  const fixture = nativeRestartFixture();
  const manager = createPluginWorkerManager();
  const pluginId = randomUUID(), driverKey = "fake-plugin";
  const manifest: PaperclipPluginManifestV1 = {
    id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Local boxes",
    description: "Local allocation receipt provider", author: "Paperclip", categories: ["automation"],
    capabilities: ["environment.drivers.register"], entrypoints: { worker: "stopped-box-copyback-provider.fork.mjs" },
    environmentDrivers: [{ driverKey, kind: "sandbox_provider", displayName: "Local boxes", supportsReusableLeases: true,
      configSchema: { type: "object", properties: { reuseLease: { type: "boolean" } } } }],
  };
  beforeAll(async () => {
    const { temporary, runtimeRoot } = fixture.current;
    const db = createDb(temporary.connectionString);
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "local-boxes",
      version: manifest.version, apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest });
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "fixtures", manifest.entrypoints.worker!), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")], instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
      apiVersion: 1, hostHandlers: {}, env: { STOPPED_BOX_PROVIDER_STATE_DIR: runtimeRoot },
    });
  });
  afterAll(async () => { await manager.stopAll(); });

  realProcessIt.each(["late stop", "unmarked legacy", "single", "destroy", "rollback", "stale metadata", "active owner", "claimed stop", "prior keep", "failed", "expired", "other task",
    "held files", "owner ends", "keep during cleanup", "turn after save", "turn after the run's end", "no save", "lease taken, saved", "lease taken, unsaved", "run back, saved", "run back, unsaved",
    "two servers", "in use at the last moment, saved", "in use at the last moment, unsaved",
    "taken over, never started, unsaved", "taken over, never started, saved", "taken over, never started, not replaced",
    "taken over twice, never started, unsaved", "taken over twice, never started, not replaced",
    "taken over twice, never started, saved midway, unsaved",
    "taken over, row still legacy, never started, not replaced", "taken over, row still legacy, saved, not replaced",
    "legacy only, not replaced"] as const)("next message: %s", async mode => {
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const db = createDb(fixture.current.temporary.connectionString);
    const svc = environmentService(db);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const heartbeat = heartbeatService(db, { environmentRuntime: runtime, pluginWorkerManager: manager });
    const issueId = randomUUID(), workspaceId = randomUUID(), snapshotId = randomUUID(), normalizedSessionId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check April", status: "in_progress", assigneeAgentId: agentId });
    const [environment] = await db.insert(environments).values({ name: issueId, driver: "sandbox", status: "active",
      config: { provider: driverKey, reuseLease: true } }).returning();
    const environmentId = environment!.id;
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "isolated_workspace", name: "Task files", status: "active", providerType: "cloud_sandbox" });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const scope = (id: string) => and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, id));
    const row = async (id: string) => (await db.select().from(environmentLeases).where(scope(id)))[0]!;
    const next = async () => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
        invocationSource: "automation", runtimeMode: "native", status: "running", startedAt: new Date(),
        contextSnapshot: { issueId, wakeReason: "issue_commented" } });
      const { lease } = await runtime.acquireRunLease({ companyId, agentId, issueId, heartbeatRunId: runId,
        environment: environment as unknown as Environment, adapterType: "paperclip_runner",
        warmRunnerIdleTimeoutMs: ["destroy", "held files", "owner ends", "keep during cleanup", "no save"].includes(mode) ? undefined : 60_000,
        persistedExecutionWorkspace: { id: workspaceId, mode: "isolated_workspace" } });
      return lease;
    };
    const finish = async (lease: EnvironmentLease) => {
      const runId = lease.heartbeatRunId!;
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType: "turn.started", message: "Work started." });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), nativeSessionId: normalizedSessionId })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1",
        epoch: 1, source: { kind: "empty" }, snapshotId, dirty: false, writerRunId: null,
        location: { environmentId, providerLeaseId: lease.providerLeaseId, leaseId: lease.id, remoteCwd: "/workspace" } } } })
        .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, workspaceId)));
    };
    const root = (lease: EnvironmentLease) => join(runtimeRoot, lease.providerLeaseId!);
    const runnerId = randomUUID();
    const open = (lease: EnvironmentLease, resume?: { id: string; sessionId: string }) => createRunnerdCodexTransport({
      runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer,
      codexArgs: ["--state-file", join(root(lease), "thread.json"), "--call-log", join(root(lease), "calls")],
      stateDirectory: root(lease), lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      prpIdentity: { runId: lease.heartbeatRunId!, environmentLeaseId: workspaceId, runnerInstanceId: runnerId,
        normalizedSessionId, turnId: randomUUID(), itemId: randomUUID() },
      ...(resume ? { resumeProviderSession: { driverSessionId: resume.id, providerSessionId: resume.sessionId } } : {}),
    });
    async function start(lease: EnvironmentLease) {
      await mkdir(root(lease));
      const initial = open(lease);
      try {
        const { id, sessionId } = (await initial.transport.request("thread/start", { cwd: root(lease), dynamicTools: [] })).thread as
          { id: string; sessionId: string };
        return { id, sessionId };
      } finally { await initial.transport.close(); }
    }
    let thread: Awaited<ReturnType<typeof start>>;
    let old = await next();
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
      sourceOperationId: randomUUID(), sourceRunId: old.heartbeatRunId, generation: 1, epoch: 1, status: "committed" });
    let living = old;
    /** The provider's state of the old box after its own failure took it down, without any replacement. */
    const takenDown = async () => {
      await runtime.destroyRunLease({ environment: environment as unknown as Environment, lease: (await svc.getLeaseById(old.id))! });
      for (let sweep = 0; sweep < 3; sweep += 1) await heartbeat.sweepPendingCleanupLeases();
      const { state, destroyCalls } = JSON.parse(await readFile(join(runtimeRoot, `${old.providerLeaseId}.json`), "utf8")) as Record<string, unknown>;
      return { state, destroyCalls };
    };
    if (mode === "legacy only, not replaced") {
      // A run of the older kind keeps no session in the box, and no other run was there: nothing is owed.
      await finish(old);
      await db.update(heartbeatRuns).set({ runtimeMode: "legacy", nativeIssueId: null }).where(eq(heartbeatRuns.id, old.heartbeatRunId!));
      expect(await takenDown()).toEqual({ state: "destroyed", destroyCalls: 1 });
      return;
    }
    if (mode !== "single") {
      await finish(old);
      // A verified older backup permits replacement. Its date predates the last turn,
      // so the normal warm-session guard converts the destroy to stop-only cleanup.
      const sessionScopeId = randomUUID(), runnerInstanceId = randomUUID();
      const backupRoot = join(nativeHarnessStateBase(), createHash("sha256").update(sessionScopeId).digest("hex"), "failover-backups", "current");
      await mkdir(join(backupRoot, "runner"), { recursive: true });
      await mkdir(join(backupRoot, "codex-home"), { recursive: true });
      await writeFile(join(backupRoot, "runner", "runner-state.json"), JSON.stringify({ runId: old.heartbeatRunId }));
      // A replaced box is destroyed only when its session was saved after the last turn. Then nothing is lost with it.
      const saved = ["destroy", "held files", "owner ends", "keep during cleanup", "failed", "lease taken, saved", "run back, saved", "two servers", "in use at the last moment, saved", "taken over, never started, saved", "taken over, row still legacy, saved, not replaced"].includes(mode);
      if (mode === "turn after save" || mode.includes("saved midway")) {
        // The session was saved while its run went on. The run's next turn is only in the box.
        await db.update(heartbeatRuns).set({ startedAt: new Date(Date.now() - 120_000) }).where(eq(heartbeatRuns.id, old.heartbeatRunId!));
      }
      // Its last turn is in the run's events, but the run's end was saved earlier.
      if (mode === "turn after the run's end") await db.update(heartbeatRuns).set({ startedAt: new Date(Date.now() - 180_000), finishedAt: new Date(Date.now() - 120_000) })
        .where(eq(heartbeatRuns.id, old.heartbeatRunId!));
      const completedAt = new Date(Date.now() + (saved ? 1_000 : -60_000)).toISOString();
      const backup = buildNativeHarnessBackupManifest({ backupRoot, runnerInstanceId, completedAt,
        sourceProviderLeaseId: old.providerLeaseId!, providerSessionIdentity: { providerSessionId: "earlier", providerBackendSessionId: "prior" },
        execution: { binding: { companyId, agentId, runId: old.heartbeatRunId, issueId, executionWorkspaceId: workspaceId },
          provider: { kind: "codex", model: null, approvalPolicy: "never" }, workspace: { cwd: "/workspace" },
          session: { normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } } } as never });
      const manifestPath = join(backupRoot, "manifest.json");
      await writeFile(manifestPath, JSON.stringify(backup));
      const stamp = createNativeHarnessBackupStamp({ manifestPath, sessionScopeId, authorizedProviderLeaseId: old.providerLeaseId!,
        normalizedSessionId, runnerInstanceId, completedAt });
      if (mode.startsWith("taken over")) {
        // The first run's turn is in the box. Then one run, or two, take the box over and end before their Runner starts.
        await svc.updateLeaseMetadata(old.id, { ...old.metadata, nativeHarnessBackup: stamp });
        for (let taken = 0; taken < (mode.startsWith("taken over twice") ? 2 : 1); taken += 1) {
          await svc.releaseLease(old.id, "retained");
          const before = old;
          old = await next();
          expect(old).toMatchObject({ providerLeaseId: before.providerLeaseId, metadata: { nativeHarnessBackup: stamp } });
          expect(old.id).not.toBe(before.id);
          await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(Date.now() + 5_000),
            // The row says 'legacy' until the run's preparation has chosen its runtime.
            ...(mode.includes("row still legacy") ? { runtimeMode: "legacy" as const, nativeIssueId: null } : {}),
          }).where(eq(heartbeatRuns.id, old.heartbeatRunId!));
        }
        if (mode.endsWith("not replaced")) {
          // Without a save from after the first run's start, its turn is only in this box.
          expect(await takenDown()).toEqual(mode.includes(", saved,") ? { state: "destroyed", destroyCalls: 1 } : { state: "stopped", destroyCalls: 0 });
          return;
        }
      }
      await svc.updateLeaseMetadata(old.id, { ...old.metadata, nativeHarnessBackup: stamp,
        [REPLACE_BEFORE_REUSE_KEY]: { schema: REPLACE_BEFORE_REUSE_SCHEMA, runId: old.heartbeatRunId,
          predecessorRunId: old.heartbeatRunId, recordedAt: new Date().toISOString() } });
      await svc.releaseLease(old.id, "retained");
      if (mode === "rollback") {
        // Refuse the old row's marker. Its replacement cannot become visible alone.
        await db.execute(sql`create function refuse_marker() returns trigger language plpgsql as $$begin return null; end$$`);
        await db.execute(sql.raw(`create trigger refuse_marker before update on environment_leases for each row
          when (old.id = '${old.id}' and new.metadata ? 'reusableSandboxKeptAfterReplacement') execute function refuse_marker()`));
        try {
          await expect(next()).rejects.toThrow("ownership changed during replacement");
          const leases = await db.select({ id: environmentLeases.id, status: environmentLeases.status }).from(environmentLeases)
            .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.executionWorkspaceId, workspaceId)));
          expect(leases).toEqual([{ id: old.id, status: "retained" }]);
        } finally { await db.execute(sql`drop trigger refuse_marker on environment_leases; drop function refuse_marker()`); }
        return;
      }
      if (mode === "keep during cleanup") {
        // One server's sweep reads the box as doomed, then waits for another server's transaction. That one keeps the box.
        const replacementLeaseId = randomUUID();
        await svc.releaseLease(old.id, "pending_cleanup", { cleanupStatus: "failed", failureReason: "unfinished_teardown" });
        let cleaning!: Promise<unknown>;
        await db.transaction(async tx => {
          const [holder] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid from environment_leases where id = ${old.id} for update`);
          cleaning = heartbeat.sweepPendingCleanupLeases();
          await waitForCondition("the sweep waits to claim the box", async () => {
            await tx.execute(sql`select pg_stat_clear_snapshot()`);
            return Boolean((await tx.execute(sql`select 1 from pg_stat_activity where datname = current_database()
              and ${holder!.pid} = any(pg_blocking_pids(pid)) and query ilike 'update%environment_leases%jsonb_set%'`))[0]);
          });
          expect(await keepReplacedReusableSandboxLease({ db: tx as unknown as typeof db, lease: old, companyId,
            heartbeatRunId: old.heartbeatRunId!, replacementLeaseId })).toBe(true);
        });
        await cleaning;
        await heartbeat.sweepPendingCleanupLeases();
        const kept = await row(old.id);
        expect(JSON.parse(await readFile(join(runtimeRoot, "state.json"), "utf8")).state).toBe("active");
        // Nothing is left to clean: a pending row would be tried for ever and would hold up a stop of the agent.
        expect(kept).toMatchObject({ status: "retained", metadata: { reusableSandboxKeptAfterReplacement: { replacementLeaseId } } });
        expect(kept.metadata).not.toHaveProperty("remoteExecutionTermination");
        // A caller that still holds the row as it was before the keep cannot destroy the box either.
        expect(await runtime.destroyRunLease({ environment: environment as unknown as Environment, lease: old })).toBeNull();
        expect(JSON.parse(await readFile(join(runtimeRoot, "state.json"), "utf8")).state).toBe("active");
        return;
      }
      if (mode === "held files") await db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata}
        || ${JSON.stringify({ remoteWorkspaceAbandonedEpochs: [{ schema: REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA, epoch: 0,
          runId: old.heartbeatRunId, abandonedAt: new Date().toISOString(), location: { environmentId, leaseId: old.id,
            providerLeaseId: old.providerLeaseId, remoteCwd: "/workspace" } }] })}::jsonb` })
        .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, workspaceId)));
      const cleaner: { claim?: Awaited<ReturnType<typeof runtime.claimPredecessorStopOnly>> } = {};
      const snapshot = await row(old.id);
      const previousKeepId = randomUUID();
      if (mode === "claimed stop" || mode === "prior keep" || mode === "failed" || mode === "expired" || mode === "other task" || mode === "owner ends") {
        // Pause after the provider returned its id but before lease attachment.
        const lock = Math.floor(Math.random() * 2 ** 30);
        await db.execute(sql.raw(`create function hold_creation() returns trigger language plpgsql as $$begin
          perform pg_advisory_xact_lock(${lock}); return new; end$$;
          create trigger hold_creation before update on sandbox_creation_operations for each row
          when (new.company_id = '${companyId}' and new.execution_workspace_id = '${workspaceId}'
            and new.metadata ? 'creationProviderLeaseId') execute function hold_creation()`));
        let pending!: Promise<EnvironmentLease>;
        try {
          await db.transaction(async tx => {
            const [holder] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid, pg_advisory_xact_lock(${lock})`);
            pending = next();
            await waitForCondition("provider has made the replacement", async () => Boolean((await tx.execute(sql`
              select 1 from pg_stat_activity where datname = current_database() and ${holder!.pid} = any(pg_blocking_pids(pid))`))[0]));
            if (mode === "claimed stop") {
              expect(await prepareSupersededWarmSandboxStop(db, await row(old.id), {})).toBeTruthy();
              cleaner.claim = await runtime.claimPredecessorStopOnly({ companyId, leaseId: old.id, heartbeatRunId: old.heartbeatRunId! });
              expect(cleaner.claim).toBeTruthy();
            } else if (mode === "prior keep") {
              expect(await keepReplacedReusableSandboxLease({ db, lease: old, companyId, heartbeatRunId: old.heartbeatRunId!,
                replacementLeaseId: previousKeepId })).toBe(true);
            } else if (mode === "other task") {
              const [other] = await db.insert(issues).values({ companyId, title: "Other task" }).returning();
              await db.update(environmentLeases).set({ issueId: other!.id }).where(scope(old.id));
            } else if (mode === "owner ends") {
              // The box's own run is live again on it, as after a restart that recovered the run.
              await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, old.heartbeatRunId!));
              await db.update(environmentLeases).set({ status: "active" }).where(scope(old.id));
            } else await svc.releaseLease(old.id, mode, { cleanupStatus: "success" });
          });
          if (mode === "other task") {
            await expect(pending).rejects.toThrow("ownership changed during replacement");
            expect((await row(old.id)).metadata?.reusableSandboxKeptAfterReplacement).toBeUndefined();
            return;
          }
          living = await pending;
        } finally { await db.execute(sql`drop trigger hold_creation on sandbox_creation_operations; drop function hold_creation()`); }
      } else living = await next();
      expect(living.providerLeaseId).not.toBe(old.providerLeaseId);
      expect(living.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "replacement", reason: "resume_failed" });
      const retired = await row(old.id);
      if (mode === "prior keep") {
        expect(retired.status).toBe("retained");
        expect(retired.metadata?.reusableSandboxKeptAfterReplacement).toMatchObject({ replacementLeaseId: previousKeepId });
        expect(retired.metadata?.reusableSandboxKeptAfterReplacement).not.toHaveProperty("disposition");
        // A stale stop-intent write cannot wipe out a keep. A current read can still stop the box.
        expect(await prepareSupersededWarmSandboxStop(db, snapshot, {})).toBeNull();
        expect(await prepareSupersededWarmSandboxStop(db, retired, {})).toBeTruthy();
        await heartbeat.sweepPendingCleanupLeases();
        expect(await row(old.id)).toMatchObject({ status: "released", cleanupStatus: "success", lastUsedAt: snapshot.lastUsedAt,
          metadata: { reusableSandboxKeptAfterReplacement: { replacementLeaseId: previousKeepId } } });
        return;
      }
      if (mode === "held files" || mode === "owner ends") {
        const retire = { reusableSandboxKeptAfterReplacement: { replacementLeaseId: living.id, disposition: "retire" } };
        expect(retired).toMatchObject({ status: mode === "held files" ? "retained" : "active", metadata: retire });
        // The box is in use or its files are held: no cleanup may touch it yet.
        if (mode === "owner ends") await svc.releaseLease(old.id, "retained");
        await heartbeat.sweepPendingCleanupLeases();
        expect(await row(old.id)).toMatchObject({ status: "retained", metadata: retire });
        // Then the last hold or owner ends. Nothing else will ever take the replaced box down.
        if (mode === "held files") expect(await releaseAbandonedWorkspaceFiles(db, { companyId, workspaceId, epoch: 0,
          reason: "recovered", actorType: "system", actorId: "test" })).toBe(true);
        else await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, old.heartbeatRunId!));
        await heartbeat.sweepPendingCleanupLeases();
        expect(await row(old.id)).toMatchObject({ status: "expired", cleanupStatus: "success",
          metadata: { remoteExecutionTermination: { state: "destroyed" } } });
        expect((await row(living.id)).status).toBe("active");
        return;
      }
      expect(retired.status).toBe(mode === "failed" || mode === "expired" ? mode : "pending_cleanup");
      if (mode !== "unmarked legacy") expect.soft(retired.metadata?.reusableSandboxKeptAfterReplacement).toMatchObject({
        runId: living.heartbeatRunId, replacementLeaseId: living.id, disposition: "retire" });
      if (mode === "failed" || mode === "expired") {
        expect(retired.cleanupStatus).toBe("success");
        if (mode === "failed") {
          // Once its task has no live run, the stopped box is listed for removal as any failed one is. A kept box is not.
          await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, living.heartbeatRunId!));
          await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
            remoteExecutionTermination: { state: "stopped", leaseId: old.id, runId: old.heartbeatRunId } })}::jsonb` }).where(scope(old.id));
          const listed = async () => (await db.select({ id: environmentLeases.id }).from(environmentLeases)
            .where(and(scope(old.id), releasableRetainedOrphanCondition()))).length;
          expect(await listed()).toBe(1);
          // Without a save from after its run's end it stays, stopped.
          const unsaved = await row(old.id);
          await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{nativeHarnessBackup,completedAt}',
            ${JSON.stringify(new Date(Date.now() - 60_000).toISOString())}::jsonb)` }).where(scope(old.id));
          expect(await listed()).toBe(0);
          await db.update(environmentLeases).set({ metadata: unsaved.metadata }).where(scope(old.id));
          await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata}
            #- '{reusableSandboxKeptAfterReplacement,disposition}'` }).where(scope(old.id));
          expect(await listed()).toBe(0);
        }
        return;
      }
      const box = async () => {
        const { state, destroyCalls } = JSON.parse(await readFile(join(runtimeRoot, `${old.providerLeaseId}.json`), "utf8")) as Record<string, unknown>;
        return { state, destroyCalls };
      };
      if (mode === "taken over, never started, saved") {
        // The save is newer than all the work in the box: nothing is lost with it.
        await heartbeat.sweepPendingCleanupLeases();
        expect(await box()).toEqual({ state: "destroyed", destroyCalls: 1 });
        return;
      }
      if (mode.startsWith("turn after") || mode === "no save" || (mode.startsWith("taken over") && mode.endsWith(", unsaved"))) {
        for (let sweep = 0; sweep < 3; sweep += 1) await heartbeat.sweepPendingCleanupLeases();
        // Stopped, with its disk: a stop can be taken back. It does not run on, and it is not tried for ever.
        expect(await box()).toEqual({ state: "stopped", destroyCalls: 0 });
        expect(await row(old.id)).toMatchObject({ status: "released", cleanupStatus: "success",
          metadata: { remoteExecutionTermination: { state: "stopped" }, reusableSandboxKeptAfterReplacement: { disposition: "retire" } } });
        expect((await row(living.id)).status).toBe("active");
        return;
      }
      if (mode === "two servers") {
        const second = heartbeatService(createDb(fixture.current.temporary.connectionString), { environmentRuntime: runtime, pluginWorkerManager: manager });
        await Promise.all([heartbeat.sweepPendingCleanupLeases(), second.sweepPendingCleanupLeases()]);
        expect(await box()).toEqual({ state: "destroyed", destroyCalls: 1 });
        expect(await row(old.id)).toMatchObject({ status: "expired", cleanupStatus: "success" });
        return;
      }
      if (mode.startsWith("in use at the last moment")) {
        // The use begins after the cleanup claimed the box and looked: only the question right before the provider call is left.
        const unsaved = mode.endsWith("unsaved"), attemptId = randomUUID(), runScope = eq(heartbeatRuns.id, old.heartbeatRunId!);
        if (unsaved) await heartbeat.sweepPendingCleanupLeases();
        await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupAttemptId: attemptId,
          pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() + 15 * 60_000 })}::jsonb` }).where(scope(old.id));
        // The database ends a transaction that is idle for a second. The provider call below takes longer.
        const database = sql.identifier(new URL(fixture.current.temporary.connectionString).pathname.slice(1));
        await db.execute(sql`alter database ${database} set idle_in_transaction_session_timeout = '1s'`);
        const limited = environmentRuntimeService(createDb(fixture.current.temporary.connectionString), { pluginWorkerManager: manager });
        const takeDown = async () => {
          const lease = (await svc.getLeaseById(old.id))!, place = environment as unknown as Environment;
          return unsaved ? limited.retryPendingSandboxTeardown({ environment: place, lease })
            : limited.destroyRunLease({ environment: place, lease, ownedCleanupAttemptId: attemptId });
        };
        await db.update(heartbeatRuns).set({ status: "running" }).where(runScope);
        if (unsaved) await expect(takeDown()).rejects.toThrow("in use again");
        else expect(await takeDown()).toBeNull();
        await db.update(heartbeatRuns).set({ status: "succeeded" }).where(runScope);
        const other = await svc.acquireLease({ companyId, environmentId, executionWorkspaceId: workspaceId, issueId, heartbeatRunId: living.heartbeatRunId,
          leasePolicy: "reuse_by_environment", provider: driverKey, providerLeaseId: old.providerLeaseId, metadata: { agentId } });
        if (unsaved) await expect(takeDown()).rejects.toThrow("in use again");
        else expect(await takeDown()).toBeNull();
        expect(await box()).toEqual({ state: "active", destroyCalls: 0 });
        await svc.releaseLease(other.id, "released", { cleanupStatus: "success" });
        // The provider call takes its time. A new lease of the box that comes in the middle waits until it is over.
        const hold = join(runtimeRoot, `${old.providerLeaseId}.hold`);
        await writeFile(hold, "");
        const down = takeDown();
        await waitForCondition("the provider is taking the box down", async () => (await box()).state === "going down");
        const late = svc.acquireLease({ companyId, environmentId, executionWorkspaceId: workspaceId, issueId, heartbeatRunId: living.heartbeatRunId,
          leasePolicy: "reuse_by_environment", provider: driverKey, providerLeaseId: old.providerLeaseId, metadata: { agentId } });
        await waitForCondition("the new lease still waits after the database's limit", async () => Boolean((await db.execute(sql`select 1 from pg_stat_activity
          where datname = current_database() and wait_event_type = 'Lock' and query like '%pg_advisory_xact_lock%'
            and query_start < clock_timestamp() - interval '1500 milliseconds'`))[0]));
        await db.execute(sql`alter database ${database} reset idle_in_transaction_session_timeout`);
        expect(await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.providerLeaseId, old.providerLeaseId!),
          eq(environmentLeases.status, "active")))).toEqual([]);
        await rm(hold);
        expect(await down).toMatchObject(unsaved ? { state: "stopped" } : { status: "expired" });
        await late;
        expect(await box()).toEqual(unsaved ? { state: "stopped", destroyCalls: 0 } : { state: "destroyed", destroyCalls: 1 });
        return;
      }
      if (mode.startsWith("lease taken") || mode.startsWith("run back")) {
        // The box waits for its cleanup. Before that runs, another lease takes the same box, or the box's own run goes on.
        const down = mode.endsWith(" saved") ? { state: "destroyed", destroyCalls: 1 } : { state: "stopped", destroyCalls: 0 };
        if (mode.endsWith("unsaved")) {
          // The stop is already decided and only has to be sent.
          await heartbeat.sweepPendingCleanupLeases();
          expect((await row(old.id)).metadata).toHaveProperty("sandboxStopAndRetain");
        }
        let release: () => Promise<unknown>;
        if (mode.startsWith("lease taken")) {
          const runId = randomUUID();
          await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
            invocationSource: "automation", status: "running", startedAt: new Date() });
          const other = await svc.acquireLease({ companyId, environmentId, executionWorkspaceId: workspaceId, issueId, heartbeatRunId: runId,
            leasePolicy: "reuse_by_environment", provider: driverKey, providerLeaseId: old.providerLeaseId, metadata: { agentId } });
          // It ends before its Runner starts, so the save still covers all the work in the box.
          release = async () => {
            await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
            await svc.releaseLease(other.id, "released", { cleanupStatus: "success" });
          };
        } else {
          await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, old.heartbeatRunId!));
          release = () => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(Date.now() - 1_000) }).where(eq(heartbeatRuns.id, old.heartbeatRunId!));
        }
        for (let sweep = 0; sweep < 3; sweep += 1) await heartbeat.sweepPendingCleanupLeases();
        expect(await box(), "the box that is in use").toEqual({ state: "active", destroyCalls: 0 });
        // Its use ends, and nothing else will take it down.
        await release();
        for (let sweep = 0; sweep < 3; sweep += 1) await heartbeat.sweepPendingCleanupLeases();
        expect(await box(), "the box that nobody uses any more").toEqual(down);
        expect((await row(living.id)).status).toBe("active");
        return;
      }
      thread = await start(living);
      await finish(living);
      await svc.releaseLease(living.id, "retained");
      const { claim } = cleaner;
      if (claim) {
        expect(retired.metadata).toMatchObject({ pendingCleanupInFlight: true, pendingCleanupAttemptId: claim.attemptId });
        expect(retired.lastUsedAt).toEqual(claim.snapshot.lastUsedAt);
        expect(await runtime.confirmClaimedStopOnly(claim, { deadlineAt: performance.now() + 10_000,
          signal: AbortSignal.timeout(10_000) })).toBe(true);
      } else await heartbeat.sweepPendingCleanupLeases();
      if (mode === "destroy") {
        expect(await row(old.id)).toMatchObject({ status: "expired", cleanupStatus: "success" });
        return;
      }
      await heartbeat.sweepPendingCleanupLeases();
      const stopped = await row(old.id);
      expect(stopped).toMatchObject({ status: "released", cleanupStatus: "success" });
      if (mode !== "unmarked legacy") expect.soft(stopped.lastUsedAt).toEqual(retired.lastUsedAt);
      if (mode === "late stop") {
        await expect(svc.acquireLease({ companyId, environmentId, executionWorkspaceId: workspaceId, issueId,
          heartbeatRunId: old.heartbeatRunId, leasePolicy: "reuse_by_environment", provider: driverKey,
          providerLeaseId: old.providerLeaseId, reusesReusableLeaseId: old.id, metadata: old.metadata }))
          .rejects.toThrow("ownership changed during reacquisition");
      }
      if (mode === "stale metadata") {
        await svc.updateLeaseMetadata(old.id, { ...old.metadata, diagnostics: "late" });
        expect((await row(old.id)).metadata?.reusableSandboxKeptAfterReplacement).toEqual(retired.metadata?.reusableSandboxKeptAfterReplacement);
        expect((await row(old.id)).lastUsedAt).toEqual(retired.lastUsedAt);
      }
      if (mode === "unmarked legacy" || mode === "active owner") await db.update(environmentLeases).set({
        metadata: sql`${environmentLeases.metadata} - 'reusableSandboxKeptAfterReplacement' - 'replaceBeforeReuse'`,
        lastUsedAt: new Date(living.lastUsedAt.getTime() + 60_000),
      }).where(scope(old.id));
    } else {
      thread = await start(old);
      await finish(old);
      expect(await prepareSandboxStopAndRetain(db, old)).toBeTruthy();
      await heartbeat.sweepPendingCleanupLeases();
      expect((await row(old.id)).status).toBe("released");
    }
    const resumed = await next();
    expect(resumed.providerLeaseId).toBe(living.providerLeaseId);
    if (mode === "active owner") {
      // A stale workspace observation cannot outrank the run's own active allocation.
      await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata},
        '{remoteWorkspace,location}', ${JSON.stringify({ environmentId, leaseId: old.id, providerLeaseId: old.providerLeaseId,
          remoteCwd: "/workspace" })}::jsonb)` }).where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, workspaceId)));
      const again = await runtime.acquireRunLease({ companyId, agentId, issueId, heartbeatRunId: resumed.heartbeatRunId,
        environment: environment as unknown as Environment, adapterType: "paperclip_runner", warmRunnerIdleTimeoutMs: 60_000,
        persistedExecutionWorkspace: { id: workspaceId, mode: "isolated_workspace" } });
      expect(again.lease.id).toBe(resumed.id);
    }
    const follow = open(resumed, thread);
    try {
      expect((await follow.transport.request("thread/read", {})).thread).toMatchObject(thread);
      await follow.transport.request("turn/start", { input: [{ type: "text", text: "Check April." }] });
      for await (const event of follow.transport.notifications()) if (event.method === "turn/completed") break;
    } finally { await follow.transport.close(); }
    expect((await readFile(join(root(living), "calls"), "utf8")).trim().split("\n").filter(method =>
      ["thread/start", "thread/resume", "turn/start"].includes(method))).toEqual(["thread/start", "thread/resume", "turn/start"]);
  }, 90_000);
});
