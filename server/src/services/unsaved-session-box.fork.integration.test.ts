import { createHash, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, controllerInstances, createDb, environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots,
  heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults, plugins } from "@paperclipai/db";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { LEASE_RELEASE_DEFERRAL_KEY, readLeaseReleaseDeferral, type LeaseReleaseDeferral } from "./environment-lease-release-deferral.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { environmentService } from "./environments.js";
import { heartbeatService } from "./heartbeat.js";
import { createNativeHarnessBackupStamp, verifyNativeHarnessBackupStamp } from "./native-runtime/native-harness-backup-stamp.js";
import { recordWarmSessionOwnerClosed } from "./native-runtime/native-restart-recovery.js";
import { REPLACE_BEFORE_REUSE_KEY, REPLACE_BEFORE_REUSE_SCHEMA } from "./native-runtime/predecessor-retirement.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "./recovery/ownership-invariant-report.js";
import type { PluginWorkerManager } from "./plugin-worker-manager.js";
import { releaseBoxHeldForOwner, sessionRunMissingFromLeaseSave, unsavedSessionRunOnBox } from "./unsaved-session-box.fork.js";
import { WARM_CLOSE_HOLD_MS } from "./warm-close-owed.js";
import { stopWarmSandboxesPastWindow } from "./warm-sandbox-expiry.js";

const suite = (await getEmbeddedPostgresTestSupport()).supported ? describe : describe.skip;
const MINUTE = 60_000;

// A run finished and left its session warm on a sandbox. The next run borrowed the sandbox, waited for that session
// and was stopped before it started a Runner. The sandbox's newest row is the stopped run's; the only copy of the
// session is on its disk. Real database, services and built-in sandbox provider; no part of the server is replaced.
suite("a sandbox that holds an earlier run's unsaved session", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary!: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  const companyId = randomUUID(), agentId = randomUUID(), environmentId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("unsaved-session-box-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Kept", issuePrefix: "KEP", requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(environments).values({ id: environmentId, name: "Sandbox", driver: "sandbox", status: "active",
      config: { provider: "fake", image: "ubuntu:24.04", reuseLease: true } });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });

  const workspace = async () => (await db.insert(executionWorkspaces).values({ companyId, mode: "isolated_workspace",
    strategyType: "remote_sandbox", name: "Task folder" }).returning({ id: executionWorkspaces.id }))[0]!.id;
  const row = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;
  const boxState = async (id: string) => ((await row(id)).metadata?.remoteExecutionTermination as { state?: string } | undefined)?.state;

  async function run(issueId: string, at: number, input: { status: string; started: boolean; controllerBootId?: string }) {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, nativeIssueId: issueId, invocationSource: "on_demand",
      status: input.status, runtimeMode: "native", nativeSessionId: issueId, startedAt: new Date(at), createdAt: new Date(at),
      finishedAt: input.status === "running" ? null : new Date(at + 20_000) });
    if (input.started) await db.insert(heartbeatRunEvents).values({ companyId, runId: id, agentId, seq: 1, eventType: "turn.started",
      sourceEventId: randomUUID() });
    if (input.controllerBootId) await db.insert(nativeRunFinalizations).values({ runId: id, companyId, issueId, phase: "observed",
      controllerBootId: input.controllerBootId });
    return id;
  }
  async function lease(issueId: string, runId: string, workspaceId: string, box: string, at: number, status: string) {
    const id = randomUUID(), time = new Date(at), stopped = status === "released";
    await db.insert(environmentLeases).values({ id, companyId, environmentId, issueId, heartbeatRunId: runId, executionWorkspaceId: workspaceId,
      status, cleanupStatus: status === "active" ? null : "success", leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId: box,
      acquiredAt: time, releasedAt: status === "active" ? null : time, createdAt: time, updatedAt: time, lastUsedAt: time,
      metadata: { agentId, driver: "sandbox", provider: "fake", image: "ubuntu:24.04", reuseLease: true, warmSandboxIdleTimeoutMs: 5 * MINUTE,
        ...(stopped ? { remoteExecutionTermination: { schema: "paperclip.remote-termination.v1", companyId, runId, leaseId: id,
          provider: "fake", providerLeaseId: box, state: "stopped", confirmedAt: time.toISOString() } } : {}) } });
    return id;
  }
  async function stoppedWaiter(input: { waiterLease: "active" | "released"; ownerBootId?: string }) {
    const issueId = randomUUID(), folder = await workspace(), box = `sandbox://fake/${randomUUID()}`, now = Date.now();
    await db.insert(issues).values({ id: issueId, companyId, title: "Kept session", status: "blocked", assigneeAgentId: agentId, executionWorkspaceId: folder });
    const owner = await run(issueId, now - 10 * MINUTE, { status: "succeeded", started: true, controllerBootId: input.ownerBootId });
    const ownerLease = await lease(issueId, owner, folder, box, now - 10 * MINUTE, "expired");
    const waiter = await run(issueId, now - MINUTE, { status: "cancelled", started: false });
    return { issueId, owner, ownerLease, waiter, held: await lease(issueId, waiter, folder, box, now - MINUTE, input.waiterLease) };
  }
  /** What the owner's close writes when it saved the session. */
  const save = (leaseId: string, stamp: { completedAt: string; manifestSha256: string } = { completedAt: new Date().toISOString(),
    manifestSha256: `sha256:${randomUUID().replaceAll("-", "").repeat(2)}` }) => db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata}
    || ${JSON.stringify({ nativeHarnessBackup: stamp })}::jsonb` }).where(eq(environmentLeases.id, leaseId));
  async function sweep() {
    for (let pass = 0; pass < 2; pass++) {
      await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), record: true });
      await heartbeatService(db).sweepPendingCleanupLeases({ backoffMs: 0 });
    }
  }
  const roads: Record<string, (issueId: string) => Promise<unknown>> = {
    "a Retry moves the task to a new folder": async issueId => {
      await db.update(issues).set({ executionWorkspaceId: await workspace() }).where(eq(issues.id, issueId));
    },
    "the task is finished": async issueId => {
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
      await environmentRuntimeService(db).destroyReusableSandboxLeases({ companyId, issueId, failureReason: "issue_terminal" });
    },
  };

  it.each(Object.keys(roads))("keeps it when %s, until the session is saved and the task is finished", async road => {
    const task = await stoppedWaiter({ waiterLease: "released" });
    await roads[road]!(task.issueId);
    await sweep();
    expect(await row(task.held)).toMatchObject({ status: "released", cleanupStatus: "success" });
    expect(await boxState(task.held)).toBe("stopped");

    await save(task.ownerLease);
    await roads["the task is finished"]!(task.issueId);
    await sweep();
    expect((await row(task.held)).status).toBe("expired");
  }, 60_000);

  it("does not take the previous run's save, made while this run waited, for this run's own", async () => {
    const issueId = randomUUID(), folder = await workspace(), box = `sandbox://fake/${randomUUID()}`, now = Date.now();
    await db.insert(issues).values({ id: issueId, companyId, title: "Two turns", status: "blocked", assigneeAgentId: agentId, executionWorkspaceId: folder });
    const earlier = await lease(issueId, await run(issueId, now - 10 * MINUTE, { status: "succeeded", started: true }), folder, box, now - 10 * MINUTE, "expired");
    const held = await lease(issueId, await run(issueId, now - 5 * MINUTE, { status: "succeeded", started: true }), folder, box, now - 5 * MINUTE, "released");
    await save(earlier);
    await roads["the task is finished"]!(issueId);
    await sweep();
    expect((await row(held)).status).toBe("released");
  }, 60_000);

  // The next run's row starts as a copy of the previous row, with its save. That save can finish after the next run
  // was claimed and before it took the sandbox; the previous row can also hold a newer save by the time it is read.
  it.each(["still on the previous row and stamped by a clock that runs ahead", "replaced there by a newer save"])(
    "does not take a save copied from the previous row, %s, for this run's own", async previousRow => {
      const issueId = randomUUID(), folder = await workspace(), box = `sandbox://fake/${randomUUID()}`, now = Date.now();
      await db.insert(issues).values({ id: issueId, companyId, title: "Copied save", status: "blocked", assigneeAgentId: agentId, executionWorkspaceId: folder });
      const first = await run(issueId, now - 10 * MINUTE, { status: "succeeded", started: true });
      const earlier = await lease(issueId, first, folder, box, now - 10 * MINUTE, "expired");
      const second = await run(issueId, now - 5 * MINUTE, { status: "succeeded", started: true });
      const held = await lease(issueId, second, folder, box, now - 5 * MINUTE + 2_000, "released");
      const copied = { completedAt: new Date(now - 5 * MINUTE + (previousRow.startsWith("still") ? 3_000 : 1_000)).toISOString(), manifestSha256: `sha256:${"a".repeat(64)}` };
      await save(held, copied);
      await save(earlier, previousRow.startsWith("still") ? copied : undefined);
      await roads["the task is finished"]!(issueId);
      await sweep();
      expect((await row(held)).status).toBe("released");

      await save(held);
      await roads["the task is finished"]!(issueId);
      await sweep();
      expect((await row(held)).status).toBe("expired");
    }, 60_000);

  // The last run left a result, but no launch event of it was kept. The save on the box is from the run before.
  it("counts a run that left a result as the last one there, also without a launch event", async () => {
    const issueId = randomUUID(), folder = await workspace(), box = `sandbox://fake/${randomUUID()}`, now = Date.now(), contractId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Result only", status: "blocked", assigneeAgentId: agentId, executionWorkspaceId: folder });
    const earlier = await lease(issueId, await run(issueId, now - 10 * MINUTE, { status: "succeeded", started: true }), folder, box, now - 10 * MINUTE, "expired");
    await save(earlier, { completedAt: new Date(now - 4 * MINUTE).toISOString(), manifestSha256: `sha256:${"c".repeat(64)}` });
    const last = await run(issueId, now - 5 * MINUTE, { status: "succeeded", started: false });
    const held = await lease(issueId, last, folder, box, now - 5 * MINUTE, "released");
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test",
      risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {}, canonicalSha256: contractId,
      createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, last));
    await db.insert(nativeRunResults).values({ companyId, issueId, runId: last, completionContractId: contractId, schemaStatus: "accepted",
      serverFingerprint: contractId, canonicalSha256: contractId, resultJson: {} });
    expect(await unsavedSessionRunOnBox(db, await row(held))).toBe(last);
    await roads["the task is finished"]!(issueId);
    await sweep();
    expect((await row(held)).status).toBe("released");
  }, 60_000);

  // The owner's save is stamped on its own row, and on the box's newest row only once that row's run has ended.
  it("tells a save on another row of the box from the one the newest row names", async () => {
    const task = await stoppedWaiter({ waiterLease: "released" });
    await save(task.held, { completedAt: new Date(Date.now() - 30 * MINUTE).toISOString(), manifestSha256: `sha256:${"d".repeat(64)}` });
    await save(task.ownerLease);
    const newest = await row(task.held);
    expect(await unsavedSessionRunOnBox(db, newest), "the turn is saved, so the box may go").toBeNull();
    expect(await sessionRunMissingFromLeaseSave(db, newest), "but not in the save this row names").toBe(task.owner);
    await save(task.held);
    expect(await sessionRunMissingFromLeaseSave(db, await row(task.held))).toBeNull();
  }, 60_000);

  /** The provider is an outside service: a small stand-in that hands out, resumes, stops and destroys sandboxes. */
  async function outsideProvider(name: string) {
    const pluginId = randomUUID(), destroyed: string[] = [], stopped: string[] = [], made: string[] = [], unmarked = new Set<string>();
    await db.insert(plugins).values({ id: pluginId, pluginKey: `test.${name}`, packageName: `@test/${name}`, version: "1.0.0", apiVersion: 1,
      categories: ["automation"], status: "ready", installOrder: 1, manifestJson: { id: `test.${name}`, apiVersion: 1, version: "1.0.0",
        displayName: name, description: name, author: "Test", categories: ["automation"],
        capabilities: ["environment.drivers.register"], entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [{ driverKey: name, kind: "sandbox_provider", displayName: name, supportsReusableLeases: true,
          configSchema: { type: "object", properties: { image: { type: "string" }, reuseLease: { type: "boolean" } } } }] } } as typeof plugins.$inferInsert);
    const workers = {
      isRunning: (id: string) => id === pluginId,
      getWorker: () => ({ supportedMethods: ["environmentResumeLease", "environmentReleaseLease", "environmentStopLease", "environmentDestroyLease"] }),
      call: async (_id: string, method: string, params: { providerLeaseId: string; config: { image: string } }) => {
        const metadata = { provider: name, image: params.config.image, reuseLease: true, remoteCwd: "/workspace" };
        if (method === "environmentAcquireLease") { made.push(`${name}-${made.length + 1}`); return { providerLeaseId: made.at(-1), metadata }; }
        if (method === "environmentResumeLease") return unmarked.has(params.providerLeaseId)
          ? { providerLeaseId: null, metadata: { expired: true, workspaceSentinel: { result: "missing" } } }
          : { providerLeaseId: params.providerLeaseId, metadata };
        if (method === "environmentStopLease") { stopped.push(params.providerLeaseId); return { providerLeaseId: params.providerLeaseId, state: "stopped" }; }
        if (method === "environmentDestroyLease") { destroyed.push(params.providerLeaseId); return { providerLeaseId: params.providerLeaseId, state: "destroyed" }; }
        return undefined;
      },
    } as unknown as PluginWorkerManager;
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: workers }), environmentsOf = environmentService(db);
    const [own] = await db.insert(environments).values({ name, driver: "sandbox", status: "active",
      config: { provider: name, image: "one", reuseLease: true } }).returning({ id: environments.id });
    const issueId = randomUUID(), folder = await workspace();
    await db.insert(issues).values({ id: issueId, companyId, title: name, status: "in_progress", assigneeAgentId: agentId, executionWorkspaceId: folder });
    /** One run of the task: it takes a sandbox and gives it back. */
    const turn = async (input: { image?: string; started?: boolean; keepRunning?: boolean } = {}) => {
      if (input.image) await environmentsOf.update(own!.id, { config: { provider: name, image: input.image, reuseLease: true } });
      const runId = await run(issueId, Date.now(), { status: "running", started: input.started ?? true });
      const { lease: acquired } = await runtime.acquireRunLease({ companyId, environment: (await environmentsOf.getById(own!.id))!, issueId, agentId,
        heartbeatRunId: runId, persistedExecutionWorkspace: { id: folder, mode: "isolated_workspace" }, adapterType: "paperclip_runner",
        warmRunnerIdleTimeoutMs: 5 * MINUTE });
      await db.update(heartbeatRuns).set({ status: input.started === false ? "cancelled" : "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await runtime.releaseRunLeases(runId, "released", undefined, input.keepRunning ? "keep_running" : undefined);
      return { runId, id: acquired.id, box: acquired.providerLeaseId! };
    };
    return { runtime, environmentId: own!.id, issueId, folder, destroyed, stopped, unmarked, turn };
  }

  // No waiting run is needed here.
  it("keeps it when the environment changed before the task's next start, until the session is saved", async () => {
    const task = await outsideProvider("changing");
    const first = await task.turn();
    expect((await task.turn({ image: "two" })).box).not.toBe(first.box);
    expect(task.destroyed).toEqual([]);
    expect((await row(first.id)).status).toBe("released");

    await save(first.id);
    await task.turn({ image: "three" });
    expect(task.destroyed).toEqual([first.box]);
  }, 60_000);

  it.each(["stopped", "still running", "without its workspace mark"])("keeps it, stopped and out of reuse, when a new sandbox replaces it on an older save (%s)", async state => {
    const stateDirectory = await mkdtemp(join(tmpdir(), "unsaved-session-box-")), before = process.env.PAPERCLIP_RUNNER_STATE_DIR;
    process.env.PAPERCLIP_RUNNER_STATE_DIR = stateDirectory;
    try {
      const task = await outsideProvider(`replaced-${state.replaceAll(" ", "-")}`);
      const owner = await task.turn(), waiter = await task.turn({ started: false, keepRunning: state === "still running" });
      expect(waiter.box).toBe(owner.box);
      // A whole, valid save of the session exists, from before the owner's last turn.
      const scope = randomUUID(), completedAt = new Date(Date.now() - 30 * MINUTE).toISOString();
      const root = join(stateDirectory, createHash("sha256").update(scope).digest("hex"), "failover-backups", "current");
      await mkdir(join(root, "home"), { recursive: true });
      await writeFile(join(root, "home", "session.jsonl"), "{}\n", { mode: 0o600 });
      await chmod(join(root, "home", "session.jsonl"), 0o600);
      const digest = createHash("sha256").update("file:session.jsonl:384:3\0").update("{}\n").digest("hex");
      const manifestPath = join(root, "manifest.json"), identity = { normalizedSessionId: task.issueId, runnerInstanceId: "runner", completedAt };
      await writeFile(manifestPath, JSON.stringify({ schema: "paperclip.native-harness-backup.v1", ...identity, sourceProviderLeaseId: owner.box,
        directories: [{ name: "home", sha256: `sha256:${digest}`, bytes: 3 }] }));
      const nativeHarnessBackup = createNativeHarnessBackupStamp({ manifestPath, sessionScopeId: scope, authorizedProviderLeaseId: owner.box, ...identity });
      expect(verifyNativeHarnessBackupStamp(nativeHarnessBackup, owner.box)).toBe(true);
      // The task's files are saved, and the waiting run asked for a new sandbox because the owner could not be retired.
      const snapshotId = randomUUID();
      await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: task.folder, sourceOperationId: randomUUID(),
        generation: 1, epoch: 1, status: "committed" });
      await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId,
        source: { kind: "empty" }, writerRunId: null, dirty: false, location: null } } }).where(eq(executionWorkspaces.id, task.folder));
      if (state === "without its workspace mark") task.unmarked.add(owner.box);
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ nativeHarnessBackup,
        ...(state === "without its workspace mark" ? {} : { [REPLACE_BEFORE_REUSE_KEY]: { schema: REPLACE_BEFORE_REUSE_SCHEMA, runId: waiter.runId,
          predecessorRunId: owner.runId, recordedAt: new Date().toISOString() } }) })}::jsonb` }).where(eq(environmentLeases.id, waiter.id));

      const next = await task.turn();
      expect(next.box).not.toBe(owner.box);
      const cleanUp = async () => {
        for (let pass = 0; pass < 2; pass++) {
          await stopWarmSandboxesPastWindow(db);
          await heartbeatService(db, { environmentRuntime: task.runtime }).sweepPendingCleanupLeases({ backoffMs: 0 });
        }
      };
      await cleanUp();
      // Until its warm window ends, the owner can still close the session there, and that close saves it.
      expect(task.stopped).toEqual([]);
      await db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 10 * MINUTE) }).where(eq(environmentLeases.id, waiter.id));
      const working = await run(task.issueId, Date.now(), { status: "running", started: true });
      await cleanUp();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, working));
      expect(task.destroyed).toEqual([]);
      expect(task.stopped).toEqual(state === "still running" ? [owner.box] : []);
      expect((await row(waiter.id)).status).toBe("released");
      expect((await task.turn()).box).toBe(next.box);
      await task.runtime.destroyReusableSandboxLeases({ companyId, issueId: task.issueId, failureReason: "issue_terminal" });
      expect(task.destroyed).not.toContain(owner.box);
    } finally {
      if (before === undefined) delete process.env.PAPERCLIP_RUNNER_STATE_DIR; else process.env.PAPERCLIP_RUNNER_STATE_DIR = before;
      await rm(stateDirectory, { recursive: true, force: true });
    }
  }, 60_000);

  describe("while the session is still warm on another live controller", () => {
    const release = (waiter: string) => environmentRuntimeService(db).releaseRunLeases(waiter, "expired");
    async function onPeer() {
      const bootId = randomUUID();
      await db.insert(controllerInstances).values({ bootId, pid: 1, processSpace: "peer",
        leaseExpiresAt: new Date(Date.now() + 10 * MINUTE) });
      return { bootId, ...await stoppedWaiter({ waiterLease: "active", ownerBootId: bootId }) };
    }

    it("asks that controller to close it, and stops the sandbox only after that close", async () => {
      const task = await onPeer();
      const asked: unknown[] = [];
      const unsubscribe = subscribeDatabaseWork(db, DELIVERY_QUEUES.nativeWarmOwnerHandover, (event, hints) => {
        if (event === "settled") for (const hint of hints ?? []) asked.push(JSON.parse(hint));
      });
      try {
        await release(task.waiter);
        expect((await row(task.held)).status).toBe("active");
        expect(asked).toEqual([{ companyId, runId: task.owner, controllerBootId: task.bootId }]);
        // Another pass before the close keeps waiting, and does not ask again.
        await release(task.waiter);
        expect((await row(task.held)).status).toBe("active");
        expect(asked).toHaveLength(1);

        await save(task.ownerLease);
        await release(task.waiter);
        expect((await row(task.held)).status, "the owner still collects the agent's files after its save").toBe("active");
        await recordWarmSessionOwnerClosed(db, { companyId, runId: task.owner, controllerBootId: task.bootId });
        await release(task.waiter);
        expect(await row(task.held)).toMatchObject({ status: "released", cleanupStatus: "success" });
        expect(await boxState(task.held)).toBe("stopped");
      } finally { unsubscribe(); }
    }, 60_000);

    it("does not ask for the close when the lease changed before it was marked", async () => {
      const task = await onPeer();
      const asked: unknown[] = [];
      const unsubscribe = subscribeDatabaseWork(db, DELIVERY_QUEUES.nativeWarmOwnerHandover, (event, hints) => {
        if (event === "settled") asked.push(...hints ?? []);
      });
      try {
        let releasing: Promise<unknown> | undefined;
        await db.transaction(async tx => {
          const [me] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
          await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"changedMeanwhile": true}'::jsonb` })
            .where(eq(environmentLeases.id, task.held));
          releasing = release(task.waiter);
          await expect.poll(async () => (await db.execute<{ waiting: boolean }>(sql`select exists (select from pg_stat_activity
            where ${me!.pid} = any(pg_blocking_pids(pid))) as waiting`))[0]!.waiting, { timeout: 30_000 }).toBe(true);
        });
        await releasing;
        expect((await row(task.held)).metadata?.warmCloseOwed).toBeUndefined();
        expect(asked).toEqual([]);
        await release(task.waiter);
        expect(asked).toHaveLength(1);
      } finally { unsubscribe(); }
    }, 60_000);

    it("waits a bounded time, then stops and keeps the sandbox", async () => {
      const task = await onPeer();
      await release(task.waiter);
      await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{warmCloseOwed,since}',
        to_jsonb(${new Date(Date.now() - WARM_CLOSE_HOLD_MS).toISOString()}::text))` }).where(eq(environmentLeases.id, task.held));
      await release(task.waiter);
      expect(await row(task.held)).toMatchObject({ status: "released", cleanupStatus: "success" });
      expect(await boxState(task.held)).toBe("stopped");
    }, 60_000);

    it("looks again within 30 seconds, and at the end of the wait at the latest", async () => {
      const task = await onPeer();
      await release(task.waiter);
      const pass = async (heldFor: number) => {
        const since = Date.now() - heldFor;
        await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{warmCloseOwed,since}',
          to_jsonb(${new Date(since).toISOString()}::text)) || case when ${environmentLeases.metadata} ? ${LEASE_RELEASE_DEFERRAL_KEY} then
          jsonb_build_object(${LEASE_RELEASE_DEFERRAL_KEY}::text, ${environmentLeases.metadata}->${LEASE_RELEASE_DEFERRAL_KEY}
            || ${JSON.stringify({ retryAt: new Date().toISOString() })}::jsonb) else '{}'::jsonb end` }).where(eq(environmentLeases.id, task.held));
        await heartbeatService(db).sweepOrphanedActiveLeases({ backoffMs: 0, companyId, leaseId: task.held });
        const deferral = readLeaseReleaseDeferral((await row(task.held)).metadata)!;
        return { dueAfter: Date.parse(deferral.retryAt) - since, attempts: deferral.attempts };
      };
      for (const heldFor of [0, 30_000, 60_000, 90_000, 120_000]) {
        const { dueAfter, attempts } = await pass(heldFor);
        expect(dueAfter).toBeLessThan(heldFor + 45_000);
        expect(attempts, "a wait is not a failed release").toBe(1);
      }
      expect((await pass(WARM_CLOSE_HOLD_MS - 10_000)).dueAfter).toBeLessThanOrEqual(WARM_CLOSE_HOLD_MS);
      expect((await row(task.held)).status).toBe("active");
    }, 60_000);

    it("stops waiting when that controller goes away", async () => {
      const task = await onPeer();
      await release(task.waiter);
      expect((await row(task.held)).status).toBe("active");
      await db.update(controllerInstances).set({ leaseExpiresAt: new Date(Date.now() - 1) }).where(eq(controllerInstances.bootId, task.bootId));
      await release(task.waiter);
      expect(await row(task.held)).toMatchObject({ status: "released", cleanupStatus: "success" });
      expect(await boxState(task.held)).toBe("stopped");
    }, 60_000);

    it("does not wait for a controller that is gone", async () => {
      const task = await onPeer();
      await db.update(controllerInstances).set({ leaseExpiresAt: new Date(Date.now() - MINUTE) }).where(eq(controllerInstances.bootId, task.bootId));
      await release(task.waiter);
      expect(await boxState(task.held)).toBe("stopped");
    }, 60_000);

    it("makes the waiting release due as soon as the owner closed the session", async () => {
      const task = await stoppedWaiter({ waiterLease: "active", ownerBootId: currentControllerBootId() });
      const inAnHour = new Date(Date.now() + 60 * MINUTE).toISOString();
      const deferral: LeaseReleaseDeferral = { reason: "release_skipped", attempts: 1, retryAt: inAnHour, failingSince: new Date().toISOString(),
        attemptedByBootIds: [currentControllerBootId()], providerResourceDisposition: null };
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
        warmCloseOwed: { leaseId: task.held, since: new Date().toISOString(), failedCloses: 0, borrowedCloseBootId: currentControllerBootId() },
        [LEASE_RELEASE_DEFERRAL_KEY]: deferral })}::jsonb` }).where(eq(environmentLeases.id, task.held));
      const pass = () => heartbeatService(db).sweepOrphanedActiveLeases({ backoffMs: 0, companyId, leaseId: task.held });
      await pass();
      expect((await row(task.held)).status).toBe("active");

      await save(task.ownerLease);
      await releaseBoxHeldForOwner(db, { companyId, providerLeaseId: (await row(task.held)).providerLeaseId });
      await pass();
      expect(await row(task.held)).toMatchObject({ status: "released", cleanupStatus: "success" });
      expect(await boxState(task.held)).toBe("stopped");
    }, 60_000);
  });
});
