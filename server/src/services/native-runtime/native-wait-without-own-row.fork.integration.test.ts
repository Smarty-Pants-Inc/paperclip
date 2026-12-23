import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { cp, mkdir, mkdtemp, realpath, writeFile } from "node:fs/promises";
import { createServer, request as httpRequest, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { agentInstructionWorkingCopies, agents, authUsers, companyMemberships, companySkills, companySkillSources, companySkillVersions, createDb, environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots,
  heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults, projectAccessMembers, projects, projectSkillSources,
  projectWorkspaces, recordDatabases, recordRequirements, records, requirements, responsibilities, workspaceOperations } from "@paperclipai/db";
import { hasDatabaseRequestFence } from "@paperclipai/db/request-fence";
import { describeEmbeddedPostgres, nativeRestartFixture, remotePreparedWorkspace, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { startSecondController } from "../../__tests__/helpers/second-controller.fork.js";
import { registerServerAdapter, unregisterServerAdapter } from "../../adapters/index.js";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { invokeRunCallHandler, withLiveRunCallAdmission } from "../../http/live-run-call-admission.js";
import { requestIsPerson, runWithAttribution } from "../../lib/request-attribution.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { decisionRoutes } from "../../routes/decisions.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { agentInstructionRevisionService } from "../agent-instruction-revisions.js";
import { agentInstructionWorkingCopyService } from "../agent-instruction-working-copies.js";
import { resolveManagedInstructionsRoot } from "../agent-instructions.js";
import { holdOwnControllerInstanceForClaim } from "../controller-instance-lease.js";
import { inspectWorkFrontier } from "../coordination/frontier.js";
import { listRecordRequirements } from "../coordination/record-requirements.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../delivery-work-notifications.js";
import type { EnvironmentRuntimeService } from "../environment-runtime.js";
import { heartbeatService } from "../heartbeat.js";
import { instanceSettingsService } from "../instance-settings.js";
import { currentPluginActingUser, currentPluginInteractionOrigin, withPluginActingUser, withPluginInteractionOrigin } from "../plugin-interaction-context.js";
import { createRunStartHandover, registerRunStartHandover } from "../run-start-handover.js";
import { currentSkillActor, withSkillActor } from "../skill-access.js";
import { currentWorkspaceSourceScope, withWorkspaceSourceLocks } from "../workspace-source-lock.js";
import { bindNativeExecutionLease, markNativeExecutionLeaseReleased, setNativeExecutionActive } from "./native-active-runs.js";
import { renewNativeExecutionLeasesNow, renewNativeSessionExecutionLease, startNativeSessionExecutionLeaseRenewal } from "./native-execution-lease.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { registerNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { withNativeWorkspaceFinalizationOwnership } from "./native-workspace-finalization-ownership.js";
import { attemptNativeWorkspaceFinalization } from "./native-workspace-finalizer.js";

/** A promise that the test settles itself. */
function deferred<T = void>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>(done => { resolve = done; });
  return { promise, resolve };
}

// Fork: work that outlasts one statement of a live run's own server call, and the row that holds that run's execution
// lease. A transaction kept open only for its advisory lock must leave the row free while it waits for a sandbox or a
// command, or the wait costs the calling run its lease. Real PostgreSQL, the listener's real admission and fence, the
// real renewal, and a second controller in a process of its own. Each wait ends when the test says so.
describeEmbeddedPostgres("a wait inside a running run's own call and the row of its lease", () => {
  const fixture = nativeRestartFixture();
  beforeEach(() => { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true"); vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "test-only"); });
  const closing: Array<() => Promise<unknown>> = [];
  afterEach(async () => {
    for (const close of closing.splice(0).reverse()) await close();
    vi.unstubAllEnvs();
  });
  let runs = 0;

  /** `takeovers`: how often another controller claims the run. Each is ready before the run is made: none loads its code in a wait. */
  async function liveRun(takeovers = 0) {
    const controllers = Array.from({ length: takeovers }, () => startSecondController(fixture.current.temporary.connectionString));
    closing.push(async () => { for (const controller of controllers) await controller.stop(); });
    await Promise.all(controllers.map(controller => controller.ready));
    let claims = 0;
    const run = await fixture.seedRun(`WAIT${++runs}`);
    const { companyId, agentId, runtimeRoot, temporary } = fixture.current;
    const { db, runId, issueId } = run;
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...run.preparedProfile, nativeWorkspaceSync: remotePreparedWorkspace() } })
      .where(eq(heartbeatRuns.id, runId));
    const controller = await currentNativeControllerIdentity();
    await db.transaction(tx => holdOwnControllerInstanceForClaim(tx));
    const [claim] = await claimNativeRestartRecoveries({ db, controller, runIds: [runId], restartKind: "hard" });
    if (claim?.kind !== "bootstrap_incomplete") throw new Error(`Unexpected initial claim: ${claim?.kind}`);
    const lease = { db, companyId, issueId, runId, controller, leaseOwner: claim.leaseOwner, attempt: claim.providerAttempt };
    const options = fixture.transportOptions(run, join(runtimeRoot, runId));
    const authority = new DurablePrpControlPlane({ stateDirectory: options.stateDirectory, identity: options.prpIdentity,
      expectedRunnerVersion: "fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    try {
      await registerNativeRunnerCheckpoint({ db, binding: { companyId, issueId, runId }, bootId: controller.bootId, authority });
    } finally { await authority.stop(); }
    await renewNativeSessionExecutionLease({ ...lease, leaseTtlMs: 60_000 });
    setNativeExecutionActive(runId, true);
    bindNativeExecutionLease({ companyId, runId, leaseOwner: claim.leaseOwner, controllerGeneration: claim.controllerGeneration });
    closing.push(async () => setNativeExecutionActive(runId, false, companyId));

    // The other side: a second client, so that nothing it does is part of the call.
    const outside = createDb(temporary.connectionString);
    const works = new Map<string, (request: IncomingMessage, response: ServerResponse) => Promise<unknown>>();
    const server = createServer();
    server.on("request", withLiveRunCallAdmission(server, (request, response) => {
      void Promise.resolve(invokeRunCallHandler(request, () => works.get(request.url!)!(request, response)))
        .then(() => { if (!response.headersSent) response.writeHead(200).end("done"); }, (error: Error) => {
          let cause = error; while (cause.cause instanceof Error) cause = cause.cause;
          response.writeHead(500).end(cause.message);
        });
    }));
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    closing.push(async () => { server.closeAllConnections(); await new Promise(resolve => server.close(resolve)); });
    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId);
    /** One server call of the run; resolves with what it was answered. */
    const call = (work: (request: IncomingMessage, response: ServerResponse) => Promise<unknown>, post?: { path: string; body: unknown }) => new Promise<string>((resolve, reject) => {
      const path = post?.path ?? `/${works.size}`;
      works.set(path, async (request, response) => { await work(request, response); });
      httpRequest({ port: (server.address() as AddressInfo).port, host: "127.0.0.1", path, method: post ? "POST" : "GET",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" } },
        response => { let body = ""; response.setEncoding("utf8").on("data", part => { body += part; }).on("end", () => resolve(body)); })
        .on("error", reject).end(post && JSON.stringify(post.body));
    });
    /** Whether another session gets the row with the lock that a renewal, a save or a stop takes. */
    const rowIs = () => outside.transaction(async tx => {
      await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, runId)).for("no key update", { noWait: true });
      return "free";
    }).catch((error: { cause?: { code?: string } }) => { if (error.cause?.code !== "55P03") throw error; return "held"; });
    const leaseEnd = async () => (await outside.select({ at: nativeRunFinalizations.leaseExpiresAt }).from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, runId)))[0]!.at!.getTime();
    /** By how much one renewal, made now by the lease's real schedule, moves the lease's end. */
    const renewed = async () => {
      const guard = startNativeSessionExecutionLeaseRenewal({ ...lease, remote: true, onLost: async () => undefined });
      try {
        const before = await leaseEnd();
        await renewNativeExecutionLeasesNow(db);
        return await leaseEnd() - before;
      } finally { await guard.stop().catch(() => undefined); }
    };
    const takeOver = () => controllers[claims++]!.claim(runId);
    const endLease = () => outside.transaction(async tx => {
      await tx.execute(sql`set local lock_timeout = '5s'`);
      await tx.update(nativeRunFinalizations).set({ leaseExpiresAt: sql`clock_timestamp()` }).where(eq(nativeRunFinalizations.runId, runId));
    });
    return { ...lease, outside, call, rowIs, renewed, takeOver, endLease };
  }
  type Run = Awaited<ReturnType<typeof liveRun>>;

  /** A sandbox that answers late: its first command tells the test that it's there, and every command waits to be let go.
   * Then each really runs, in a directory of its own with one file in it. */
  async function lateSandbox() {
    const remoteCwd = await realpath(await mkdtemp(join(fixture.current.runtimeRoot, "sandbox-")));
    await writeFile(join(remoteCwd, "note"), "written by the finished run\n");
    const asked = deferred(), answer = deferred();
    const execute = async (input: { command: string; args?: string[]; cwd?: string; env?: Record<string, string>; stdin?: string }) => {
      asked.resolve();
      await answer.promise;
      return new Promise((resolve, reject) => {
        const child = spawn(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd,
          env: { PATH: process.env.PATH, HOME: remoteCwd, ...input.env } });
        let stdout = "", stderr = "";
        child.stdout.setEncoding("utf8").on("data", text => { stdout += text; });
        child.stderr.setEncoding("utf8").on("data", text => { stderr += text; });
        child.stdin.on("error", () => undefined).end(input.stdin ?? "");
        child.on("error", reject).on("close", (exitCode, signal) => resolve({ exitCode, signal, timedOut: false, stdout, stderr }));
      });
    };
    const sync = async ({ operations }: { operations: Array<{ operationId: string; files: Array<{ kind: string; sourcePath: string; targetPath: string }> }> }) => {
      asked.resolve();
      await answer.promise;
      for (const { files } of operations) for (const file of files) {
        await mkdir(dirname(file.targetPath), { recursive: true });
        await cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
      }
      return { operations: operations.map(({ operationId, files }) => ({ operationId, filesTransferred: files.length, bytesTransferred: 1 })) };
    };
    closing.push(async () => answer.resolve());
    return { remoteCwd, asked: asked.promise, answer: () => answer.resolve(),
      runtime: { execute, syncIn: sync, syncOut: sync, supportsSync: () => true } as unknown as EnvironmentRuntimeService };
  }

  /** Another run of the same company: its result is accepted, its files are still in the sandbox. */
  async function finishedRun({ db }: Run, remoteCwd = "/workspace") {
    const { companyId } = fixture.current;
    const { runId, issueId } = await fixture.seedRun(`DONE${++runs}`, db);
    const [prepared] = await db.select({ contractId: heartbeatRuns.completionContractId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [project] = await db.insert(projects).values({ companyId, name: "Sandbox work", status: "active" }).returning();
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", status: "active",
      config: { provider: "daytona" } }).returning();
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, projectId: project!.id, name: "Sandbox files",
      mode: "isolated_workspace", strategyType: "project_primary" }).returning();
    const location = { environmentId: environment!.id, providerLeaseId: `sandbox-${runId}`, remoteCwd };
    const [lease] = await db.insert(environmentLeases).values({ companyId, environmentId: environment!.id, heartbeatRunId: runId, issueId,
      executionWorkspaceId: workspace!.id, provider: "daytona", providerLeaseId: location.providerLeaseId, status: "active",
      leasePolicy: "ephemeral", metadata: { remoteCwd: location.remoteCwd } }).returning();
    const [saved] = await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspace!.id, heartbeatRunId: runId, issueId,
      phase: "remote_workspace_snapshot", status: "succeeded", metadata: { boundary: "initial", epoch: 1, generation: 1 } }).returning();
    const [snapshot] = await db.insert(executionWorkspaceSnapshots).values({ companyId, executionWorkspaceId: workspace!.id,
      sourceOperationId: saved!.id, sourceRunId: runId, generation: 1, epoch: 1, status: "committed",
      objectKey: `workspace-snapshots/${workspace!.id}/1`, sha256: "c".repeat(64), byteSize: 1, manifestDigest: "d".repeat(64) }).returning();
    await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1,
      snapshotId: snapshot!.id, source: { kind: "empty" }, location: { ...location, leaseId: lease!.id }, writerRunId: runId, dirty: true } } })
      .where(eq(executionWorkspaces.id, workspace!.id));
    await db.update(issues).set({ executionWorkspaceId: workspace!.id }).where(eq(issues.id, issueId));
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: prepared!.contractId!,
      serverFingerprint: `result-${runId}`, schemaStatus: "accepted", resultJson: {}, canonicalSha256: `result-${runId}` }).returning();
    await db.update(nativeRunFinalizations).set({ phase: "result_accepted", resultId: result!.id }).where(eq(nativeRunFinalizations.runId, runId));
    /** What the database holds of the save: the finalization's receipts, the saved versions, and who owns the workspace. */
    const state = async (from = db) => ({
      receipts: (await from.select({ status: workspaceOperations.status }).from(workspaceOperations)
        .where(and(eq(workspaceOperations.heartbeatRunId, runId), eq(workspaceOperations.phase, "workspace_finalize")))
        .orderBy(workspaceOperations.createdAt)).map(({ status }) => status),
      versions: (await from.select({ status: executionWorkspaceSnapshots.status }).from(executionWorkspaceSnapshots)
        .where(eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace!.id)).orderBy(executionWorkspaceSnapshots.generation)).map(({ status }) => status),
      owned: (await from.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, runId)))[0]!.profile?.nativeWorkspaceFinalizationOwner !== undefined,
    });
    return { runId, companyId, environmentId: environment!.id, state };
  }

  it("renews the lease while the call saves another run's files from a sandbox that answers late", async () => {
    const run = await liveRun(), sandbox = await lateSandbox(), done = await finishedRun(run, sandbox.remoteCwd);
    const outcomes: unknown[] = [], woken: string[] = [];
    const answer = run.call(async () => outcomes.push(await attemptNativeWorkspaceFinalization({ db: run.db, runId: done.runId,
      environmentRuntime: sandbox.runtime })));
    await Promise.race([sandbox.asked, answer.then(text => { throw new Error(`the call ended first: ${text}`); })]);
    // One owner at a time, as before: another session doesn't get the same workspace now.
    const second = await attemptNativeWorkspaceFinalization({ db: run.outside, runId: done.runId, environmentRuntime: sandbox.runtime });
    const row = await run.rowIs(), moved = await run.renewed(), during = await done.state();
    for (const queue of [DELIVERY_QUEUES.nativeResultCommit, DELIVERY_QUEUES.nativeWorkspaceFinalization, DELIVERY_QUEUES.queuedRunDispatch] as const) {
      const stop = subscribeDeliveryWork(run.db, queue, () => { woken.push(queue); });
      closing.push(async () => stop());
    }
    sandbox.answer();
    expect(await answer).toBe("done");
    expect({ row, renewed: moved > 0, second }).toEqual({ row: "free", renewed: true, second: { kind: "waiting", reason: "busy" } });
    // The save itself is whole: a new version, one receipt, no owner left, and the waiting queues woken.
    expect(outcomes).toMatchObject([{ kind: "completed", operation: { status: "succeeded" } }]);
    expect(during).toEqual({ receipts: ["running"], versions: ["committed", "pending"], owned: true });
    expect(await done.state()).toEqual({ receipts: ["succeeded"], versions: ["superseded", "committed"], owned: false });
    expect(new Set(woken)).toEqual(new Set([DELIVERY_QUEUES.nativeResultCommit, DELIVERY_QUEUES.nativeWorkspaceFinalization, DELIVERY_QUEUES.queuedRunDispatch]));
  }, 60_000);

  it("saves nothing more for a call whose run was taken over during the wait, and leaves the workspace to the next owner", async () => {
    const run = await liveRun(1), sandbox = await lateSandbox(), done = await finishedRun(run, sandbox.remoteCwd);
    const answer = run.call(() => attemptNativeWorkspaceFinalization({ db: run.db, runId: done.runId, environmentRuntime: sandbox.runtime }));
    await Promise.race([sandbox.asked, answer]);
    const before = await done.state(run.outside);
    await run.endLease();
    const claim = await run.takeOver();
    sandbox.answer();
    expect(claim).toMatchObject({ controllerGeneration: 2 });
    expect(await answer).not.toBe("done");
    expect(await done.state(run.outside)).toEqual(before);
    expect(await attemptNativeWorkspaceFinalization({ db: run.outside, runId: done.runId, environmentRuntime: sandbox.runtime }))
      .toMatchObject({ kind: "completed", operation: { status: "succeeded" } });
    expect(await done.state(run.outside)).toMatchObject({ owned: false });
  }, 60_000);

  it("makes a takeover wait for the commit of a write made under the workspace lock", async () => {
    const run = await liveRun(2), done = await finishedRun(run);
    await renewNativeSessionExecutionLease({ ...run, leaseTtlMs: 5_000 });
    const written = deferred(), commit = deferred();
    closing.push(async () => commit.resolve());
    const answer = run.call(() => withNativeWorkspaceFinalizationOwnership({ db: run.db, companyId: done.companyId, runId: done.runId }, () =>
      run.db.transaction(async tx => {
        await tx.update(heartbeatRuns).set({ logRef: "under the lock" }).where(eq(heartbeatRuns.id, done.runId));
        written.resolve();
        await commit.promise;
      })));
    await Promise.race([written.promise, answer]);
    await waitForCondition("the lease to run out", async () => (await run.outside.execute(sql`select 1 from native_run_finalizations
      where run_id = ${run.runId} and lease_expires_at < clock_timestamp()`)).length > 0);
    expect(await run.takeOver()).toMatchObject({ kind: "awaiting_evidence", reason: "recovery_rows_busy" });
    commit.resolve();
    // The write was made in time and is kept; the next one of the same call finds the lease gone.
    expect(await answer).toBe("native_run_call_lease_lost");
    expect(await run.outside.select({ logRef: heartbeatRuns.logRef }).from(heartbeatRuns).where(eq(heartbeatRuns.id, done.runId)))
      .toEqual([{ logRef: "under the lock" }]);
    expect(await run.takeOver()).toMatchObject({ controllerGeneration: 2 });
  }, 60_000);

  it("renews the lease while the call removes another run's agent files from a sandbox that answers late", async () => {
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "true");
    const run = await liveRun(), sandbox = await lateSandbox(), done = await finishedRun(run, sandbox.remoteCwd);
    const { companyId, agentId } = fixture.current;
    const executionRoot = join(sandbox.remoteCwd, ".paperclip-runtime", "agent-files", agentId, done.runId);
    await mkdir(executionRoot, { recursive: true });
    await run.db.insert(agentInstructionWorkingCopies).values({ runId: done.runId, companyId, agentId, responsibleUserId: "fixture", entryFile: "AGENTS.md",
      baseHash: "a".repeat(64), executionRoot, location: `remote:${done.environmentId}`, state: "saved", processStoppedAt: new Date(),
      localRoot: join(resolveManagedInstructionsRoot({ id: agentId, companyId, name: "", adapterConfig: {} }), "../file-sync/runs", done.runId, "live"),
      receipt: { schema: "paperclip.agent-files.v1", state: "saved", cleanupPending: true } });
    const copies = agentInstructionWorkingCopyService(run.db, { environmentRuntime: sandbox.runtime });
    const answer = run.call(() => copies.release(companyId, done.runId));
    await Promise.race([sandbox.asked, answer.then(text => { throw new Error(`the call ended first: ${text}`); })]);
    const second = await agentInstructionWorkingCopyService(run.outside, { environmentRuntime: sandbox.runtime }).release(companyId, done.runId)
      .then(() => "released", (error: Error) => error.message);
    const row = await run.rowIs(), moved = await run.renewed();
    sandbox.answer();
    expect(await answer).toBe("done");
    expect({ row, renewed: moved > 0, second }).toEqual({ row: "free", renewed: true, second: "Agent directory operation is already active" });
    expect(existsSync(executionRoot)).toBe(false);
    expect((await copies.get(companyId, done.runId))?.receipt).toMatchObject({ state: "saved", cleanupPending: false });
  }, 60_000);

  /** Lets this server start runs, as one that serves run calls does. */
  async function startsRuns({ db }: Run) {
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
    const starts = createRunStartHandover({ db, coordinator, canDispatch: () => true, crossProcessWork: true });
    registerRunStartHandover(starts);
    closing.push(async () => { await starts.stop(); registerRunStartHandover(null); await coordinator.stop(); });
    await starts.ready;
    await starts.begin();
    await db.insert(authUsers).values({ id: "setup-owner", name: "Fixture", email: "setup-owner@example.invalid", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId: fixture.current.companyId, principalType: "user", principalId: "setup-owner", status: "active", membershipRole: "member" }).onConflictDoNothing();
    return heartbeatService(db);
  }

  /** Another agent with a task in a project whose worktree setup command tells the test that it runs, and then waits. */
  async function agentWithSlowSetup(run: Run) {
    const { db } = run;
    const { companyId, runtimeRoot } = fixture.current;
    const git = (...args: string[]) => promisify(execFile)("git", args, { cwd: repository });
    const directory = await realpath(await mkdtemp(join(runtimeRoot, "setup-")));
    const repository = join(directory, "repository"), started = join(directory, "started"), go = join(directory, "go");
    await mkdir(repository);
    await git("init", "--initial-branch=main");
    await git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-m", "fixture");
    await instanceSettingsService(db).updateExperimental({ enableIsolatedWorkspaces: true });
    const [project] = await db.insert(projects).values({ companyId, name: "Slow setup", status: "active", executionWorkspacePolicy: {
      enabled: true, defaultMode: "isolated_workspace", workspaceStrategy: { type: "git_worktree", baseRef: "HEAD",
        branchTemplate: "{{issue.identifier}}", provisionCommand: `touch '${started}'; until [ -e '${go}' ]; do sleep 0.05; done` } } }).returning();
    await db.insert(projectWorkspaces).values({ companyId, projectId: project!.id, name: "Primary", cwd: repository, isPrimary: true });
    const [agent] = await db.insert(agents).values({ companyId, name: `Second agent ${randomUUID()}`, role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", ""] }, runtimeConfig: { heartbeat: { wakeOnDemand: true } }, permissions: {} }).returning();
    const [issue] = await db.insert(issues).values({ companyId, projectId: project!.id, identifier: `NRR-SETUP${++runs}`, title: "Set up slowly",
      status: "todo", assigneeAgentId: agent!.id, responsibleUserId: "setup-owner" }).returning();
    const heartbeat = await startsRuns(run);
    const letGo = () => writeFile(go, "");
    closing.push(async () => { await letGo(); await heartbeat.drainActiveRunExecutions(); });
    return { heartbeat, letGo, started: () => waitForCondition("the setup command to run", async () => {
        const [ended] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agent!.id), sql`${heartbeatRuns.finishedAt} is not null`));
        if (ended) throw new Error(`the run ended before its setup: ${ended.status} ${ended.error}`);
        return existsSync(started);
      }, 30_000),
      wake: () => heartbeat.wakeup(agent!.id, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
        payload: { issueId: issue!.id }, contextSnapshot: { issueId: issue!.id, wakeReason: "issue_assigned" } }),
      stop: async () => {
        const [started] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agent!.id));
        return heartbeat.cancelRun(started!.id, "Stopped by a person");
      },
      latest: async () => (await db.select({ status: heartbeatRuns.status, error: heartbeatRuns.error }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.agentId, agent!.id)))[0] };
  }

  it("leaves the row free while a run that the call started prepares its workspace", async () => {
    const run = await liveRun(), other = await agentWithSlowSetup(run);
    const more = deferred();
    closing.push(async () => more.resolve());
    // The call has more to do after the wake, so the other run begins while it's still being answered.
    let admitted: unknown;
    const answer = run.call(async () => { await other.wake(); admitted = await other.latest(); await more.promise; });
    await other.started();
    const during = { row: await run.rowIs(), renewed: await run.renewed() > 0 };
    more.resolve();
    // The call waits for the other run's admission, and not for its setup.
    expect(await answer).toBe("done");
    expect(admitted).toEqual({ status: "running", error: null });
    // The other run outlives the call.
    const after = { row: await run.rowIs(), renewed: await run.renewed() > 0 };
    await other.letGo();
    await other.heartbeat.drainActiveRunExecutions();
    expect({ during, after }).toEqual({ during: { row: "free", renewed: true }, after: { row: "free", renewed: true } });
    expect(await other.latest()).toEqual({ status: "succeeded", error: null });
  }, 120_000);

  it.each(["taken over", "released here"] as const)("lets a run that the call started go on when the calling run is %s", async end => {
    const run = await liveRun(end === "taken over" ? 1 : 0), other = await agentWithSlowSetup(run);
    const more = deferred();
    closing.push(async () => more.resolve());
    const answer = run.call(async () => { await other.wake(); await more.promise; await run.db.execute(sql`select 1`); });
    await other.started();
    // A release in this process aborts the run's open calls; another controller's claim is only seen in the database.
    if (end === "released here") markNativeExecutionLeaseReleased({ companyId: run.companyId, runId: run.runId });
    await run.endLease();
    if (end === "taken over") expect(await run.takeOver()).toMatchObject({ controllerGeneration: 2 });
    await other.letGo();
    await other.heartbeat.drainActiveRunExecutions();
    expect(await other.latest()).toEqual({ status: "succeeded", error: null });
    // The call itself is refused, as before.
    more.resolve();
    expect(await answer).toBe("native_run_call_lease_lost");
  }, 120_000);

  it("gives a run that the call started its own scope and its own rights", async () => {
    const run = await liveRun(), heartbeat = await startsRuns(run), { db } = run;
    const { companyId, agentId } = fixture.current;
    const [other] = await db.insert(agents).values({ companyId, name: `Second agent ${randomUUID()}`, role: "engineer", status: "idle", adapterType: "scope_probe",
      runtimeConfig: { heartbeat: { wakeOnDemand: true } }, permissions: {} }).returning();
    // One skill of a private project for each agent: the calling run's may read the first, the woken run's only the second.
    const skills: string[] = [];
    for (const [name, member] of [["callers", agentId], ["wokens", other!.id]] as const) {
      const [project] = await db.insert(projects).values({ companyId, name, visibility: "private" }).returning();
      await db.insert(projectAccessMembers).values([{ companyId, projectId: project!.id, subjectType: "agent", subjectId: member },
        { companyId, projectId: project!.id, subjectType: "user", subjectId: "setup-owner" }]);
      const repositoryUrl = `https://example.invalid/fixture/${name}`;
      const [source] = await db.insert(companySkillSources).values({ companyId, repositoryUrl, fullName: `fixture/${name}`, trackingRef: "HEAD", accessScope: "projects" }).returning();
      await db.insert(projectSkillSources).values({ companyId, projectId: project!.id, sourceId: source!.id, repositoryUrl, trackingRef: "HEAD" });
      const markdown = `# ${name}\n`;
      const [skill] = await db.insert(companySkills).values({ companyId, key: `company/${companyId}/${name}`, slug: name, name, markdown, sourceType: "github",
        sourceLocator: repositoryUrl, accessSourceId: source!.id }).returning();
      const [version] = await db.insert(companySkillVersions).values({ companyId, companySkillId: skill!.id, revisionNumber: 1,
        fileInventory: [{ path: "SKILL.md", kind: "skill", content: markdown }] }).returning();
      await db.update(companySkills).set({ currentVersionId: version!.id }).where(eq(companySkills.id, skill!.id));
      skills.push(skill!.key);
    }
    await db.update(agents).set({ adapterConfig: { paperclipSkillSync: { desiredSkills: skills } } }).where(eq(agents.id, other!.id));
    const [issue] = await db.insert(issues).values({ companyId, identifier: `NRR-SCOPE${++runs}`, title: "Look around", status: "todo",
      assigneeAgentId: other!.id, responsibleUserId: "setup-owner" }).returning();

    const scopes = () => ({ fence: hasDatabaseRequestFence(), sourceLocks: currentWorkspaceSourceScope() !== null, skillActor: currentSkillActor()?.agentId ?? null,
      pluginOrigin: currentPluginInteractionOrigin()?.agentId ?? null, pluginUser: currentPluginActingUser()?.userId ?? null, personIsRefused: !requestIsPerson("someone") });
    const probed = deferred<{ scopes: ReturnType<typeof scopes>; skills: string[] }>();
    registerServerAdapter({ type: "scope_probe", testEnvironment: async () => ({ adapterType: "scope_probe", status: "pass", checks: [], testedAt: new Date().toISOString() }),
      execute: async ctx => {
        probed.resolve({ scopes: scopes(), skills: ((ctx.config.paperclipRuntimeSkills ?? []) as Array<{ key: string }>).map(({ key }) => key).filter(key => skills.includes(key)) });
        return { exitCode: 0, signal: null, timedOut: false };
      } });
    closing.push(async () => { await heartbeat.drainActiveRunExecutions(); unregisterServerAdapter("scope_probe"); });

    // The call stays inside everything that a call can hold until the other run is at work.
    let inside: unknown;
    const caller = { type: "agent" as const, companyId, agentId, source: "agent_jwt" as const };
    const answer = run.call(() => runWithAttribution({ personUserId: null, instanceAdmin: false }, () => withSkillActor(caller, () =>
      withPluginInteractionOrigin({ companyId, agentId }, () => withPluginActingUser({ companyId, userId: "callers-person" }, () =>
        withWorkspaceSourceLocks(db, { companyId, issueIds: [randomUUID()] }, async () => {
          inside = scopes();
          await heartbeat.wakeup(other!.id, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
            payload: { issueId: issue!.id }, contextSnapshot: { issueId: issue!.id, wakeReason: "issue_assigned" } });
          await probed.promise;
        }))))));
    const probe = await Promise.race([probed.promise, answer.then(text => { throw new Error(`the call ended first: ${text}`); })]);
    expect(await answer).toBe("done");
    expect(inside).toEqual({ fence: true, sourceLocks: true, skillActor: agentId, pluginOrigin: agentId, pluginUser: "callers-person", personIsRefused: true });
    expect(probe).toEqual({ skills: [skills[1]],
      scopes: { fence: false, sourceLocks: false, skillActor: null, pluginOrigin: null, pluginUser: null, personIsRefused: false } });
  }, 120_000);

  it("ends a run that the call started by its own Stop, and leaves the calling run alone", async () => {
    const run = await liveRun(), other = await agentWithSlowSetup(run);
    const more = deferred();
    closing.push(async () => more.resolve());
    const answer = run.call(async () => { await other.wake(); await more.promise; await run.db.execute(sql`select 1`); });
    await other.started();
    await other.stop();
    await other.letGo();
    await other.heartbeat.drainActiveRunExecutions();
    expect((await other.latest())?.status).toBe("cancelled");
    expect({ row: await run.rowIs(), renewed: await run.renewed() > 0 }).toEqual({ row: "free", renewed: true });
    more.resolve();
    expect(await answer).toBe("done");
  }, 120_000);

  /** Holds back every reader of one table, until it's let go. */
  async function holdTable(run: Run, table: string) {
    const letGo = deferred(), held = deferred();
    const done = run.outside.transaction(async tx => {
      await tx.execute(sql`lock table ${sql.identifier(table)} in access exclusive mode`);
      held.resolve();
      await letGo.promise;
    });
    closing.push(async () => { letGo.resolve(); await done; });
    await Promise.race([held.promise, done]);
    return { letGo: async () => { letGo.resolve(); await done; },
      /** A statement of the call waits for the table; its transaction is as open as it would be in a long read. */
      waitedFor: (answer: Promise<string>) => Promise.race([
        waitForCondition(`a reader of ${table}`, async () => (await run.outside.execute(sql`select 1 from pg_locks
          where relation = ${table}::regclass and not granted`)).length > 0),
        answer.then(text => { throw new Error(`the call ended first: ${text}`); })]) };
  }

  /** A record with two requirements: the second asks for the first, and may only once a team's permissions are read. */
  async function recordWithRequirements({ db }: Run) {
    const { companyId } = fixture.current, name = `goods${++runs}`;
    const [database] = await db.insert(recordDatabases).values({ companyId, path: name, name }).returning();
    const [record] = await db.insert(records).values({ companyId, databaseId: database!.id, title: "Item" }).returning();
    const [team] = await db.insert(responsibilities).values({ companyId, ownerUserId: "fixture", title: name }).returning();
    const requirement = async (position: number, values: Partial<typeof requirements.$inferInsert>) => {
      const [made] = await db.insert(requirements).values({ companyId, key: `${name}_${position}`, title: `Requirement ${position}`, kind: "state", strength: "required",
        scope: "reusable", ...values } as typeof requirements.$inferInsert).returning();
      return (await db.insert(recordRequirements).values({ companyId, recordId: record!.id, requirementId: made!.id, position, cachedOutcome: "unmet" }).returning())[0]!;
    };
    const first = await requirement(0, { ownerResponsibilityId: team!.id });
    const second = await requirement(1, { ownerDatabaseId: database!.id, predicate: { kind: "requirement", recordRequirementId: first.id } });
    const saved = async (from = db) => (await from.select({ outcome: recordRequirements.cachedOutcome }).from(recordRequirements)
      .where(eq(recordRequirements.recordId, record!.id)).orderBy(recordRequirements.position)).map(({ outcome }) => outcome);
    return { companyId, recordId: record!.id, second, saved };
  }

  /** The agent's own instructions, kept as files, with one save in its history. */
  async function instructions({ db }: Run) {
    const { companyId, agentId } = fixture.current, entryFile = "AGENTS.md";
    const instructionsRootPath = resolveManagedInstructionsRoot({ id: agentId, companyId, name: "", adapterConfig: {} });
    await db.update(agents).set({ adapterConfig: { instructionsBundleMode: "managed", instructionsRootPath, instructionsEntryFile: entryFile } }).where(eq(agents.id, agentId));
    await mkdir(instructionsRootPath, { recursive: true });
    await writeFile(join(instructionsRootPath, entryFile), "# First\n");
    const service = agentInstructionRevisionService(db), target = { companyId, agentId };
    const person = { type: "board" as const, source: "local_implicit" as const, userId: "local-board" };
    const before = (await service.readCurrent(target, person))!;
    const { revision } = await service.commit({ ...target, entryFile, content: "# Second\n", baseRevisionId: before.revision.id, source: "cleanup" }, person);
    return { service, target: { ...target, entryFile }, revision, person };
  }

  it.each(["the work frontier", "a record's requirements"])("renews the lease while the call evaluates %s, and saves the outcomes", async place => {
    const run = await liveRun(), item = await recordWithRequirements(run), table = await holdTable(run, "responsibility_permissions");
    let read: unknown;
    const answer = run.call(async () => {
      read = place === "the work frontier"
        ? (await inspectWorkFrontier(run.db, item.companyId, { recordId: item.recordId } as Parameters<typeof inspectWorkFrontier>[2])).isConverged
        : (await listRecordRequirements(run.db, item.companyId, item.recordId)).map(({ outcome }) => outcome);
    });
    await table.waitedFor(answer);
    const row = await run.rowIs(), moved = await run.renewed(), during = await item.saved();
    await table.letGo();
    expect(await answer).toBe("done");
    // The second sees the first one's new outcome, as it did when each was saved before the next.
    expect({ read, during, saved: await item.saved() }).toEqual({ read: place === "the work frontier" ? true : ["met", "met"],
      during: ["unmet", "unmet"], saved: ["met", "met"] });
    expect({ row, renewed: moved > 0 }).toEqual({ row: "free", renewed: true });
  }, 60_000);

  it("keeps what a person decided about a requirement while the call evaluated it", async () => {
    const run = await liveRun(), item = await recordWithRequirements(run), table = await holdTable(run, "responsibility_permissions");
    const answer = run.call(() => listRecordRequirements(run.db, item.companyId, item.recordId));
    await table.waitedFor(answer);
    await run.outside.update(recordRequirements).set({ overrideOutcome: "not_applicable", cachedOutcome: "not_applicable", updatedAt: new Date() })
      .where(eq(recordRequirements.id, item.second.id));
    await table.letGo();
    expect(await answer).toBe("done");
    expect(await item.saved()).toEqual(["met", "not_applicable"]);
  }, 60_000);

  it("saves no outcome for a call whose run was taken over while it evaluated", async () => {
    const run = await liveRun(1), item = await recordWithRequirements(run), table = await holdTable(run, "responsibility_permissions");
    const answer = run.call(() => listRecordRequirements(run.db, item.companyId, item.recordId));
    await table.waitedFor(answer);
    await run.endLease();
    const claim = await run.takeOver();
    await table.letGo();
    expect(claim).toMatchObject({ controllerGeneration: 2 });
    expect(await answer).toBe("native_run_call_lease_lost");
    expect(await item.saved(run.outside)).toEqual(["unmet", "unmet"]);
  }, 60_000);

  it("renews the lease while the call loads the attention list for an archive proposal", async () => {
    const run = await liveRun(), { companyId, agentId } = fixture.current, table = await holdTable(run, "approvals");
    const app = express();
    app.use(express.json());
    app.use((request, _response, next) => {
      request.actor = { type: "agent", companyId, agentId, runId: run.runId, source: "agent_jwt" };
      next();
    });
    app.use(decisionRoutes(run.db, { wakeOriginAgent: async () => null }));
    app.use(errorHandler);
    const answer = run.call((request, response) => new Promise(resolve => { response.once("close", resolve); app(request, response); }),
      { path: `/companies/${companyId}/decision-archive-proposals`, body: { items: [{ sourceKind: "approval", sourceId: randomUUID(), reason: "Old" }] } });
    await table.waitedFor(answer);
    const row = await run.rowIs(), moved = await run.renewed();
    await table.letGo();
    // The whole list was read: the proposed item isn't on it.
    expect(JSON.parse(await answer)).toMatchObject({ error: "Every archive proposal item must be on the current aging shelf" });
    expect({ row, renewed: moved > 0 }).toEqual({ row: "free", renewed: true });
  }, 60_000);

  it.each([["the history", "agent_instruction_revisions"], ["one revision", "agent_instruction_revisions"], ["the current version", "activity_log"]] as const)(
    "renews the lease while the call reads %s of the agent's instructions", async (part, name) => {
    const run = await liveRun(), { service, target, revision, person } = await instructions(run), table = await holdTable(run, name);
    let read: unknown;
    const answer = run.call(async () => {
      read = part === "the history" ? (await service.history(target, person)).revisions.map(({ contentHash }) => contentHash)
        : part === "one revision" ? (await service.readRevision({ ...target, revisionId: revision.id }, person)).content
          : (await agentInstructionRevisionService(run.db).readCurrent(target, person))!.content;
    });
    await table.waitedFor(answer);
    const row = await run.rowIs(), moved = await run.renewed();
    await table.letGo();
    expect(await answer).toBe("done");
    expect(read).toEqual(part === "the history" ? [revision.contentHash] : "# Second\n");
    expect({ row, renewed: moved > 0 }).toEqual({ row: "free", renewed: true });
  }, 60_000);

  it("refuses a read-only transaction of a call whose run was taken over", async () => {
    const run = await liveRun(1), taken = deferred(), begun = deferred();
    closing.push(async () => taken.resolve());
    let read = 0;
    const answer = run.call(async () => {
      begun.resolve();
      await taken.promise;
      await run.db.transaction(async tx => { read = (await tx.select({ id: agents.id }).from(agents)).length; }, { accessMode: "read only" });
    });
    await Promise.race([begun.promise, answer]);
    await run.endLease();
    expect(await run.takeOver()).toMatchObject({ controllerGeneration: 2 });
    taken.resolve();
    expect({ answer: await answer, read }).toEqual({ answer: "native_run_call_lease_lost", read: 0 });
  }, 60_000);
});
