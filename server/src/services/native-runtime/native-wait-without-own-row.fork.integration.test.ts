import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, realpath, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { agents, authUsers, companyMemberships, companySkills, companySkillSources, companySkillVersions, createDb, heartbeatRuns, issues, nativeRunFinalizations, projectAccessMembers, projects, projectSkillSources, projectWorkspaces } from "@paperclipai/db";
import { hasDatabaseRequestFence } from "@paperclipai/db/request-fence";
import { describeEmbeddedPostgres, nativeRestartFixture, remotePreparedWorkspace, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { registerServerAdapter, unregisterServerAdapter } from "../../adapters/index.js";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { invokeRunCallHandler, withLiveRunCallAdmission } from "../../http/live-run-call-admission.js";
import { requestIsPerson, runWithAttribution } from "../../lib/request-attribution.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { holdOwnControllerInstanceForClaim } from "../controller-instance-lease.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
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

  async function liveRun() {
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
    const works = new Map<string, () => Promise<unknown>>();
    const server = createServer();
    server.on("request", withLiveRunCallAdmission(server, (request, response) => {
      void Promise.resolve(invokeRunCallHandler(request, works.get(request.url!)!))
        .then(() => response.writeHead(200).end("done"), (error: Error) => {
          let cause = error; while (cause.cause instanceof Error) cause = cause.cause;
          response.writeHead(500).end(cause.message);
        });
    }));
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    closing.push(async () => { server.closeAllConnections(); await new Promise(resolve => server.close(resolve)); });
    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId);
    /** One server call of the run; resolves with what it was answered. */
    const call = (work: () => Promise<unknown>) => new Promise<string>((resolve, reject) => {
      const path = `/${works.size}`;
      works.set(path, async () => { await work(); });
      httpRequest({ port: (server.address() as AddressInfo).port, host: "127.0.0.1", path, headers: { authorization: `Bearer ${token}` } },
        response => { let body = ""; response.setEncoding("utf8").on("data", part => { body += part; }).on("end", () => resolve(body)); })
        .on("error", reject).end();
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
    const takeOver = async () => {
      const { stdout } = await promisify(execFile)(process.execPath, ["--import", import.meta.resolve("tsx"),
        join(import.meta.dirname, "../../__tests__/helpers/native-restart-claim-process.fork.ts")], { timeout: 60_000, maxBuffer: 16 * 1024 * 1024,
        env: { ...process.env, PEER_DATABASE_URL: temporary.connectionString, PEER_RUN_ID: runId } });
      return JSON.parse(/^PEER (.*)$/m.exec(stdout)![1]!) as { kind: string; reason?: string; controllerGeneration?: number };
    };
    const endLease = () => outside.transaction(async tx => {
      await tx.execute(sql`set local lock_timeout = '5s'`);
      await tx.update(nativeRunFinalizations).set({ leaseExpiresAt: sql`clock_timestamp()` }).where(eq(nativeRunFinalizations.runId, runId));
    });
    return { ...lease, outside, call, rowIs, renewed, takeOver, endLease };
  }
  type Run = Awaited<ReturnType<typeof liveRun>>;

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
    const run = await liveRun(), other = await agentWithSlowSetup(run);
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
});
