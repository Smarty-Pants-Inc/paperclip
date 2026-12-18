import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { and, eq, inArray, like, or, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, environments, executionWorkspaces, executionWorkspaceSnapshots,
  heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { buildSshEnvLabFixtureConfig } from "@paperclipai/adapter-utils/ssh";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import * as storageModule from "../storage/index.js";
import * as runLogModule from "./run-log-store.js";
import { objectLogFixture } from "./heartbeat/__tests__/object-log-fixture.js";
import { aiConnectionService } from "./ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "./environment-config.js";
import { secretService } from "./secrets.js";
import { heartbeatService } from "./heartbeat.js";
import { sshWorkspaceTestsSupported, useSshWorkspaceFixture } from "./__tests__/ssh-remote-workspace-fixture.js";
import request from "supertest";
import { agentWakeupRequests } from "@paperclipai/db";
import { agentRoutes } from "../routes/agents.js";
import { routeApp } from "../__tests__/helpers/route-test-harness.js";
import { ensureHumanRoleDefaultGrants } from "./principal-access-compatibility.js";

/**
 * A base preparation, through the real heartbeat over SSH: the board asks for it on a task, the run prepares the task's
 * workspace and saves it, and ends with no runtime selection and no agent turn, its writer released unchanged. The agent's
 * command is a real program that leaves a mark in the workspace if a turn ever runs.
 */
describe.skipIf(!sshWorkspaceTestsSupported)("a workspace base preparation run, through the real heartbeat over SSH", () => {
  const fixture = useSshWorkspaceFixture("base-preparation-");

  async function setup(key: string) {
    const { root, db } = fixture;
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "synthetic-base-preparation-jwt-secret");
    vi.stubEnv("AWS_EC2_METADATA_DISABLED", "true");
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, `objects-${key}`))), provider: "s3" as const };
    vi.spyOn(storageModule, "getStorageService").mockReturnValue(storage);
    vi.spyOn(runLogModule, "getRunLogStore").mockReturnValue(objectLogFixture());
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `base-user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Board user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Base preparation", issuePrefix: `BP${key}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    const account = await aiConnectionService(db).save(companyId, userId, { provider: "openai", method: "api_key", ownership: "personal",
      name: "Selected test account", apiKey: "synthetic-selected-ssh-key", agentIds: [], allAgents: true }, "synthetic-selected-ssh-key");
    const command = path.join(root, `agent-${key}`);
    await fs.writeFile(command, `#!${process.execPath}
if (process.argv.includes('--version')) { console.log('2.1.0'); process.exit(0); }
if (process.argv.includes('models')) { console.log('gpt-5.4-mini'); process.exit(0); }
require('fs').writeFileSync('agent-turn.txt', 'an agent turn ran\\n');
const emit = value => console.log(JSON.stringify(value));
emit({type:'thread.started',thread_id:'12345678-1234-4abc-9def-123456789012'});
emit({type:'item.completed',item:{type:'agent_message',text:'Worked'}});
emit({type:'turn.completed',usage:{input_tokens:1,output_tokens:1}});
`, { mode: 0o700 });
    const config = await buildSshEnvLabFixtureConfig(fixture.sshd!);
    const storedConfig = await normalizeEnvironmentConfigForPersistence({ db, companyId, environmentName: `Base SSH ${key}`,
      driver: "ssh", secretProvider: "local_encrypted", config: { ...config, useHostAuth: false } });
    const [environment] = await db.insert(environments).values({ driver: "ssh", name: `Base SSH ${key}`, config: storedConfig }).returning();
    await secretService(db).replaceSecretRefsForInstanceTarget({ targetType: "environment", targetId: environment.id },
      await collectEnvironmentSecretRefs({ db, environment: { id: environment.id, driver: "ssh", config: storedConfig } }));
    await db.insert(agents).values({ id: agentId, companyId, name: "Base worker", adapterType: "codex_local", status: "idle",
      defaultEnvironmentId: environment.id, adapterConfig: { command, engine: "cli", model: "gpt-5.4-mini", timeoutSec: 20 },
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "delegated", connectionId: account.connectionId, grantId: account.grantId } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Prepare the base", status: "todo", assigneeAgentId: agentId,
      responsibleUserId: userId, issueNumber: 1 });
    return { companyId, agentId, issueId, userId };
  }

  it("RED: a board-asked base preparation prepares and saves the workspace, then ends with no runtime selection and no agent turn", async () => {
    const { db } = fixture;
    const f = await setup("1");
    const heartbeat = heartbeatService(db);
    try {
      const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        requestedByActorType: "user", requestedByActorId: f.userId, workspaceBasePreparation: true,
        payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } } as Parameters<typeof heartbeat.wakeup>[1]);
      await heartbeat.drainActiveRunExecutions();
      const finished = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id)))[0]!;
      const [workspace] = await db.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, f.companyId),
        eq(executionWorkspaces.sourceIssueId, f.issueId)));
      const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
      const versions = workspace ? await db.select().from(executionWorkspaceSnapshots)
        .where(eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id)) : [];
      const committed = versions.filter(version => version.status === "committed");
      const workStarted = await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.runId, run!.id), or(inArray(heartbeatRunEvents.eventType, ["adapter.invoke", "adapter.progress"]),
          like(heartbeatRunEvents.eventType, "turn.%"), like(heartbeatRunEvents.eventType, "provider.%"),
          like(heartbeatRunEvents.eventType, "native.process_%"))));
      const agentTurn = authority?.location ? await fs.readFile(path.join(authority.location.remoteCwd, "agent-turn.txt"), "utf8")
        .then(() => true, () => false) : null;
      expect({ status: finished.status, error: finished.errorCode, runtimeResolved: finished.runtimeModeResolvedAt !== null,
        process: finished.processPid, workStarted: workStarted.map(event => event.type), agentTurn,
        writer: authority?.writerRunId, dirty: authority?.dirty, kept: committed.map(version => version.generation),
        holds: authority?.snapshotId === committed[0]?.id, result: finished.resultJson?.workspaceBasePreparation }).toEqual({
        status: "succeeded", error: null, runtimeResolved: false, process: null, workStarted: [], agentTurn: false,
        writer: null, dirty: false, kept: [1], holds: true,
        result: { workspaceId: workspace!.id, snapshotId: committed[0]!.id, unchanged: true } });
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 90_000);

  it("RED: a base preparation asked for by anyone but a board user is refused, and no run starts", async () => {
    const { db } = fixture;
    const f = await setup("2");
    const heartbeat = heartbeatService(db);
    const refused = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      requestedByActorType: "agent", requestedByActorId: f.agentId, workspaceBasePreparation: true,
      payload: { issueId: f.issueId, workspaceBasePreparation: true }, contextSnapshot: { issueId: f.issueId } } as Parameters<typeof heartbeat.wakeup>[1])
      .then(run => ({ run: run?.id ?? null }), (error: { status?: number }) => ({ status: error.status }));
    await heartbeat.drainActiveRunExecutions();
    expect(refused).toEqual({ status: 403 });
  }, 90_000);

  // Through the API the board uses: POST /api/agents/:id/wakeup.
  const wake = (actor: object, agentId: string, issueId: string) => request(routeApp(fixture.db, actor as never, agentRoutes))
    .post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, workspaceBasePreparation: true });
  async function settled(runId: string) {
    for (let tries = 0; tries < 300; tries += 1) {
      const [run] = await fixture.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      if (run && ["succeeded", "failed", "cancelled", "timed_out", "interrupted"].includes(run.status)) return run;
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    throw new Error("the run did not settle");
  }

  it("RED: the board's wake API takes a base preparation, and the run it starts ends after preparation with no agent turn", async () => {
    const f = await setup("3");
    const res = await wake({ type: "board", source: "local_implicit", userId: f.userId }, f.agentId, f.issueId);
    const runId = (res.body as { id?: string }).id ?? null;
    const [request_] = runId ? await fixture.db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.runId, runId)) : [];
    const run = runId ? await settled(runId) : null;
    expect({ status: res.status, flagged: request_?.payload?.workspaceBasePreparation ?? null, run: run?.status ?? null,
      prepared: Boolean(run?.resultJson?.workspaceBasePreparation), runtimeResolved: Boolean(run?.runtimeModeResolvedAt) })
      .toEqual({ status: 202, flagged: true, run: "succeeded", prepared: true, runtimeResolved: false });
  }, 90_000);

  it("RED: an agent waking itself cannot ask for a base preparation (403), and no wake is recorded", async () => {
    const f = await setup("4");
    const res = await wake({ type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId }, f.agentId, f.issueId);
    const wakes = await fixture.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.agentId));
    expect({ status: res.status, wakes: wakes.length }).toEqual({ status: 403, wakes: 0 });
  }, 90_000);

  it("RED: a base preparation on a task with a run in progress is refused (409), so it is never merged with that work", async () => {
    const f = await setup("5");
    await fixture.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running", invocationSource: "on_demand",
      contextSnapshot: { issueId: f.issueId } });
    const res = await wake({ type: "board", source: "local_implicit", userId: f.userId }, f.agentId, f.issueId);
    expect({ status: res.status, code: (res.body as { details?: { code?: string } }).details?.code ?? null })
      .toEqual({ status: 409, code: "workspace_base_preparation_task_busy" });
  }, 90_000);

  // A board session as the auth middleware makes it, for a real member of the company.
  const session = (companyId: string, userId: string, membershipRole: string) => ({ type: "board", source: "session", userId,
    companyIds: [companyId], memberships: [{ companyId, membershipRole, status: "active" }], isInstanceAdmin: false });
  async function member(companyId: string, membershipRole: string, userId = `base-${membershipRole}-${randomUUID()}`) {
    if (membershipRole !== "owner") {
      await fixture.db.insert(authUsers).values({ id: userId, name: membershipRole, email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await fixture.db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole });
    }
    await ensureHumanRoleDefaultGrants(fixture.db, { companyId, principalId: userId, membershipRole, grantedByUserId: null });
    return session(companyId, userId, membershipRole);
  }

  it("RED: a company member who is not its owner cannot ask for a base preparation (403); the owner's session can", async () => {
    const f = await setup("6");
    const operator = await wake(await member(f.companyId, "operator"), f.agentId, f.issueId);
    const wakes = await fixture.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.agentId));
    const owner = await wake(await member(f.companyId, "owner", f.userId), f.agentId, f.issueId);
    const run = (owner.body as { id?: string }).id ? await settled((owner.body as { id: string }).id) : null;
    expect({ operator: operator.status, error: (operator.body as { error?: string }).error, wakes: wakes.length, owner: owner.status,
      prepared: Boolean(run?.resultJson?.workspaceBasePreparation) }).toEqual({ operator: 403,
      error: "Only an instance admin or an owner of this company can ask for a workspace base preparation", wakes: 0, owner: 202, prepared: true });
  }, 90_000);

  // Two admissions for one task, each waiting for the task's lock, which is held here and then let go: the lock decides
  // their order, as between a person's comment and the board's click arriving together.
  async function race<A, B>(issueId: string, first: () => Promise<A>, second: () => Promise<B>) {
    let release!: () => void, locked!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const lockedNow = new Promise<void>(resolve => { locked = resolve; });
    const holder = fixture.db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
      locked();
      await released;
    });
    await lockedNow;
    const waiting = () => fixture.db.execute(sql`select count(distinct pid)::int as waiting from pg_locks where not granted`)
      .then(rows => (rows as unknown as Array<{ waiting: number }>)[0]?.waiting);
    const settle = <T>(promise: Promise<T>) => promise.then(value => ({ value }), (error: { status?: number; details?: { code?: string } }) =>
      ({ error: { status: error.status, code: error.details?.code } }));
    const a = settle(first());
    await expect.poll(waiting, { timeout: 20_000 }).toBe(1);
    const b = settle(second());
    await expect.poll(waiting, { timeout: 20_000 }).toBe(2);
    release();
    await holder;
    return [await a, await b] as const;
  }
  async function commentWake(f: { companyId: string; agentId: string; issueId: string; userId: string }, heartbeat: ReturnType<typeof heartbeatService>) {
    const [comment] = await fixture.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, body: "Please also check the build",
      authorType: "user", authorUserId: f.userId }).returning();
    return { commentId: comment!.id, wake: () => heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: comment!.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: comment!.id, wakeCommentId: comment!.id, source: "issue.comment",
        wakeReason: "issue_commented" } }) };
  }
  const commentRun = async (commentId: string) => {
    for (let tries = 0; tries < 300; tries += 1) {
      const [row] = await fixture.db.select({ runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
        .where(sql`${agentWakeupRequests.payload} ->> 'commentId' = ${commentId}`);
      if (row?.runId) return settled(row.runId);
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    throw new Error("the comment's wake never had a run");
  };

  it("RED: a base preparation that loses the task's lock to a person's comment is refused (409), never left waiting behind it", async () => {
    const f = await setup("7");
    const heartbeat = heartbeatService(fixture.db);
    const comment = await commentWake(f, heartbeat);
    try {
      const [, prep] = await race(f.issueId, comment.wake,
        () => wake({ type: "board", source: "local_implicit", userId: f.userId }, f.agentId, f.issueId));
      const waitingPreparations = await fixture.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.agentId, f.agentId), sql`${agentWakeupRequests.payload} ->> 'workspaceBasePreparation' = 'true'`));
      const commented = await commentRun(comment.commentId);
      expect({ prep: "value" in prep ? { status: prep.value.status, code: (prep.value.body as { details?: { code?: string } }).details?.code } : prep.error,
        waitingPreparations: waitingPreparations.map(row => row.status), comment: commented.status, turn: Boolean(commented.runtimeModeResolvedAt) })
        .toEqual({ prep: { status: 409, code: "workspace_base_preparation_task_busy" }, waitingPreparations: [], comment: "succeeded", turn: true });
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 120_000);

  it("RED: a person's comment that arrives behind a base preparation waits for its own run, and gets its turn after", async () => {
    const f = await setup("8");
    const heartbeat = heartbeatService(fixture.db);
    const comment = await commentWake(f, heartbeat);
    try {
      const [prep] = await race(f.issueId, () => wake({ type: "board", source: "local_implicit", userId: f.userId }, f.agentId, f.issueId),
        comment.wake);
      const prepRun = "value" in prep && (prep.value.body as { id?: string }).id ? await settled((prep.value.body as { id: string }).id) : null;
      const commented = await commentRun(comment.commentId);
      expect({ prepared: Boolean(prepRun?.resultJson?.workspaceBasePreparation), prepTurn: Boolean(prepRun?.runtimeModeResolvedAt),
        ownRun: commented.id !== prepRun?.id, comment: commented.status, turn: Boolean(commented.runtimeModeResolvedAt) })
        .toEqual({ prepared: true, prepTurn: false, ownRun: true, comment: "succeeded", turn: true });
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 120_000);

  it("RED: an API key of the company's owner or of an instance admin cannot ask for a base preparation (403); only a signed-in session can", async () => {
    const f = await setup("9");
    const key = (isInstanceAdmin: boolean) => ({ type: "board", source: "board_key", userId: f.userId, companyIds: [f.companyId],
      memberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin,
      keyId: randomUUID(), keyCompanyId: isInstanceAdmin ? null : f.companyId, keyScopes: null });
    await ensureHumanRoleDefaultGrants(fixture.db, { companyId: f.companyId, principalId: f.userId, membershipRole: "owner", grantedByUserId: null });
    const owners = await wake(key(false), f.agentId, f.issueId);
    const admins = await wake(key(true), f.agentId, f.issueId);
    const wakes = await fixture.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.agentId));
    const refused = "A workspace base preparation is asked for from a signed-in session, not an API key";
    expect({ owners: [owners.status, (owners.body as { error?: string }).error], admins: [admins.status, (admins.body as { error?: string }).error],
      wakes: wakes.length }).toEqual({ owners: [403, refused], admins: [403, refused], wakes: 0 });
  }, 90_000);

  it("RED: an agent waking itself by the task's key alone never joins a queued base preparation: it gets its own run", async () => {
    const f = await setup("10");
    // The agent runs one task at a time and is busy with another, so the preparation's run waits in the queue.
    const [agent] = await fixture.db.select({ runtimeConfig: agents.runtimeConfig }).from(agents).where(eq(agents.id, f.agentId));
    await fixture.db.update(agents).set({ runtimeConfig: { ...(agent!.runtimeConfig as Record<string, unknown>), heartbeat: { maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, f.agentId));
    const otherIssueId = randomUUID();
    await fixture.db.insert(issues).values({ id: otherIssueId, companyId: f.companyId, title: "Other work", status: "in_progress",
      assigneeAgentId: f.agentId, responsibleUserId: f.userId, issueNumber: 2 });
    await fixture.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running", invocationSource: "on_demand",
      startedAt: new Date(), contextSnapshot: { issueId: otherIssueId, taskKey: otherIssueId } });
    const prep = await wake({ type: "board", source: "local_implicit", userId: f.userId }, f.agentId, f.issueId);
    const prepRunId = (prep.body as { id?: string }).id ?? null;
    // The agent's own wake names the task only by its key (the issue's id), with no issue.
    const self = await request(routeApp(fixture.db, { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId } as never, agentRoutes))
      .post(`/api/agents/${f.agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { taskKey: f.issueId } });
    const [prepRun] = prepRunId ? await fixture.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, prepRunId)) : [];
    const bound = prepRunId ? await fixture.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.runId, prepRunId)) : [];
    expect({ prep: prep.status, prepQueued: prepRun?.status, self: self.status, ownRun: Boolean((self.body as { id?: string }).id)
      && (self.body as { id?: string }).id !== prepRunId, boundToPreparation: bound.length })
      .toEqual({ prep: 202, prepQueued: "queued", self: 202, ownRun: true, boundToPreparation: 1 });
  }, 90_000);

  const owner = (f: { userId: string }) => ({ type: "board", source: "local_implicit", userId: f.userId });
  const code = (res: { body: unknown }) => (res.body as { details?: { code?: string } }).details?.code ?? null;

  it("RED: a base preparation naming another company's task learns nothing of it: busy and idle answer alike, never 409", async () => {
    const f = await setup("11");
    const other = await setup("12");
    const idleIssueId = randomUUID();
    await fixture.db.insert(issues).values({ id: idleIssueId, companyId: other.companyId, title: "Idle elsewhere", status: "todo",
      assigneeAgentId: other.agentId, responsibleUserId: other.userId, issueNumber: 2 });
    await fixture.db.insert(heartbeatRuns).values({ companyId: other.companyId, agentId: other.agentId, status: "running",
      invocationSource: "on_demand", contextSnapshot: { issueId: other.issueId } });
    const busy = await wake(owner(f), f.agentId, other.issueId);
    const idle = await wake(owner(f), f.agentId, idleIssueId);
    expect({ busy: [busy.status, code(busy)], same: busy.status === idle.status && code(busy) === code(idle) })
      .toEqual({ busy: [idle.status, code(idle)], same: true });
    expect(busy.status).not.toBe(409);
  }, 90_000);

  it("RED: a base preparation on a task the system owes a continuation is refused (409), so it never takes that delivery", async () => {
    const f = await setup("13");
    const sourceRunId = randomUUID();
    await fixture.db.insert(heartbeatRuns).values({ id: sourceRunId, companyId: f.companyId, agentId: f.agentId, status: "failed",
      invocationSource: "on_demand", contextSnapshot: { issueId: f.issueId }, finishedAt: new Date() });
    // A person's Retry recorded a fresh continuation, resolved and not yet delivered: no wake or run is open for it.
    await fixture.db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `fresh:${sourceRunId}`, status: "resolved", outcome: "restored",
      ownerType: "system", nextAction: "Continuing", resolvedAt: new Date(),
      evidence: { runId: sourceRunId, continuationDelivery: "pending", executionReconciliation: { runId: sourceRunId } } });
    const res = await wake(owner(f), f.agentId, f.issueId);
    const runs = await fixture.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId));
    expect({ status: res.status, code: code(res), runs: runs.length }).toEqual({ status: 409, code: "workspace_base_preparation_task_busy", runs: 1 });
  }, 90_000);

  it("RED: a base preparation asked for together with a person's comment is refused (422): the comment is never counted delivered", async () => {
    const f = await setup("14");
    const [comment] = await fixture.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, body: "Please check the build",
      authorType: "user", authorUserId: f.userId }).returning();
    const res = await request(routeApp(fixture.db, owner(f) as never, agentRoutes)).post(`/api/agents/${f.agentId}/wakeup`)
      .send({ source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: f.issueId, commentId: comment!.id },
        workspaceBasePreparation: true });
    const runId = (res.body as { id?: string }).id;
    if (runId) await settled(runId);
    const wakes = await fixture.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.agentId));
    expect({ status: res.status, code: code(res), wakes: wakes.length }).toEqual({ status: 422, code: "workspace_base_preparation_mixed_input", wakes: 0 });
  }, 90_000);

  it("RED: a base preparation on a parked (blocked) task leaves it blocked: no checkout, and no work follows", async () => {
    const f = await setup("15");
    await fixture.db.update(issues).set({ status: "blocked" }).where(eq(issues.id, f.issueId));
    const res = await wake(owner(f), f.agentId, f.issueId);
    const run = (res.body as { id?: string }).id ? await settled((res.body as { id: string }).id) : null;
    const [task] = await fixture.db.select({ status: issues.status, checkoutRunId: issues.checkoutRunId }).from(issues).where(eq(issues.id, f.issueId));
    expect({ prepared: Boolean(run?.resultJson?.workspaceBasePreparation), status: task!.status, checkout: task!.checkoutRunId })
      .toEqual({ prepared: true, status: "blocked", checkout: null });
  }, 90_000);

  it("RED: a system successor that copied a base preparation's context never runs a turn, and is not retried", async () => {
    const f = await setup("16");
    const heartbeat = heartbeatService(fixture.db);
    try {
      const res = await wake(owner(f), f.agentId, f.issueId);
      const prep = await settled((res.body as { id: string }).id);
      // The successor an automatic retry makes: a system wake and a queued run that copy the preparation's context.
      const successorId = randomUUID(), wakeId = randomUUID();
      await fixture.db.insert(agentWakeupRequests).values({ id: wakeId, companyId: f.companyId, agentId: f.agentId, source: "automation",
        triggerDetail: "system", reason: "transient_failure_retry", status: "queued", runId: successorId,
        payload: { issueId: f.issueId, retryOfRunId: prep.id } });
      await fixture.db.insert(heartbeatRuns).values({ id: successorId, companyId: f.companyId, agentId: f.agentId, status: "queued",
        invocationSource: "automation", triggerDetail: "system", wakeupRequestId: wakeId, retryOfRunId: prep.id, scheduledRetryAttempt: 1,
        scheduledRetryReason: "transient_failure", contextSnapshot: { ...(prep.contextSnapshot as Record<string, unknown>),
          wakeReason: "transient_failure_retry", retryOfRunId: prep.id } });
      await heartbeat.resumeQueuedRuns();
      const successor = await settled(successorId);
      await heartbeat.drainActiveRunExecutions();
      const retries = await fixture.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, successorId));
      expect({ turn: Boolean(successor.runtimeModeResolvedAt), status: successor.status, retries: retries.length })
        .toEqual({ turn: false, status: "failed", retries: 0 });
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 120_000);

  it("RED: a Stop recorded while the base preparation saves (requested, not yet cancelled) is never overwritten by its success", async () => {
    const f = await setup("17");
    const heartbeat = heartbeatService(fixture.db);
    // The barrier, in the database: when a base preparation's final save records its operation, a person's Stop commits its
    // request on the run in that same moment, as the Stop's first transaction does (person-stop-before-turn.ts), before
    // any cancellation. The preparation then finishes its save and writes its end.
    await fixture.db.execute(sql.raw(`
      create or replace function base_preparation_stop_barrier() returns trigger language plpgsql as $$
      begin
        if new.phase = 'remote_workspace_snapshot' and new.metadata->>'boundary' = 'final' and exists (select 1 from heartbeat_runs r
          where r.id = new.heartbeat_run_id and r.context_snapshot->>'workspaceBasePreparation' = 'true' and r.status = 'running') then
          update heartbeat_runs set result_json = coalesce(result_json, '{}'::jsonb) || jsonb_build_object('startupCancellation',
            jsonb_build_object('requestedAt', now()::text, 'beforeNativeSelection', false), 'cancelledByActorType', 'user',
            'cancelledByUserId', '${f.userId}') where id = new.heartbeat_run_id;
        end if;
        return new;
      end $$;
      drop trigger if exists base_preparation_stop_barrier on workspace_operations;
      create trigger base_preparation_stop_barrier after insert on workspace_operations
        for each row execute function base_preparation_stop_barrier();`));
    try {
      const res = await wake(owner(f), f.agentId, f.issueId);
      const runId = (res.body as { id: string }).id;
      await heartbeat.drainActiveRunExecutions();
      for (let tries = 0; tries < 100; tries += 1) {
        const [current] = await fixture.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        if (current?.status !== "queued" && current?.status !== "running") break;
        await new Promise(resolve => setTimeout(resolve, 100));
      }
      const [run] = await fixture.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [request_] = await fixture.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, runId));
      process.stdout.write(`BASE_PREP_STOP ${JSON.stringify({ status: run!.status, error: run!.errorCode, wake: request_?.status })}\n`);
      expect({ succeeded: run!.status === "succeeded", stopKept: Boolean(run!.resultJson?.startupCancellation),
        successRecorded: Boolean(run!.resultJson?.workspaceBasePreparation), wakeCompleted: request_?.status === "completed" })
        .toEqual({ succeeded: false, stopKept: true, successRecorded: false, wakeCompleted: false });
    } finally {
      await fixture.db.execute(sql.raw("drop trigger if exists base_preparation_stop_barrier on workspace_operations"));
      await heartbeat.drainActiveRunExecutions();
    }
  }, 120_000);
});
