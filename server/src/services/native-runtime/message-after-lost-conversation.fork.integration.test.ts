// Fork: a person's message comes after a failed start, or waits behind one, and the saved conversation can't go on for it. It is answered in a
// new conversation, once, and nobody has to write again or press Retry. Where that conversation can go on, it does. Where another one has taken
// its place, the start is refused and leaves that one alone. Real queue, routes, worker, PostgreSQL, object store, executor and Runner; only
// the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, heartbeatRuns, issueComments, issues, nativeHarnessBackups,
  nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { nativeStartsFixture } from "../../__tests__/helpers/native-starts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { agentService } from "../agents.js";
import { aiConnectionService } from "../ai-connections.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { secretService } from "../secrets.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", MORE = "And check May, please.", THOUGHT = "The plum ledger looks wrong.";
type Call = (plugin: string, method: string, params: Record<string, any>, ...rest: unknown[]) => Promise<unknown>;

describeEmbeddedPostgres("a person's message when the saved conversation can't go on", () => {
  const fixture = nativeStartsFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
  });
  afterEach(async () => { await t?.close(); });

  const provider = () => t.pluginWorkerManager as unknown as { call: Call };
  const ofTask = () => sql`${agentTaskSessions.companyId} = ${t.companyId} and ${agentTaskSessions.agentId} = ${t.agentId} and ${agentTaskSessions.taskKey} = ${t.issueId}`;
  const saved = () => t.db.select({ id: agentTaskSessions.id, lastRunId: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(ofTask());
  /** Somebody presses Reset Sessions. `replaced`: and another record comes in its place. */
  async function reset(replaced = false) {
    const [row] = await t.db.select().from(agentTaskSessions).where(ofTask());
    expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    if (replaced) await t.db.insert(agentTaskSessions).values({ ...row!, id: randomUUID(), createdAt: new Date(), updatedAt: new Date() });
    return saved();
  }
  async function setAgent(patch: (agent: typeof agents.$inferSelect) => Record<string, unknown>) {
    const [agent] = await t.db.select().from(agents).where(and(eq(agents.companyId, t.companyId), eq(agents.id, t.agentId)));
    await agentService(t.db).update(t.agentId, patch(agent!));
  }

  async function post(userId: string, path: "comments" | "retry", body: Record<string, unknown>) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const known = (await t.runs()).length, response = await request(app).post(`/api/issues/${t.issueId}/${path}`).send(body);
    expect(response.status, response.body.error).toBeLessThan(300);
    return { id: response.body.id as string, started: () => expect.poll(async () => (await t.runs()).length, { timeout: 20_000 }).toBeGreaterThan(known) };
  }

  /** One finished turn, saved. */
  async function firstTurn() {
    await t.thinkOnNextTurn(THOUGHT);
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(and(eq(nativeHarnessBackups.companyId, t.companyId), eq(nativeHarnessBackups.issueId, t.issueId)))).map(row => row.status), { timeout: 60_000 }).toContain("current");
    return first!;
  }
  const closeWarm = () => closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });

  /** The server's own work, one minute of stored time after the other. `files`: the worker that gives a set-aside sandbox back comes by too. */
  async function minutes(until: () => Promise<boolean>, files = true) {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (const end = Date.now() + 120_000; Date.now() < end && !await until();) {
      await expect.poll(async () => (await t.holds()).some(hold => readSystemRecovery(hold.evidence)?.state === "running"), { timeout: 60_000 }).toBe(false);
      await expect.poll(() => advanceStoredTime(t.db, 60_000).then(() => true, () => false), { timeout: 20_000 }).toBe(true);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      if (files) await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.drain();
    }
    expect(await until(), JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode, run.error]))).toBe(true);
  }

  /** A start of the first person falls before its turn, and `writer`'s message waits behind it. The worker that settles that start's files is about
   * to give its release, the server's own, and is held there. So the recovery pass meets the message first and ties the saved conversation to it. */
  async function waitingMessage(beforeTheyWrite: () => Promise<unknown> = async () => undefined) {
    const first = await firstTurn();
    let refused = false;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && !refused && (refused = true);
    await t.say(WORDS, { refreshTools: true });
    const failed = (await t.drain())[1]!;
    expect(failed).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId });
    await beforeTheyWrite();
    const { id } = await post(t.owner, "comments", { body: MORE });
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    let atRelease!: () => void, go!: () => void, released = 0;
    const reached = new Promise<void>(resolve => { atRelease = resolve; }), free = new Promise<void>(resolve => { go = resolve; }), work: Promise<void>[] = [];
    const heldRelease = async (...run: Parameters<typeof t.heartbeat.resumeRemoteStopComments>) => {
      atRelease();
      await free;
      await t.heartbeat.resumeRemoteStopComments(...run);
      released++;
    };
    const decision = async () => (await t.holds()).find(hold => hold.evidence.freshContinuation)?.evidence.freshContinuation;
    for (let n = 1; n <= 12 && !await decision(); n++) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.runId} = ${failed.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      work.push(...await reconcileRetainedWorkspaces(t.db, runtime, heldRelease, true) ?? []);
      await Promise.race([reached, Promise.all(work)]);
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + n * 5 * 60_000));
    }
    expect(await decision()).toMatchObject({ delivery: "saved_input", session: "kept", preTurnWriter: { sessionId: first.nativeSessionId } });
    const sweep = () => t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    return { first, sweep,
      /** Both releases run to their end: the sweep's, and the worker's while that run starts. */
      async letGo() {
        go();
        await Promise.all(work);
        expect(released, "the worker's own release has run to its end").toBeGreaterThan(0);
        await t.drain();
        await sweep();
        const [message] = await t.db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.companyId} = ${t.companyId} and ${agentWakeupRequests.payload}->>'commentId' = ${id}`);
        return { runs: await t.drain(), message };
      } };
  }

  /** The replies a person sees on the task, run by run. */
  async function replies() {
    const comments = await t.db.select({ runId: issueComments.createdByRunId }).from(issueComments).where(and(eq(issueComments.companyId, t.companyId),
      eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "agent")));
    return (await t.runs()).map(run => comments.filter(comment => comment.runId === run.id).length);
  }
  async function expectAnsweredAnew(first: typeof heartbeatRuns.$inferSelect, reason: string, person = t.owner) {
    const runs = await t.runs(), answer = runs.at(-1)!, prompt = (await t.turns()).at(-1)!;
    expect(answer, answer.error ?? "the answer").toMatchObject({ status: "succeeded", responsibleUserId: person });
    expect(answer.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(MORE), "the message reaches the model once").toBe(1);
    expect(prompt.text).toContain(MORE);
    expect(prompt.before, "a new conversation").toBe(0);
    expect(prompt.text, "what only the first conversation's model had").not.toContain(THOUGHT);
    expect(await replies(), "one reply for each finished turn, none for a failed start").toEqual(runs.map(run => run.status === "succeeded" ? 1 : 0));
    const [task] = await t.db.select({ status: issues.status }).from(issues).where(and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId)));
    expect(task!.status).toBe("done");
    // The reason is written beside the run, a moment later.
    await expect.poll(async () => (await t.db.select({ body: issueComments.body, metadata: issueComments.metadata }).from(issueComments).where(sql`${issueComments.companyId} = ${t.companyId}
      and ${issueComments.issueId} = ${t.issueId} and ${issueComments.metadata}->>'sourceRunId' = ${answer.id} and ${issueComments.presentation}->>'kind' = 'system_notice'`))
      .map(notice => [notice.body, JSON.stringify(notice.metadata)]), { timeout: 15_000, message: "the person reads that a new conversation began, and why" })
      .toEqual([[expect.stringContaining("New session"), expect.stringContaining(reason)]]);
  }

  const anotherAccount = async (name: string) => {
    const apiKey = `made-up-${randomUUID()}`;
    const { connectionId, grantId } = await aiConnectionService(t.db).save(t.companyId, t.owner, { provider: "openai", method: "api_key", ownership: "shared", name, apiKey,
      agentIds: [t.agentId], allAgents: false, routing: { kind: "gateway", protocol: "chat", auth: "bearer", baseUrl: "https://gateway.example.test/v1", models: [] } }, apiKey);
    return () => setAgent(agent => ({ runtimeConfig: { ...agent.runtimeConfig, aiConnection: { provider: "openai", method: "api_key", mode: "shared", connectionId, grantId } } }));
  };

  boxIt.each(["the agent's AI provider changed before they wrote", "the agent's AI account changed while it waited", "somebody reset the conversation while it waited",
    "somebody reset the conversation while the new one opened", "the server had closed the conversation"] as const)("answers a waiting message when %s", async what => {
    let use = async () => undefined as unknown;
    if (what.includes("account")) { await (await anotherAccount("Account one"))(); use = await anotherAccount("Account two"); }
    const toAnother = () => setAgent(agent => ({ adapterConfig: { ...agent.adapterConfig, model: "other/second" } }));
    const { first, sweep, letGo } = await waitingMessage(what.includes("provider") || what.includes("opened") ? toAnother : undefined);
    if (what.includes("account")) await use();
    if (what.endsWith("while it waited") && what.includes("reset")) expect(await reset()).toEqual([]);
    // As a server left it that had planned its own next try, before a start that fell stopped writing itself down as the last turn.
    if (what.includes("closed")) await t.db.update(heartbeatRuns).set({ resultJson: { ...first.resultJson, freshContinuationSupersededAt: new Date().toISOString() } })
      .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, first.id)));
    const start = what.includes("opened") ? await t.pauseNextOpening() : null;
    await sweep();
    if (start) {
      await expect.poll(start.reached, { timeout: 60_000 }).toBe(true);
      expect(await reset()).toEqual([]);
      await start.letGo();
    }
    const { runs, message } = await letGo();
    expect(runs).toHaveLength(3);
    expect(message).toMatchObject({ status: "completed", runId: runs.at(-1)!.id });
    await expectAnsweredAnew(first, what.includes("account") ? "the AI account's credential changed" : what.endsWith("while it waited") ? "no saved conversation was found for this task"
      : what.includes("closed") ? "the saved conversation could not be continued" : "the agent now uses another AI provider");
    expect(await saved()).toMatchObject([{ lastRunId: runs.at(-1)!.id }]);
  }, 180_000);

  boxIt.each(["is unchanged", "was replaced meanwhile"] as const)("the message's own start fails too, and the server's next try finds that the record %s", async record => {
    const { first, sweep, letGo } = await waitingMessage(() => setAgent(agent => ({ adapterConfig: { ...agent.adapterConfig, model: "other/second" } })));
    let refusals = 1;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && refusals > 0 && refusals-- > 0;
    await sweep();
    const failed = (await letGo()).runs[2]!;
    expect(failed.error, "it fell before its turn, and was not refused").toContain("Boat signed upload failed");
    const current = record === "is unchanged" ? null : await reset(true);
    await minutes(async () => ["succeeded", "failed"].includes((await t.runs())[3]?.status ?? ""));
    if (!current) return void await expectAnsweredAnew(first, "the saved conversation could not be continued");
    expect((await t.runs())[3]).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
    expect(await t.heard(MORE), "the message reached no model").toBe(0);
    expect(await saved(), "the record is as the change left it").toEqual(current);
  }, 240_000);

  boxIt("answers a second person's first Retry of their own start that got no sandbox", async () => {
    const second = randomUUID(), secrets = secretService(t.db);
    await t.db.insert(authUsers).values({ id: second, name: "Second", email: `${second}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: second, principalType: "user", status: "active", membershipRole: "owner" });
    const definition = await secrets.createUserSecretDefinition(t.companyId, { key: "mail_token", name: "Mail", provider: "local_encrypted" });
    for (const person of [t.owner, second]) await secrets.createCurrentUserSecretValue(t.companyId, person, { definitionId: definition.id, value: `made-up-${randomUUID()}` });
    await setAgent(agent => ({ adapterConfig: { ...agent.adapterConfig, env: { MAIL_TOKEN: { type: "user_secret_ref", key: "mail_token", version: "latest", required: true } } } }));
    const first = await firstTurn();
    await closeWarm();
    const manager = provider(), call = manager.call;
    manager.call = async (plugin, method, params, ...rest) => {
      if (["environmentResumeLease", "environmentAcquireLease"].includes(method)) throw new JsonRpcCallError({ code: -32000, message: "Boat refused: the sandbox is not available" });
      return call(plugin, method, params, ...rest);
    };
    await (await post(second, "comments", { body: MORE })).started();
    const failed = (await t.drain())[1]!;
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed", responsibleUserId: second });
    manager.call = call;
    await (await post(second, "retry", { observedRunId: failed.id, idempotencyKey: randomUUID() })).started();
    expect(await t.drain()).toHaveLength(3);
    await expectAnsweredAnew(first, "another person works on this task now", second);
  }, 180_000);

  // The agent works elsewhere, so the Retry waits in line. Its start failed before any Runner was there: only the server's record of the setup proves it.
  boxIt.each(["nothing changed", "somebody reset the conversation"] as const)("answers a person's own Retry of a start that got no sandbox when %s while it was in line", async what => {
    const first = await firstTurn(), busy = randomUUID();
    await closeWarm();
    const manager = provider(), call = manager.call;
    manager.call = async (plugin, method, params, ...rest) => {
      if (["environmentResumeLease", "environmentAcquireLease"].includes(method)) throw new JsonRpcCallError({ code: -32000, message: "Boat refused: the sandbox is not available" });
      return call(plugin, method, params, ...rest);
    };
    await (await post(t.owner, "comments", { body: MORE })).started();
    const failed = (await t.drain())[1]!;
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed" });
    manager.call = call;
    await setAgent(agent => ({ runtimeConfig: { ...agent.runtimeConfig, heartbeat: { maxConcurrentRuns: 1 } } }));
    await t.db.insert(issues).values({ id: busy, companyId: t.companyId, title: "Elsewhere", status: "in_progress", priority: "medium", assigneeAgentId: t.agentId,
      responsibleUserId: t.owner, createdByUserId: t.owner });
    await t.waitForInput();
    t.workOn(busy);
    await t.say("Work elsewhere.");
    t.workOn(t.issueId);
    await expect.poll(() => t.heard("Work elsewhere."), { timeout: 60_000 }).toBe(1);
    await post(t.owner, "retry", { observedRunId: failed.id, idempotencyKey: randomUUID() });
    expect((await t.runs()).at(-1)).toMatchObject({ status: "queued", contextSnapshot: { preTurnRetrySession: { personRetry: true, failedStartId: failed.id } } });
    if (what !== "nothing changed") expect(await reset()).toEqual([]);
    await t.releaseAnswer();
    const answer = (await t.drain()).at(-1)!;
    expect(answer, answer.error ?? "the answer").toMatchObject({ status: "succeeded", responsibleUserId: t.owner });
    expect(answer.nativeSessionId === first.nativeSessionId, "the conversation that was reset is over").toBe(what === "nothing changed");
    expect(await t.heard(MORE)).toBe(1);
    expect((await t.turns()).at(-1)!.before).toBe(what === "nothing changed" ? 1 : 0);
  }, 180_000);

  // Another task works in the same folder, so the Retry has to wait. That wait is over before the server has looked at the saved conversation.
  boxIt.each(["nothing else changed", "the agent's AI provider changed meanwhile", "another person wrote meanwhile"] as const)(
    "answers a person's Retry that waited for its folder when %s", async what => {
    const first = await firstTurn(), elsewhere = randomUUID(), holder = randomUUID();
    await closeWarm();
    const manager = provider(), call = manager.call;
    manager.call = async (plugin, method, params, ...rest) => {
      if (["environmentResumeLease", "environmentAcquireLease"].includes(method)) throw new JsonRpcCallError({ code: -32000, message: "Boat refused: the sandbox is not available" });
      return call(plugin, method, params, ...rest);
    };
    await (await post(t.owner, "comments", { body: MORE })).started();
    const failed = (await t.drain())[1]!;
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed" });
    manager.call = call;
    const [task] = await t.db.select().from(issues).where(and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId)));
    await t.db.insert(issues).values({ id: elsewhere, companyId: t.companyId, title: "Elsewhere", status: "in_progress", priority: "medium", assigneeAgentId: t.agentId,
      responsibleUserId: t.owner, createdByUserId: t.owner, executionWorkspaceId: task!.executionWorkspaceId });
    await t.db.insert(heartbeatRuns).values({ id: holder, companyId: t.companyId, agentId: t.agentId, issueId: elsewhere, status: "running", startedAt: new Date(),
      lastOutputAt: new Date(), contextSnapshot: { issueId: elsewhere } });
    const ofThisTask = async () => (await t.runs()).filter(run => run.id !== holder);
    await (await post(t.owner, "retry", { observedRunId: failed.id, idempotencyKey: randomUUID() })).started();
    await t.drain();
    const [waited, next] = (await ofThisTask()).slice(2);
    expect(waited).toMatchObject({ status: "cancelled", errorCode: "workspace_busy" });
    expect(next).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "workspace_busy" });
    if (what.includes("provider")) await setAgent(agent => ({ adapterConfig: { ...agent.adapterConfig, model: "other/second" } }));
    if (what.includes("person")) {
      const second = randomUUID();
      await t.db.insert(authUsers).values({ id: second, name: "Second", email: `${second}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: second, body: "The cedar ledger is done." });
    }
    await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, holder)));
    await t.heartbeat.promoteDueScheduledRetries(new Date(next!.scheduledRetryAt!.getTime() + 1));
    await expect.poll(async () => { await t.drain(); return ["succeeded", "failed"].includes((await ofThisTask()).at(-1)!.status); }, { timeout: 60_000, interval: 1_000 }).toBe(true);
    const answer = (await ofThisTask()).at(-1)!;
    expect(answer, answer.error ?? "the answer").toMatchObject({ id: next!.id, status: "succeeded", responsibleUserId: t.owner });
    expect(answer.nativeSessionId === first.nativeSessionId).toBe(what.startsWith("nothing"));
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, what.startsWith("nothing") ? 1 : 0]);
    expect(await t.heard(MORE), "the message reaches the model once").toBe(1);
  }, 180_000);

  boxIt("goes on in the same conversation when nothing changed", async () => {
    const { first, sweep, letGo } = await waitingMessage();
    await sweep();
    const { runs } = await letGo();
    expect(runs).toHaveLength(3);
    expect(runs.at(-1), runs.at(-1)!.error ?? "the answer").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), "each turn knew every turn before it").toEqual([0, 1]);
    expect(await t.heard(MORE)).toBe(1);
    expect(await replies()).toEqual([1, 0, 1]);
  }, 180_000);

  boxIt.each(["while it waited", "while the new one opened"] as const)("doesn't start over another conversation that came in the place of the saved one %s", async when => {
    const { sweep, letGo } = await waitingMessage(() => setAgent(agent => ({ adapterConfig: { ...agent.adapterConfig, model: "other/second" } })));
    let current = when === "while it waited" ? await reset(true) : null;
    const start = current ? null : await t.pauseNextOpening();
    await sweep();
    if (start) {
      await expect.poll(start.reached, { timeout: 60_000 }).toBe(true);
      current = await reset(true);
      await start.letGo();
    }
    const { runs } = await letGo();
    expect(runs).toHaveLength(3);
    expect(runs.at(-1)).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
    expect(await t.heard(MORE), "the message reached no model").toBe(0);
    expect(await replies()).toEqual([1, 0, 0]);
    expect(await saved(), "the record is as the change left it").toEqual(current);
  }, 180_000);
});
