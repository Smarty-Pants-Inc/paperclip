// Fork: a message that waited behind a failed start is answered once, also where its run needs a new conversation. That run may replace
// only the saved record the message waited for, and so may every further try that the server makes by itself. Real queue, workers,
// PostgreSQL, executor and Runner; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeEach, expect } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeHarnessBackups,
  nativeRunFinalizations } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { agentService } from "../agents.js";
import { aiConnectionService } from "../ai-connections.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { secretService } from "../secrets.js";
import { requestTaskRetry } from "../task-retry.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { materializeNativeProviderCapacityRetry } from "./native-provider-capacity-retry.js";
import { carryReplacedSession } from "./pre-turn-session.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
/** Why the message's run does not go on in the saved conversation. "the same": it does. */
type Settings = "an own secret" | "the account rule" | "a rule that applies since" | "the same";
type Change = "unchanged" | "reset" | "replaced" | "written by another run";
const DRAFT = "The blueberry draft is provisional.", REPLY = "The review is complete.", FIRST = "Check April too.", WAITING = "Check the next month too.", THOUGHT = "The plum ledger looks wrong.";

/** Something that one side waits for and the other lets happen. */
function event() {
  let happens!: () => void;
  const happened = new Promise<void>(resolve => { happens = resolve; });
  return { happens, happened };
}

describeEmbeddedPostgres("a message that waits behind a failed start and needs a new conversation", () => {
  const wait = { ...onlyCopyWait };
  Object.assign(onlyCopyWait, { ms: 3_000, everyMs: 1_000 });
  afterAll(() => { Object.assign(onlyCopyWait, wait); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  afterEach(async () => { await t?.close(); });
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a company. What an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(and(eq(agents.companyId, t.companyId), ne(agents.id, t.agentId)));
    await t.db.update(issues).set({ status: "cancelled", cancelledAt: new Date() }).where(and(eq(issues.companyId, t.companyId), ne(issues.id, t.issueId)));
    resetBacklogContinuationPacingForTests(t.db);
  });

  /** The message waits, bound to the saved record: the recovery pass met it before the worker that settled the failed start's files gave
   * its release. That release is the server's own, held here until `workerReleases`. */
  async function waiting(settings: Settings = "an own secret", ownTurnBefore = false) {
    const { db, companyId, agentId, issueId, heartbeat } = t, writer = randomUUID();
    await db.insert(authUsers).values({ id: writer, name: "Writer", email: `${writer}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: writer, principalType: "user", status: "active", membershipRole: "owner" });
    const secrets = secretService(db), name = `mail_${writer.slice(0, 8)}`, since = settings === "a rule that applies since";
    const giveSecret = async (...users: string[]) => {
      const { id } = await secrets.createUserSecretDefinition(companyId, { key: name, name, provider: "local_encrypted" });
      for (const user of users) await secrets.createCurrentUserSecretValue(companyId, user, { definitionId: id, value: `made-up-${randomUUID()}` });
    };
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    if (settings === "an own secret") {
      await giveSecret(t.owner, writer);
      await agentService(db).update(agentId, { adapterConfig: { ...agent!.adapterConfig,
        env: { MAIL_TOKEN: { type: "user_secret_ref", key: name, version: "latest", required: true } } } });
    } else if (settings !== "the same") {
      if (!since) await giveSecret(t.owner, writer);
      const key = `made-up-${randomUUID()}`;
      const account = await aiConnectionService(db).save(companyId, t.owner, { provider: "openai", method: "api_key", ownership: "shared",
        name: "The company's account", apiKey: key, agentIds: [agentId], allAgents: false,
        routing: { kind: "gateway", protocol: "chat", auth: "bearer", baseUrl: "https://gateway.example.test/v1", models: [] } }, key);
      await agentService(db).update(agentId, { runtimeConfig: { ...agent!.runtimeConfig, aiConnection: { provider: "openai", method: "api_key",
        mode: "shared", connectionId: account.connectionId, grantId: account.grantId } } });
    }
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: req.get("x-user")!, companyIds: [companyId] }; next(); });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const post = async (user: string, what: "comments" | "retry", body: Record<string, unknown>) => {
      const res = await request(app).post(`/api/issues/${issueId}/${what}`).set("x-user", user).send(body);
      expect(res.status, res.body.error).toBeLessThan(300);
      return res.body.id as string;
    };
    const savedTurn = async (run: { id: string }) => expect.poll(async () => (await db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.runId, run.id)))).map(row => row.status), { timeout: 15_000 }).toContain("current");

    t.provider.reopenRecordedFolder = true;
    await t.writeMonthOnNextTurn();
    await t.thinkOnNextTurn(THOUGHT);
    if (!ownTurnBefore) await t.answerOnNextTurn(DRAFT, REPLY);
    let own: typeof agentTaskSessions.$inferSelect | undefined;
    if (ownTurnBefore) {
      await post(writer, "comments", { body: "Check January first." });
      await expect.poll(async () => (await t.runs()).length).toBe(1);
      const [turn] = await t.drain();
      expect(turn, turn!.error ?? "the writer's own turn").toMatchObject({ status: "succeeded", responsibleUserId: writer });
      await savedTurn(turn!);
      [own] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.taskKey, issueId)));
      await t.say("Check March.");
    }
    const first = (own ? await t.drain() : await t.wake()).at(-1);
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    expect(first!.nativeSessionId).not.toBe((own?.sessionParamsJson as { sessionId?: string } | undefined)?.sessionId);
    await savedTurn(first!);
    if (since) {
      // The rule does not apply yet, so this message still goes on in the saved conversation.
      await post(writer, "comments", { body: "Check February first." });
      await expect.poll(async () => (await t.runs()).length).toBe(2);
      const turn = (await t.drain())[1]!;
      expect(turn, turn.error ?? "second turn").toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
      await savedTurn(turn);
    }
    const turns = since || own ? 2 : 1;
    let uploads = 1;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && uploads > 0 && uploads-- > 0;
    await t.say(FIRST, { refreshTools: true });
    const failed = (await t.drain())[turns]!;
    expect(failed).toMatchObject({ status: "failed", nativeSessionId: first!.nativeSessionId });
    const sent = await post(writer, "comments", { body: WAITING });
    const message = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId)))).find(wake => wake.payload?.commentId === sent);
    await expect.poll(async () => (await message())?.status).toBe("deferred_issue_execution");

    const reached = event(), go = event(), work: Promise<void>[] = [];
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: t.pluginWorkerManager });
    /** The server's periodic work, with every wait it recorded already over. */
    let passes = 0;
    const settle = async (release: typeof heartbeat.resumeRemoteStopComments, wholeWork: (files: Promise<void>[]) => Promise<unknown>) => {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1000) }).where(and(eq(nativeRunFinalizations.companyId, companyId),
        eq(nativeRunFinalizations.phase, "retryable_failure")));
      await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      // The failed start ends first, so that the worker takes its files.
      if (release !== heartbeat.resumeRemoteStopComments) await heartbeat.drainActiveRunExecutions();
      await heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId });
      await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await wholeWork(await reconcileRetainedWorkspaces(db, runtime, release, true) ?? []);
      const now = new Date(Date.now() + ++passes * 5 * 60_000);
      await settleUnrecoverableExecutions(db, now);
      return now;
    };
    const decision = async () => (await t.holds()).find(hold => hold.evidence.freshContinuation)?.evidence.freshContinuation;
    for (let n = 0; n < 12 && !await decision(); n++) await settle(async (...run) => {
      reached.happens();
      await go.happened;
      await heartbeat.resumeRemoteStopComments(...run);
    }, files => Promise.race([reached.happened, Promise.all((work.push(...files), work))]));
    expect(await decision()).toMatchObject({ delivery: "saved_input", session: "kept", preTurnWriter: { sessionId: first!.nativeSessionId } });
    expect(await message()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    if (since) await giveSecret(t.owner);

    const saved = () => db.select({ id: agentTaskSessions.id, lastRunId: agentTaskSessions.lastRunId,
      sessionId: sql<string>`${agentTaskSessions.sessionParamsJson}->>'sessionId'` }).from(agentTaskSessions)
      .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)));
    const release = () => heartbeat.resumeDeferredExecutionReceipts({ companyId });
    /** One more round of that work, which delivers what is due. Saving the failed start's files can have met another cleanup of its box, or a deadlock:
     * then its own next try waits half a minute. That wait is over, too, but not the one for a stop that it has booked. */
    const pass = async () => {
      await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', to_jsonb(0))` })
        .where(and(eq(issueRecoveryActions.companyId, companyId), sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('awaiting_evidence', 'scheduled')
          and not ${issueRecoveryActions.evidence}->'systemRecovery' ? 'savedStop'`));
      const now = await settle(heartbeat.resumeRemoteStopComments, files => Promise.all(files));
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await release();
      await heartbeat.promoteDueScheduledRetries(now);
    };
    return { first: first!, own, turns, writer, message, post, saved, pass, release,
      refuseUploads: (count: number) => { uploads = count; },
      async workerReleases() { go.happens(); await Promise.all(work); },
      /** Passes until this run is there, and until it has ended unless it is only to begin. */
      async until(number: number, begins = false) {
        for (let n = 0; n < 14; n++) {
          const run = (await t.runs())[number - 1];
          if (run && (begins || !["queued", "running", "scheduled_retry"].includes(run.status))) return run;
          await pass();
          if (!begins) await t.drain();
        }
        throw new Error(`Run ${number} did not come: ${(await t.runs()).map(run => run.status).join(", ")}`);
      },
      async change(change: Change) {
        const [row] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.taskKey, issueId)));
        if (change === "written by another run") await db.update(agentTaskSessions).set({ lastRunId: failed.id }).where(eq(agentTaskSessions.id, row!.id));
        else if (change !== "unchanged") {
          expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
          if (change === "replaced") await db.insert(agentTaskSessions).values({ ...row!, id: randomUUID(), createdAt: new Date(), updatedAt: new Date() });
        }
        return saved();
      },
      /** The replies on the task from each run. */
      replies: async () => {
        const comments = await db.select({ run: issueComments.createdByRunId }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
          eq(issueComments.issueId, issueId), eq(issueComments.authorType, "agent")));
        return (await t.runs()).map(run => comments.filter(comment => comment.run === run.id).length);
      } };
  }
  type Waiting = Awaited<ReturnType<typeof waiting>>;

  /** The opening waits at the program's start. A start that ended earlier would let a change of the record come too late to matter. */
  async function atOpening(opening: Awaited<ReturnType<Task["pauseNextOpening"]>>, number: number) {
    await expect.poll(async () => opening.reached() || (await t.runs())[number - 1]?.status === "failed", { timeout: 60_000 }).toBe(true);
    expect(opening.reached(), (await t.runs())[number - 1]?.error ?? "the program waits").toBe(true);
    const run = (await t.runs())[number - 1]!;
    expect(run.status).toBe("running");
    expect(run.resultJson?.firstTurnDispatchCommitted).not.toBe(true);
    return run;
  }

  /** The last run answered in a new conversation, once, and is now the record's writer. Or it was refused, and the record is as it was left. */
  async function expectOutcome(w: Waiting, number: number, answered: boolean, left?: Awaited<ReturnType<Waiting["saved"]>>) {
    for (let n = 0; n < 2; n++) { await w.pass(); await t.drain(); }
    const runs = await t.runs(), last = runs.at(-1)!, seen = runs.map(run => `${run.status} ${run.errorCode ?? ""} ${run.error ?? ""}`).join("\n");
    expect(runs, seen).toHaveLength(number);
    expect(await t.heard(WAITING), "how often the message reached the model").toBe(answered ? 1 : 0);
    expect((await w.replies()).slice(w.turns), "replies").toEqual([...Array(number - w.turns - 1).fill(0), answered ? 1 : 0]);
    if (answered) {
      expect(last.status, seen).toBe("succeeded");
      expect(last.nativeSessionId).not.toBe(w.first.nativeSessionId);
      expect((await t.turns()).at(-1)!.before, "turns that the conversation already had").toBe(0);
      expect(await w.saved()).toMatchObject([{ lastRunId: last.id, sessionId: last.nativeSessionId }]);
    } else {
      expect(last, seen).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      expect(last.resultJson?.firstTurnDispatchCommitted).not.toBe(true);
      expect(await w.saved(), "the record is as the change left it").toEqual(left);
    }
    return last;
  }

  boxIt.each(["an own secret", "the account rule", "a rule that applies since", "the same"] as const)(
    "the message is answered once without anybody's help, with %s", async settings => {
    const w = await waiting(settings);
    await w.release();
    expect((await w.message())?.runId, "the sweep delivered it").toBeTruthy();
    // The worker's own release comes while that run is starting.
    await w.workerReleases();
    await t.drain();
    await w.release();
    const runs = await t.drain(), answer = runs.at(-1)!;
    expect(runs).toHaveLength(w.turns + 2);
    expect(answer, answer.error ?? "the answer").toMatchObject({ status: "succeeded", responsibleUserId: w.writer });
    expect(await w.message()).toMatchObject({ status: "completed", runId: answer.id });
    expect(await w.replies(), "one for each finished turn").toEqual([...Array(w.turns).fill(1), 0, 1]);
    const { providerLeaseId, remoteCwd } = answer.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; remoteCwd: string };
    if (!remoteCwd.startsWith("/box/")) throw new Error("not in the disposable workspace");
    expect(await readFile(join(t.boxes.get(providerLeaseId)!.outside(remoteCwd), "month.txt"), "utf8"), "the task's files go along").toBe("March");
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
    const prompt = (await t.turns()).at(-1)!;
    expect(prompt.text).toContain(WAITING);
    expect(prompt.text, "what stands on the task goes along").toContain(FIRST);
    expect(prompt.text, "what only the model had does not").not.toContain(THOUGHT);
    const posted = (await t.db.select({ body: issueComments.body }).from(issueComments).where(and(eq(issueComments.companyId, t.companyId),
      eq(issueComments.issueId, t.issueId), eq(issueComments.createdByRunId, w.first.id)))).map(row => row.body);
    expect(posted, "of the first turn's two answers the task has the last").toEqual([REPLY]);
    if (settings !== "the same") expect(prompt.text, "what stands on the task goes along").toContain(REPLY);
    expect(prompt.text, "what was never posted does not reach another person's conversation").not.toContain(DRAFT);
    const notices = (await t.db.select().from(issueComments).where(and(eq(issueComments.companyId, t.companyId), eq(issueComments.issueId, t.issueId),
      sql`${issueComments.metadata}->>'sourceRunId' = ${answer.id} and ${issueComments.presentation}->>'kind' = 'system_notice'`))).map(row => row.body);
    if (settings === "the same") {
      expect(answer.nativeSessionId).toBe(w.first.nativeSessionId);
      expect(prompt.before).toBe(1);
      expect(notices).toEqual([]);
    } else {
      expect(answer.nativeSessionId).not.toBe(w.first.nativeSessionId);
      expect(prompt.before, "a new conversation").toBe(0);
      expect(notices).toEqual([expect.stringContaining("New session")]);
    }
  }, 180_000);

  boxIt.each([
    ["an own secret", "replaced", "before the release"],
    ["a rule that applies since", "replaced", "before the release"],
    ["an own secret", "replaced", "while the start opens"],
    ["a rule that applies since", "written by another run", "while the start opens"],
    // Nothing came in its place, so no other conversation is lost.
    ["an own secret", "reset", "while the start opens"],
  ] as const)("with %s the start answers only over a record that nothing took the place of: %s %s", async (settings, change, when) => {
    const w = await waiting(settings), number = w.turns + 2;
    let left: Awaited<ReturnType<Waiting["saved"]>>;
    if (when === "before the release") {
      left = await w.change(change);
      await w.release();
    } else {
      const opening = await t.pauseNextOpening();
      await w.release();
      await atOpening(opening, number);
      try { left = await w.change(change); } finally { await opening.letGo(); }
    }
    await w.workerReleases();
    await t.drain();
    await expectOutcome(w, number, change === "reset", left);
  }, 180_000);

  boxIt.each(["unchanged", "reset", "replaced", "written by another run"] as const)(
    "the message's own start fails twice, and the next try of the server opens over a record that is %s", async change => {
    const w = await waiting("the account rule"), before = await w.saved();
    w.refuseUploads(2);
    await w.release();
    await w.workerReleases();
    for (const number of [3, 4]) {
      const run = await w.until(number);
      expect(run).toMatchObject({ status: "failed", responsibleUserId: w.writer });
      expect(run.error).toContain("Boat signed upload failed");
      expect(await w.saved(), "a failed start leaves the record alone").toEqual(before);
    }
    const opening = await t.pauseNextOpening();
    await w.until(5, true);
    const run = await atOpening(opening, 5);
    expect(run.retryOfRunId).toBe((await t.runs())[3]!.id);
    let left: typeof before;
    try { left = await w.change(change); } finally { await opening.letGo(); }
    await t.drain();
    await expectOutcome(w, 5, change === "unchanged" || change === "reset", left);
    if (change !== "replaced") return;
    // What is written now is judged afresh.
    await w.post(w.writer, "comments", { body: "Check May instead." });
    const next = await w.until(6);
    expect(next.status, next.error ?? "the new message").toBe("succeeded");
    expect(await t.heard("Check May instead.")).toBe(1);
  }, 240_000);

  /** Each way in which the server starts another run for a message whose turn was never admitted. */
  const TRIES = {
    "a reconciled execution": { reason: "issue_recovery_action_restored", async fail(w: Waiting) {
      await t.upgradePack();
      let failures = 1;
      t.provider.refusePack = phase => phase === "extract" && failures > 0 && failures-- > 0 && 1;
      await w.release();
      await t.drain();
    } },
    "a preparation that the server's end cut off": { reason: "transient_failure_retry", async fail(_w: Waiting) { await endServerWhilePreparing(); } },
    "a preparation that ended before it was decided": { reason: "transient_failure_retry", async fail(w: Waiting) {
      // So the release before left it: the pin still says what the message waited for, and nothing says what became of it.
      const run = await endServerWhilePreparing(w.turns + 1), { replacesSavedSession: pin, forceFreshSession: _fresh, ...context } = run.contextSnapshot!;
      expect(pin).toMatchObject({ receivingRunId: run.id });
      await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...context, preTurnRetrySession: pin } }).where(eq(heartbeatRuns.id, run.id));
    } },
    "the server's own Retry": { reason: "task_retry", async fail(w: Waiting) {
      w.refuseUploads(1);
      await w.release();
      const run = (await t.drain())[2]!, sent = (await w.message())!.payload!.commentId as string;
      const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: w.writer, actorSource: "session",
        idempotencyKey: `restart-interrupted-turn:${run.id}`, observedRunId: run.id, initiatedBy: "restart_recovery", restartCommentIds: [sent] });
      expect(receipt).toMatchObject({ accepted: true });
      return () => t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId!);
    } },
  } satisfies Record<string, { reason: string; fail(w: Waiting): Promise<unknown> }>;
  async function endServerWhilePreparing(index = 2) {
    const other = await t.otherServer(), reached = event(), go = event();
    t.provider.before = async method => {
      if (method !== "environmentAcquireLease" && method !== "environmentResumeLease") return;
      reached.happens();
      await go.happened;
    };
    void other.releaseWaiting().catch(() => undefined);
    await reached.happened;
    const run = (await t.runs())[index]!, ended = new Promise(resolve => other.child.once("exit", resolve));
    expect(run).toMatchObject({ status: "running", runtimeMode: "legacy" });
    other.child.kill("SIGKILL");
    await ended;
    t.provider.before = undefined;
    go.happens();
    return run;
  }
  boxIt.each((Object.keys(TRIES) as (keyof typeof TRIES)[]).flatMap(way => (["unchanged", "replaced"] as const).map(change => [way, change] as const)))(
    "%s tries the message again over a record that is %s", async (way, change) => {
    const w = await waiting(), start = await TRIES[way].fail(w) as (() => Promise<unknown>) | undefined;
    await w.workerReleases();
    const left = await w.change(change);
    await start?.();
    const run = await w.until(4);
    expect(run.contextSnapshot?.wakeReason).toBe(TRIES[way].reason);
    await expectOutcome(w, 4, change === "unchanged", left);
  }, 240_000);

  // The first try ended before it was decided. Meanwhile the record became the writer's own earlier conversation, which would fit the next one.
  boxIt("a next try does not go on in another conversation that came in the place of the saved one, though it could", async () => {
    const w = await waiting("an own secret", true);
    await TRIES["a preparation that ended before it was decided"].fail(w);
    await w.workerReleases();
    const { lastRunId, sessionDisplayId, sessionParamsJson } = w.own!;
    await t.db.update(agentTaskSessions).set({ lastRunId, sessionDisplayId, sessionParamsJson, updatedAt: new Date() })
      .where(and(eq(agentTaskSessions.companyId, t.companyId), eq(agentTaskSessions.taskKey, t.issueId)));
    const left = await w.saved();
    await w.until(w.turns + 3);
    await expectOutcome(w, w.turns + 3, false, left);
  }, 240_000);

  boxIt("a replacement does not name the message, and is bound to its record all the same", async () => {
    const w = await waiting();
    w.refuseUploads(1);
    await w.release();
    const failed = (await t.drain())[2]!, binding = { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId };
    const id = await t.db.transaction(tx => materializeNativeProviderCapacityRetry({ tx: tx as unknown as Task["db"], ...binding, runId: failed.id }));
    const [{ retryOfRunId, contextSnapshot: context }] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id!)) as [typeof failed];
    expect(context).not.toHaveProperty("wakeCommentIds");
    const saved = await carryReplacedSession(t.db, { ...binding, runId: id! }, { retryOfRunId, openedSessionId: null }, context!);
    expect(saved).toMatchObject({ ...(await w.saved())[0], receivingRunId: failed.id });
    await w.workerReleases();
  }, 180_000);

  boxIt("with the same settings nothing is bound: the next try answers in a new conversation, also when the record is gone", async () => {
    const w = await waiting("the same");
    expect(await endServerWhilePreparing()).toMatchObject({ contextSnapshot: { preTurnRetrySession: { resumes: true } } });
    await w.workerReleases();
    await w.change("reset");
    await w.until(4);
    await expectOutcome(w, 4, true);
  }, 240_000);

  // Only what the server does by itself is bound. Whoever asks anew gets an answer, whatever became of the record.
  boxIt.each([["a new message", "refused"], ["Retry", "refused"], ["a new message", "failed at setup"], ["Retry", "failed at setup"]] as const)(
    "%s after a start that was %s is answered, over a record that was replaced", async (asked, how) => {
    const w = await waiting();
    if (how === "failed at setup") {
      let failures = 1;
      t.provider.resume = () => failures > 0 && failures-- > 0 ? "refused" : undefined;
      t.provider.create = () => failures > 0 && failures-- > 0;
    } else w.refuseUploads(1);
    await w.release();
    await w.workerReleases();
    await t.drain();
    await w.change("replaced");
    let runs = how === "refused" ? 4 : 3;
    const stopped = await w.until(runs);
    expect(stopped).toMatchObject({ status: "failed", errorCode: how === "refused" ? "native_checkpoint_resume_refused" : "setup_failed" });
    if (asked === "Retry") await w.post(w.writer, "retry", { observedRunId: stopped.id, idempotencyKey: randomUUID() });
    else await w.post(w.writer, "comments", { body: "Are you there?" });
    const answer = await w.until(++runs);
    expect(answer.status, answer.error ?? "the answer").toBe("succeeded");
    expect(answer.contextSnapshot?.replacesSavedSession).toBeUndefined();
    expect(await t.heard(WAITING), "the message goes along").toBe(1);
  }, 180_000);

  boxIt.each(["a new message", "an agent's message"] as const)("%s that joins the waiting next try lets it answer both, over a record that was replaced", async joins => {
    const w = await waiting(), busy = randomUUID();
    w.refuseUploads(1);
    await w.release();
    await w.workerReleases();
    await t.drain();
    await w.change("replaced");
    // The agent works elsewhere, so the next try waits in the queue.
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    await t.db.update(agents).set({ runtimeConfig: { ...agent!.runtimeConfig, heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    await t.db.insert(issues).values({ id: busy, companyId: t.companyId, title: "Elsewhere", status: "in_progress", priority: "medium",
      assigneeAgentId: t.agentId, responsibleUserId: t.owner, createdByUserId: t.owner });
    await t.waitForInput();
    t.workOn(busy);
    await t.say("Work elsewhere.");
    t.workOn(t.issueId);
    await expect.poll(() => t.heard("Work elsewhere."), { timeout: 60_000 }).toBe(1);
    expect(await w.until(5, true)).toMatchObject({ status: "queued" });
    if (joins === "a new message") await w.post(w.writer, "comments", { body: "Are you there?" });
    else {
      const peer = randomUUID(), run = randomUUID();
      await t.db.insert(agents).values({ id: peer, companyId: t.companyId, name: "Peer", role: "engineer", status: "running", adapterType: "paperclip_runner" });
      await t.db.insert(heartbeatRuns).values({ id: run, companyId: t.companyId, agentId: peer, status: "running", responsibleUserId: w.writer, startedAt: new Date() });
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: "Are you there?", authorType: "agent",
        authorAgentId: peer, createdByRunId: run, onBehalfOfUserId: w.writer }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent",
        requestedByActorId: peer, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId,
          taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    }
    await t.releaseAnswer();
    const both = await w.until(5);
    expect(both.contextSnapshot?.wakeCommentIds).toHaveLength(2);
    expect(both.status, both.error ?? "the answer").toBe("succeeded");
    expect(await Promise.all([WAITING, "Are you there?"].map(t.heard))).toEqual([1, 1]);
  }, 240_000);

  boxIt("the condition ends with the admitted turn, also when that turn is lost", async () => {
    const w = await waiting();
    w.refuseUploads(1);
    await w.release();
    await w.workerReleases();
    await t.drain();
    await t.endlessNextTurn();
    await w.until(4, true);
    await expect.poll(() => t.heard(WAITING), { timeout: 60_000 }).toBe(1);
    for (const box of t.boxes.values()) box.halt();
    await t.drain();
    await w.change("replaced");
    const next = await w.until(5);
    expect((await t.runs())[3]).toMatchObject({ status: "failed", contextSnapshot: { replacesSavedSession: { admitted: true } } });
    expect(next.status, next.error ?? "what follows the lost turn").toBe("succeeded");
    expect(next.contextSnapshot?.replacesSavedSession).toBeUndefined();
  }, 240_000);

  // The other server's opening is paused, and that server is killed: before it could admit the turn, and after it had saved how it opens.
  boxIt.each([["an own secret", "unchanged"], ["an own secret", "reset"], ["the same", "unchanged"]] as const)(
    "with %s a start goes on under another server, over a record that is %s", async (settings, change) => {
    const w = await waiting(settings), goesOn = settings === "the same";
    const other = await t.otherServer(), opening = await t.pauseNextOpening();
    void other.releaseWaiting().catch(() => undefined);
    const run = await atOpening(opening, 3);
    expect(run.contextSnapshot?.[goesOn ? "preTurnRetrySession" : "replacesSavedSession"]).toMatchObject({ receivingRunId: run.id,
      lastRunId: w.first.id, sessionId: w.first.nativeSessionId });
    // The release before saved the same pin without a word on whether the run goes on.
    if (goesOn) await t.db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} #- '{preTurnRetrySession,resumes}'` }).where(eq(heartbeatRuns.id, run.id));
    const ended = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await ended;
    const left = await w.change(change);
    await opening.letGo();
    await w.workerReleases();
    await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, run.id));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.drain();
    if (!goesOn) return void await expectOutcome(w, 3, true, left);
    const last = (await t.runs()).at(-1)!;
    expect(last.status, last.error ?? "after the takeover").toBe("succeeded");
    expect(last.nativeSessionId).toBe(w.first.nativeSessionId);
    expect(await t.heard(WAITING)).toBe(1);
    expect((await t.turns()).at(-1)!.before).toBe(1);
  }, 240_000);
});
