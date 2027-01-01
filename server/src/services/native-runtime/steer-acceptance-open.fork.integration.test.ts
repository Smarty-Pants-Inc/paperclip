// Fork: a message is steered into a running turn and its acceptance is still open. Real queue, worker, PostgreSQL, gateway,
// executor and Runner; the other server is a process of its own. Only the provider and the model are stand-ins. Each moment is
// held open: nothing here depends on which side is faster.
import { randomUUID } from "node:crypto";
import { chmod, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { stoppedTurnTiming } from "@paperclipai/paperclip-runner";
import { agents, authUsers, companyMemberships, createDb, documents, heartbeatRunEvents, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issues,
  issueThreadInteractions, nativeRunFinalizations, nativeRunnerCheckpoints, runEventsDb, runIdentityContexts, toolApplications, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { joinSplitServers } from "../../__tests__/helpers/split-server.fork.js";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { agentRunWritesRevoked } from "../../agent-run-cancellation.js";
import { errorHandler } from "../../middleware/index.js";
import { actorMiddleware } from "../../middleware/auth.js";
import { createBoardQueuedCommentSteering } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { createQueuedCommentQueue, readBoardQueuedComments, reconsiderQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { awaitAcceptanceLeftOpen, giveUpPlace, settleAcceptanceLeftOpen, settleFailedAcceptance } from "../open-steering-acceptance.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { instanceSettingsService } from "../instance-settings.js";
import { answerCustody, questionResponseDeliveryValues } from "../question-response-delivery.js";
import { reserveSteeredIdentity } from "../run-identity.js";
import { createToolGatewayService } from "../tool-gateway.js";
import { decryptNativeRunnerCheckpointParts } from "./native-runner-checkpoint.js";
import { detachNativeSessionsForRestart } from "./native-session-executor.js";

type Wakeup = Awaited<ReturnType<typeof refusingSandboxTask>>["heartbeat"]["wakeup"];
const WORDS = "And April, please.";

describeEmbeddedPostgres("a steered message whose acceptance is open", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 3);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>), ben: string;
  beforeEach(async () => {
    if (!boxSupported) return;
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    t = await refusingSandboxTask(fixture);
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
    ben = randomUUID();
    await t.db.insert(authUsers).values({ id: ben, name: "Ben", email: `${ben}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: ben, principalType: "user", status: "active", membershipRole: "owner" });
    // A connection with words for every agent: each start asks the tool gateway for them, in the name of the run's person.
    const applicationId = randomUUID(), id = randomUUID();
    await t.db.insert(toolApplications).values({ id: applicationId, companyId: t.companyId, name: `Ledger ${id}`, type: "mcp_http", status: "active", ownerUserId: t.owner });
    await t.db.insert(toolConnections).values({ id, companyId: t.companyId, applicationId, name: "Ledger", uid: `ledger-${id}`, transport: "mcp_remote",
      authKind: "none", status: "active", enabled: true, healthStatus: "ok", config: { url: "https://ledger.example.test/mcp" }, transportConfig: {},
      agentInstructions: { enabled: true, text: "Round to whole euros." } } as never);
  });
  afterEach(async () => { await t?.release("answer"); await t?.release("steer"); await stopSignals?.(); await t?.close(); });

  const nameOf = (id: string | null) => id === t.owner ? "Anna" : id === ben ? "Ben" : id ? "other" : "nobody";
  const steered = async () => (await t.db.select({ person: runIdentityContexts.responsibleUserId, status: runIdentityContexts.status }).from(runIdentityContexts)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, runIdentityContexts.runId)).where(and(eq(heartbeatRuns.agentId, t.agentId),
      eq(runIdentityContexts.cause, "steering")))).map(row => [nameOf(row.person), row.status]);
  const seen = async () => (await t.runs()).map(run => ({ run: run.id.slice(0, 8), status: run.status, error: run.error, person: nameOf(run.responsibleUserId),
    session: run.nativeSessionId?.slice(0, 8), reason: run.contextSnapshot?.wakeReason }));
  const show = async (label: string) => process.stdout.write(`KC ${label} ${JSON.stringify({ at: new Date().toISOString().slice(11, 23), runs: await seen(),
    steered: await steered(), model: (await t.model()).map(e => `${e.event} ${e.thread.slice(0, 9)}${e.event === "answer" ? ` ${e.text!.slice(0, 300)}` : ""}`) })}\n`);

  /** The person writes on the task while the turn runs. */
  async function writes(person: string, body: string, wakeup: (...wake: Parameters<Wakeup>) => Promise<unknown> = t.heartbeat.wakeup) {
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
    void Promise.resolve(wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } })).catch(() => undefined);
    return comment!;
  }
  /** Anna's turn runs on, on this server or on the other one. */
  async function annasTurn(wakeup?: (...wake: Parameters<Wakeup>) => Promise<unknown>) {
    await t.hold("answer");
    void t.say("Check March.", {}, wakeup).then(() => wakeup ? undefined : t.drain()).catch(() => undefined);
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1).catch(async error => { await show("no turn"); throw error; });
    const [run] = await t.runs();
    await expect.poll(async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, run!.id))).map(event => event.type), { timeout: 15_000 }).toContain("turn.started");
    return run!;
  }

  type Other = Awaited<ReturnType<typeof t.otherServer>>;
  async function dies(other: Other) {
    const exited = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await exited;
  }
  /** This server takes the run over, once the lease of the server that died is over. */
  async function takesOver(run: { id: string }) {
    await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, run.id));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
  }
  /** The new server has prepared the run and calls its Runner. */
  async function dialled(during: () => Promise<unknown>) {
    let calls = 0;
    t.provider.answers = () => { calls++; return true; };
    await during();
    await expect.poll(() => calls, { timeout: 30_000 }).toBeGreaterThan(0);
  }
  /** The turn ends. Everything the server still has to do is done. */
  async function finish() {
    await t.release("answer");
    for (const end = Date.now() + 60_000; Date.now() < end;) {
      const runs = await t.drain();
      if (runs.every(run => !["queued", "running", "scheduled_retry"].includes(run.status))) break;
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    await show("end");
    return t.runs();
  }
  const delivered = async () => ({ steered: (await t.steers()).filter(e => e.text!.includes(WORDS)).length, opened: await t.heard(WORDS) });

  const BLUE = "Which colour?: Blue";
  /** Ben has answered a question card, and has stopped the turn that was to take his answer. It waits for his next message. */
  async function stoppedAnswer() {
    const scope = { companyId: t.companyId, issueId: t.issueId };
    const card = await t.db.transaction(async tx => {
      const [card] = await tx.insert(issueThreadInteractions).values({ ...scope, createdByAgentId: t.agentId, kind: "ask_user_questions", status: "answered",
        resolvedByUserId: ben, resolvedAt: new Date(Date.now() - 1_000),
        payload: { version: 1, questions: [{ id: "q", prompt: "Which colour?", selectionMode: "single", options: [{ id: "blue", label: "Blue" }] }] },
        result: { version: 1, answers: [{ questionId: "q", optionIds: ["blue"] }] } }).returning();
      await tx.insert(issueQuestionResponseDeliveries).values({ ...questionResponseDeliveryValues(card as never), status: "pending" });
      await answerCustody.hold(tx, { ...scope, agentId: t.agentId, runId: randomUUID() }, new Date().toISOString());
      return card!;
    });
    const row = async () => (await t.db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, card.id)))[0]!;
    const saved = (await row()).attemptCount;
    return { status: async () => (await row()).status, /** How often it was taken along or given back. */ moves: async () => (await row()).attemptCount - saved,
      /** What the model was given with the answer in it: into a running turn, and as the opening of a turn. */
      told: async () => ({ steered: (await t.steers()).filter(e => e.text!.includes(BLUE)).length, opened: await t.heard(BLUE) }) };
  }

  const madeFor = async () => (await t.db.select().from(issues).where(and(eq(issues.companyId, t.companyId), eq(issues.parentId, t.issueId))))
    .map(task => [task.title, nameOf(task.responsibleUserId)]);
  /** The agent's own call to the server's API, with the key its run was given. */
  function asks(run: { id: string }, title: string) {
    const app = express();
    app.use(express.json(), actorMiddleware(t.db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(`${fixture.current.runtimeRoot}/agent-api`)),
      { pluginWorkerManager: t.pluginWorkerManager }), errorHandler);
    const state = { answered: false };
    const answer = request(app).post(`/api/companies/${t.companyId}/issues`)
      .set("Authorization", `Bearer ${createLocalAgentJwt(t.agentId, t.companyId, "paperclip_runner", run.id, t.owner)}`)
      .send({ title, status: "backlog", parentId: t.issueId }).then(res => { state.answered = true; return { status: res.status, body: res.body }; });
    return { state, answer };
  }
  /** The same question from the tool gateway, which takes the credentials of a tool call from that person. */
  function gateway(run: { id: string }) {
    const state = { answered: false };
    return { state, answer: createToolGatewayService(t.db).resolveConnectionInstructionsForRun({ companyId: t.companyId, agentId: t.agentId, runId: run.id })
      .then(() => { state.answered = true; return "served"; }, error => { state.answered = true; return String(error.message); }) };
  }

  /** The other server steers Ben's words into Anna's turn and dies before it has an answer from the Runner. */
  async function diesUnanswered() {
    const other = await t.otherServer();
    await t.hold("steer");
    const run = await annasTurn(other.wakeup);
    await writes(ben, WORDS, other.wakeup);
    await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
    expect(await steered()).toEqual([["Ben", "pending"]]);
    await dies(other);
    return run;
  }
  /** Statements of other sessions that match, held before they write until the test lets them go or ends them. */
  async function holdWrites(table: string, condition: string, on: "insert" | "update" = "insert") {
    const name = `held_${randomUUID().slice(0, 8)}`, holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    const key = Math.floor(Math.random() * 1e9), mine = sql.raw(`locktype = 'advisory' and not granted and objid = ${key} and database = (select oid from pg_database where datname = current_database())`);
    await holder.execute(sql.raw(`select pg_advisory_lock(${key})`));
    await holder.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin
      if ${condition} then perform pg_advisory_xact_lock_shared(${key}); end if; return new; end $$`));
    await holder.execute(sql.raw(`create trigger ${name} before ${on} on ${table} for each row execute function ${name}()`));
    const waiting = async () => (await t.db.execute(sql`select pid from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and ${mine}`)).length;
    return { waiting, release: () => holder.execute(sql.raw(`select pg_advisory_unlock(${key})`)), async end() {
      await t.db.execute(sql`select pg_terminate_backend(pid) from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and ${mine}`);
      await expect.poll(waiting).toBe(0);
      await holder.execute(sql.raw(`select pg_advisory_unlock(${key})`));
      await holder.execute(sql.raw(`drop function ${name}() cascade`));
      await holder.$client.end();
    } };
  }
  /** The Runner's answer is there, and its sender can write down neither the receipt nor whose run it is now. */
  async function holdAnswer() {
    const receipt = await holdWrites("heartbeat_run_events", "new.payload->'prpEvent'->'payload'->>'kind' = 'steering_acknowledgement'");
    const person = await holdWrites("run_identity_contexts", "new.status = 'accepted'", "update");
    return { async untilAnswered(run: { id: string }) {
      await expect.poll(async () => await receipt.waiting() + await person.waiting(), { timeout: 30_000 }).toBeGreaterThan(0);
      await expect.poll(async () => (await steerCommand(run))?.status, { timeout: 15_000 }).toBe("completed");
    }, async end() { await receipt.end(); await person.end(); } };
  }

  boxIt("goes on in the next server's hands when the Runner answers only there", async () => {
    const run = await diesUnanswered();
    await dialled(() => takesOver(run));
    expect(await steered(), "nobody has said yet whether the model has the words").toEqual([["Ben", "pending"]]);
    await t.release("steer");
    await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "accepted"]]);
    const runs = await finish();
    expect(runs.map(row => [row.id, row.status, nameOf(row.responsibleUserId)])).toEqual([[run.id, "succeeded", "Ben"]]);
    expect(await delivered(), "the model has the words once").toEqual({ steered: 1, opened: 0 });
  }, 200_000);

  boxIt("is a saved message again when the Runner refuses it in the next server's hands", async () => {
    const run = await diesUnanswered();
    await dialled(() => takesOver(run));
    await t.refuseSteer();
    await t.release("steer");
    await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "rejected"]]);
    expect(await asks(run, "March").answer).toMatchObject({ status: 201 });
    expect(await madeFor()).toEqual([["March", "Anna"]]);
    const runs = await finish();
    expect(runs.map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
    expect(await delivered(), "Ben's own run brings the words, and Anna's turn was asked once").toEqual({ steered: 1, opened: 1 });
    expect(await steered(), "nobody reserved a place for it again").toEqual([["Ben", "rejected"]]);
    expect((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
  }, 200_000);

  boxIt("is confirmed from the journal when the first server had the Runner's answer and died before it wrote that down", async () => {
    const other = await t.otherServer();
    const run = await annasTurn(other.wakeup);
    const held = await holdAnswer();
    await writes(ben, WORDS, other.wakeup);
    await held.untilAnswered(run);
    expect(await steered()).toEqual([["Ben", "pending"]]);
    await dies(other);
    await held.end();
    expect(await steered()).toEqual([["Ben", "pending"]]);
    await dialled(() => takesOver(run));
    expect(await steered(), "settled before the run is prepared").toEqual([["Ben", "accepted"]]);
    const runs = await finish();
    expect(runs.map(row => [row.id, row.status, nameOf(row.responsibleUserId)])).toEqual([[run.id, "succeeded", "Ben"]]);
    expect(await delivered(), "the model has the words once").toEqual({ steered: 1, opened: 0 });
    await logIsWhole(run);
  }, 200_000);

  boxIt("is a saved message again when the first server died before it sent it", async () => {
    const other = await t.otherServer();
    const run = await annasTurn(other.wakeup);
    // The sender looks for files of the message after it has reserved the message's place, and before it sends.
    const holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    await holder.execute(sql`begin`);
    await holder.execute(sql`lock table issue_attachments in access exclusive mode`);
    await writes(ben, WORDS, other.wakeup);
    await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "pending"]]);
    await dies(other);
    await holder.execute(sql`rollback`);
    await holder.$client.end();
    expect(await t.steers()).toEqual([]);
    await dialled(() => takesOver(run));
    const runs = await finish();
    expect(runs.every(row => row.status === "succeeded"), JSON.stringify(await seen())).toBe(true);
    expect(runs[0]!.id).toBe(run.id);
    const { steered: sent, opened } = await delivered();
    expect(sent + opened, "the model has the words once").toBe(1);
  }, 200_000);

  boxIt("stays with its run when the next server's first try to prepare it fails", async () => {
    const run = await diesUnanswered();
    let refused = 0;
    t.provider.resume = () => refused++ ? undefined as never : "refused";
    await takesOver(run);
    await t.heartbeat.drainActiveRunExecutions();
    expect(refused, "the sandbox did not open once").toBe(1);
    expect((await t.runs()).map(row => [row.status, row.error])).toEqual([["running", null]]);
    await t.release("steer");
    await dialled(() => takesOver(run));
    await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "accepted"]]);
    const runs = await finish();
    expect(runs.map(row => [row.id, row.status, nameOf(row.responsibleUserId)])).toEqual([[run.id, "succeeded", "Ben"]]);
    expect(await delivered()).toEqual({ steered: 1, opened: 0 });
  }, 200_000);

  boxIt("does not keep the run waiting when its Runner is gone too", async () => {
    const run = await diesUnanswered();
    for (const box of t.boxes.values()) box.halt();
    await t.release("steer");
    await t.release("answer");
    for (const end = Date.now() + 90_000; Date.now() < end && ((await t.runs()).some(row => ["queued", "running", "scheduled_retry"].includes(row.status)) || (await delivered()).opened === 0);) {
      await takesOver(run);
      await t.drain();
      await show("pass");
      await new Promise(resolve => setTimeout(resolve, 1_000));
    }
    await show("end");
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", responsibleUserId: ben });
    expect((await delivered()).opened, "Ben's words get a turn").toBe(1);
  }, 200_000);

  boxIt("stays open when the Runner gets no answer from the model, and nothing is done in anybody's name", async () => {
    const run = await diesUnanswered();
    await takesOver(run);
    // The Runner gives up on the model by itself, after 30 s. The model has the words all the same.
    await new Promise(resolve => setTimeout(resolve, 40_000));
    expect(await steered()).toEqual([["Ben", "pending"]]);
    expect(await asks(run, "March").answer).toMatchObject({ status: 409, body: { details: { code: "run_identity_reconciling" } } });
    expect(await madeFor()).toEqual([]);
    const runs = await finish();
    expect(runs.map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
    expect(await delivered(), "Ben's own run answers it").toEqual({ steered: 1, opened: 1 });
  }, 280_000);

  inParts(it, 3).each([["when it is reserved after the next server has the run", false], ["while that sender can still send it", true]])("is left to its sender %s", async (_name, asLeftOpen) => {
    if (!boxSupported) return;
    const run = await annasTurn();
    // The sender has reserved the message's place, looks for its files, and has sent nothing.
    const holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    await holder.execute(sql`begin`);
    await holder.execute(sql`lock table issue_attachments in access exclusive mode`);
    try {
      await writes(ben, WORDS);
      await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "pending"]]);
      void awaitAcceptanceLeftOpen(t.db, { companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, runId: run.id }, asLeftOpen ? await settleAcceptanceLeftOpen(t.db, run.id) : null).catch(() => undefined);
      await new Promise(resolve => setTimeout(resolve, 2_000));
      expect(await steered()).toEqual([["Ben", "pending"]]);
    } finally { await holder.execute(sql`rollback`); await holder.$client.end(); }
    await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "accepted"]]);
    expect((await finish()).map(row => [row.id, row.status, nameOf(row.responsibleUserId)])).toEqual([[run.id, "succeeded", "Ben"]]);
    expect(await delivered()).toEqual({ steered: 1, opened: 0 });
  }, 200_000);

  /** Ben's message has its place in Anna's turn. Its sender looks for files, and has sent nothing until `go`. */
  async function reservedOnly() {
    const run = await annasTurn(), holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    await holder.execute(sql`begin`);
    await holder.execute(sql`lock table issue_attachments in access exclusive mode`);
    await writes(ben, WORDS);
    await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "pending"]]);
    return { run, binding: { companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, runId: run.id },
      go: async () => { await holder.execute(sql`rollback`); await holder.$client.end(); } };
  }
  const becomesBens = async (run: { id: string }) => {
    await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "accepted"]]);
    expect((await finish()).map(row => [row.id, row.status, nameOf(row.responsibleUserId)])).toEqual([[run.id, "succeeded", "Ben"]]);
    expect(await delivered()).toEqual({ steered: 1, opened: 0 });
  };

  boxIt("is not taken from a sender that needs longer than the next owner waits", async () => {
    const { run, binding, go } = await reservedOnly();
    try {
      void awaitAcceptanceLeftOpen(t.db, binding, await settleAcceptanceLeftOpen(t.db, run.id), 1_000).catch(() => undefined);
      await new Promise(resolve => setTimeout(resolve, 3_000));
      expect(await steered()).toEqual([["Ben", "pending"]]);
    } finally { await go(); }
    await becomesBens(run);
  }, 200_000);

  boxIt("is left alone when the same message has been given its place a second time", async () => {
    const { run, binding, go } = await reservedOnly();
    const sender = (boot: string) => t.db.execute(sql`update heartbeat_runs set result_json = jsonb_set(result_json, '{automaticSteeringSends,0,ownerBootId}', to_jsonb(${boot}::text)) where id = ${run.id}`);
    const [{ boot }] = await t.db.execute<{ boot: string }>(sql`select result_json#>>'{automaticSteeringSends,0,ownerBootId}' as boot from heartbeat_runs where id = ${run.id}`) as unknown as [{ boot: string }];
    try {
      const first = await settleAcceptanceLeftOpen(t.db, run.id);
      for (const status of ["rejected", "pending"]) await t.db.update(runIdentityContexts).set({ status }).where(and(eq(runIdentityContexts.runId, run.id), eq(runIdentityContexts.cause, "steering")));
      await sender(randomUUID());
      void awaitAcceptanceLeftOpen(t.db, binding, first, 1_000).catch(() => undefined);
      await new Promise(resolve => setTimeout(resolve, 3_000));
      expect(await steered()).toEqual([["Ben", "pending"]]);
    } finally { await sender(boot); await go(); }
    await becomesBens(run);
  }, 200_000);

  boxIt("does not change whose run it is while the task has gone to another run", async () => {
    const other = await t.otherServer(), run = await annasTurn(other.wakeup);
    const held = await holdAnswer();
    await writes(ben, WORDS, other.wakeup);
    await held.untilAnswered(run);
    await dies(other);
    await held.end();
    // The journal has the Runner's answer.
    const has = (id: string | null) => t.db.update(issues).set({ executionRunId: id }).where(eq(issues.id, t.issueId));
    await has(null);
    await settleAcceptanceLeftOpen(t.db, run.id);
    expect([await steered(), nameOf((await t.runs())[0]!.responsibleUserId)]).toEqual([[["Ben", "pending"]], "Anna"]);
    await has(run.id);
    await dialled(() => takesOver(run));
    await becomesBens(run);
  }, 200_000);

  /** Ben's words are in Anna's running turn, and the Runner has not said so yet. */
  async function openSteer(person = ben) {
    await t.hold("steer");
    const run = await annasTurn();
    await writes(person, WORDS);
    await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
    expect(await steered()).toEqual([[nameOf(person), "pending"]]);
    return run;
  }
  /** An acceptance that takes its time: longer than the 1.6 s a call waited before. */
  const slowAcceptance = () => new Promise(resolve => setTimeout(resolve, 3_000));

  boxIt("holds a call until it is known whose run it is, and then serves that person", async () => {
    const run = await openSteer();
    const call = asks(run, "April"), tool = gateway(run);
    await slowAcceptance();
    expect([call.state.answered, tool.state.answered], "they wait").toEqual([false, false]);
    expect(await madeFor()).toEqual([]);
    await t.release("steer");
    expect(await call.answer).toMatchObject({ status: 201 });
    expect(await tool.answer).toBe("served");
    expect(await madeFor()).toEqual([["April", "Ben"]]);
    const runs = await finish();
    expect(runs.map(row => [row.id, row.status, nameOf(row.responsibleUserId)])).toEqual([[run.id, "succeeded", "Ben"]]);
    expect(await delivered()).toEqual({ steered: 1, opened: 0 });
  }, 200_000);

  boxIt("answers a call with an error it can repeat when the acceptance takes too long, and the run goes on", async () => {
    const run = await openSteer();
    expect(await asks(run, "Too early").answer).toMatchObject({ status: 409, body: { details: { code: "run_identity_reconciling" } } });
    expect(await steered()).toEqual([["Ben", "pending"]]);
    expect(await madeFor(), "nothing was done in anybody's name").toEqual([]);
    expect((await t.runs()).map(row => row.status)).toEqual(["running"]);
    await t.release("steer");
    await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "accepted"]]);
    expect(await asks(run, "April").answer).toMatchObject({ status: 201 });
    expect(await madeFor()).toEqual([["April", "Ben"]]);
    const runs = await finish();
    expect(runs.map(row => [row.id, row.status])).toEqual([[run.id, "succeeded"]]);
  }, 200_000);

  boxIt("serves the run's person when the Runner refuses the message", async () => {
    const run = await openSteer();
    const call = asks(run, "March");
    await t.refuseSteer();
    await t.release("steer");
    expect(await call.answer).toMatchObject({ status: 201 });
    expect(await madeFor()).toEqual([["March", "Anna"]]);
    const runs = await finish();
    expect(runs.map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
  }, 200_000);

  boxIt("serves nobody when the Runner's error does not say whether the model has the message", async () => {
    const run = await openSteer();
    await t.refuseSteer("the connection to the model broke");
    await t.release("steer");
    expect(await asks(run, "March").answer).toMatchObject({ status: 409, body: { details: { code: "run_identity_reconciling" } } });
    expect(await madeFor()).toEqual([]);
    const runs = await finish();
    expect(runs.map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
    expect(await delivered(), "this turn is not asked twice").toEqual({ steered: 1, opened: 1 });
  }, 200_000);

  boxIt("does not hold a call when the message is from the run's own person", async () => {
    const run = await openSteer(t.owner);
    expect(await asks(run, "March").answer).toMatchObject({ status: 201 });
    expect(await gateway(run).answer).toBe("served");
    expect(await madeFor()).toEqual([["March", "Anna"]]);
    expect(await steered(), "still not accepted").toEqual([["Anna", "pending"]]);
    await t.release("steer");
    expect((await finish()).map(row => row.status)).toEqual(["succeeded"]);
    expect(await delivered()).toEqual({ steered: 1, opened: 0 });
  }, 200_000);

  boxIt("does nothing for a call that waits when a person stops the run", async () => {
    // The held turn may never report its end after Stop. Let the real
    // driver expire that wait before fixture cleanup runs out of time.
    const limit = stoppedTurnTiming.limitMs;
    onTestFinished(() => { stoppedTurnTiming.limitMs = limit; });
    stoppedTurnTiming.limitMs = 3_000;
    const run = await openSteer();
    const call = asks(run, "April");
    await expect.poll(async () => (await t.db.execute(sql`select 1 from run_identity_contexts where status = 'pending' and run_id = ${run.id}`)).length).toBe(1);
    const stopped = t.heartbeat.cancelRun(run.id, "Cancelled by a user");
    await expect.poll(async () => agentRunWritesRevoked((await t.runs())[0]!), { timeout: 15_000 }).toBe(true).catch(async error => {
      process.stdout.write(`KC stop ${JSON.stringify((await t.runs())[0]!.resultJson)}\n`); throw error; });
    await t.release("steer");
    expect((await call.answer).status, "refused").toBeGreaterThanOrEqual(400);
    await stopped;
    await expect.poll(async () => (await t.runs())[0]!.status, { timeout: 30_000 }).toBe("cancelled");
    expect(await madeFor()).toEqual([]);
  }, 200_000);

  boxIt("changes nothing for a call without a steered message, or for a steered message without a call", async () => {
    const run = await annasTurn();
    expect(await asks(run, "March").answer).toMatchObject({ status: 201 });
    expect(await gateway(run).answer).toBe("served");
    expect(await madeFor()).toEqual([["March", "Anna"]]);
    await writes(ben, WORDS);
    await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "accepted"]]);
    const runs = await finish();
    expect(runs.map(row => [row.id, row.status, nameOf(row.responsibleUserId)])).toEqual([[run.id, "succeeded", "Ben"]]);
    expect(await delivered()).toEqual({ steered: 1, opened: 0 });
  }, 200_000);

  /** The run's journal, as the next owner reads it. */
  async function journal(run: { id: string }, part: "command" | "event") {
    const binding = { companyId: t.companyId, issueId: t.issueId, runId: run.id };
    const rows = await t.db.select().from(nativeRunnerCheckpoints).where(and(eq(nativeRunnerCheckpoints.runId, run.id), sql`${nativeRunnerCheckpoints.part} like ${`${part}:%`}`));
    return [...(await decryptNativeRunnerCheckpointParts(createLocalEncryptedCipher("read"), binding, rows)).values()]
      .map(text => JSON.parse(text) as { type?: string; status?: string; controllerSeq?: number });
  }
  const steerCommand = async (run: { id: string }) => (await journal(run, "command")).find(command => command.type === "turn.steer");
  /** The model calls a tool in its running turn, and gets its answer. */
  async function tool(name: string, args: Record<string, unknown> = {}) {
    const before = (await t.toolAnswers()).length;
    await t.calls(name, args);
    await expect.poll(async () => (await t.toolAnswers()).length, { timeout: 25_000 }).toBeGreaterThan(before);
    return (await t.toolAnswers())[before]!;
  }
  /** Each of the two has a task that only its person may see. */
  async function privateTasks() {
    for (const [person, title] of [[t.owner, "Salary list of Anna"], [ben, "Salary list of Ben"]] as const) await t.db.insert(issues).values({ companyId: t.companyId,
      title, status: "backlog", priority: "medium", createdByUserId: person, responsibleUserId: person, assigneeAgentId: t.agentId, visibility: "private" });
  }
  const lists = (answer: string) => ["Anna", "Ben"].filter(name => answer.includes(`Salary list of ${name}`));
  /** Messages wait in the queue until their person presses Steer. */
  const untilPressed = (on: boolean) => instanceSettingsService(t.db).updateExperimental({ enableQueuedMessageSteerCountdown: on });
  /** The task as Ben's page has it now, with his first waiting message, and what a press of Steer on it says. */
  async function bensPage(run: { id: string }) {
    const actor = { actorType: "user" as const, actorId: ben, agentId: null, runId: null, agentApiKeyId: null };
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    const read = async () => readBoardQueuedComments({ executor: t.db, issue: issue!, activeRun: (await t.runs())[0]!, actor });
    await expect.poll(async () => (await read()).queueId, { timeout: 20_000 }).toBeTruthy();
    const { queueId, revision, entries } = await read();
    const pressed = [{ issue: issue!, actor, queueId: queueId!, revision, targetRunId: run.id, commentId: entries[0]!.comment.id }, { userId: ben, source: "session" } as never] as const;
    return { pressed, press: () => createBoardQueuedCommentSteering(t.db)(...pressed)
      .then(() => "steered", error => String(error.code ?? error.details?.code ?? error.message)) };
  }
  const refusedFor = async (run: { id: string }, title: string) => {
    expect(await asks(run, title).answer).toMatchObject({ status: 409, body: { details: { code: "run_identity_reconciling" } } });
    expect(await madeFor(), "nothing was done in anybody's name").toEqual([]);
  };

  /** The Runner has waited 30 s for the model's answer. Until then it hands on no call of a tool either; now nobody can say more. */
  const nobodyKnows = (run: { id: string }) => expect.poll(async () => (await steerCommand(run))?.status, { timeout: 45_000 }).toBe("failed");

  boxIt("gives the model nothing of the person before through a tool while nobody knows whose run it is", async () => {
    await privateTasks();
    const run = await openSteer();
    await nobodyKnows(run);
    expect(lists(await tool("search_tasks", { query: "salary" }))).toEqual([]);
    expect(await tool("write_document", { key: "notes", title: "Notes", body: "March", baseRevisionId: null, idempotencyKey: "notes-1" })).toContain("being reconciled");
    expect(await t.db.select().from(documents).where(and(eq(documents.companyId, t.companyId), eq(documents.title, "Notes")))).toEqual([]);
    expect((await finish()).map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
    expect(await delivered(), "his own run answers it").toEqual({ steered: 1, opened: 1 });
  }, 200_000);

  boxIt("answers a call that its server left behind, and tells the model nothing of the person before", async () => {
    await privateTasks();
    const other = await t.otherServer();
    await t.hold("steer");
    const run = await annasTurn(other.wakeup);
    await writes(ben, WORDS, other.wakeup);
    await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
    await nobodyKnows(run);
    await t.calls("search_tasks", { query: "salary" });
    await expect.poll(async () => (await journal(run, "event")).filter(entry => JSON.stringify(entry).includes("search_tasks")).length, { interval: 20 }).toBeGreaterThan(0);
    await dies(other);
    expect(await t.toolAnswers()).toEqual([]);
    await dialled(() => takesOver(run));
    await expect.poll(async () => (await t.toolAnswers()).length, { timeout: 40_000 }).toBe(1);
    expect(lists((await t.toolAnswers())[0]!)).toEqual([]);
    expect((await finish()).map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
  }, 200_000);

  boxIt("stays open when its person presses Steer on an older page", async () => {
    const run = await openSteer(), page = await bensPage(run);
    await writes(t.owner, "And May, please.");
    await expect.poll(async () => (await t.db.execute(sql`select 1 from agent_wakeup_requests where status = 'deferred_issue_execution' and payload::text like ${`%${(await t.db.select({ id: issueComments.id })
      .from(issueComments).where(eq(issueComments.body, "And May, please.")))[0]!.id}%`}`)).length).toBeGreaterThan(0);
    expect(await page.press()).not.toBe("steered");
    expect(await steered(), "the model can have the words").toEqual([["Ben", "pending"]]);
    await refusedFor(run, "March");
    await t.release("steer");
    await expect.poll(async () => (await steered())[0], { timeout: 30_000 }).toEqual(["Ben", "accepted"]);
    await finish();
  }, 200_000);

  boxIt("gives its place back when the press of Steer that made it sends nothing", async () => {
    await untilPressed(true);
    try {
      const run = await annasTurn();
      await writes(ben, WORDS);
      const page = await bensPage(run);
      await t.db.update(issueComments).set({ body: "And April and May, please.", updatedAt: new Date() }).where(eq(issueComments.body, WORDS));
      expect(await page.press()).toBe("queued_comment_revision_conflict");
      expect(await steered()).toEqual([["Ben", "rejected"]]);
      expect(await asks(run, "March").answer).toMatchObject({ status: 201 });
      expect(await madeFor()).toEqual([["March", "Anna"]]);
    } finally { await untilPressed(false); }
    await finish();
  }, 200_000);

  boxIt("is not sent when another call has given its place back in between", async () => {
    await untilPressed(true);
    try {
      const run = await annasTurn(), holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
      await writes(ben, WORDS);
      const page = await bensPage(run);
      // The press has made the place, and now looks for an earlier receipt.
      await holder.execute(sql`begin`);
      await holder.execute(sql`lock table heartbeat_run_events in access exclusive mode`);
      const pressed = page.press();
      try {
        await expect.poll(steered, { timeout: 15_000 }).toEqual([["Ben", "pending"]]);
        await holder.execute(sql`update run_identity_contexts set status = 'rejected' where run_id = ${run.id} and cause = 'steering'`);
      } finally { await holder.execute(sql`commit`); await holder.$client.end(); }
      expect(await pressed).toBe("queued_comment_stale_target");
      expect(await t.steers()).toEqual([]);
      expect(await asks(run, "March").answer).toMatchObject({ status: 201 });
      expect(await madeFor()).toEqual([["March", "Anna"]]);
    } finally { await untilPressed(false); }
    await finish();
  }, 200_000);

  /**
   * The message has its place and is on record as being sent, and one question of its sender to the database hangs until `answers`.
   * Everybody else's are answered.
   */
  async function hangs(send: () => unknown) {
    const locker = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    await locker.execute(sql`begin`);
    await locker.execute(sql`lock table issue_attachments in access exclusive mode`);
    void send();
    const waiting = async () => await t.db.execute(sql`select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'
      and query like '%issue_attachments%' and query not like 'lock table%'`) as unknown as Array<{ pid: number }>;
    await expect.poll(async () => onRecord((await t.runs())[0]!), { timeout: 30_000 }).toBe(true);
    await expect.poll(async () => (await waiting()).length, { timeout: 15_000 }).toBe(1);
    expect(await steered()).toEqual([["Ben", "pending"]]);
    const [{ pid }] = await waiting() as [{ pid: number }];
    process.kill(pid, "SIGSTOP");
    await locker.execute(sql`rollback`);
    await locker.$client.end();
    return { answers: () => { process.kill(pid, "SIGCONT"); }, /** The question is never answered: its connection breaks. The sender sends nothing. */ async breaks() {
      await t.db.execute(sql`select pg_terminate_backend(${pid})`);
      process.kill(pid, "SIGCONT");
    } };
  }
  /** This server has the run now, and hasn't written that into the run's log yet. Only after that does it look for what the earlier owner has left. */
  async function claims(run: { id: string }) {
    const client = runEventsDb(t.db).$client, unsafe = client.unsafe, state = { waits: false };
    let go!: () => void;
    const opened = new Promise<void>(resolve => { go = resolve; });
    client.unsafe = ((...query: Parameters<typeof unsafe>) => {
      if (!JSON.stringify(query[1] ?? []).includes("native.recovery.transition")) return unsafe(...query);
      state.waits = true;
      return opened.then(() => unsafe(...query));
    }) as typeof unsafe;
    const taken = takesOver(run);
    await expect.poll(() => state.waits, { timeout: 30_000 }).toBe(true).finally(() => { client.unsafe = unsafe; });
    return { looks: () => dialled(async () => { go(); await taken; }) };
  }

  boxIt("keeps the place the next owner gave it when its first sender fails later", async () => {
    const other = await t.otherServer(), run = await annasTurn(other.wakeup);
    const first = await hangs(() => writes(ben, WORDS, other.wakeup));
    try {
      await t.hold("steer");
      await dialled(() => takesOver(run));
      await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
      expect(await steered()).toEqual([["Ben", "pending"]]);
    } finally { first.answers(); }
    // Now the first sender, which has lost the run, learns that it can't send the words.
    await new Promise(resolve => setTimeout(resolve, 5_000));
    expect(await steered(), "the place is the next owner's").toEqual([["Ben", "pending"]]);
    await refusedFor(run, "March");
    await t.release("steer");
    await becomesBens(run);
  }, 200_000);

  boxIt("takes the person's stopped answer along when the next owner sends it, also when its first sender fails later", async () => {
    const other = await t.otherServer(), answer = await stoppedAnswer(), run = await annasTurn(other.wakeup);
    const first = await hangs(() => writes(ben, WORDS, other.wakeup));
    expect(await answer.status()).toBe("reserved");
    try {
      await t.hold("steer");
      await dialled(() => takesOver(run));
      await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
      expect(await answer.told(), "his words come with his answer").toEqual({ steered: 1, opened: 0 });
    } finally { first.answers(); }
    // The first sender, which has lost the run, takes nothing back from the next owner.
    await new Promise(resolve => setTimeout(resolve, 5_000));
    expect([await steered(), await answer.status(), await answer.moves()]).toEqual([[["Ben", "pending"]], "reserved", 3]);
    await t.release("steer");
    await becomesBens(run);
    expect([await answer.status(), await answer.told()]).toEqual(["delivered", { steered: 1, opened: 0 }]);
  }, 200_000);

  boxIt("brings the person's stopped answer once when its server died after it had sent it", async () => {
    const answer = await stoppedAnswer(), run = await diesUnanswered();
    await dialled(() => takesOver(run));
    expect([await steered(), await answer.status()], "the model can have both").toEqual([[["Ben", "pending"]], "reserved"]);
    await t.release("steer");
    await becomesBens(run);
    expect([await answer.status(), await answer.moves(), await answer.told()]).toEqual(["delivered", 1, { steered: 1, opened: 0 }]);
  }, 200_000);

  boxIt("keeps the person's stopped answer for his own run when the Runner refuses it in the next server's hands", async () => {
    const answer = await stoppedAnswer(), run = await diesUnanswered();
    await dialled(() => takesOver(run));
    await t.refuseSteer();
    await t.release("steer");
    await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "rejected"]]);
    expect((await finish()).map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
    expect([await delivered(), await answer.told(), await answer.status()]).toEqual([{ steered: 1, opened: 1 }, { steered: 1, opened: 1 }, "delivered"]);
  }, 200_000);

  boxIt("keeps the place of a second press of Steer when the first one, on a server that lost the run, fails later", async () => {
    await untilPressed(true);
    try {
      const other = await t.otherServer(), run = await annasTurn(other.wakeup);
      await writes(ben, WORDS);
      const { pressed } = await bensPage(run);
      let ended = "waits";
      const first = await hangs(() => other.press(...pressed).then(() => { ended = "steered"; }, () => { ended = "failed"; }));
      let second = "not yet";
      try {
        await t.hold("steer");
        await dialled(() => takesOver(run));
        await expect.poll(async () => (await steered())[0]?.[1], { timeout: 30_000 }).toBe("rejected");
        // He presses until this server has the Runner and sends it.
        await expect.poll(async () => {
          if (second !== "waits") { second = "waits"; void bensPage(run).then(page => page.press()).then(said => { second = said; }); }
          return (await t.steers()).length;
        }, { timeout: 45_000, interval: 500 }).toBe(1);
        expect(await steered()).toEqual([["Ben", "pending"]]);
      } finally { first.answers(); }
      await expect.poll(() => ended, { timeout: 30_000 }).toBe("failed");
      expect(await steered(), "the place is the second press's").toEqual([["Ben", "pending"]]);
      await t.release("steer");
      await expect.poll(() => second, { timeout: 15_000 }).toBe("steered");
      await becomesBens(run);
    } finally { await untilPressed(false); }
  }, 200_000);

  boxIt("gives its place back when the run goes to another server before a press of Steer on an older page is refused", async () => {
    await untilPressed(true);
    try {
      const other = await t.otherServer(), run = await annasTurn(other.wakeup), holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
      await writes(ben, WORDS);
      const { pressed } = await bensPage(run);
      await t.db.update(issueComments).set({ body: "And April and May, please.", updatedAt: new Date() }).where(eq(issueComments.body, WORDS));
      // The press has made the place, and its question for an earlier receipt hangs. Everybody else's are answered.
      await holder.execute(sql`begin`);
      await holder.execute(sql`lock table heartbeat_run_events in access exclusive mode`);
      let ended = "waits";
      void other.press(...pressed).then(() => { ended = "steered"; }, error => { ended = String(error); });
      const asking = async () => await t.db.execute(sql`select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'
        and query like '%from "heartbeat_run_events"%steering_acknowledgement%'`) as unknown as Array<{ pid: number }>;
      await expect.poll(async () => (await asking()).length, { timeout: 15_000 }).toBe(1);
      const [{ pid }] = await asking() as [{ pid: number }];
      process.kill(pid, "SIGSTOP");
      try {
        await holder.execute(sql`rollback`);
        await holder.$client.end();
        expect(await steered()).toEqual([["Ben", "pending"]]);
        await dialled(() => takesOver(run));
        expect([await steered(), ended], "nobody has refused the press yet").toEqual([[["Ben", "pending"]], "waits"]);
      } finally { process.kill(pid, "SIGCONT"); }
      await expect.poll(() => ended, { timeout: 30_000 }).toContain("changed");
      expect(await steered()).toEqual([["Ben", "rejected"]]);
      expect(await asks(run, "March").answer).toMatchObject({ status: 201 });
      expect(await madeFor()).toEqual([["March", "Anna"]]);
      expect(await t.steers()).toEqual([]);
    } finally { await untilPressed(false); }
    await finish();
  }, 200_000);

  /** The same stand-in model behind Codex's own door. */
  async function asCodex() {
    const root = dirname(t.controller), path = join(root, "codex");
    const source = await readFile(join(root, "pack/dist/cli/pi-app-server-proxy.cjs"), "utf8");
    await writeFile(path, `#!${process.execPath}\nif (process.argv.includes("--version")) { console.log("codex-cli 0.177.4"); process.exit(0); }\n${source
      .replaceAll("process.env.PAPERCLIP_PI_RUNTIME_DIR", "(process.env.CODEX_HOME || process.env.HOME)")
      .replace('|| waiting.some(entry => entry.name === "hold-answer")', '|| frame.method && waiting.some(entry => entry.name === "hold-answer")')}`);
    await chmod(path, 0o755);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_CODEX_PATH", path);
    await t.db.update(agents).set({ adapterConfig: { provider: "codex", model: "gpt-5.5", lifecycleMode: "warm", idleTimeoutMs: 600_000,
      env: { OPENAI_API_KEY: "made-up-key" } } }).where(eq(agents.id, t.agentId));
  }

  boxIt("serves the run's person when Codex refuses the message", async () => {
    await asCodex();
    const run = await openSteer();
    await t.refuseSteer("no active turn to steer");
    await t.release("steer");
    // Its sender is here, and knows it at once.
    await expect.poll(steered, { timeout: 5_000 }).toEqual([["Ben", "rejected"]]);
    expect(await asks(run, "March").answer).toMatchObject({ status: 201 });
    expect(await madeFor()).toEqual([["March", "Anna"]]);
    expect((await finish()).map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
  }, 200_000);

  /** The same database through a handle of its own: the first write of an event, or the first transaction, waits there until `go`. */
  function held(what: "event" | "transaction") {
    let go!: () => void;
    const opened = new Promise<void>(resolve => { go = resolve; }), state = { waits: false };
    const wait = async () => { state.waits = true; await opened; };
    const db = new Proxy(t.db, { get(target, key) {
      const value = Reflect.get(target, key) as unknown;
      if (key === "$client" && what === "event") return new Proxy(value as typeof target.$client, { get: (client, name) => name !== "unsafe" ? Reflect.get(client, name)
        : async (...query: Parameters<typeof client.unsafe>) => { await wait(); return client.unsafe(...query); } });
      // A receipt that settles an answer, too, is written in a transaction that heartbeat-run-events.ts opens. Others go on.
      if (key === "transaction" && (what === "transaction" || new Error().stack?.includes("heartbeat-run-events"))) return async (...work: Parameters<typeof target.transaction>) => { await wait(); return target.transaction(...work); };
      return typeof value === "function" ? value.bind(target) : value;
    } });
    return { db, go, untilHeld: () => expect.poll(() => state.waits, { timeout: 30_000 }).toBe(true) };
  }

  const onRecord = async (run: { id: string }) => (await t.db.execute(sql`select 1 from heartbeat_runs where id = ${run.id}
      and (result_json->'nativeSteeringCommands' @> '[{"state":"pending","reserved":true}]' or result_json->'automaticSteeringSends' @> '[{"state":"pending"}]')
    union all select 1 from agent_wakeup_requests where payload->>'issueId' = ${t.issueId} and payload->'queuedSteeringReservations' <> '{}'::jsonb`)).length > 0;
  /** The run's saved log is finished: the server found each event of the run in order. */
  async function logIsWhole(run: { id: string }) {
    await expect.poll(async () => (await t.runs()).find(row => row.id === run.id)!.logSha256, { timeout: 15_000 }).toMatch(/^(sha256:)?[0-9a-f]{64}$/);
    expect((await t.db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id))).map(event => event.message))
      .not.toContain("Run log persistence is incomplete");
  }

  const orders = (shared: boolean) => {
    boxIt("is taken once when a newer server gets the run while the older one still confirms it", async () => {
      const first = await t.otherServer(), run = await annasTurn(first.wakeup), answer = await holdAnswer();
      await writes(ben, WORDS, first.wakeup);
      await answer.untilAnswered(run);
      await dies(first);
      await answer.end();
      // The second server has begun to confirm the message, and hangs. The locks of the task and the run are free.
      const second = held("event"), confirming = settleAcceptanceLeftOpen(second.db, run.id).catch(() => undefined);
      await second.untilHeld();
      expect(await steered()).toEqual([["Ben", "pending"]]);
      const third = await t.otherServer(), ownerOf = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id)))[0]!.controllerGeneration;
      const before = await ownerOf();
      await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, run.id));
      await dialled(async () => { void third.takesOver().catch(() => undefined); });
      expect(await ownerOf(), "the run has a newer owner").toBeGreaterThan(before);
      second.go();
      await confirming;
      await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "accepted"]]);
      expect(await asks(run, "April").answer).toMatchObject({ status: 201 });
      expect(await madeFor()).toEqual([["April", "Ben"]]);
      const receipts = await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run.id), sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'kind' = 'steering_acknowledgement'`));
      expect(receipts, "one receipt").toHaveLength(1);
      expect((await finish()).map(row => [row.id, row.status, nameOf(row.responsibleUserId)])).toEqual([[run.id, "succeeded", "Ben"]]);
      expect(await delivered(), "the model has the words once").toEqual({ steered: 1, opened: 0 });
      await logIsWhole(run);
    }, 200_000);

    boxIt("keeps the place of a later press when a call that waited for an earlier one gives up", async () => {
      await untilPressed(true);
      try {
        const run = await annasTurn(), message = await writes(ben, WORDS), page = await bensPage(run);
        const place = { companyId: t.companyId, runId: run.id, issueId: t.issueId, messageId: message.id };
        const earlier = (await reserveSteeredIdentity(t.db, place))!, waiter = (await reserveSteeredIdentity(t.db, place))!;
        // The waiter has read in the journal that the message was not sent, and hangs before it takes the locks.
        const hung = held("transaction");
        const givesUp = giveUpPlace(hung.db, waiter);
        await hung.untilHeld();
        await giveUpPlace(t.db, earlier);
        expect(await steered()).toEqual([["Ben", "rejected"]]);
        await t.hold("steer");
        const pressed = page.press();
        await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
        hung.go();
        await givesUp;
        expect(await steered(), "the place is the later press's").toEqual([["Ben", "pending"]]);
        await refusedFor(run, "March");
        await t.release("steer");
        expect(await pressed).toBe("steered");
        await becomesBens(run);
      } finally { await untilPressed(false); }
    }, 200_000);

    boxIt("keeps the place of a later press that isn't on record yet when a call that waited for an earlier one gives up", async () => {
      await untilPressed(true);
      try {
        const run = await annasTurn(), message = await writes(ben, WORDS), page = await bensPage(run);
        const place = { companyId: t.companyId, runId: run.id, issueId: t.issueId, messageId: message.id };
        const earlier = (await reserveSteeredIdentity(t.db, place))!, waiter = (await reserveSteeredIdentity(t.db, place))!;
        const hung = held("transaction");
        const givesUp = giveUpPlace(hung.db, waiter);
        await hung.untilHeld();
        await giveUpPlace(t.db, earlier);
        // The later press makes its place, and hangs before it is on record: where servers share the work, the run's owner puts it there.
        const makes = await holdWrites("run_identity_contexts", "new.status = 'pending'", "update"), pressed = page.press();
        await expect.poll(makes.waiting, { timeout: 15_000 }).toBe(1);
        const holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
        await holder.execute(sql`begin`);
        await holder.execute(shared ? sql`select 1 from native_run_finalizations where run_id = ${run.id} for update` : sql`lock table heartbeat_run_events in access exclusive mode`);
        await makes.release();
        try {
          await expect.poll(steered, { timeout: 15_000 }).toEqual([["Ben", "pending"]]);
          expect(await onRecord(run), "nobody can see yet that it is being sent").toBe(false);
          hung.go();
          await givesUp;
          expect(await steered(), "the place is the later press's").toEqual([["Ben", "pending"]]);
        } finally { await holder.execute(sql`commit`); await holder.$client.end(); }
        await makes.end();
        expect(await pressed).toBe("steered");
        await becomesBens(run);
      } finally { await untilPressed(false); }
    }, 200_000);
  };
  orders(false);

  boxIt("says of a read through the server's API too that it can be repeated, when its server left it behind", async () => {
    const other = await t.otherServer();
    await t.hold("steer");
    const run = await annasTurn(other.wakeup);
    await writes(ben, WORDS, other.wakeup);
    await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
    await nobodyKnows(run);
    await t.calls("call_api", { operationId: "GET /api/issues/{id}", pathParams: { id: t.issueId } });
    await expect.poll(async () => (await journal(run, "event")).filter(entry => JSON.stringify(entry).includes("call_api")).length, { interval: 20 }).toBeGreaterThan(0);
    await dies(other);
    expect(await t.toolAnswers()).toEqual([]);
    await dialled(() => takesOver(run));
    await expect.poll(async () => (await t.toolAnswers()).length, { timeout: 40_000 }).toBe(1);
    expect((await t.toolAnswers())[0]).toContain("being reconciled");
    expect((await finish()).map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
  }, 200_000);

  // Servers that share the work: the message arrives here, the run lives on the other one, which sends it.
  describe("on servers that share the work", () => {
    let leave: () => Promise<void>;
    beforeEach(async () => {
      if (!boxSupported) return;
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString);
    });
    afterEach(async () => { if (boxSupported) await untilPressed(false); await leave?.(); vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", ""); });

    orders(true);

    async function openSteerElsewhere() {
      const other = await t.otherServer();
      await t.hold("steer");
      const run = await annasTurn(other.wakeup);
      await writes(ben, WORDS);
      await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
      expect(await steered()).toEqual([["Ben", "pending"]]);
      return { other, run };
    }

    boxIt("holds a call that arrives here until the other server has the acceptance", async () => {
      const { run } = await openSteerElsewhere();
      const call = asks(run, "April"), tool = gateway(run);
      await slowAcceptance();
      expect([call.state.answered, tool.state.answered], "they wait").toEqual([false, false]);
      await t.release("steer");
      expect(await call.answer).toMatchObject({ status: 201 });
      expect(await tool.answer).toBe("served");
      expect(await madeFor()).toEqual([["April", "Ben"]]);
      await t.release("answer");
      await expect.poll(async () => (await t.runs()).map(row => [row.id, row.status, nameOf(row.responsibleUserId)]), { timeout: 60_000 })
        .toEqual([[run.id, "succeeded", "Ben"]]);
      expect(await delivered()).toEqual({ steered: 1, opened: 0 });
    }, 200_000);

    boxIt("stays open when Codex gives no answer to a press of Steer", async () => {
      await untilPressed(true);
      try {
        await asCodex();
        const other = await t.otherServer();
        await t.hold("steer");
        const run = await annasTurn(other.wakeup);
        await writes(ben, WORDS);
        const pressed = (await bensPage(run)).press();
        await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
        await pressed;
        // The Runner waits 30 s for Codex, and then answers with an error that has the code of a refusal.
        await nobodyKnows(run);
        await new Promise(resolve => setTimeout(resolve, 3_000));
        expect(await steered(), "the model can have the words").toEqual([["Ben", "pending"]]);
        await refusedFor(run, "March");
        expect(await steered()).toEqual([["Ben", "pending"]]);
        expect((await t.steers()).length).toBe(1);
        await t.release("answer");
        await expect.poll(async () => (await t.runs()).map(row => [row.status, nameOf(row.responsibleUserId)]), { timeout: 90_000 })
          .toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
        expect(await delivered(), "his own run answers it").toEqual({ steered: 1, opened: 1 });
      } finally { await untilPressed(false); }
    }, 280_000);

    boxIt("can be discarded once its sender knows that it was refused, also when its place was already gone", async () => {
      const { run } = await openSteerElsewhere();
      const sends = async () => ((await t.runs())[0]!.resultJson?.automaticSteeringSends as Array<{ state: string }> ?? []).map(send => send.state);
      expect(await sends()).toEqual(["pending"]);
      // What a waiting call writes when the journal proves the refusal before the sender has cleaned up.
      await t.db.update(runIdentityContexts).set({ status: "rejected" }).where(and(eq(runIdentityContexts.runId, run.id), eq(runIdentityContexts.cause, "steering")));
      await t.refuseSteer();
      await t.release("steer");
      await expect.poll(async () => (await steerCommand(run))?.status, { timeout: 15_000 }).toBe("failed");
      const { pressed: [{ issue, actor, queueId, revision, commentId }] } = await bensPage(run);
      const discard = () => createQueuedCommentQueue(t.db, { deleteCommentReferenceSource: async () => {}, syncCommentExternalObjectsSafely: async () => {} } as never).discardQueuedComment({ issue, actor, commentId, queueId, revision, now: new Date(), logActivity: false } as never)
        .then(() => "discarded", error => String(error.code ?? error.message));
      await expect.poll(discard, { timeout: 15_000 }).toBe("discarded");
      expect(await sends()).toEqual(["rejected"]);
      expect(await asks(run, "March").answer).toMatchObject({ status: 201 });
      await t.release("answer");
      await expect.poll(async () => (await t.runs()).map(row => [row.id, row.status, nameOf(row.responsibleUserId)]), { timeout: 60_000 })
        .toEqual([[run.id, "succeeded", "Anna"]]);
      expect(await delivered(), "the model was asked once, and got nothing").toEqual({ steered: 1, opened: 0 });
    }, 200_000);

    /** From `begin` on, the sender of the queue's messages waits before its next transaction, so without any lock. Everybody else goes on. */
    function holdSender() {
      let go!: () => void;
      const opened = new Promise<void>(resolve => { go = resolve; }), transaction = t.db.transaction.bind(t.db), state = { begun: false, waits: false };
      t.db.transaction = (async (...work: Parameters<typeof transaction>) => {
        if (state.begun && new Error().stack?.includes("queued-comment-board-postgres")) { state.waits = true; await opened; }
        return transaction(...work);
      }) as typeof t.db.transaction;
      return { go, begin: () => { state.begun = true; }, untilHeld: () => expect.poll(() => state.waits, { timeout: 15_000 }).toBe(true) };
    }
    /** Ben writes while his stopped answer waits. His words go by themselves, or he presses Steer. */
    async function writesBesideAnswer(run: { id: string }, presses: boolean) {
      const message = await writes(ben, WORDS);
      if (!presses) return;
      // Until his message is in the queue, his page shows the answer there.
      await expect.poll(async () => (await t.db.execute(sql`select 1 from agent_wakeup_requests where status = 'deferred_issue_execution' and payload->>'commentId' = ${message.id}`)).length, { timeout: 15_000 }).toBe(1);
      void (await bensPage(run)).press();
    }
    /** Ben's words went into Anna's turn with his stopped answer, by themselves or by his press. Here is their sender. */
    async function openWithAnswer(presses: boolean) {
      const answer = await stoppedAnswer(), sender = holdSender();
      await untilPressed(presses);
      await t.hold("steer");
      const run = await annasTurn();
      await writesBesideAnswer(run, presses);
      await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
      expect([await steered(), await answer.status(), await answer.told()]).toEqual([[["Ben", "pending"]], "reserved", { steered: 1, opened: 0 }]);
      return { run, answer, sender, /** The Runner refuses the words. Their sender knows it, and has not cleaned up yet. */ async refuse() {
        sender.begin();
        await t.refuseSteer();
        await t.release("steer");
        await expect.poll(async () => (await steerCommand(run))?.status, { timeout: 15_000 }).toBe("failed");
        await sender.untilHeld();
      } };
    }
    /** The sender has written down that its send has failed. */
    const cleanedUp = (run: { id: string }) => expect.poll(async () => {
      const { automaticSteeringSends = [], nativeSteeringCommands = [] } = (await t.runs()).find(row => row.id === run.id)!.resultJson as Record<string, Array<{ state: string }>>;
      return [...automaticSteeringSends, ...nativeSteeringCommands].map(send => send.state);
    }, { timeout: 15_000 }).toEqual(["rejected"]);
    /** Anna's turn goes on to its end. Ben's own run then opens with his words and his answer, each once. */
    async function bensRunHasBoth(answer: Awaited<ReturnType<typeof stoppedAnswer>>) {
      const before = [await steered(), await answer.status(), await answer.moves()];
      expect((await finish()).map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
      expect({ before, words: await delivered(), answer: await answer.told(), after: await answer.status() }, "taken along once, given back once, and then with his words")
        .toEqual({ before: [[["Ben", "rejected"]], "held", 2], words: { steered: 1, opened: 1 }, answer: { steered: 1, opened: 1 }, after: "delivered" });
    }

    for (const [name, presses] of [["it went by itself", false], ["Ben pressed Steer", true]] as const) {
      boxIt(`keeps the person's stopped answer when a call ends its place before its sender has cleaned up: ${name}`, async () => {
        try {
          const { run, answer, sender, refuse } = await openWithAnswer(presses), call = asks(run, "March");
          await refuse();
          expect(await call.answer).toMatchObject({ status: 201 });
          expect(await madeFor()).toEqual([["March", "Anna"]]);
          expect(await steered(), "the call has ended the place").toEqual([["Ben", "rejected"]]);
          sender.go();
          await cleanedUp(run);
          await bensRunHasBoth(answer);
        } finally { await untilPressed(false); }
      }, 200_000);

      boxIt(`keeps the person's stopped answer when its sender cleans up first: ${name}`, async () => {
        try {
          const { run, answer, sender, refuse } = await openWithAnswer(presses), call = held("transaction");
          await refuse();
          // The call has read the refusal, and hangs before it takes the locks.
          const ends = settleFailedAcceptance(call.db, run.id);
          await call.untilHeld();
          sender.go();
          await expect.poll(steered, { timeout: 15_000 }).toEqual([["Ben", "rejected"]]);
          await cleanedUp(run);
          call.go();
          expect(await ends, "the place was gone").toBe(false);
          await bensRunHasBoth(answer);
        } finally { await untilPressed(false); }
      }, 200_000);

      boxIt(`keeps the person's stopped answer when a call and its sender end its place in the same moment: ${name}`, async () => {
        try {
          const { run, answer, sender, refuse } = await openWithAnswer(presses);
          await refuse();
          // The call holds the locks, and its write waits. The sender comes, and waits for the locks.
          const ending = await holdWrites("run_identity_contexts", "new.status = 'rejected'", "update"), ends = settleFailedAcceptance(t.db, run.id);
          await expect.poll(ending.waiting, { timeout: 15_000 }).toBe(1);
          sender.go();
          await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock' and wait_event <> 'advisory'`)).length, { timeout: 15_000 }).toBeGreaterThan(0);
          await ending.release();
          expect(await ends, "the call has ended the place").toBe(true);
          await cleanedUp(run);
          await ending.end();
          await bensRunHasBoth(answer);
        } finally { await untilPressed(false); }
      }, 200_000);
    }

    boxIt("keeps the person's stopped answer when a call finds the first send's refusal while the message is on its way a second time", async () => {
      const { run, answer } = await openWithAnswer(false), holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
      await t.refuseSteer();
      await t.release("steer");
      await cleanedUp(run);
      expect([await steered(), await answer.status()]).toEqual([[["Ben", "rejected"]], "held"]);
      // Now the model would take it. The message has its place and the answer again, and its sender still looks for files.
      await rm(join(dirname(t.controller), "model/refuse-steer"));
      await holder.execute(sql`begin`);
      await holder.execute(sql`lock table issue_attachments in access exclusive mode`);
      try {
        void reconsiderQueuedCommentSteering(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId });
        await expect.poll(steered, { timeout: 15_000 }).toEqual([["Ben", "pending"]]);
        expect(await answer.status()).toBe("reserved");
        expect(await settleFailedAcceptance(t.db, run.id), "the call has ended the place").toBe(true);
        expect([await steered(), await answer.status()]).toEqual([[["Ben", "rejected"]], "held"]);
      } finally { await holder.execute(sql`rollback`); await holder.$client.end(); }
      await expect.poll(async () => ((await t.runs())[0]!.resultJson?.automaticSteeringSends as Array<{ state: string }>).map(send => send.state), { timeout: 15_000 }).toEqual(["rejected", "rejected"]);
      expect((await finish()).map(row => [row.status, nameOf(row.responsibleUserId)])).toEqual([["succeeded", "Anna"], ["succeeded", "Ben"]]);
      expect([await delivered(), await answer.told(), await answer.status(), await answer.moves()], "the model was asked once in Anna's turn").toEqual([{ steered: 1, opened: 1 }, { steered: 1, opened: 1 }, "delivered", 5]);
    }, 200_000);

    /** Given back, and taken along again. A press is tried again each second until the Runner is there, and gives the answer back each time. */
    const takenAgain = async (answer: Awaited<ReturnType<typeof stoppedAnswer>>, presses = false) =>
      expect([await answer.told(), await answer.status(), presses || await answer.moves()]).toEqual([{ steered: 1, opened: 0 }, "delivered", presses || 3]);
    /** A sender that failed for certain has written that down. */
    const givenUp = () => expect.poll(async () => ((await t.runs())[0]!.resultJson?.automaticSteeringSends as Array<{ state: string }>)[0]!.state, { timeout: 15_000 }).toBe("rejected");

    for (const [name, presses] of [["it goes by itself", false], ["Ben pressed Steer", true]] as const) {
      boxIt(`takes the person's stopped answer along when the other server dies before it has sent it: ${name}`, async () => {
        await untilPressed(presses);
        const other = await t.otherServer(), answer = await stoppedAnswer(), run = await annasTurn(other.wakeup);
        const holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
        await holder.execute(sql`begin`);
        await holder.execute(sql`lock table issue_attachments in access exclusive mode`);
        await writesBesideAnswer(run, presses);
        await expect.poll(answer.status, { timeout: 30_000 }).toBe("reserved");
        await dies(other);
        await holder.execute(sql`rollback`);
        await holder.$client.end();
        expect([await steered(), await t.steers()]).toEqual([[["Ben", "pending"]], []]);
        await dialled(() => takesOver(run));
        await becomesBens(run);
        await takenAgain(answer, presses);
      }, 200_000);

      boxIt(`takes the person's stopped answer along when its first sender fails after the run has another owner and before that one looks: ${name}`, async () => {
        await untilPressed(presses);
        const other = await t.otherServer(), answer = await stoppedAnswer(), run = await annasTurn(other.wakeup);
        const first = await hangs(() => writesBesideAnswer(run, presses));
        expect(await answer.status()).toBe("reserved");
        const next = await claims(run);
        await first.breaks();
        // A press stays on record for whoever has the run, and its first sender writes nothing down.
        await (presses ? new Promise(resolve => setTimeout(resolve, 3_000)) : givenUp()); // test-budget:allow-sleep: the first sender writes nothing down here, so there is nothing to wait for
        await next.looks();
        await becomesBens(run);
        await takenAgain(answer, presses);
      }, 200_000);

      boxIt(`leaves the person's stopped answer with the next owner's send when its first sender fails after that: ${name}`, async () => {
        await untilPressed(presses);
        const other = await t.otherServer(), answer = await stoppedAnswer(), run = await annasTurn(other.wakeup);
        const first = await hangs(() => writesBesideAnswer(run, presses));
        try {
          await t.hold("steer");
          await dialled(() => takesOver(run));
          await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
        } finally { await first.breaks(); }
        await new Promise(resolve => setTimeout(resolve, 5_000)); // test-budget:allow-sleep: shows that the failed first sender moves nothing
        expect([await steered(), await answer.told(), await answer.status()]).toEqual([[["Ben", "pending"]], { steered: 1, opened: 0 }, "reserved"]);
        await t.release("steer");
        await becomesBens(run);
        await takenAgain(answer, presses);
      }, 200_000);
    }

    for (const [name, looksFirst] of [["before it looks", false], ["after it has looked", true]] as const) boxIt(`takes the person's stopped answer along when the same server has taken the run over again, and its first sender fails ${name}`, async () => {
      const answer = await stoppedAnswer(), run = await annasTurn(), first = await hangs(() => writesBesideAnswer(run, false));
      expect(await answer.status()).toBe("reserved");
      // What a server does when its lease of the run is over. It is still the same process when it takes the run again.
      expect((await detachNativeSessionsForRestart([run.id], undefined, { ownerLost: true })).detachedRunIds).toEqual([run.id]);
      const next = await claims(run);
      if (looksFirst) await next.looks();
      await first.breaks();
      await givenUp();
      if (!looksFirst) await next.looks();
      await becomesBens(run);
      await takenAgain(answer);
    }, 200_000);

    boxIt("brings the person's stopped answer once when its server has lost the run after it had sent it", async () => {
      const other = await t.otherServer(), answer = await stoppedAnswer();
      await t.hold("steer");
      const run = await annasTurn(other.wakeup);
      await writesBesideAnswer(run, false);
      await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
      await dialled(() => takesOver(run));
      // The first sender waits 10 s for the model's answer. Its server lives, and has lost the run.
      await new Promise(resolve => setTimeout(resolve, 12_000)); // test-budget:allow-sleep: the first sender really waits 10 s for the answer
      expect([await steered(), await answer.status()], "the model can have both").toEqual([[["Ben", "pending"]], "reserved"]);
      await t.release("steer");
      await becomesBens(run);
      expect([await answer.told(), await answer.status(), await answer.moves()]).toEqual([{ steered: 1, opened: 0 }, "delivered", 1]);
    }, 200_000);

    boxIt("goes on here when the other server dies with the acceptance open", async () => {
      const { other, run } = await openSteerElsewhere();
      await dies(other);
      await dialled(() => takesOver(run));
      expect(await steered()).toEqual([["Ben", "pending"]]);
      await t.release("steer");
      await expect.poll(steered, { timeout: 30_000 }).toEqual([["Ben", "accepted"]]);
      const runs = await finish();
      expect(runs.map(row => [row.id, row.status, nameOf(row.responsibleUserId)])).toEqual([[run.id, "succeeded", "Ben"]]);
      expect(await delivered(), "the model has the words once").toEqual({ steered: 1, opened: 0 });
    }, 200_000);
  });
});
