// Fork: a turn stalls in a sandbox. The provider confirms the interrupt, and then the turn never ends, so the run is cancelled and its task is held.
// The hold says that the conversation is saved. The Runner still has the turn open, and a copy of its files can't be opened again: the last good
// save has to stay. The message of the conversation's person then goes on from it, also when the server went in the middle of the stop.
// When the Runner itself is frozen, nothing proves that it stopped. The hold then promises nothing, neither that the conversation goes on nor a new one.
// Real queue, routes, workers, watchdog, executor, Runner and store. The provider of the sandbox and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { instanceSettingsService } from "../instance-settings.js";
import { owesBrokenOffRecord } from "./broken-off-turn.fork.js";

const SETTINGS = ["PAPERCLIP_CROSS_PROCESS_WORK", "PAPERCLIP_SERVER_ROLE", "HEARTBEAT_SCHEDULER_ENABLED", "PAPERCLIP_STALLED_RUN_STOP_MINUTES"] as const;

describeEmbeddedPostgres("a turn that stalls in a sandbox and never ends", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  const before = Object.fromEntries(SETTINGS.map(name => [name, process.env[name]]));
  afterEach(async () => {
    for (const [name, value] of Object.entries(before)) if (value === undefined) delete process.env[name]; else process.env[name] = value;
    await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt.each([
    ["one server", false, false, false, false], ["one server, which goes in the middle of the stop", false, true, false, false],
    ["several servers, and the one with the run goes in the middle of the stop", true, true, false, false], ["one server, and the Runner is frozen", false, false, true, false],
    ["one server, and somebody else had written into the turn", false, false, false, true],
  ])("leaves the last good save, and its person's message goes on from there: %s", async (_name, several, goes, frozen, joined) => {
    Object.assign(process.env, { PAPERCLIP_CROSS_PROCESS_WORK: String(several), PAPERCLIP_SERVER_ROLE: several ? "controller" : "all", HEARTBEAT_SCHEDULER_ENABLED: "true",
      PAPERCLIP_STALLED_RUN_STOP_MINUTES: "0.5" });
    t = await sandboxConversation(fixture);
    const { db, companyId, issueId } = t;
    await instanceSettingsService(db).updateExperimental({ enableStalledRunStop: true });
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    const saves = async () => (await db.select({ runId: nativeHarnessBackups.runId, status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId)))).filter(save => save.status !== "broken_off");
    const first = await t.startController();
    let servers = [first];
    await first.work();
    expect(await first.wake()).toMatchObject({ status: "succeeded" });
    await first.pause();
    await waitForCondition("the conversation to be saved", async () => (await saves()).some(save => save.status === "current"), 30_000);
    if (several) servers.push(await t.startController());
    await t.holdNext(["--accept-interrupt-without-terminal"]);
    void first.say("Check April too.").catch(() => undefined);
    await waitForCondition("the turn to write", async () => {
      const run = (await runs())[1];
      return run !== undefined && (await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, run.id)))).filter(event => event.type === "item.delta").length >= 20;
    }, 120_000);
    // Their words are in the turn that stalls, and the run acts for them from then on. The conversation stays its person's.
    const colleague = randomUUID();
    if (joined) {
      const now = new Date();
      await db.insert(authUsers).values({ id: colleague, name: "Colleague", email: `${colleague}@example.test`, emailVerified: true, createdAt: now, updatedAt: now });
      await db.insert(companyMemberships).values({ companyId, principalId: colleague, principalType: "user", status: "active", membershipRole: "admin" });
      const sent = await fetch(`${await first.serve()}/api/issues/${issueId}/comments`, { method: "POST", headers: { "content-type": "application/json", "x-test-user": colleague }, body: JSON.stringify({ body: "And May?" }) });
      expect(sent.status, await sent.text()).toBe(201);
      await waitForCondition("the colleague's message is steered into the turn", async () => (await runs())[1]!.responsibleUserId === colleague, 25_000);
    }
    if (several) await servers[1]!.work();
    const [good, stalled] = await runs(), saved = [{ runId: good!.id, status: "current" }];
    const stop = async () => (await runs())[1]!.resultJson?.stallTurnStop as { settlement?: { settled: boolean } } | undefined;
    const pass = async (done: () => Promise<boolean>, ms: number) => {
      for (const from = Date.now(); Date.now() - from < ms && !await done();) {
        for (const server of servers) await server.pass().catch(() => undefined);
        await new Promise(next => setTimeout(next, 1_000));
      }
    };
    const seen = async () => JSON.stringify({ opens: await t!.opens(), stops: t!.stops.length, saves: await saves(), runs: (await runs()).map(run => [run.id, run.status, run.errorCode, run.error]), stop: await stop() });
    if (goes) {
      await pass(async () => Boolean(await stop()), 90_000);
      await first.kill();
      servers = servers.filter(server => server !== first);
      if (!servers.length) { servers = [await t.startController()]; await servers[0]!.work(); }
    }
    if (frozen) expect(t.hangRunner().length).toBeGreaterThan(0);
    const holds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.status, "active")));
    await pass(async () => (await stop())?.settlement !== undefined && (await holds()).some(hold => hold.cause === (frozen ? "stalled_stop_unsettled" : "stalled_conversation_kept")), 300_000);
    expect((await runs())[1], await seen()).toMatchObject({ id: stalled!.id, status: "cancelled", errorCode: "run_stalled" });
    expect((await holds()).map(hold => hold.nextAction), await seen()).toEqual([frozen
      ? "This turn made no progress for 1 minute, so Paperclip stopped it. Paperclip could not confirm that its Runner stopped. Open the run and check its environment. "
        + "Once the run has stopped, the next message sets the task going again. Paperclip can't promise that the conversation goes on."
      : expect.stringContaining("Its conversation is saved. A message from Owner continues it.")]);
    // The files of the ended run are put away a moment later.
    for (let n = 0; n < 15; n++) await pass(async () => false, 1_000);
    expect(await saves(), await seen()).toEqual(saved);
    // No save has the stalled turn. Its conversation is kept as a record beside them, or its sandbox is kept until that is made.
    const [record] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
      eq(nativeHarnessBackups.runId, stalled!.id), eq(nativeHarnessBackups.status, "broken_off")));
    expect(record !== undefined || await owesBrokenOffRecord(db, { companyId, runId: stalled!.id }), await seen()).toBe(true);
    expect(await runs(), "nothing goes on by itself").toHaveLength(2);

    void servers[0]!.say("Please go on.").catch(() => undefined);
    // The colleague's message has a turn of its own after that.
    const ending = joined ? 4 : 3;
    await pass(async () => (await runs()).length >= ending && !["queued", "running"].includes((await runs()).at(-1)!.status), 200_000);
    const answered = await runs(), asked = (await t.heard()).find(turn => turn.text?.includes("Please go on.")), opens = await t.opens();
    expect(answered.map(run => run.status), await seen()).toEqual(["succeeded", "cancelled", "succeeded", ...(joined ? ["succeeded"] : [])]);
    expect(opens.at(joined ? 2 : -1), await seen()).toEqual({ event: "resume", thread: opens[0]!.thread });
    // From the last good turn: it doesn't know the stalled one, so it is told, and the files of that one are there.
    expect(asked).toMatchObject({ before: 1, files: ["march.txt"], text: expect.stringContaining("Please go on.") });
    if (joined) {
      const mays = (await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.body, "And May?")))).map(comment => comment.id);
      expect(answered.slice(2).map(run => [run.responsibleUserId, queuedCommentIdsFromRunContext(run.contextSnapshot).includes(mays[0]!)]), await seen()).toEqual([[t.owner, false], [colleague, true]]);
    }
    expect((await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))))[0]!.status).toBe("done");
    const told = (await db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId))).orderBy(asc(issueComments.createdAt)))
      .filter(comment => comment.authorType === "system").map(comment => comment.body);
    expect(told.filter(body => body.startsWith("New session")), "no new conversation").toEqual([]);
    console.info(`a stalled turn in a sandbox (${_name}): ${JSON.stringify(told)}`);
  }, 900_000);

  // Its first run has finished a good turn, and hangs in its next one. Nothing was saved in between, and the only copy has the open turn.
  boxIt("promises nothing when no earlier turn is saved, and the next message begins a new conversation at once", async () => {
    Object.assign(process.env, { PAPERCLIP_CROSS_PROCESS_WORK: "false", PAPERCLIP_SERVER_ROLE: "all", HEARTBEAT_SCHEDULER_ENABLED: "true", PAPERCLIP_STALLED_RUN_STOP_MINUTES: "0.5" });
    t = await sandboxConversation(fixture);
    const { db, companyId, issueId, agentId } = t;
    await instanceSettingsService(db).updateExperimental({ enableStalledRunStop: true });
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    const events = async (runId: string) => db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId))).orderBy(asc(heartbeatRunEvents.seq));
    const seen = async () => JSON.stringify({ opens: await t!.opens(), runs: (await runs()).map(run => [run.id, run.status, run.errorCode, run.error, run.resultJson?.stallTurnStop]) });
    const server = await t.startController();
    await server.work();
    await t.holdNext(["--accept-interrupt-without-terminal"]);
    void server.say("Check April.").catch(() => undefined);
    await waitForCondition("the turn to write", async () => {
      const run = (await runs())[0];
      return run !== undefined && (await events(run.id)).filter(event => event.eventType === "item.delta").length >= 20;
    }, 120_000);
    // Written, not lived: this provider can't run a second turn of its own in one run, so the record gets the end of an earlier one.
    const run = (await runs())[0]!, accepted = (await events(run.id)).findLast(event => event.eventType === "turn.accepted")!;
    for (const [eventType, change] of [["turn.completed", { turnId: "earlier-turn" }], ["turn.accepted", {}]] as const) await db.transaction(async tx => {
      const [next] = await tx.update(heartbeatRuns).set({ nextEventSeq: sql`${heartbeatRuns.nextEventSeq} + 1` })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id))).returning({ seq: heartbeatRuns.nextEventSeq });
      await tx.insert(heartbeatRunEvents).values({ companyId, runId: run.id, agentId, seq: next!.seq - 1, eventType, sourceEventId: `made-up:${randomUUID()}`, sourceInstanceId: accepted.sourceInstanceId,
        payload: { prpEvent: { ...(accepted.payload as { prpEvent: object }).prpEvent, eventType, ...change } } });
    });
    const pass = async (done: () => Promise<boolean>, ms: number) => {
      for (const from = Date.now(); Date.now() - from < ms && !await done();) { await server.pass().catch(() => undefined); await new Promise(next => setTimeout(next, 1_000)); }
    };
    const holds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.status, "active")));
    await pass(async () => (await holds()).some(hold => hold.cause === "stalled_conversation_kept"), 300_000);
    expect((await runs())[0], await seen()).toMatchObject({ status: "cancelled", errorCode: "run_stalled", resultJson: { stallTurnStop: { settlement: { settled: true } } } });
    expect((await holds()).map(hold => hold.nextAction), await seen()).toEqual(["This turn made no progress for 1 minute, so Paperclip stopped it. Its conversation has no saved point. The next message starts a new conversation."]);
    void server.say("Please go on.").catch(() => undefined);
    await pass(async () => (await runs()).length > 1 && !["queued", "running"].includes((await runs()).at(-1)!.status), 200_000);
    // No start tried the copy first.
    expect((await runs()).map(({ status }) => status), await seen()).toEqual(["cancelled", "succeeded"]);
    const opens = await t.opens();
    expect(opens.map(({ event }) => event), await seen()).toEqual(["start", "start"]);
    expect((await t.heard()).at(-1)).toMatchObject({ before: 0, files: ["march.txt"], text: expect.stringContaining("Please go on.") });
  }, 600_000);
});
