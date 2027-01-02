// Fork: Pi opened the saved conversation, and then did not answer the start of the turn in time. The same run tries again and goes on in
// that conversation, and Pi gets the message once. Real queue, PostgreSQL, executor and Runner. The provider is a stand-in at its
// plug-in's RPC edge, and so is Pi: what its driver says of a cut-off start is tried with the real one in the driver's own repository.
import { readFile } from "node:fs/promises";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRunEvents, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("Pi is silent at the start of a turn", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); });

  /** In short lines: what each run came to, what the model heard, and the Runner's saved state. */
  const tell = async () => [...(await t.runs()).map(run => `run ${run.status} ${run.errorCode} ${run.error?.slice(0, 170)}`),
    ...(await t.model()).map(entry => `model ${entry.event} ${entry.thread.slice(-6)} ${entry.before ?? ""}`),
    ...await Promise.all((await t.providerStates()).map(async path => { const state = JSON.parse(await readFile(path, "utf8"));
      return `saved ${state.lifecycle} ${state.ambiguousTurnStartPending} ${state.activeProviderTurnId}`; }))].join("\n");

  /** What a person can read of a run: its events in their order, and its log. */
  async function recordOf(runId: string) {
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db), errorHandler);
    const read = async (path: string) => {
      const answer = await request(app).get(`/api/heartbeat-runs/${runId}${path}`);
      expect(answer.status, `${path} ${answer.text.slice(0, 300)}`).toBe(200);
      return answer.body;
    };
    return { events: (await read("/events?limit=1000") as { seq: number; eventType: string; createdAt: string }[]).map(event => `${event.seq} ${event.eventType} ${event.createdAt}`),
      log: (await read("/log?offset=0&limitBytes=900000") as { content: string }).content };
  }

  /** One answered message, a night, and the next message, whose start Pi doesn't answer in time. Then the server's own next steps. */
  async function silentThenServer(silence: () => Promise<void>) {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)))
      .some(copy => copy.status === "current"), { timeout: 30_000 }).toBe(true);
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    for (const box of t.boxes.values()) box.halt();
    await silence();
    await t.say(WORDS);
    await t.drain();
    const second = (await t.runs())[1]!, before = [await recordOf(first!.id), await recordOf(second.id)];
    // As its clock would take them.
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60_000));
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      return (await t.drain()).at(-1)!.status;
    }, { timeout: 200_000, interval: 1_000 }).toBe("succeeded").catch(async error => { throw new Error(`${error}\n${await tell()}`); });
    // Nothing that was on record is gone or changed: the run before, and this one's first try.
    const after = [await recordOf(first!.id), await recordOf(second.id)];
    expect(after[0]).toEqual(before[0]);
    expect(after[1]!.events.slice(0, before[1]!.events.length)).toEqual(before[1]!.events);
    expect(after[1]!.log.startsWith(before[1]!.log), "the log of the first try").toBe(true);
    return first!;
  }
  const conversations = async () => (await t.opens()).filter(open => open.event === "start").length;

  boxIt.each([["it has not taken the message in", () => t.holdNextTurnStart(), "ambiguous_turn_start_not_created"],
    ["it has taken the message in", () => t.holdNextTurn(), "ambiguous_turn_start_lost"],
    ["it answers after the server has given up", () => t.answerNextTurnLate(31_000), null]] as const)(
    "the same run tries again, and the message is answered in the same conversation, once: %s", async (_, silence, code) => {
    const first = await silentThenServer(silence), runs = await t.runs();
    expect(await conversations(), await tell()).toBe(1);
    expect(runs).toHaveLength(2);
    expect(runs[1]).toMatchObject({ nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect(await t.heard(WORDS), await tell()).toBe(1);
    const said = (await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runs[1]!.id))).map(event => JSON.stringify(event.payload));
    if (code) expect(said.some(payload => payload.includes(code)), `no ${code}`).toBe(true);
  }, 400_000);

  boxIt("an older driver can't tell what became of the start: the message is answered in a new conversation, without a person", async () => {
    await t.olderDriver();
    await silentThenServer(() => t.holdNextTurn());
    expect(await conversations(), await tell()).toBe(2);
    expect((await t.turns()).at(-1)!.text).toContain(WORDS);
  }, 400_000);
});
