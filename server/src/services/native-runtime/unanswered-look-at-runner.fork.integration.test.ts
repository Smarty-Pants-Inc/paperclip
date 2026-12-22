// Fork: the server loses sight of a Runner at work. Only what proves that the Runner is gone ends the turn.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { agents, environmentLeases, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { handedOnRunnerBox } from "../environment-lease-handoff.js";

describeEmbeddedPostgres("a server that loses sight of a Runner at work", () => {
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const succeeded = { status: "succeeded" };
  // The provider's own words.
  const says = (words: string) => Array.from({ length: 100 }, () => ({ says: words }));
  const unconfirmed = "Boat command result_unconfirmed, evidence=unknown (possibly ran).", busy = "Boat API call failed (503) (service unavailable).";

  /** Two turns are done, and the third works, on the Runner that the first run started. */
  async function atWork() {
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "false");
    t = await sandboxConversation(fixture);
    const server = await t.startController();
    expect(await server.wake()).toMatchObject(succeeded);
    expect(await server.say("Check April.")).toMatchObject(succeeded);
    await t.askBeforeEnd();
    const answer = server.say("Check May.");
    await expect.poll(t.ending, { timeout: 60_000 }).toBe(true);
    const [runner] = t.runners();
    return { server, answer, runner: runner! };
  }
  const runs = () => t.db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.agentId))).orderBy(asc(heartbeatRuns.createdAt));
  const newest = async () => (await runs()).at(-1)!;
  const leaseOf = async (run: string) => (await t.db.select().from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.heartbeatRunId, run))))[0]!;
  const otherTask = async (db: Pick<Db, "insert">) => (await db.insert(issues).values({ companyId: t.companyId, title: "Another task",
    status: "in_progress", priority: "medium", assigneeAgentId: t.agentId }).returning({ id: issues.id }))[0]!.id;

  boxIt.each([
    { why: "the provider cannot say whether the look ran", ms: 45_000, answers: says(unconfirmed) },
    { why: "the box's home folder is not there yet", ms: 3_000, answers: Array(3).fill("no home") },
    { why: "the look hangs, as a read there does", ms: 45_000, answers: Array(4).fill("hangs") },
    { why: "the box has no word about the look", ms: 3_000, answers: Array(2).fill("lost") },
    { why: "the provider is busy", ms: 35_000, answers: says(busy) },
  ])("goes on with the turn when $why", async ({ ms, answers }) => {
    const { server, answer, runner } = await atWork();
    await t.loseSight(ms, answers);
    expect(t.looks()).toBeGreaterThan(0);
    await t.endNow();
    expect(await answer).toMatchObject(succeeded);
    expect(await server.say("Check June.")).toMatchObject(succeeded);
    const turns = await t.turns();
    expect(turns.map(({ before }) => before)).toEqual([0, 1, 2, 3]);
    expect(new Set(turns.map(({ thread }) => thread)).size).toBe(1);
    expect(t.runners()).toEqual([runner]);
  }, 300_000);

  boxIt("goes on with the first turn of a box, in the middle of a tool's work", async () => {
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "false");
    t = await sandboxConversation(fixture);
    const server = await t.startController();
    await t.workNextTurn();
    const answer = server.wake();
    await expect.poll(t.toolLines, { timeout: 60_000 }).toBeGreaterThan(5);
    await t.loseSight(45_000, says(unconfirmed));
    expect(t.looks()).toBeGreaterThan(0);
    await t.endNow();
    expect(await answer).toMatchObject(succeeded);
    expect(t.runners()).toHaveLength(1);
  }, 300_000);

  boxIt.each([
    { what: "that the box is gone", words: "Boat API call failed (404)." },
    { what: "that it refuses the key", words: "Boat API call failed (401)." },
    { what: "that the lease is not ours any more", words: "Boat sandbox lease is no longer active." },
  ])("does not wait when the provider says $what", async ({ words }) => {
    const { answer } = await atWork();
    const lost = Date.now();
    void t.loseSight(75_000, says(words));
    expect(await answer).not.toMatchObject(succeeded);
    expect(Date.now() - lost).toBeLessThan(70_000);
  }, 300_000);

  boxIt.each([
    { gone: "ended", end: () => t.stopRunner(true) },
    { gone: "is gone with the machine's restart", end: () => t.putToSleep(true) },
  ])("does not wait for a Runner that $gone", async ({ end }) => {
    const { answer, runner } = await atWork();
    const lost = Date.now();
    await end();
    await expect.poll(async () => (await newest()).status !== "running" || t.runners().some(other => other !== runner), { timeout: 60_000 }).toBe(true);
    expect(Date.now() - lost).toBeLessThan(30_000);
    await t.endNow();
    await answer;
  }, 300_000);

  boxIt("does not wait for a box that was stopped", async () => {
    const { answer } = await atWork();
    const lost = Date.now();
    await t.putToSleep();
    expect(await answer).not.toMatchObject(succeeded);
    expect(Date.now() - lost).toBeLessThan(60_000);
  }, 300_000);

  boxIt("does not make a person's Stop wait, and nothing comes back after it", async () => {
    const { server, answer } = await atWork();
    const away = t.loseSight(20_000, says(busy));
    await expect.poll(t.looks, { timeout: 30_000 }).toBeGreaterThan(1);
    const pressed = Date.now();
    expect(await server.cancel("person")).toBe("cancelled");
    expect(Date.now() - pressed).toBeLessThan(15_000);
    await away;
    await t.endNow();
    expect(await answer).toMatchObject({ status: "cancelled" });
    expect((await newest()).status).toBe("cancelled");
  }, 300_000);

  boxIt("does not let the Runner back when its box went to another task meanwhile", async () => {
    const { answer } = await atWork();
    const away = t.loseSight(45_000, says(unconfirmed));
    const { id } = await leaseOf((await newest()).id);
    await t.db.update(environmentLeases).set({ issueId: await otherTask(t.db) }).where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.id, id)));
    await away;
    await t.endNow();
    expect(await answer).not.toMatchObject(succeeded);
  }, 300_000);

  // The rows are the product's own, of a third turn at work. One of them changes at a time, and nothing of it stays.
  boxIt("follows a lease that was handed on only while every row says it is the same conversation's Runner at work", async () => {
    const { answer } = await atWork();
    const [first, second, third] = await runs(), [started, middle, now] = [await leaseOf(first!.id), await leaseOf(second!.id), await leaseOf(third!.id)];
    expect(new Set([started, middle, now].map(({ id }) => id)).size).toBe(3);
    expect(await handedOnRunnerBox(t.db, started)).toBe(started.providerLeaseId);
    const run = (values: Partial<typeof heartbeatRuns.$inferInsert>) => (db: Db) => db.update(heartbeatRuns).set(values)
      .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, third!.id)));
    const lease = (id: string, values: object) => (db: Db) => db.update(environmentLeases).set(values)
      .where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.id, id)));
    const changes: Record<string, (db: Db) => Promise<unknown>> = {
      "another conversation of the task works there": run({ nativeSessionId: randomUUID() }),
      "another Runner works there": run({ runnerInstanceId: randomUUID() }),
      "the run has ended": run({ status: "succeeded" }),
      "a person stopped the run": run({ resultJson: { personStop: { requestedAt: new Date().toISOString() } } }),
      "the run is being cancelled": run({ resultJson: { executionCancellation: { state: "requested" } } }),
      "the box was handed on to another task": async db => lease(now.id, { issueId: await otherTask(db) })(db),
      "another task had it in between": async db => lease(middle.id, { issueId: await otherTask(db) })(db),
      "another agent has it": async db => {
        const [agent] = await db.insert(agents).values({ companyId: t.companyId, name: "Another", role: "engineer", adapterType: "paperclip_runner" }).returning();
        await run({ agentId: agent!.id })(db);
      },
      "a handover is not on record": lease(middle.id, { metadata: sql`${environmentLeases.metadata} - 'reusableLeaseSuccessor'` }),
      "a handover is not in order": lease(started.id, { status: "released" }),
      "nobody has it": lease(now.id, { status: "released" }),
    };
    const accepted: string[] = [];
    for (const [what, change] of Object.entries(changes)) {
      const undone = new Error("undone");
      await t.db.transaction(async tx => {
        await change(tx as unknown as Db);
        if (await handedOnRunnerBox(tx as unknown as Db, started) !== null) accepted.push(what);
        throw undone;
      }).catch(error => { if (error !== undone) throw error; });
    }
    expect(accepted).toEqual([]);
    expect(await handedOnRunnerBox(t.db, started)).toBe(started.providerLeaseId);
    await t.endNow();
    expect(await answer).toMatchObject(succeeded);
  }, 300_000);
});
