// Fork: the server loses sight of a Runner at work. Only what proves that the Runner is gone ends the turn.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { agents, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import type { Look } from "../../__tests__/helpers/lost-sight.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { handedOnRunnerBox } from "../environment-lease-handoff.js";

describeEmbeddedPostgres("a server that loses sight of a Runner at work", () => {
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const succeeded = { status: "succeeded" };
  // The provider's own words.
  const unconfirmed = "Boat command result_unconfirmed, evidence=unknown (possibly ran).", busy = "Boat API call failed (503) (service unavailable).";
  const says = (words: string, times = 200) => Array.from<Look>({ length: times }).fill({ says: words });
  const seconds = (count: number) => () => new Promise(resolve => setTimeout(resolve, count * 1_000));
  const others = process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true";

  async function startServer(shared = others) {
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "false");
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared));
    const server = await t.startController();
    if (shared) await server.shareWork();
    return server;
  }
  /** Earlier turns are done, and this one speaks, on the Runner that the first run started. */
  async function atWork({ earlier = 2, shared = others } = {}) {
    t = await sandboxConversation(fixture);
    const server = await startServer(shared);
    for (let turn = 0; turn < earlier; turn++) expect(await (turn ? server.say("Check April.") : server.wake())).toMatchObject(succeeded);
    await t.sight.sayWords();
    const answer = earlier ? server.say("Check May.") : server.wake();
    await expect.poll(async () => t.sight.said() > 4 && (await spoken()).length > 0, { timeout: 90_000 }).toBe(true);
    const [runner] = t.sight.runners();
    return { server, answer, runner: runner! };
  }
  const runs = () => t.db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, error: heartbeatRuns.error }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.agentId))).orderBy(asc(heartbeatRuns.createdAt));
  const newest = async () => (await runs()).at(-1)!;
  /** What the newest run has on record of the words, in the order in which a person reads them. */
  const spoken = async () => (await t.db.select({ text: sql<string>`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,text}'` }).from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.runId, (await newest()).id), eq(heartbeatRunEvents.eventType, "item.delta"))).orderBy(asc(heartbeatRunEvents.seq)))
    .map(({ text }) => text).join("");
  const words = (count: number) => Array.from({ length: count }, (_, word) => `w${word + 1} `).join("");
  const leaseOf = async (run: string) => (await t.db.select().from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.heartbeatRunId, run))))[0]!;
  const otherTask = async (db: Pick<Db, "insert">) => (await db.insert(issues).values({ companyId: t.companyId, title: "Another task",
    status: "in_progress", priority: "medium", assigneeAgentId: t.agentId }).returning({ id: issues.id }))[0]!.id;
  /** The turn ends well, with each word once, and the next one knows them all. Nothing else was started meanwhile. */
  async function goesOn({ server, answer, runner }: Awaited<ReturnType<typeof atWork>>, earlier = 2) {
    const at = await newest();
    await t.sight.endWords();
    expect(await answer, (await newest()).error ?? "").toMatchObject({ id: at.id, ...succeeded });
    expect(await spoken()).toBe(words(t.sight.said()));
    expect(await server.say("Check June.")).toMatchObject(succeeded);
    const turns = await t.turns();
    expect(turns.map(({ before }) => before)).toEqual(Array.from({ length: earlier + 2 }, (_, turn) => turn));
    expect(new Set(turns.map(({ thread }) => thread)).size).toBe(1);
    expect(t.sight.runners()).toEqual([runner]);
  }

  boxIt.each<{ why: string; time: number; answers: Look[]; shared?: boolean; earlier?: number }>([
    // As it was on a real server: one look, and after its time the provider cannot say whether it ran.
    { why: "one look has no answer", time: 45, answers: [{ says: unconfirmed, after: 35_000 }] },
    { why: "one look has no answer, and the servers share their work", time: 45, answers: [{ says: unconfirmed, after: 35_000 }], shared: true },
    { why: "the provider cannot say whether the look ran", time: 45, answers: says(unconfirmed) },
    { why: "the home folder is not there yet", time: 3, answers: Array<Look>(3).fill("no home") },
    { why: "the look hangs, as a read there does", time: 45, answers: Array<Look>(4).fill("hangs") },
    { why: "the sandbox has no word about the look", time: 3, answers: Array<Look>(2).fill("lost") },
    { why: "the provider is busy", time: 35, answers: says(busy) },
    { why: "it is the first turn of the sandbox", time: 45, answers: says(unconfirmed), earlier: 0 },
  ])("goes on with the turn when $why", async ({ time, answers, shared, earlier }) => {
    const work = await atWork({ earlier, shared });
    await t.sight.lose(seconds(time), answers);
    await expect.poll(t.sight.looks, { timeout: 30_000 }).toBeGreaterThan(0);
    await goesOn(work, earlier);
  }, 300_000);

  boxIt("goes on with the turn while another server looks after what is left behind", async () => {
    const work = await atWork({ shared: true }), other = await startServer(true);
    await t.sight.lose(async () => {
      const end = Date.now() + 45_000;
      while (Date.now() < end) { await other.round(); await seconds(1)(); }
    }, says(unconfirmed));
    await goesOn(work);
  }, 300_000);

  boxIt.each([
    { what: "that the sandbox is gone", tells: "Boat API call failed (404)." },
    { what: "that it refuses the key", tells: "Boat API call failed (401)." },
    { what: "that the lease is not ours any more", tells: "Boat sandbox lease is no longer active." },
  ])("does not wait when the provider says $what", async ({ tells }) => {
    const { answer } = await atWork(), lost = Date.now();
    void t.sight.lose(seconds(75), says(tells));
    expect(await answer).not.toMatchObject(succeeded);
    expect(Date.now() - lost).toBeLessThan(70_000);
  }, 300_000);

  boxIt.each([
    { gone: "ended", end: () => t.sight.endRunner() },
    { gone: "is gone with the machine's crash", end: () => t.sight.restart() },
  ])("does not wait for a Runner that $gone", async ({ end }) => {
    const { answer, runner } = await atWork(), lost = Date.now();
    end();
    await expect.poll(async () => (await newest()).status !== "running" || t.sight.runners().some(other => other !== runner), { timeout: 60_000 }).toBe(true);
    expect(Date.now() - lost).toBeLessThan(30_000);
    // The stand-in model does not take the cut turn up again: what the next Runner does with it is not asked here.
    void answer.catch(() => undefined);
  }, 300_000);

  boxIt("does not wait for a sandbox that was stopped", async () => {
    const { answer } = await atWork(), lost = Date.now();
    t.sight.stop();
    expect(await answer).not.toMatchObject(succeeded);
    expect(Date.now() - lost).toBeLessThan(60_000);
  }, 300_000);

  boxIt.each([
    { connections: "break", shared: false }, { connections: "stay", shared: false }, { connections: "break", shared: true },
  ] as const)("ends the turn of a machine that never answers again (its connections $connections, shared work: $shared)", async ({ connections, shared }) => {
    const { answer } = await atWork({ shared }), lost = Date.now();
    t.sight.fallSilent(connections);
    expect(await answer).not.toMatchObject(succeeded);
    const took = Date.now() - lost;
    console.info(`a machine silent for good (connections ${connections}, shared ${shared}): the turn ended after ${Math.round(took / 1000)} s: ${(await newest()).error}`);
    expect(took).toBeLessThan(300_000);
  }, 480_000);

  boxIt.each([{ shared: false }, { shared: true }])("does not make a person's Stop wait, and nothing comes back after it (shared work: $shared)", async ({ shared }) => {
    const { server, answer } = await atWork({ shared }), away = t.sight.lose(seconds(20), says(busy));
    await expect.poll(t.sight.looks, { timeout: 30_000 }).toBeGreaterThan(1);
    const pressed = Date.now();
    expect(await server.stop()).toMatchObject({ status: "cancelled" });
    expect(Date.now() - pressed).toBeLessThan(15_000);
    await away;
    expect(await answer).toMatchObject({ status: "cancelled" });
    expect((await newest()).status).toBe("cancelled");
  }, 300_000);

  boxIt("ends with a person's Stop also when the machine never answers again", async () => {
    const { server, answer } = await atWork({ shared: true });
    t.sight.fallSilent("break");
    await expect.poll(t.sight.looks, { timeout: 60_000 }).toBeGreaterThan(1);
    const pressed = Date.now();
    expect(await server.stop()).toMatchObject({ status: "cancelled" });
    expect(await answer).toMatchObject({ status: "cancelled" });
    const took = Date.now() - pressed;
    console.info(`Stop on a silent machine: ended after ${Math.round(took / 1000)} s`);
    expect(took).toBeLessThan(180_000);
  }, 480_000);

  boxIt("does not let the Runner back when its sandbox went to another task meanwhile", async () => {
    const { answer } = await atWork(), away = t.sight.lose(seconds(45), says(unconfirmed));
    const { id } = await leaseOf((await newest()).id);
    await t.db.update(environmentLeases).set({ issueId: await otherTask(t.db) }).where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.id, id)));
    await away;
    await t.sight.endWords();
    expect(await answer).not.toMatchObject(succeeded);
  }, 300_000);

  // The rows are the product's own, of a third turn at work. One of them changes at a time, and nothing of it stays.
  boxIt("follows a lease that was handed on only while every row says it is the same conversation's Runner at work", async () => {
    const { answer } = await atWork();
    const [first, second, third] = await runs(), [started, middle, now] = [await leaseOf(first!.id), await leaseOf(second!.id), await leaseOf(third!.id)];
    expect(new Set([started, middle, now].map(({ id }) => id)).size).toBe(3);
    expect(await handedOnRunnerBox(t.db, started)).toBe(started.providerLeaseId);
    const run = (values: Partial<typeof heartbeatRuns.$inferInsert>, id = third!.id) => (db: Db) => db.update(heartbeatRuns).set(values)
      .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, id)));
    const lease = (id: string, values: object) => (db: Db) => db.update(environmentLeases).set(values)
      .where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.id, id)));
    const changes: Record<string, (db: Db) => Promise<unknown>> = {
      "the run has ended": run({ status: "succeeded" }),
      "a person stopped the run": run({ resultJson: { personStop: { requestedAt: new Date().toISOString() } } }),
      "the run is being cancelled": run({ resultJson: { executionCancellation: { state: "requested" } } }),
      "the box was handed on to another task": async db => lease(now.id, { issueId: await otherTask(db) })(db),
      "another task had it in between": async db => lease(middle.id, { issueId: await otherTask(db) })(db),
      "a handover is not on record": lease(middle.id, { metadata: sql`${environmentLeases.metadata} - 'reusableLeaseSuccessor'` }),
      "a handover is not in order": lease(started.id, { status: "released" }),
      "nobody has it": lease(now.id, { status: "released" }),
    };
    // Every link counts, not only the two ends: the run that started the Runner, the one between, and the one at work. The database
    // itself never lets such a run change or lose its task.
    for (const [which, { id }] of Object.entries({ first: first!, middle: second!, last: third! })) {
      changes[`the ${which} run is another agent's`] = async db => {
        const [agent] = await db.insert(agents).values({ companyId: t.companyId, name: "Another", role: "engineer", adapterType: "paperclip_runner" }).returning();
        await run({ agentId: agent!.id }, id)(db);
      };
      changes[`the ${which} run is another conversation's`] = run({ nativeSessionId: randomUUID() }, id);
      changes[`the ${which} run names no conversation`] = run({ nativeSessionId: null }, id);
      changes[`the ${which} run had another Runner`] = run({ runnerInstanceId: randomUUID() }, id);
      changes[`the ${which} run names no Runner`] = run({ runnerInstanceId: null }, id);
    }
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
    await t.sight.endWords();
    expect(await answer).toMatchObject(succeeded);
  }, 300_000);
});
