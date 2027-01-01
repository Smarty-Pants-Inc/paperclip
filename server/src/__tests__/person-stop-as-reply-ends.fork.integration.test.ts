// Fork: a person presses Stop just as a reply ends by itself. Pi has ended the turn, and the server has not been told yet, so the Stop goes to Pi, which
// refuses it: its turn is over. The Stop is too late. The run keeps its own end, and the next message goes on in the same conversation.
// Real routes, queue, workers, executor, Runner and PostgreSQL, on a server that works alone and on one that shares its work with others. Stand-ins are
// only the sandbox provider and the model.
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "./helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("one Stop just as a reply ends by itself, then the next message", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  const several = { PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true" };
  const before = Object.fromEntries([...Object.keys(several), "PAPERCLIP_EPHEMERAL_SERVER"].map(name => [name, process.env[name]]));
  afterEach(async () => {
    for (const [name, value] of Object.entries(before)) if (value === undefined) delete process.env[name]; else process.env[name] = value;
    // The cases share a company. The next one's server would go on with what a failed case left open.
    if (t) {
      await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
      await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, t.companyId),
        inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"])));
    }
    await t?.close();
    t = undefined;
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  /** A task whose agent works for the first time, on a server of this mode. */
  async function start(mode: string, options: Parameters<typeof sandboxConversation>[1], prepare?: (task: NonNullable<typeof t>) => Promise<void>) {
    for (const name of Object.keys(before)) delete process.env[name];
    if (mode === "cross-process work") Object.assign(process.env, several);
    const task = t = await sandboxConversation(fixture, options), { db, companyId, issueId } = task;
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    const events = async (type: string) => (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, type), inArray(heartbeatRunEvents.runId, (await runs()).map(run => run.id))))).length;
    const controller = await task.startController();
    await controller.work();
    const server = await controller.serve();
    const post = async (path: string, body: unknown) => {
      const response = await fetch(`${server}/api${path}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
      return { status: response.status, body: await response.json() as Record<string, unknown> };
    };
    await prepare?.(task);
    const turn = controller.wake();
    return { task, runs, events, turn, stop: async () => post(`/heartbeat-runs/${(await runs())[0]!.id}/cancel`, {}),
      /** The person writes again, once the first run is over. What came of all of it. */
      async next(stop?: { status: number }) {
        await turn;
        await waitForCondition("the run to end", async () => ["succeeded", "failed", "cancelled"].includes((await runs())[0]!.status), 120_000);
        const next = await post(`/issues/${issueId}/comments`, { body: "Check April too." });
        await waitForCondition("the next message to be answered", async () => (await runs()).slice(1).some(run => run.status === "succeeded"), 180_000).catch(() => undefined);
        const after = await runs();
        const seen = { stop: stop?.status, atPi: await task.stopsAtPi(), runs: after.map(run => run.status), next: next.status,
          conversations: (await task.opens()).filter(open => open.event === "start").length,
          // How many of the person's turns the model already had when each one reached it. A lost conversation reads 0 twice.
          knew: (await task.turns()).map(({ before: known }) => known) };
        return { seen, said: JSON.stringify({ ...seen, why: after.map(run => run.errorCode) }) };
      } };
  }
  const attemptOf = (run: typeof heartbeatRuns.$inferSelect) => (run.resultJson?.personStopAttempts as { state: string; ownerBootId?: string }[] | undefined)?.[0];
  const kept = { runs: ["succeeded", "succeeded"], next: 201, conversations: 1, knew: [0, 1] };
  const modes = ["one process", "cross-process work"];
  const held = { modelArgs: ["--hold-first-durable-turn", "--held-output", "--held-output-count", "20"] };

  // The model ends its reply with its result reported, or with words only. The server hears of Pi's refusal first, or of the end, or of the end 2 s later.
  const cases = modes.flatMap(mode => [...["its result", "words only"].flatMap(reply => (["refusal-first", "end-first"] as const)
    .map(order => ({ mode, reply, order }))), { mode, reply: "its result", order: "end-later" as const }]);
  boxIt.each(cases)("$mode, the reply ends with $reply, $order: keeps the run and the conversation", async ({ mode, reply, order }) => {
    const { task, runs, events, stop, next } = await start(mode, { modelArgs: reply === "words only" ? [] : null }, task => task.keepTurnEnd(order));
    await waitForCondition("Pi to end the turn", task.turnEndKept, 120_000);
    // The server knows the turn. Only its end has not come yet.
    await waitForCondition("the server to have the turn", async () => await events("turn.started") > 0, 60_000);
    expect((await runs())[0]!.status).toBe("running");
    const { seen, said } = await next(await stop());
    expect(seen, said).toEqual({ stop: 200, atPi: ["refused"], ...kept });
  }, 420_000);

  // The provider cuts the reply short just as Stop is pressed. Such a run ends as cancelled, with or without the Stop. The conversation goes on all the same.
  boxIt.each(modes.flatMap(mode => (["refusal-first", "end-first"] as const).map(order => ({ mode, order }))))(
    "$mode, the provider cuts the turn short, $order: keeps the conversation", async ({ mode, order }) => {
    const { task, events, stop, next } = await start(mode, { modelArgs: null }, task => task.keepTurnEnd(order, true));
    await waitForCondition("the provider to cut the turn", task.turnEndKept, 120_000);
    await waitForCondition("the server to have the turn", async () => await events("turn.started") > 0, 60_000);
    const { seen, said } = await next(await stop());
    expect(seen, said).toEqual({ stop: 200, atPi: ["refused"], ...kept, runs: ["cancelled", "succeeded"] });
  }, 420_000);

  // Nobody knows whether such a Stop worked, so the saved end of the turn must not make it one that came too late: the run keeps it.
  boxIt("cross-process work, Pi never answers the Stop and its turn ends: the Stop stays on the run", async () => {
    const { task, runs, events, stop } = await start("cross-process work", { modelArgs: null }, task => task.keepTurnEnd("unanswered"));
    await waitForCondition("Pi to end the turn", task.turnEndKept, 120_000);
    await waitForCondition("the server to have the turn", async () => await events("turn.started") > 0, 60_000);
    await stop();
    const attempt = async () => attemptOf((await runs())[0]!);
    await waitForCondition("the Stop to be settled", async () => (await attempt())?.state !== "pending", 60_000);
    expect({ atPi: await task.stopsAtPi(), attempt: (await attempt())?.state, mark: ((await runs())[0]!.resultJson?.personStop as { userId?: string } | undefined)?.userId })
      .toEqual({ atPi: ["unanswered"], attempt: "unconfirmed", mark: task.owner });
  }, 420_000);

  // A server can lose the run while it waits for the end of the turn, and the next owner sends the Stop again. What the first one learns is not about that one.
  boxIt("cross-process work, a newer owner has sent the Stop again: the first one leaves it alone", async () => {
    const newer = "00000000-0000-4000-8000-000000000001";
    const { task, runs, events, stop, turn } = await start("cross-process work", { modelArgs: null }, task => task.keepTurnEnd("refusal-first"));
    void turn.catch(() => undefined);
    await waitForCondition("Pi to end the turn", task.turnEndKept, 120_000);
    await waitForCondition("the server to have the turn", async () => await events("turn.started") > 0, 60_000);
    // The newer owner has both, the run and the Stop, from the moment in which the end of the turn is saved.
    await task.db.execute(sql.raw(`create function take_over() returns trigger language plpgsql as $$ begin
      update native_run_finalizations set controller_boot_id = '${newer}' where run_id = new.run_id;
      update heartbeat_runs set result_json = jsonb_set(result_json, '{personStopAttempts,0,ownerBootId}', '"${newer}"') where id = new.run_id;
      return null; end $$`));
    await task.db.execute(sql`create trigger take_over after insert on heartbeat_run_events for each row when (new.event_type = 'turn.completed') execute function take_over()`);
    try {
      // The press is answered as open after 20 s. The first server has given up by then.
      expect((await stop()).status).toBe(202);
      expect({ ended: await events("turn.completed"), attempt: attemptOf((await runs())[0]!) }).toMatchObject({ ended: 1, attempt: { state: "pending", ownerBootId: newer } });
    } finally {
      await task.db.execute(sql`drop function take_over cascade`);
    }
  }, 420_000);

  boxIt.each(modes)("%s, nobody presses Stop: keeps the run and the conversation", async mode => {
    const { seen, said } = await (await start(mode, { modelArgs: null })).next();
    expect(seen, said).toEqual({ stop: undefined, atPi: [], ...kept });
  }, 420_000);

  boxIt.each(modes)("%s, Stop while the reply is being written: ends the turn and keeps the conversation", async mode => {
    const { events, stop, next } = await start(mode, held);
    await waitForCondition("the reply to be written", async () => await events("item.delta") >= 20, 120_000);
    const { seen, said } = await next(await stop());
    expect(seen, said).toEqual({ stop: 200, atPi: ["accepted"], ...kept });
  }, 420_000);

  // A refusal is no proof that the turn is over. Without its end the run is cancelled.
  boxIt.each(modes)("%s, Pi refuses the Stop and its turn goes on: cancels the run", async mode => {
    const { task, runs, events, stop } = await start(mode, held, task => task.refuseStops());
    await waitForCondition("the reply to be written", async () => await events("item.delta") >= 20, 120_000);
    await stop();
    await waitForCondition("the run to be cancelled", async () => (await runs())[0]!.status !== "running", 120_000);
    expect({ atPi: await task.stopsAtPi(), run: (await runs())[0]!.status, ended: await events("turn.completed") }).toEqual({ atPi: ["refused"], run: "cancelled", ended: 0 });
  }, 420_000);
});
