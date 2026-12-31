// Fork: a turn is stopped twice at the same moment, by two presses of Stop, or by a Stop and a Pause. The stand-in Pi treats the second one as Pi does: it
// refuses it, because the first one has ended the turn. It keeps the turn's end back until then, so the two meet in every run. The turn must end as one
// Stop ends it: the run completes, and the person's next message goes on in the same conversation.
// Real routes, queue, workers, executor, Runner and PostgreSQL, on a server that works alone and on one that shares its work with others. Stand-ins are
// only the sandbox provider and the model.
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "./helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("a turn that is stopped twice at the same moment, then the next message", () => {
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

  const cases = ["one process", "cross-process work"].flatMap(mode => ["two Stops", "the agent's Pause, then Stop", "Stop, then the agent's Pause"]
    .map(presses => ({ mode, presses })));
  boxIt.each(cases)("$mode, $presses: keeps the run and the conversation", async ({ mode, presses }) => {
    for (const name of Object.keys(before)) delete process.env[name];
    if (mode === "cross-process work") Object.assign(process.env, several);
    const task = t = await sandboxConversation(fixture, { modelArgs: ["--hold-first-durable-turn", "--held-output", "--held-output-count", "20"] });
    const { db, companyId, agentId, issueId, owner } = task;
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    await task.keepStoppedTurn();
    const controller = await task.startController();
    await controller.work("agent lifecycle");
    const server = await controller.serve();
    const post = async (path: string, body: unknown) => {
      const response = await fetch(`${server}/api${path}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
      return { status: response.status, body: await response.json() as Record<string, unknown> };
    };
    const turn = controller.wake();
    await waitForCondition("the reply to be written", async () => (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "item.delta"),
        inArray(heartbeatRunEvents.runId, (await runs()).map(run => run.id))))).length >= 20, 120_000);
    const stop = async () => post(`/heartbeat-runs/${(await runs())[0]!.id}/cancel`, {}), pause = () => post(`/agents/${agentId}/pause`, {});
    const [first, second] = presses === "two Stops" ? [stop, stop] : presses.startsWith("Stop") ? [stop, pause] : [pause, stop];
    const one = first();
    if (presses !== "two Stops") await waitForCondition("the first press to reach Pi", async () => (await task.stopsAtPi()).length === 1, 60_000);
    const answers = await Promise.all([one, second()]);
    // A server that sends Pi only one of them leaves the turn's end to this.
    await task.endStoppedTurn();
    await turn;
    await waitForCondition("the stopped run to end", async () => ["succeeded", "failed", "cancelled"].includes((await runs())[0]!.status), 120_000);
    const stopped = (await runs())[0]!;
    if (presses !== "two Stops") {
      const agent = async () => (await db.select({ state: agents.lifecycleState }).from(agents).where(eq(agents.id, agentId)))[0]!.state;
      await waitForCondition("the agent to be paused", async () => await agent() === "paused", 60_000);
      expect((await post(`/agents/${agentId}/resume`, {})).status).toBe(200);
      await waitForCondition("the agent to be resumed", async () => await agent() === "ready", 60_000);
    }

    const next = await post(`/issues/${issueId}/comments`, { body: "Check April too." });
    const heard = async () => (await task.heard()).some(({ text }) => text?.includes("Check April too."));
    await waitForCondition("the next message to be answered", async () => await heard() && (await runs()).every(run => !["queued", "running", "scheduled_retry"].includes(run.status)),
      180_000).catch(() => undefined);
    const after = await runs(), turns = await task.turns();
    const seen = { stopped: stopped.status, last: after.at(-1)!.status, next: next.status, heard: await heard(),
      conversations: (await task.opens()).filter(open => open.event === "start").length,
      // Every turn after the stopped one still knows it. A Resume lets the paused work go on by itself, so there can be one more.
      knew: turns.every(({ before: known }, index) => known === index) };
    expect(seen, JSON.stringify({ ...seen, answers: answers.map(answer => answer.status), atPi: await task.stopsAtPi(), turns: turns.map(turn => turn.before),
      runs: after.map(run => [run.status, run.errorCode]) })).toEqual({ stopped: "succeeded", last: "succeeded", next: 201, heard: true, conversations: 1, knew: true });
    // The Stop is recorded on the run that it stopped, for the person who pressed it, and nothing of it is left open.
    const personStop = (stopped.resultJson as { personStop?: Record<string, unknown> }).personStop;
    expect(personStop).toMatchObject({ userId: owner });
    expect(personStop).not.toHaveProperty("pending");
  }, 420_000);
});
