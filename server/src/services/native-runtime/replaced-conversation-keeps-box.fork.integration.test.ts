// Fork: a box is not destroyed while it alone holds the last lines of an earlier conversation.
import { and, asc, desc, eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, environmentLeases, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { replacedSandboxUnsaved } from "../replaced-sandbox-cleanup.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "../reusable-sandbox-kept-marker.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("the box of a task that is done, after its conversation was replaced", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  /** With PAPERCLIP_CROSS_PROCESS_WORK=true the server shares its work with others through the database. */
  async function startServer() {
    const server = await t.startController();
    if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") await server.shareWork();
    return server;
  }
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const succeeded = { status: "succeeded", errorCode: null }, saved = { closed: 1, busy: 0, failed: 0 };
  type Server = Awaited<ReturnType<typeof t.startController>>;

  async function firstTurn() {
    t = await sandboxConversation(fixture);
    const server = await startServer();
    expect(await server.wake()).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    return server;
  }
  /** The provider refuses to resume the conversation, and the Retry opens another one in the same box. */
  async function replaced(server: Server) {
    await t.refuseNextResume();
    expect(await server.say("Check May.")).toMatchObject({ status: "failed" });
    expect(await server.retry()).toMatchObject(succeeded);
    const threads = (await t.opens()).filter(({ event }) => event === "start").map(({ thread }) => thread);
    expect(threads).toHaveLength(2);
    return threads as [string, string];
  }
  const leases = () => t.db.select().from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.issueId, t.issueId))).orderBy(asc(environmentLeases.acquiredAt));
  /** The other place that asks before a destroy: the box was replaced by another one, and nothing needs it any more. */
  async function unsavedIfTheBoxWereReplaced() {
    const lease = (await leases()).at(-1)!;
    return replacedSandboxUnsaved(t.db, { ...lease, metadata: { ...lease.metadata, [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: { disposition: "retire" } } });
  }

  boxIt.each(["", ", also by a server that started since", ", also when the agent no longer keeps its Runner between runs"])("is kept, stopped, when the old conversation's last turn was never saved%s", async since => {
    let server = await firstTurn();
    t.saves.refuse(true);
    expect(await server.say("Check April.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject({ closed: 0, failed: 1 });
    await server.kill();
    server = await startServer();
    const [first, second] = await replaced(server);
    t.saves.refuse(false);
    if (since.includes("agent")) {
      expect(await server.pause()).toMatchObject(saved);
      const [agent] = await t.db.select().from(agents).where(eq(agents.companyId, t.companyId));
      await t.db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, lifecycleMode: "per_turn" } }).where(eq(agents.id, agent!.id));
    }
    expect(await server.say("Check June.")).toMatchObject(succeeded);
    expect(await server.say("Check July.")).toMatchObject(succeeded);
    if (!since.includes("agent")) expect(await server.pause()).toMatchObject(saved);
    // April is known to the first conversation only, and its lines lie nowhere but in this box.
    expect((await t.turns()).map(({ thread, before }) => [thread === first ? 1 : 2, before])).toEqual([[1, 0], [1, 1], [2, 0], [2, 1], [2, 2]]);
    if (since.includes("server")) {
      await server.kill();
      server = await startServer();
    }
    expect(await unsavedIfTheBoxWereReplaced()).toBe(true);
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(1);
    const left = await t.saves.inBoxes();
    expect([first, second].map(thread => left.has(thread))).toEqual([true, true]);
    expect((await leases()).filter(({ metadata }) => (metadata?.remoteExecutionTermination as { state?: string } | undefined)?.state === "stopped")).not.toEqual([]);
    // It stays kept, whoever asks next.
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(1);
  }, 300_000);

  boxIt("is kept, stopped, when the server and the Runner ended and the old conversation came back without its lines", async () => {
    let server = await firstTurn();
    expect(await server.say("Check April.")).toMatchObject(succeeded);
    await server.kill();
    t.stopRunner();
    t.saves.loseNextLines();
    server = await startServer();
    // Answered in another session, beside the first one in the same box.
    expect(await server.say("Check May.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    const [first, second] = (await t.opens()).filter(({ event }) => event === "start").map(({ thread }) => thread);
    expect((await t.turns()).map(({ thread, before }) => [thread, before])).toEqual([[first, 0], [first, 1], [second, 0]]);
    expect(await unsavedIfTheBoxWereReplaced()).toBe(true);
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(1);
    expect(await t.saves.inBoxes()).toContain(first);
  }, 300_000);

  boxIt("is kept, stopped, when the last of three conversations is saved, and the one in the middle is not", async () => {
    let server = await firstTurn();
    await replaced(server);
    t.saves.refuse(true);
    expect(await server.pause()).toMatchObject({ closed: 0, failed: 1 });
    await server.kill();
    server = await startServer();
    await t.refuseNextResume();
    expect(await server.say("Check June.")).toMatchObject({ status: "failed" });
    expect(await server.retry()).toMatchObject(succeeded);
    t.saves.refuse(false);
    expect(await server.say("Check July.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    expect((await t.opens()).filter(({ event }) => event === "start")).toHaveLength(3);
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(1);
  }, 300_000);

  boxIt("goes when the old conversation was saved after its last turn", async () => {
    const server = await firstTurn();
    expect(await server.say("Check April.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    await replaced(server);
    expect(await server.say("Check June.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    expect(await unsavedIfTheBoxWereReplaced()).toBe(false);
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(0);
  }, 300_000);

  boxIt.each(["", ", though its start is on record twice"])("goes when there was only one conversation, and all of it is saved%s", async twice => {
    const server = await firstTurn();
    const { id: later } = await server.say("Check April.");
    expect(await server.pause()).toMatchObject(saved);
    if (twice) {
      const events = eq(heartbeatRunEvents.companyId, t.companyId);
      const [started] = await t.db.select().from(heartbeatRunEvents).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId))
        .where(and(events, eq(heartbeatRuns.nativeIssueId, t.issueId), eq(heartbeatRunEvents.eventType, "session.started")));
      const { id: _id, seq: _seq, createdAt: _at, ...receipt } = started!.heartbeat_run_events;
      const [last] = await t.db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents).where(and(events, eq(heartbeatRunEvents.runId, later)))
        .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
      await t.db.insert(heartbeatRunEvents).values({ ...receipt, runId: later, seq: last!.seq + 1, sourceSeq: null });
      expect(await server.say("Check May.")).toMatchObject(succeeded);
      expect(await server.pause()).toMatchObject(saved);
      expect(await unsavedIfTheBoxWereReplaced()).toBe(false);
    }
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(0);
  }, 300_000);

  boxIt("is kept, stopped, when its one conversation is not saved", async () => {
    const server = await firstTurn();
    t.saves.refuse(true);
    expect(await server.say("Check April.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject({ closed: 0, failed: 1 });
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(1);
  }, 300_000);
});
