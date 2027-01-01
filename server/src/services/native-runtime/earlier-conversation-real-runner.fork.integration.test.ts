// Fork: an agent in a new conversation opens the one before in that same turn: after a Stop that his computer didn't survive, and where the
// file takes longer than the start waits for it. Real routes, queue, workers, PostgreSQL, executor, Runner and store; the sandbox provider
// and the model are stand-ins, and the model keeps and opens its conversations as Pi does.
import { setTimeout as delay } from "node:timers/promises";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { heartbeatRunEvents, nativeHarnessBackups, workspaceOperations } from "@paperclipai/db";
import { startServerWorkers } from "../../__tests__/helpers/emergency-stop-board.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { agentRoutes } from "../../routes/agents.js";

describeEmbeddedPostgres("an agent in a new conversation opens the one before", () => {
  const fixture = nativeRestartFixture(), boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  objectStorage(fixture);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopWork = async () => {};
  afterEach(async () => { await stopWork(); stopWork = async () => {}; await t?.close(); });
  const ended = async () => (await t.runs()).map(run => run.status);
  /** One answered turn. Its conversation is saved. */
  async function firstTurn() {
    t = await refusingSandboxTask(fixture);
    await t.worksAsPi();
    t.provider.reopenRecordedFolder = t.provider.bootsAnew = true;
    await t.say("Check March.");
    await t.drain();
    expect(await ended()).toEqual(["succeeded"]);
  }
  const handoff = async (turn: number) => (await t.turns())[turn]!.text!;

  // The server opens the computer once more to save the folder, and keeps a copy of the conversation then. The stop after that can be confirmed late.
  boxIt.each(["at once", "only later"])("after a person's Stop that the agent's computer didn't survive, put away again %s", async confirmed => {
    await firstTurn();
    let refused = false;
    t.provider.before = async method => {
      if (confirmed === "at once" || refused || method !== "environmentStopLease") return;
      const saved = await t.db.select().from(workspaceOperations).where(and(eq(workspaceOperations.companyId, t.companyId), eq(workspaceOperations.phase, "workspace_recovery")));
      if (!saved.length) return;
      refused = true;
      throw new Error("The provider did not confirm the stop");
    };
    stopWork = await startServerWorkers({ ...t, settleNativeHolds: true });
    await t.endlessTurns(true);
    await t.say("Check April.");
    await expect.poll(async () => (await t.turns()).length, { timeout: 120_000 }).toBe(2);
    const { id } = (await t.runs())[1]!;
    await expect.poll(async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, id))).map(({ type }) => type),
      { timeout: 30_000 }).toContain("turn.accepted");
    // Nothing in the computer hears the Stop, and then it goes down.
    for (const box of t.boxes.values()) box.freeze(true);
    const actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: true };
    const board = express().use(express.json(), (req, _res, next) => { Object.assign(req, { actor }); next(); }).use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    await request(board).post(`/api/heartbeat-runs/${id}/cancel`).send({}).expect(200);
    for (const box of t.boxes.values()) box.halt();
    await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 120_000 }).toBe("cancelled");
    await t.endlessTurns(false);
    if (confirmed === "only later") {
      await expect.poll(async () => refused, { timeout: 120_000 }).toBe(true);
      // That copy is all there is: the save of the whole conversation got lost.
      await t.db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.runId, id));
    }
    await t.say("And May?");
    // Her message can wait for the files of the stopped turn, and is then taken up by another run.
    await expect.poll(async () => (await ended()).slice(2).at(-1), { timeout: 240_000, interval: 500 }).toBe("succeeded");

    const runs = await t.runs(), [first, stopped] = runs, next = runs.at(-1);
    expect(stopped!.nativeSessionId).toBe(first!.nativeSessionId);
    expect(next!.nativeSessionId).not.toBe(first!.nativeSessionId);
    expect(await handoff(2)).toMatch(/Fresh session handoff.*The earlier conversation in \S+\.jsonl .*ends mid-turn/);
    // Both turns are in it: the answered one and the one that was stopped.
    const [read] = await t.opened();
    expect(read).toContain("Check March.");
    expect(read).toContain("Check April.");
  }, 600_000);

  boxIt("while he works, when it takes longer than the start waits for it", async () => {
    await firstTurn();
    let asked = 0, laid = 0;
    t.provider.needs = async command => {
      if (!command.includes("fs.linkSync(part,file)")) return 0;
      asked = Date.now();
      await delay(8_000); // test-budget:allow-sleep: the start gives up waiting after four real seconds
      laid = Date.now();
      return 0;
    };
    await t.say("And April?", { forceFreshSession: true });
    await expect.poll(async () => (await t.turns()).length, { timeout: 120_000, interval: 50 }).toBe(2);
    const began = Date.now();
    expect(laid, "the turn began before the file lay there").toBe(0);
    expect(began - asked).toBeLessThan(6_000);
    await t.drain();
    expect(await ended()).toEqual(["succeeded", "succeeded"]);
    expect(await handoff(1)).toMatch(/A copy of your earlier conversation on this task may still come, as \S+\.jsonl: look there again/);
    const [read] = await t.opened();
    expect(read).toContain("Check March.");
  }, 300_000);
});
