// A server ends between two messages of a task, and the next server answers the second one. The agent works one turn at a time (`per_turn`),
// with a sandbox that is used again or with a new one for each turn. The server is its own process here, killed or stopped for real, with
// its real Runner. The next one finds the same database, store and folders. The provider writes each turn into the files that the Runner
// saves, and says at each open which turns it finds there, so an older save can't pass for the newest.
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect } from "vitest";
import { nativeRunFinalizations } from "@paperclipai/db";
import { realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { restartedServer, type Provider, type RestartedServer } from "./helpers/restarted-server.fork.js";

/** Hang guard, far above a normal case. */
const CASE_MS = 480_000;
type Task = Awaited<ReturnType<RestartedServer["task"]>>;

describe("the next message after a server restart, one turn at a time", () => {
  let server: RestartedServer;
  beforeAll(async () => { server = await restartedServer("per-turn-restart"); }, 300_000);
  afterAll(async () => { await server?.close(); }, 120_000);
  // A case that stopped between two servers leaves none.
  beforeEach(async () => { if (!server.isReady()) { await server.kill(); await server.start(); } }, 240_000);
  afterEach(() => server.holdTurns(false));

  const opens = async (task: Task) => (await task.received()).filter(entry => entry.kind === "open").map(entry => [entry.method, entry.before]);
  const threads = async (task: Task) => new Set((await task.received()).map(entry => entry.threadId)).size;
  /** How often the model got this message as its new input. A handoff also quotes earlier messages. */
  const inputsWith = async (task: Task, word: string) => (await task.received()).filter(entry => entry.kind === "input" && entry.text!.includes(`say-${word}`)).length;

  /** The first message and a second one. After two turns the server's folder and its database can name different runs. */
  async function twoTurns(provider: Provider, sandbox: Parameters<RestartedServer["task"]>[1]) {
    const task = await server.task(provider, sandbox);
    expect((await task.ended(1)).status).toBe("succeeded");
    await task.say("two");
    expect((await task.ended(2)).status).toBe("succeeded");
    return task;
  }
  /** The same, but the server dies while the store has the second turn's save and hasn't confirmed it. The next server settles the run. */
  async function secondSaveCutOff(provider: Provider, sandbox: Parameters<RestartedServer["task"]>[1]) {
    const task = await server.task(provider, sandbox);
    expect((await task.ended(1)).status).toBe("succeeded");
    const saving = server.store.holdNextSave("GET");
    await task.say("two");
    await saving;
    await server.kill();
    await server.start();
    expect((await task.ended(2)).status).toBe("succeeded");
    expect((await task.saves()).map(save => save.status)).toEqual(["current", "pending"]);
    return task;
  }
  /** The third message is answered by its first start, in the conversation that has both earlier turns. */
  async function goesOn(task: Task) {
    await task.say("three");
    const run = await task.ended(3);
    expect([run.status, run.error]).toEqual(["succeeded", null]);
    expect((await opens(task)).at(-1)).toEqual(["thread/resume", ["first", "two"]]);
    expect([await threads(task), await inputsWith(task, "three"), (await task.runs()).length]).toEqual([1, 1, 3]);
  }

  realProcessIt.each(["codex", "pi_rpc"] as const)("used-again sandbox, no restart (%s)", async provider => {
    const task = await twoTurns(provider, { reuseLease: true });
    await goesOn(task);
    // And one more, because each message can leave the next one a folder that is a turn behind.
    await task.say("four");
    expect((await task.ended(4)).status).toBe("succeeded");
    expect((await opens(task)).at(-1)).toEqual(["thread/resume", ["first", "two", "three"]]);
  }, CASE_MS);

  realProcessIt.each([["codex", "kill"], ["codex", "stop"], ["pi_rpc", "kill"], ["pi_rpc", "stop"]] as const)(
    "used-again sandbox, turn and save complete (%s, %s)", async (provider, end) => {
      const task = await twoTurns(provider, { reuseLease: true });
      await server[end]();
      await server.start();
      await goesOn(task);
    }, CASE_MS);

  // The sandbox has the newest state itself, and its Runner says so.
  realProcessIt.each(["codex", "pi_rpc"] as const)("used-again sandbox, save cut off (%s)", async provider => {
    await goesOn(await secondSaveCutOff(provider, { reuseLease: true }));
  }, CASE_MS);

  // The newest state is lost with its sandbox. Pi goes on from the save before it and is told what is missing. Known limit: the other one begins anew.
  realProcessIt.each(["codex", "pi_rpc"] as const)("new sandbox for each turn, save cut off: no failed start, and Pi goes on from the turn before (%s)", async provider => {
    const task = await secondSaveCutOff(provider, { reuseLease: false });
    await task.say("three");
    const third = await task.ended(3);
    expect([third.status, third.error]).toEqual(["succeeded", null]);
    expect((await opens(task)).slice(2)).toEqual([provider === "pi_rpc" ? ["thread/resume", ["first"]] : ["thread/start", []]]);
    const heard = (await task.received()).findLast(entry => entry.kind === "input" && entry.text!.includes("say-three"))!.text!;
    if (provider === "pi_rpc") expect(heard).toMatch(/you don't remember/i);
    expect(heard, "the message whose answer is lost").toContain("say-two");
    expect([await inputsWith(task, "three"), (await task.runs()).length]).toEqual([1, 3]);
  }, CASE_MS);

  realProcessIt.each(["codex", "pi_rpc"] as const)("new sandbox for each turn, save complete (%s)", async provider => {
    const task = await twoTurns(provider, { reuseLease: false });
    await server.kill();
    await server.start();
    await goesOn(task);
  }, CASE_MS);

  realProcessIt.each(["codex", "pi_rpc"] as const)("a Runner that is kept warm, used-again sandbox (%s)", async provider => {
    const task = await twoTurns(provider, { reuseLease: true, lifecycle: "warm" });
    await server.kill();
    await server.start();
    await goesOn(task);
  }, CASE_MS);

  realProcessIt.each([["codex", "ready"], ["pi_rpc", "ready"], ["codex", "of another run"], ["pi_rpc", "of another run"]] as const)(
    "used-again sandbox whose Runner doesn't say that this turn is over: refused (%s, %s)", async (provider, says) => {
      const task = await twoTurns(provider, { reuseLease: true });
      await server.kill();
      await task.editRunnerState(state => says === "ready" ? { ...state, lifecycle: "ready" } : { ...state, runId: "11111111-1111-4111-8111-111111111111" });
      await server.start();
      await task.say("three");
      const run = await task.ended(3);
      expect([run.status, run.resultJson?.firstTurnDispatchCommitted ?? null]).toEqual(["failed", null]);
      // The conversation isn't opened, by this start or by the one that follows it.
      expect((await opens(task)).filter(([method]) => method === "thread/resume")).toEqual([["thread/resume", ["first"]]]);
    }, CASE_MS);

  realProcessIt.each(["codex", "pi_rpc"] as const)("the old Runner is still in its turn: nothing starts beside it (%s)", async provider => {
    const task = await server.task(provider, { reuseLease: true });
    await task.ended(1);
    await server.holdTurns(true);
    await task.say("two");
    const working = async () => (await task.received()).filter(entry => entry.kind === "finish").length === 2;
    await waitForCondition("the second turn to work", working, 120_000);
    const second = (await task.runs())[1]!.run;
    const controller = async () => (await server.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)))[0]!;
    const before = await controller();
    await server.kill();
    await server.start();
    await waitForCondition("the next server to take the turn over", async () => {
      const now = await controller();
      return now.leaseOwner !== null && now.controllerBootId !== before.controllerBootId;
    }, 150_000);
    await task.say("three");
    expect((await task.runs())[1]!.run.status).toBe("running");
    expect(await opens(task)).toHaveLength(2);
    await server.holdTurns(false);
    expect((await task.ended(2)).status).toBe("succeeded");
    // The message goes into the turn that is still open, or into the one after it.
    await waitForCondition("the third message to reach the model", async () => await inputsWith(task, "three") > 0, 150_000);
    await task.ended((await task.runs()).length);
    expect([await inputsWith(task, "three"), await threads(task)]).toEqual([1, 1]);
  }, CASE_MS);
});
