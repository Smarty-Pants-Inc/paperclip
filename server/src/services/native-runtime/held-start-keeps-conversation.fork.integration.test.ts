// Fork: a server stands still right after it launched the Runner of a saved conversation: something beside it holds the row of its own start, as a long
// transaction does. The Runner gets no answer, gives up after some ten seconds and leaves a state of its own where the conversation's was. The start's
// next try goes on in the same conversation. Real queue, PostgreSQL, executor, Runner and archive scripts; the provider and the model are stand-ins.
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, ne, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { getRunLogStore } from "../run-log-store.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
/** What the start's log says when its next try begins a new Runner from the one that nobody reached. */
const GOES_ON = "Starting a new runner from the saved state of the runner whose connection lease ended.";

describeEmbeddedPostgres("a start whose server stands still after it launched the Runner", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, free: Promise<unknown> = Promise.resolve();
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await free; free = Promise.resolve(); await t?.close(); });

  /** The server's own periodic work, some minutes later. */
  async function pass() {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60_000));
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }

  /** One finished turn. Its session then closes as idle and its sandbox stops, as before a message on the next morning. */
  async function sleepingConversation(chat: Record<string, unknown> | null) {
    if (chat) await t.say("Check March.", chat);
    const [first] = chat ? await t.drain() : await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)))
      .some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    for (const box of t.boxes.values()) box.halt();
    return first!;
  }

  /** The Runner's state in the place of the conversation's. */
  async function stateInPlace() {
    const files = [...t.boxes.values()][0]!.outside("/box");
    const [path] = (await readdir(files, { recursive: true })).filter(name => /\/sessions\/[0-9a-f]{64}\/runner\/runner-state\.json$/u.test(name)).map(name => join(files, name));
    return { path: path!, state: JSON.parse(await readFile(path!, "utf8")) as { runId: string; lifecycle: string; lastControllerCommandSeq: number } };
  }

  /** The next start launches its Runner once while its own row is held, until that Runner has given up. */
  function holdNextLaunch() {
    let held = "";
    t.provider.around = async (args, run) => {
      if (held || args[2] !== "paperclip-runner-launch") return run();
      held = (await t.runs()).at(-1)!.id;
      await new Promise<void>((locked, failed) => {
        free = t.db.transaction(async tx => {
          await tx.execute(sql`select 1 from native_run_finalizations where run_id = ${held} for update`);
          locked();
          await expect.poll(async () => { const { state } = await stateInPlace(); return state.runId === held; }, { timeout: 30_000 }).toBe(true);
          await expect.poll(() => [...t.boxes.values()][0]!.runners(), { timeout: 60_000, interval: 250 }).toBe(0);
        }).catch(failed);
      });
      return run();
    };
    return () => held;
  }

  const log = async () => {
    const run = (await t.runs()).at(-1)!;
    return (await getRunLogStore().read({ store: run.logStore as "local_file", logRef: run.logRef! }, { limitBytes: 1_000_000 })).content;
  };

  boxIt.each([["a task", null], ["a chat", { conversationSessionGeneration: 0 }]] as const)("goes on in the same conversation, once: %s", async (_, chat) => {
    const first = await sleepingConversation(chat), held = holdNextLaunch();
    await t.say(WORDS, chat ?? {});
    await expect.poll(async () => { await pass(); return t.heard(WORDS); }, { timeout: 120_000, interval: 500 }).toBe(1);
    await pass();
    const runs = await t.runs(), last = runs.at(-1)!, [opened] = await t.opens();
    expect(runs.map(run => run.id), "the same run tried again").toEqual([first.id, held()]);
    expect(last, last.error ?? "answer").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect(await t.opens()).toEqual([opened, { event: "resume", thread: opened!.thread }]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await log()).toContain(GOES_ON);
  }, 400_000);

  // After a start that Pi didn't answer, the task must keep its conversation. Without this road each further start would be refused.
  boxIt("goes on in the same conversation when the start before it fell while Pi opened that conversation", async () => {
    const first = await sleepingConversation(null);
    await t.holdNextResume();
    await t.say(WORDS);
    expect((await t.drain()).at(-1)).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    const held = holdNextLaunch();
    await expect.poll(async () => { await pass(); return t.heard(WORDS); }, { timeout: 180_000, interval: 500 }).toBe(1);
    await pass();
    const runs = await t.runs(), last = runs.at(-1)!;
    expect(last, last.error ?? "answer").toMatchObject({ id: held(), status: "succeeded", nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(new Set((await t.turns()).map(turn => turn.thread)).size).toBe(1);
    expect((await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status))).toEqual([]);
  }, 400_000);

  // An order that it took says that somebody did reach it. Then what it did is unknown, and nothing starts from its state.
  boxIt("starts nothing from a Runner that took an order", async () => {
    await sleepingConversation(null);
    const held = holdNextLaunch();
    await t.say(WORDS);
    await expect.poll(async () => { await t.drain(); return (await t.runs()).at(-1)!.status; }, { timeout: 60_000 }).not.toBe("running");
    await free;
    const { path, state } = await stateInPlace();
    expect(state).toMatchObject({ runId: held(), lifecycle: "connecting", lastControllerCommandSeq: 0 });
    await writeFile(path, JSON.stringify({ ...state, lastControllerCommandSeq: 1 }));
    await expect.poll(async () => { await pass(); return t.heard(WORDS); }, { timeout: 120_000, interval: 500 }).toBe(1);
    expect(await log()).not.toContain(GOES_ON);
  }, 400_000);
});
