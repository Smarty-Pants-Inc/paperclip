// Fork: a finished turn's conversation is saved by itself while its session stays warm. When the provider refused that one fetch,
// nothing tried again until the next message or the end of the session. Real queue, worker, PostgreSQL, executor and Runner;
// only the provider is a stand-in.
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { warmCheckpointRepeat } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("the save of an idle session that the provider refused", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const delays = [...warmCheckpointRepeat?.delaysMs ?? []];
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  /** When the provider refused the transfer that saves the conversation. */
  let refused: number[];
  beforeEach(async () => { refused = []; if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { warmCheckpointRepeat?.delaysMs.splice(0, Infinity, ...delays); await t?.close(); });

  const refuseSaves = (while_: () => boolean) => {
    t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/") && while_() && refused.push(Date.now()) > 0;
  };
  const saves = async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
    .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status);
  const runners = () => [...t.boxes.values()].reduce((sum, box) => sum + box.runners(), 0);
  const wait = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

  boxIt("is tried again by itself, in the box as it is, until the provider lets it through", async () => {
    refuseSaves(() => refused.length === 0 || Date.now() - refused[0]! < 8_000);
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(() => refused.length, { timeout: 15_000 }).toBeGreaterThan(0);
    expect(await saves()).toEqual([]);
    // Nobody writes.
    await expect.poll(saves, { timeout: 60_000 }).toEqual(["current"]);
    expect(runners(), "its Runner was never stopped for it").toBe(1);
    expect(await t.runs(), "and no run was needed").toHaveLength(1);
  }, 180_000);

  boxIt("holds no message up while it waits for its next try", async () => {
    refuseSaves(() => true);
    const [first] = await t.wake();
    await expect.poll(() => refused.length, { timeout: 15_000 }).toBeGreaterThan(0);
    const since = Date.now();
    await t.say(WORDS);
    const runs = await t.drain();
    const seconds = (Date.now() - since) / 1000;
    process.stdout.write(`MESSAGE answered after ${seconds} s\n`);
    expect(runs.at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(seconds).toBeLessThan(15);
    // The newer turn's own save takes over.
    t.provider.refuse = () => false;
    await expect.poll(saves, { timeout: 60_000 }).toEqual(["current"]);
  }, 180_000);

  boxIt("ends with the message that follows it", async () => {
    warmCheckpointRepeat.delaysMs.splice(0, Infinity, 200, 400);
    refuseSaves(() => true);
    await t.wake();
    // It goes on at its longest pause for as long as the session is idle.
    await expect.poll(() => refused.length, { timeout: 20_000 }).toBeGreaterThanOrEqual(5);
    expect(runners()).toBe(1);
    t.provider.refuse = () => false;
    await t.say(WORDS);
    await t.drain();
    await expect.poll(saves, { timeout: 60_000 }).toContain("current");
    const moved = () => t.transfers.filter(({ direction, to }) => direction === "out" && to.includes("/failover-backups/")).length;
    await wait(1_000);
    const before = moved();
    await wait(3_000);
    expect(moved(), "a saved session is left alone").toBe(before);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
  }, 180_000);
});
