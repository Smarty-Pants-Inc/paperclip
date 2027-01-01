// Fork: a conversation goes on in the sandbox it had, and the server has a newer provider pack for it. The sandbox deletes the old
// pack, unpacks the new one and then reads the saved conversation, all on one slow disk. Real queue, PostgreSQL, executor, Runner,
// tar and rm; the provider is a stand-in at its plug-in RPC edge, and it cuts a command that needs longer than its limit.
// The last cases unpack the pack in a sandbox that was made for the start.
import { and, asc, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
const isUnpacking = (command: string) => /tar --zstd .* -xf \S+\/provider-pack\.v\d+-[0-9a-f]{8}\.upload-/.test(command);
/** A delete of the last pack that the start waits for. There is none any more while there is room for two. */
const isDelete = (command: string) => /rm -rf -- "\$b"/.test(command);
/** The look at the last pack and the room beside it, and the step that gives its place to the new one. */
const isPlaceLook = (command: string) => command.includes("paperclip-pack-room=");
const isSwitch = (command: string) => command.includes(".link-") && command.includes("mv -fT");
/** A read that checks the pack: its files, or their identity since the last check. */
const isCheck = (command: string) => command.includes("/provider-pack/") && command.includes("packIdentity");
/** A look at the saved conversation: the Runner has written it, and the provider has its own file of it. */
const isLook = (command: string) => /^sh -c test -f \S+\/runner-state\.json. && test -f \S+ && base64 < \S+$/.test(command);
/** The read of the Runner's own state after that look, and the move of it out of the way of the next Runner. */
const isStateRead = (command: string) => /^sh -c test -f (\S+\/runner-state\.json.) && base64 < \1$/.test(command);
const isStateMove = (command: string) => command.includes(" paperclip-runner-authority-archive ");
/** Whether the sandbox has the tools to unpack. */
const isProbe = (command: string) => command.startsWith("sh -c command -v zstd ");

describeEmbeddedPostgres("a new provider pack in a kept sandbox with a slow disk", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let orders: { command: string; limit: number }[];
  /** Seconds that a command needs. */
  let slow: (command: string) => number | Promise<number>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const newTask = async () => {
    t = await refusingSandboxTask(fixture);
    [orders, slow] = [[], () => 0];
    t.provider.needs = async (command, limit) => { orders.push({ command, limit }); return await slow(command) * 1_000; };
  };
  beforeEach(async () => {
    if (!boxSupported) return;
    await newTask();
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    await t.upgradePack();
    orders.length = 0;
  });
  const limits = (which: (command: string) => boolean) => orders.filter(order => which(order.command)).map(order => order.limit);

  /** The first look after the new pack is the one that prepares the run. */
  const isFirstLook = (command: string) => isLook(command) && limits(isUnpacking).length > 0 && limits(isLook).length === 1;
  /** The first one behind the pack. Before the pack the same read looks for the Runner of the last run, and later ones watch the new Runner. */
  const isStateReadBehindThePack = (command: string) => isStateRead(command) && limits(isUnpacking).length > 0 && limits(isStateRead).length === 2;
  boxIt.each([
    ["the look at the last pack needs 30 seconds", isPlaceLook, 30],
    ["the switch to the new pack needs 30", isSwitch, 30],
    ["the unpacking of the new one needs 200", isUnpacking, 200],
    ["a check of the pack needs 90", isCheck, 90],
    ["the look at the saved conversation needs 30", isFirstLook, 30],
    ["the look for tar and zstd needs 30", isProbe, 30],
    ["the read of the Runner's state needs 30", isStateReadBehindThePack, 30],
    ["the move of that state needs 30", isStateMove, 30],
  ] as const)("goes on in the same conversation when %s", async (_name, which, seconds) => {
    let met = 0;
    slow = command => {
      if (!which(command)) return 0;
      met++; return seconds;
    };
    await t.say(WORDS, {});
    const runs = await t.drain(), last = runs.at(-1)!;
    expect(last.status, last.error ?? "second turn").toBe("succeeded");
    expect(met).toBeGreaterThan(0);
    expect(runs).toHaveLength(2);
    expect(await t.heard(WORDS)).toBe(1);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "resume"]);
    expect(t.boxes.size).toBe(1);
  }, 240_000);

  boxIt("gives the longer limits to these commands only", async () => {
    await t.say(WORDS, {});
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    expect([limits(isDelete), limits(isUnpacking), [...new Set(limits(isCheck))], limits(isLook)[0]]).toEqual([[], [300_000], [120_000], 60_000]);
    expect([limits(isPlaceLook), limits(isSwitch)]).toEqual([[60_000], [60_000]]);
    expect([limits(isProbe), limits(isStateRead).filter(limit => limit !== 10_000), limits(isStateMove)]).toEqual([[60_000], [60_000], [60_000]]);
    // The next message in the same sandbox finds its pack there. Only the check of it keeps the longer limit,
    // and moving the last Runner's state away has as long as Pi may take to open the conversation.
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    orders.length = 0;
    await t.say("And May.", {});
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    expect([limits(isDelete), limits(isUnpacking), [...new Set(limits(isCheck))], [...new Set(limits(isLook))]]).toEqual([[], [], [120_000], [10_000]]);
    expect([limits(isProbe), [...new Set(limits(isStateRead))], limits(isStateMove)]).toEqual([[], [10_000], [48_000]]);
  }, 240_000);

  boxIt("ends the run after a Stop during the unpacking, once the sandbox is done with it", async () => {
    let finish!: () => void, begun!: () => void;
    const done = new Promise<void>(resolve => { finish = resolve; }), unpacking = new Promise<void>(resolve => { begun = resolve; });
    slow = async command => {
      if (isUnpacking(command)) { begun(); await done; }
      return 0;
    };
    await t.say(WORDS, {});
    const working = t.drain();
    await unpacking;
    const [run] = await t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "running")));
    const stopped = t.heartbeat.cancelRun(run!.id, "Stopped by a person");
    finish();
    await stopped; await working;
    const ended = (await t.runs()).find(row => row.id === run!.id)!;
    expect(ended.status, ended.error ?? "stopped").toBe("cancelled");
    // The conversation was not even looked at, and nothing reached the model.
    expect([limits(isUnpacking).length, limits(isLook)]).toEqual([1, []]);
    expect(await t.heard(WORDS)).toBe(0);
  }, 240_000);

  boxIt("starts nothing beside an unpacking that was cut, because it may still be at work", async () => {
    slow = command => isUnpacking(command) ? 400 : 0;
    await t.say(WORDS, {});
    const failed = (await t.drain()).at(-1)!;
    expect(failed.status).toBe("failed");
    expect([limits(isUnpacking), limits(isDelete), limits(isLook)]).toEqual([[300_000], [], []]);
    expect(await t.heard(WORDS)).toBe(0);
  }, 240_000);

  /** The next start gets a sandbox that the provider makes for it. */
  const inANewSandbox = {
    /** A task that never ran has none yet. */
    created: async () => { await t.close(); await newTask(); await t.upgradePack(); },
    /** The one of the last turn is gone. */
    replacement: async () => { t.provider.resume = () => "expired"; },
  };
  const outcomes = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.environmentId, t.environmentId))
    .orderBy(asc(environmentLeases.createdAt))).map(lease => (lease.metadata?.sandboxLeaseAcquisition as { outcome: string } | undefined)?.outcome);

  boxIt.each(["created", "replacement"] as const)("goes on in the same run when the unpacking in a new sandbox needs 200 seconds (%s)", async outcome => {
    await inANewSandbox[outcome]();
    const before = (await t.runs()).length;
    slow = command => isUnpacking(command) ? 200 : 0;
    await t.say(WORDS, {});
    const runs = await t.drain(), last = runs.at(-1)!;
    expect(last.status, last.error ?? "turn").toBe("succeeded");
    expect(runs).toHaveLength(before + 1);
    expect(await t.heard(WORDS)).toBe(1);
    expect((await outcomes()).at(-1)).toBe(outcome);
    // Only the delete and the unpacking have the longer limit here.
    expect([limits(isDelete), limits(isUnpacking), [...new Set(limits(isCheck))], limits(isProbe)]).toEqual([[], [300_000], [30_000], [10_000]]);
  }, 240_000);

  boxIt.each(["created", "replacement"] as const)("ends the run when an unpacking in a new sandbox never ends, and starts nothing beside it (%s)", async outcome => {
    await inANewSandbox[outcome]();
    slow = command => isUnpacking(command) ? Infinity : 0;
    await t.say(WORDS, {});
    const failed = (await t.drain()).at(-1)!;
    expect(failed.status).toBe("failed");
    expect((await outcomes()).at(-1)).toBe(outcome);
    expect([limits(isUnpacking), limits(isDelete), limits(isLook)]).toEqual([[300_000], [], []]);
    expect(await t.heard(WORDS)).toBe(0);
  }, 240_000);

  boxIt.each(["created", "replacement"] as const)("starts nothing after a Stop during an unpacking in a new sandbox that never ends (%s)", async outcome => {
    await inANewSandbox[outcome]();
    let cut!: () => void, begun!: () => void;
    const limitIsOver = new Promise<void>(resolve => { cut = resolve; }), unpacking = new Promise<void>(resolve => { begun = resolve; });
    slow = async command => {
      if (!isUnpacking(command)) return 0;
      begun(); await limitIsOver;
      return Infinity;
    };
    await t.say(WORDS, {});
    const working = t.drain();
    await unpacking;
    const [run] = await t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "running")));
    const stopped = t.heartbeat.cancelRun(run!.id, "Stopped by a person");
    // The Stop is on record while the sandbox is still at it. Then the limit is over.
    await expect.poll(async () => (await t.runs()).at(-1)!.resultJson, { timeout: 15_000 }).toHaveProperty("nativeCancellation");
    cut();
    await stopped; await working;
    // The run is over, and none follows it.
    const ended = (await t.drain()).at(-1)!;
    expect(ended).toMatchObject({ id: run!.id, finishedAt: expect.any(Date), resultJson: { cancellation: { reason: "Stopped by a person" } } });
    expect((await outcomes()).at(-1)).toBe(outcome);
    expect([limits(isUnpacking), limits(isDelete), limits(isLook)]).toEqual([[300_000], [], []]);
    expect(await t.heard(WORDS)).toBe(0);
  }, 240_000);
});
