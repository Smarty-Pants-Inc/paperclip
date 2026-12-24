// Fork: a conversation goes on in the sandbox it had, and the server has a newer provider pack for it. The sandbox deletes the old
// pack, unpacks the new one and then reads the saved conversation, all on one slow disk. Real queue, PostgreSQL, executor, Runner,
// tar and rm; the provider is a stand-in at its plug-in RPC edge, and it cuts a command that needs longer than its limit.
import { cp, mkdir, readdir, readlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { stopToCome, untilStopped } from "./remote-provider-pack.js";

const WORDS = "Check April too.";
/** Where the server looks for a pack that lies ready, in the sandbox's own names. */
const READY = "/box/.local/share/paperclip-runner/provider-pack";
const isUnpacking = (command: string) => /tar --zstd .* -xf \S+\/provider-pack\.upload-/.test(command);
const isDelete = (command: string) => /^sh -c rm -rf -- \S+\/provider-pack.$/.test(command);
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
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    [orders, slow] = [[], () => 0];
    t.provider.needs = async (command, limit) => { orders.push({ command, limit }); return await slow(command) * 1_000; };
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
  /** The first read of all: how the Runner of the last run left its state. */
  const isFirstStateRead = (command: string) => isStateRead(command) && limits(isStateRead).length === 1;
  /** The first one behind the pack. Later ones watch the new Runner. */
  const isStateReadBehindThePack = (command: string) => isStateRead(command) && limits(isUnpacking).length > 0 && limits(isStateRead).length === 2;
  boxIt.each([
    ["the first read of the last Runner's state needs 30 seconds", isFirstStateRead, 30],
    ["the delete of the old pack needs 180 seconds", isDelete, 180],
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
    expect([limits(isDelete), limits(isUnpacking), [...new Set(limits(isCheck))], limits(isLook)[0]]).toEqual([[300_000], [300_000], [120_000], 60_000]);
    expect([limits(isProbe), limits(isStateRead).filter(limit => limit !== 10_000), limits(isStateMove)]).toEqual([[60_000], [60_000, 60_000], [60_000]]);
    // The next message in the same sandbox finds its pack there. Its disk has to come back all the same, so what is read before the
    // Runner is launched keeps the longer limit; the reads that watch the new Runner have the short one. So has the move of the last
    // Runner's state: it changes files, a Stop waits for it, and the person would be told that the Stop has to wait.
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    orders.length = 0;
    await t.say("And May.", {});
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    expect([limits(isDelete), limits(isUnpacking), [...new Set(limits(isCheck))], limits(isLook)[0]]).toEqual([[], [], [120_000], 60_000]);
    expect([limits(isProbe), limits(isStateRead).filter(limit => limit !== 10_000), limits(isStateMove)]).toEqual([[], [60_000, 60_000], [10_000]]);
  }, 240_000);

  boxIt("goes on in the same conversation without a new pack when the look at the saved conversation needs 30 seconds", async () => {
    await t.say(WORDS, {});
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    orders.length = 0;
    let met = 0;
    slow = command => isLook(command) && ++met === 1 ? 30 : 0;
    await t.say("And May.", {});
    const runs = await t.drain(), last = runs.at(-1)!;
    expect(last.status, last.error ?? "third turn").toBe("succeeded");
    expect([met > 0, limits(isUnpacking), runs.length, await t.heard("And May.")]).toEqual([true, [], 3, 1]);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "resume", "resume"]);
    expect(t.boxes.size).toBe(1);
  }, 240_000);

  boxIt("gives a server that takes a running turn over the short limits, up to the save of the conversation", async () => {
    const other = await t.otherServer();
    await t.hold("answer");
    void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
    await expect.poll(() => t.heard(WORDS), { timeout: 60_000 }).toBe(1);
    const run = (await t.runs()).at(-1)!, gone = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await gone;
    orders.length = 0;
    // This server launches no Runner: the one of the server that died goes on with its turn.
    await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, run.id));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.release("answer");
    await expect.poll(async () => { await t.drain(); return (await t.runs()).at(-1)!.status; }, { timeout: 90_000 }).toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    expect([(await t.runs()).length, await t.heard(WORDS)], "the same run, heard once").toEqual([2, 1]);
    expect(limits(isStateRead).length).toBeGreaterThan(0);
    expect(limits(isStateRead).filter(limit => limit > 10_000)).toEqual([]);
  }, 240_000);

  boxIt("gives a message that finds the Runner of the last one still warm the short limits", async () => {
    await t.say(WORDS, {});
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    orders.length = 0;
    await t.say("And May.", {});
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    expect([await t.heard("And May."), (await t.opens()).length], "no new start of the provider").toEqual([1, 2]);
    expect(limits(command => isStateRead(command) || isLook(command) || isStateMove(command)).filter(limit => limit > 10_000)).toEqual([]);
  }, 240_000);

  boxIt.each([
    ["the last Runner still waits", false],
    ["the last Runner died while it waited", true],
  ] as const)("takes the new pack that lies ready in the sandbox, although the old one can't be deleted in the command's time: %s", async (_name, died) => {
    const [box] = [...t.boxes.values()], ready = box!.outside(READY), first = (await t.runs())[0]!;
    await cp(process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH!, ready, { recursive: true });
    // The sandbox's own `rm` needs 12 seconds for a pack, as on a disk that is still coming back.
    const tools = join(fixture.current.runtimeRoot, `slow-rm-${died}`);
    await mkdir(tools, { recursive: true });
    await writeFile(join(tools, "rm"), `#!/bin/sh\ncase "$*" in *provider-pack*) /usr/bin/sleep 12;; esac\nexec /usr/bin/rm "$@"\n`, { mode: 0o755 });
    // An earlier delete was cut when the sandbox was stopped.
    const old = (await readdir(box!.outside("/box"), { recursive: true })).find(name => name.endsWith(".paperclip-runtime/paperclip-runner/provider-pack"))!;
    await mkdir(box!.outside(`/box/${old}.old-before`));
    if (died) {
      box!.crashRunner();
      await expect.poll(() => box!.runners(), { timeout: 20_000 }).toBe(0);
    }
    const openWhenDeleted: number[] = [];
    slow = async command => {
      if (command.includes("provider-pack.old-") && command.includes("rm -rf")) openWhenDeleted.push((await t.opens()).length);
      return 0;
    };
    const path = process.env.PATH;
    process.env.PATH = `${tools}:${path}`;
    try {
      await t.say(WORDS, {});
      const runs = await t.drain(), last = runs.at(-1)!;
      expect(last.status, last.error ?? "second turn").toBe("succeeded");
      expect([limits(isProbe), limits(isUnpacking), limits(isDelete)], "nothing is uploaded, unpacked or waited for").toEqual([[], [], []]);
      expect([runs.length, await t.heard(WORDS), t.boxes.size, last.nativeSessionId]).toEqual([2, 1, 1, first.nativeSessionId]);
      expect((await t.turns()).map(turn => turn.before), "the model knows the turn before").toEqual([0, 1]);
      // It works from the ready one, and nothing of the old one stays. Its delete begins when the conversation is open.
      expect(await readlink(box!.outside(`/box/${old}`))).toBe(READY);
      expect(openWhenDeleted).toEqual([(await t.opens()).length]);
      await expect.poll(async () => (await readdir(join(box!.outside(`/box/${old}`), ".."))).filter(name => name.startsWith("provider-pack")), { timeout: 30_000 }).toEqual(["provider-pack"]);
    } finally { process.env.PATH = path; }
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
    expect([limits(isUnpacking), limits(isDelete), limits(isLook)]).toEqual([[300_000], [300_000], []]);
    expect(await t.heard(WORDS)).toBe(0);
  }, 240_000);
});

describe("a person's Stop during a read before the Runner's launch", () => {
  it("is heard although the run before has already stopped", async () => {
    const before = new AbortController(), own = new AbortController(), reason = new Error("a person's Stop");
    before.abort(new Error("the run before is over"));
    const waiting = untilStopped(new Promise<string>(() => {}), stopToCome([before.signal, own.signal]));
    own.abort(reason);
    await expect(waiting).rejects.toBe(reason);
    // A read that begins after the Stop is waited for.
    expect(await untilStopped(Promise.resolve("its answer"), stopToCome([before.signal, own.signal]))).toBe("its answer");
  });
});
