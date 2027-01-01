// Fork: a conversation goes on in the sandbox it had, and the server has a newer provider pack for it. The sandbox's disk is so slow
// that the last pack can't be deleted in any command's time. Real queue, PostgreSQL, executor, Runner, tar, mv and rm; the provider
// is a stand-in at its plug-in RPC edge, and it cuts a command that needs longer than its limit.
import { cp, readdir, readlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
const PACK = ".paperclip-runtime/paperclip-runner/provider-pack";
/** Where the server looks for a pack that lies ready in the sandbox. */
const READY = "/box/.local/share/paperclip-runner/provider-pack";
/** A command that deletes a pack and that the start waits for. */
const deletesAPack = (command: string) => /rm -rf [^;&|]*provider-pack/.test(command) && !command.includes(".upload-") && !command.includes("timeout 8");

describeEmbeddedPostgres("a new provider pack beside the last one", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let orders: string[];
  let needs: (command: string) => number;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    [orders, needs] = [[], () => 0];
    t.provider.needs = command => { orders.push(command); return needs(command) * 1_000; };
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    await t.upgradePack();
    orders.length = 0;
  });
  /** What lies in the runtime folder of the one sandbox, and what the place says. */
  const packs = async () => {
    const box = [...t.boxes.values()][0]!, home = box.outside("/box");
    const place = (await readdir(home, { recursive: true })).find(name => name.endsWith(PACK))!;
    return { names: (await readdir(join(home, dirname(place)))).filter(name => name.startsWith("provider-pack")).sort(),
      link: await readlink(join(home, place)).catch(() => null) };
  };

  boxIt("goes on in the same conversation when the delete of the last pack needs longer than any limit", async () => {
    needs = command => deletesAPack(command) ? 400 : 0;
    await t.say(WORDS, {});
    const runs = await t.drain(), last = runs.at(-1)!;
    expect(last.status, last.error ?? "second turn").toBe("succeeded");
    expect(runs).toHaveLength(2);
    expect(await t.heard(WORDS)).toBe(1);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "resume"]);
    expect(t.boxes.size).toBe(1);
    expect(orders.filter(deletesAPack), "nothing waits for a delete").toEqual([]);
    const { names, link } = await packs();
    expect(link).toMatch(/^provider-pack\.v\d+-[0-9a-f]{8}$/);
    expect(names).toContain(link);
    // The next message finds the pack behind the link and brings no other.
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    orders.length = 0;
    await t.say("And May.", {});
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    expect(orders.filter(command => command.includes("tar --zstd") && command.includes(" -xf "))).toEqual([]);
    expect((await packs()).link).toBe(link);
  }, 240_000);

  boxIt("takes the new pack that lies ready in the sandbox and uploads nothing, when the delete of the last one needs longer than that command had", async () => {
    await cp(process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH!, [...t.boxes.values()][0]!.outside(READY), { recursive: true });
    const uploads = () => orders.filter(command => command.includes("tar --zstd") && command.includes(" -xf "));
    needs = command => deletesAPack(command) ? 12 : 0;
    await t.say(WORDS, {});
    const runs = await t.drain(), last = runs.at(-1)!;
    expect(last.status, last.error ?? "second turn").toBe("succeeded");
    expect(uploads(), "the pack is there already").toEqual([]);
    expect((await packs()).link).toBe(READY);
    expect([runs.length, await t.heard(WORDS), t.boxes.size]).toEqual([2, 1, 1]);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "resume"]);
    // The next message works from the same one.
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await t.say("And May.", {});
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    expect([uploads(), (await packs()).link]).toEqual([[], READY]);
  }, 240_000);
});
