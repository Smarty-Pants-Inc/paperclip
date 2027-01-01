// Fork: the sandbox's disk is exchanged while the new pack is unpacked, and what is left of the half pack can't be deleted at
// once. The run used to end there. Now nothing waits for that delete: the same run unpacks under another name and goes on in the
// same conversation. Real queue, PostgreSQL, executor, Runner, tar and rm; the provider is a stand-in at its plug-in's RPC edge.
import { spawnSync } from "node:child_process";
import { mkdirSync, readdirSync } from "node:fs";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

const WORDS = "Check April too.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a half unpacked pack that can't be deleted at once", () => {
  let t: Task;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  boxIt("is left where it is, and the same run unpacks the pack once more under another name", async () => {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    await t.upgradePack();
    let locked: string | undefined, unpackings = 0;
    const inBox = (...command: string[]) => {
      const done = spawnSync("nsenter", ["--preserve-credentials", "--user", "--mount", "--target", String([...t.boxes.values()][0]!.pid), "--", ...command], { encoding: "utf8" });
      expect(done.status, done.stderr).toBe(0);
    };
    t.provider.refusePack = phase => {
      if (phase !== "extract" || ++unpackings > 1) return false;
      const { outside } = [...t.boxes.values()][0]!, folders = "/box/.paperclip-workspaces";
      const [folder, ...others] = readdirSync(outside(folders));
      expect(others).toEqual([]);
      const runtime = `${folders}/${folder}/.paperclip-runtime/paperclip-runner`;
      const laid = readdirSync(outside(runtime)).filter(name => /^provider-pack\.v\d+-[0-9a-f]{8}$/.test(name));
      expect(laid, "the pack that is being unpacked").toHaveLength(1);
      // The exchange holds a folder of it. The real tar can't write into it and ends with 2, and the real rm couldn't delete it.
      locked = `${runtime}/${laid[0]}/dist`;
      mkdirSync(outside(locked)); inBox("mount", "-t", "tmpfs", "-o", "ro", "none", locked); // Not recursive: the pack's folder has to be there.
      return false;
    };
    await t.say(WORDS, {});
    const runs = await t.drain(), last = runs.at(-1)!;
    inBox("umount", locked!);
    expect(last.status, last.error ?? "second turn").toBe("succeeded");
    expect([runs.length, unpackings, await t.heard(WORDS), last.nativeSessionId]).toEqual([2, 2, 1, first!.nativeSessionId]);
  }, 240_000);
});
