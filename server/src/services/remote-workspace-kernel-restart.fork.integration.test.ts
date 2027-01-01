// A restart of a sandbox's kernel, on the real queue, leases, executor, Runner, saves and object storage. The provider and the
// model are the sandbox fixture's stand-ins. So is the disk: the boxes have no kernel of their own, so the test does to a
// file what a real restart does to one that the kernel still held in memory.
import { existsSync, readFileSync } from "node:fs";
import { chmod, mkdir, readFile, rm, stat, truncate, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { executionWorkspaces, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../__tests__/helpers/refusing-sandbox-provider.fork.js";

const BEFORE = "January\n", AFTER = "January\nFebruary\n", LARGE = "0123456789abcdef".repeat(18_750);

describeEmbeddedPostgres("a restart of the sandbox's kernel after a turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let active: Awaited<ReturnType<typeof refusingSandboxTask>> | undefined;
  afterEach(async () => { await active?.close(); active = undefined; });

  async function task() {
    const t = active = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    t.provider.bootsAnew = true;
    const shared = join(dirname(t.controller), "model"), programs = join(dirname(t.controller), "programs");
    // Every box finds this `sync` first. It says when it began and when the files were on the disk, and hangs when it is told to.
    const begun = join(shared, "sync-begun"), done = join(shared, "sync-done"), hangs = join(shared, "sync-hangs");
    await mkdir(programs);
    await writeFile(join(programs, "sync"), `#!/bin/sh\necho $$ >> '${begun}'\n[ -e '${hangs}' ] && trap '' TERM && exec sleep 60\ndate +%s%3N >> '${done}'\n`);
    await chmod(join(programs, "sync"), 0o755);
    vi.stubEnv("PATH", `${programs}:${process.env.PATH}`);
    const lines = (file: string) => existsSync(file) ? readFileSync(file, "utf8").trim().split("\n").map(Number) : [];
    const box = () => [...t.boxes.values()].at(-1)!;
    const folder = async () => {
      const [task] = await t.db.select({ workspace: issues.executionWorkspaceId }).from(issues).where(eq(issues.id, t.issueId));
      const [workspace] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, task!.workspace!));
      return box().outside(workspace!.cwd!);
    };
    /** A turn that writes these files. It is over when its files are saved. */
    const turn = async (words: string, files: Record<string, string> = {}) => {
      await t.holdNextTurn();
      await t.say(words);
      await waitForCondition("the turn", async () => existsSync(join(shared, "turn-held")), 90_000);
      await rm(join(shared, "turn-held"));
      for (const [name, text] of Object.entries(files)) await writeFile(join(await folder(), name), text);
      await t.releaseTurn();
      const run = (await t.drain()).at(-1)!;
      expect(run.status, run.error ?? words).toBe("succeeded");
      return run;
    };
    /** The kernel starts again. What was written after the last complete `sync` was only in its memory. */
    const restart = async (grown: Record<string, string> = {}, made: string[] = []) => {
      const root = await folder(), onDisk = lines(done).at(-1) ?? 0;
      box().halt();
      for (const name of made) if ((await stat(join(root, name))).mtimeMs > onDisk) await truncate(join(root, name), 0);
      for (const [name, before] of Object.entries(grown)) if ((await stat(join(root, name))).mtimeMs > onDisk) {
        const { size } = await stat(join(root, name));
        await writeFile(join(root, name), Buffer.concat([Buffer.from(before), Buffer.alloc(size - before.length)]));
      }
    };
    const read = async (name: string) => readFile(join(await folder(), name), "utf8");
    return { ...t, box, folder, turn, restart, read, hang: () => writeFile(hangs, ""), begun: () => lines(begun), done: () => lines(done) };
  }

  boxIt("keeps what the turn wrote, because its save also starts to write it to the disk", async () => {
    const t = await task();
    await t.turn("Check January.", { "months.txt": BEFORE });
    await t.turn("Check February.", { "months.txt": AFTER, "small.txt": "new\n", "large.txt": LARGE });
    await waitForCondition("the last sync", async () => t.done().length === t.begun().length, 10_000);
    await t.restart({ "months.txt": BEFORE }, ["small.txt", "large.txt"]);
    await t.turn("Check March.");
    expect(await Promise.all(["months.txt", "small.txt", "large.txt"].map(t.read))).toEqual([AFTER, "new\n", LARGE]);
    expect(t.boxes.size).toBe(1);
  }, 300_000);

  boxIt("a sync that hangs holds up neither the save nor the next start", async () => {
    const t = await task();
    await t.turn("Check January.", { "months.txt": BEFORE });
    await t.hang();
    await t.turn("Check February.", { "months.txt": AFTER });
    const last = t.begun().at(-1)!, alive = () => existsSync(`/proc/${last}`);
    expect(alive(), "the save ended while its sync still hung").toBe(true);
    await t.turn("Check March.");
    expect(await t.read("months.txt")).toBe(AFTER);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    await waitForCondition("the end of each sync", async () => t.begun().every(pid => !existsSync(`/proc/${pid}`)), 10_000);
  }, 300_000);
});
