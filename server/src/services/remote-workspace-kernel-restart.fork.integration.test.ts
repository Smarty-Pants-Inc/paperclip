// A restart of a sandbox's kernel, on the real queue, leases, executor, Runner, saves and object storage. The provider and the
// model are the sandbox fixture's stand-ins. So is the disk: the boxes have no kernel of their own, so the test does to a
// file what a real restart does to one that the kernel still held in memory.
import { execFileSync } from "node:child_process";
import { once } from "node:events";
import { existsSync, readFileSync } from "node:fs";
import { chmod, mkdir, readdir, readFile, rename, rm, stat, symlink, utimes, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, eq, like, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { activityLog, executionWorkspaces, executionWorkspaceSnapshots, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { logger } from "../middleware/logger.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "./execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-runtime/native-session-executor.js";
import { reconcileRetainedWorkspaces } from "./workspace-recovery.js";

const LIST = ".paperclip-runtime/workspace-last-writes.json";
const RESTORED = "were put back from the save", KEPT = "can be empty or incomplete, so check them";
const BEFORE = "January\n", AFTER = "January\nFebruary\n", LARGE = "0123456789abcdef".repeat(18_750);
/** The files of the turn before the restart, and what each of them had before it. */
const WRITTEN = { "months.txt": AFTER, "small.txt": "new\n", "large.txt": LARGE }, LOST = { "months.txt": BEFORE, "small.txt": "", "large.txt": "" };

describeEmbeddedPostgres("a restart of the sandbox's kernel after a turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let active: Awaited<ReturnType<typeof refusingSandboxTask>> | undefined;
  afterEach(async () => { await active?.close(); active = undefined; });

  async function task() {
    const t = active = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const shared = join(dirname(t.controller), "model"), programs = join(dirname(t.controller), "programs");
    // Every box finds this `sync` first. It says when it began and when the files were on the disk, and hangs when it is told to.
    const begun = join(shared, "sync-begun"), done = join(shared, "sync-done"), hangs = join(shared, "sync-hangs");
    await mkdir(programs);
    await writeFile(join(programs, "sync"), `#!/bin/sh\necho $$ >> '${begun}'\n[ -e '${hangs}' ] && trap '' TERM && exec sleep 60\ndate +%s%3N >> '${done}'\n`);
    await chmod(join(programs, "sync"), 0o755);
    vi.stubEnv("PATH", `${programs}:${process.env.PATH}`);
    const lines = (file: string) => existsSync(file) ? readFileSync(file, "utf8").trim().split("\n").map(Number) : [];
    const box = () => [...t.boxes.values()].at(-1)!;
    /** Everything in the sandbox ends, and it runs on another boot. Only this: a stop and a quick wake keep the boot, as they do in a real one. */
    const bootAnew = () => { t.provider.bootsAnew = true; box().halt(); t.provider.bootsAnew = false; };
    const workspace = async () => (await t.db.select({ id: executionWorkspaces.id, cwd: executionWorkspaces.cwd }).from(issues)
      .innerJoin(executionWorkspaces, eq(executionWorkspaces.id, issues.executionWorkspaceId)).where(eq(issues.id, t.issueId)))[0]!;
    const folder = async () => box().outside((await workspace()).cwd!);
    /** The model has the turn and has not answered yet. */
    const held = async () => {
      await waitForCondition("the turn", async () => existsSync(join(shared, "turn-held")), 90_000);
      await rm(join(shared, "turn-held"));
    };
    /** A turn that writes these files. It is over when its files are saved. */
    const turn = async (words: string, files: Record<string, string> = {}, wakeup?: Parameters<typeof t.say>[2]) => {
      await t.holdNextTurn();
      const said = t.say(words, {}, wakeup);
      await held();
      for (const [name, text] of Object.entries(files)) {
        await writeFile(join(await folder(), name), text);
        // Just below a full second: a time that is rounded when it comes back is in the next one.
        const time = Math.floor(Date.now() / 1000) - 0.0003;
        await utimes(join(await folder(), name), time, time);
      }
      await t.releaseTurn();
      await said;
      const run = (await t.drain()).at(-1)!;
      expect(run.status, run.error ?? words).toBe("succeeded");
      return run;
    };
    /** A kernel's loss has no time of its own. Nobody can set a change time back, so in the record the save's time moves behind it. */
    const asLost = async () => {
      await new Promise(resolve => setTimeout(resolve, 20));
      await t.db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspaceBoot,saved,at}', ${String(Date.now())}::jsonb)` })
        .where(and(eq(executionWorkspaces.id, (await workspace()).id), sql`${executionWorkspaces.metadata}#>'{remoteWorkspaceBoot,saved}' is not null`));
      await new Promise(resolve => setTimeout(resolve, 20));
    };
    /** The kernel starts again. What was written after the last complete `sync` was only in its memory: new files come back empty,
     * lengthened ones (here with what they had before) with zeros, all with their old times. */
    const restart = async (lost: Record<string, string> = {}) => {
      const root = await folder(), onDisk = lines(done).at(-1) ?? 0;
      bootAnew();
      for (const [name, before] of Object.entries(lost)) {
        const file = join(root, name), { size, mtimeMs, atime, mtime } = await stat(file);
        if (mtimeMs <= onDisk) continue;
        await writeFile(file, before ? Buffer.concat([Buffer.from(before), Buffer.alloc(size - before.length)]) : "");
        await utimes(file, atime, mtime);
      }
      await asLost();
    };
    /** The sandbox goes to sleep and wakes on another machine: another boot, and every file is there. */
    const sleep = async () => {
      expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
      bootAnew();
    };
    /** On a new machine the provider writes every file anew: its content, mode and time come back, and its change time is new. */
    const onNewDisk = async () => {
      const root = await folder();
      for (const entry of await readdir(root, { recursive: true, withFileTypes: true })) if (entry.isFile()) {
        const file = join(entry.parentPath, entry.name);
        await chmod(file, (await stat(file)).mode & 0o7777);
      }
    };
    /** As `cp -p`, `mv` and `tar` do it: another content, and a time from before the save. */
    const swap = async (name: string, text: string) => {
      const file = join(await folder(), name), { atime, mtime } = await stat(file).catch(() => stat(join(file, "../months.txt")));
      await writeFile(`${file}.new`, text);
      await utimes(`${file}.new`, atime, mtime);
      await rename(`${file}.new`, file);
    };
    /** The store no longer has the save that the folder belongs to. */
    const loseSave = async () => {
      const [saved] = await t.db.select({ key: executionWorkspaceSnapshots.objectKey }).from(executionWorkspaceSnapshots)
        .where(and(eq(executionWorkspaceSnapshots.executionWorkspaceId, (await workspace()).id), eq(executionWorkspaceSnapshots.status, "committed")));
      const object = `${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/maintenance-test/${saved!.key}`;
      expect((await fetch(object)).status).toBe(200);
      await fetch(object, { method: "DELETE" });
    };
    /** The boot on which the last start found the sandbox. */
    const boot = async () => (await t.db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
      .where(eq(executionWorkspaces.id, (await workspace()).id)))[0]!.metadata!.remoteWorkspaceBoot as { turn: string };
    /** Each save that went into the sandbox. */
    const fetched = async () => t.transfers.filter(({ direction, to, refused }) => direction === "in" && to.endsWith(".pcws") && !refused).map(({ to }) => to);
    const entries = async () => (await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, (await workspace()).id), like(activityLog.action, "%_after_restart"))))
      .map(({ action, details }) => ({ action, details }));
    /** What the agent hears in its last turn about a restart. */
    const told = async () => { const { text } = (await t.turns()).at(-1)!; return { restored: text!.split(RESTORED).length - 1, kept: text!.split(KEPT).length - 1 }; };
    const read = async (name: string) => readFile(join(await folder(), name), "utf8");
    const files = async () => Object.fromEntries(await Promise.all(Object.keys(WRITTEN).map(async name => [name, await read(name)])));
    /** The server's own passes bring the newest run to its end. */
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    const settled = async (status: string) => {
      await waitForCondition(`the run to be ${status}`, async () => {
        if ((await t.drain()).at(-1)!.status === status) return true;
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
        await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60_000));
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 30 * 60_000));
        return false;
      }, 180_000);
    };
    return { ...t, files, held, settled, boot, onNewDisk, swap, loseSave, asLost, box, folder, turn, restart, sleep, fetched, entries, told, read, hang: () => writeFile(hangs, ""), begun: () => lines(begun), done: () => lines(done) };
  }

  boxIt("keeps what the turn wrote, because its save also starts to write it to the disk", async () => {
    const t = await task();
    await t.turn("Check January.", { "months.txt": BEFORE });
    await t.turn("Check February.", WRITTEN);
    await waitForCondition("the last sync", async () => t.done().length === t.begun().length, 10_000);
    await t.restart(LOST);
    expect(await t.files()).toEqual(WRITTEN);
    await t.turn("Check March.");
    expect(await t.files()).toEqual(WRITTEN);
    expect(await t.fetched()).toEqual([]);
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

  boxIt.each(["one server", "two servers", "a list that is lost too", "a long sleep after it"])("puts back what the restart damaged, and nothing else: %s", async which => {
    const t = await task();
    await t.hang();
    const other = which === "two servers" ? await t.otherServer() : undefined;
    await t.turn("Check January.", { "months.txt": BEFORE }, other?.wakeup);
    await t.turn("Check February.", WRITTEN, other?.wakeup);
    if (other) {
      const gone = once(other.child, "exit");
      other.child.kill("SIGKILL");
      await gone;
    }
    const save = (await t.runs()).at(-1)!.runnerProfileJson!.remoteWorkspace as { snapshotId: string };
    await writeFile(join(await t.folder(), "later.txt"), "not saved\n");
    await t.restart({ ...LOST, ...(which === "a list that is lost too" ? { [LIST]: "" } : {}) });
    if (which === "a long sleep after it") await t.onNewDisk();
    expect(await t.files()).not.toEqual(WRITTEN);
    await t.turn("Check March.");
    expect(await t.files()).toEqual(WRITTEN);
    expect(await t.read("later.txt")).toBe("not saved\n");
    expect((await readdir(join(await t.folder(), ".."))).filter(name => name.includes(".saved"))).toEqual([]);
    expect(await t.told()).toEqual({ restored: 1, kept: 0 });
    expect(await t.fetched()).toHaveLength(1);
    expect(await t.entries()).toEqual([{ action: "workspace.restored_after_restart", details: { snapshotId: save.snapshotId, epoch: expect.any(Number) } }]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    await t.turn("Check April.");
    expect(await t.told()).toEqual({ restored: 0, kept: 0 });
    expect(await t.fetched()).toHaveLength(1);
    expect(t.boxes.size).toBe(1);
  }, 300_000);

  boxIt("fetches nothing and says nothing after an ordinary sleep, also on another boot", async () => {
    const t = await task();
    await t.turn("Check January.", { "months.txt": BEFORE });
    await t.turn("Check February.", WRITTEN);
    for (const words of ["Check March.", "Check April."]) {
      const { turn } = await t.boot();
      await t.sleep();
      await t.onNewDisk();
      await t.turn(words);
      expect((await t.boot()).turn).not.toBe(turn);
      expect(await t.files()).toEqual(WRITTEN);
      expect(await t.told()).toEqual({ restored: 0, kept: 0 });
    }
    expect(await t.fetched()).toEqual([]);
    expect(await t.entries()).toEqual([]);
    expect(t.boxes.size).toBe(1);
  }, 300_000);

  const damaged = { "months.txt": BEFORE + "\0".repeat(AFTER.length - BEFORE.length), "small.txt": "", "large.txt": "" };

  boxIt("keeps the folder and says so when the kernel restarts in the middle of a turn", async () => {
    const t = await task();
    await t.hang();
    await t.turn("Check January.", { "months.txt": BEFORE });
    await t.holdNextTurn();
    await t.say("Check February.");
    await t.held();
    for (const [name, text] of Object.entries(WRITTEN)) await writeFile(join(await t.folder(), name), text);
    await t.restart(LOST);
    await t.settled("succeeded");
    expect(await t.files()).toEqual(damaged);
    expect(await t.told()).toEqual({ restored: 0, kept: 1 });
    expect(await t.entries()).toMatchObject([{ action: "workspace.kept_after_restart" }]);
    expect(await t.fetched()).toEqual([]);
    await t.turn("Check March.");
    expect(await t.told()).toEqual({ restored: 0, kept: 0 });
  }, 400_000);

  boxIt.each(["is in no archive yet", "waits in the sandbox as an archive"])("after a failed save, the work that %s is not lost", async where => {
    const t = await task(), archived = where.startsWith("waits");
    await t.hang();
    await t.turn("Check January.", { "months.txt": BEFORE });
    let failed = 0;
    if (archived) t.provider.refuse = ({ direction, from }) => direction === "out" && from.endsWith("/captured/workspace.pcws") && ++failed > 0;
    else t.provider.needs = async command => command.includes("PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS:budget") && ++failed ? Number.MAX_SAFE_INTEGER : 0;
    await t.holdNextTurn();
    await t.say("Check February.");
    await t.held();
    for (const [name, text] of Object.entries(WRITTEN)) await writeFile(join(await t.folder(), name), text);
    await t.releaseTurn();
    await waitForCondition("the failed save", async () => failed > 0, 90_000);
    await t.restart(LOST);
    t.provider.refuse = () => false;
    t.provider.needs = undefined;
    await t.settled("succeeded");
    await t.asLost();
    await t.turn("Check March.");
    expect(await t.files()).toEqual(archived ? WRITTEN : damaged);
    expect(await t.told()).toEqual(archived ? { restored: 1, kept: 0 } : { restored: 0, kept: 1 });
    expect((await t.entries()).map(entry => entry.action)).toContain(archived ? "workspace.restored_after_restart" : "workspace.kept_after_restart");
    expect(await t.fetched()).toHaveLength(archived ? 1 : 0);
  }, 400_000);

  boxIt.each(["the same disk", "a new machine"])("never touches a file that was swapped after the save and kept its old time: %s", async where => {
    const t = await task();
    await t.turn("Check January.", { "months.txt": BEFORE });
    await t.turn("Check February.", WRITTEN);
    await t.swap("months.txt", "January\nFEBRUARY\n");
    await t.swap("added.txt", "not saved\n");
    await t.sleep();
    if (where === "a new machine") await t.onNewDisk();
    await t.turn("Check March.");
    expect(await t.files()).toEqual({ ...WRITTEN, "months.txt": "January\nFEBRUARY\n" });
    expect(await t.read("added.txt")).toBe("not saved\n");
    // On a new machine nobody can tell who changed it. So it stays, and the agent is asked to look.
    expect(await t.told()).toEqual({ restored: 0, kept: where === "a new machine" ? 1 : 0 });
  }, 300_000);

  boxIt("puts back the damaged files beside one that was swapped after the save", async () => {
    const t = await task();
    await t.hang();
    await t.turn("Check January.", { "months.txt": BEFORE });
    await t.turn("Check February.", WRITTEN);
    await t.restart({ "small.txt": "", "large.txt": "" });
    await t.swap("months.txt", "January\nFEBRUARY\n");
    await t.turn("Check March.");
    expect(await t.files()).toEqual({ ...WRITTEN, "months.txt": "January\nFEBRUARY\n" });
    expect(await t.told()).toEqual({ restored: 1, kept: 0 });
  }, 300_000);

  boxIt.each(["the save doesn't arrive in the sandbox", "the files aren't put back in time"])("loses nothing when the repair breaks off, and the next try ends it: %s", async where => {
    const t = await task();
    await t.hang();
    await t.turn("Check January.", { "months.txt": BEFORE });
    await t.turn("Check February.", WRITTEN);
    await writeFile(join(await t.folder(), "later.txt"), "not saved\n");
    await t.restart(LOST);
    let broken = 0;
    if (where.startsWith("the save")) t.provider.refuse = ({ direction, to }) => direction === "in" && to.endsWith(".pcws") && broken++ === 0;
    else t.provider.needs = async command => command.includes("putBack") && !command.endsWith("clear") && broken++ === 0 ? Number.MAX_SAFE_INTEGER : 0;
    await t.say("Check March.");
    await t.settled("succeeded");
    expect(broken).toBeGreaterThan(0);
    expect(await t.files()).toEqual(WRITTEN);
    expect(await t.read("later.txt")).toBe("not saved\n");
    expect(await t.told()).toEqual({ restored: 1, kept: 0 });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
  }, 400_000);

  boxIt.each(["the save is gone from the store", "the repair can't run"])("starts with the folder as it is, and says so, when %s", async why => {
    const t = await task(), warn = vi.spyOn(logger, "warn");
    await t.hang();
    await t.turn("Check January.", { "months.txt": BEFORE });
    await t.turn("Check February.", WRITTEN);
    await t.restart(LOST);
    if (why.startsWith("the save")) await t.loseSave();
    else await symlink("/tmp", `${await t.folder()}.saved`);
    await t.turn("Check March.");
    expect(await t.files()).toEqual(damaged);
    expect(await t.told()).toEqual({ restored: 0, kept: 1 });
    expect(warn.mock.calls.filter(([, text]) => String(text).includes("could not be put back"))).toHaveLength(1);
  }, 300_000);

  boxIt("starts the turn as before when the look at the files finds no end", async () => {
    const t = await task(), warn = vi.spyOn(logger, "warn");
    await t.turn("Check January.", WRITTEN);
    await t.sleep();
    await rm(join(await t.folder(), LIST));
    execFileSync("mkfifo", [join(await t.folder(), LIST)]);
    await t.turn("Check February.");
    expect(await t.files()).toEqual(WRITTEN);
    expect(await t.told()).toEqual({ restored: 0, kept: 0 });
    expect(warn.mock.calls.filter(([, text]) => String(text).includes("outlived a restart"))).toHaveLength(1);
  }, 300_000);
});
