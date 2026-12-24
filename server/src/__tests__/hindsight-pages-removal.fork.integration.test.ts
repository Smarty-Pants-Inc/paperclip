// Fork: the server's own removal of memory pages, as the real shell command on a real folder, with real processes that read the
// pages or publish there. The command sees only the processes a test has started itself.
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readdir, readFile, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { HINDSIGHT_PAGES_BASE } from "../services/native-runtime/hindsight-pages-controller.js";
import { hindsightPagesRemoval, PAGES_STILL_READ } from "../services/native-runtime/hindsight-pages-removal.js";

const KEPT = 4;
const PAGE = "We write short.\n".repeat(20_000);

describe.skipIf(process.platform !== "linux")("the server's own removal of memory pages from a sandbox (fork)", () => {
  let root: string, folder: string, page: string;
  const children: ChildProcess[] = [];
  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), "pages-removal-"));
    folder = join(root, "pages");
    page = join(folder, "gen-abcdefgh-1", "pages", "one.md");
    await mkdir(join(folder, "gen-abcdefgh-1", "pages"), { recursive: true });
    await mkdir(join(root, "processes"));
    await writeFile(page, PAGE, { mode: 0o444 });
    await symlink("gen-abcdefgh-1", join(folder, "current"));
    await writeFile(join(folder, ".epoch"), "3");
  });
  afterEach(async () => {
    for (const child of children.splice(0)) if (child.exitCode === null && child.signalCode === null) { child.kill("SIGKILL"); await once(child, "exit"); }
    await rm(root, { recursive: true, force: true });
  });
  /** A process of this test, which the command may see. */
  const start = async (command: string, args: string[]) => {
    const child = spawn(command, args, { stdio: ["pipe", "pipe", "ignore"] });
    children.push(child);
    await once(child, "spawn");
    await symlink(`/proc/${child.pid}`, join(root, "processes", String(child.pid)));
    return child;
  };
  /** Opens the page, says so, and reads it to its end when told to. */
  const reader = async () => {
    const child = await start("/bin/sh", ["-c", 'exec 5<"$1"; echo open; read go; cat <&5; exec 5<&-; read stay', "reader", page]);
    child.stdout!.setEncoding("utf8");
    expect((await once(child.stdout!, "data"))[0]).toBe("open\n");
    return child;
  };
  const remove = (input: Partial<Parameters<typeof hindsightPagesRemoval>[0]> = {}) => new Promise<number>(resolve => {
    const { command, args } = hindsightPagesRemoval({ epoch: 4, deleteSets: true, endReaders: false, ...input });
    execFile(command, args.map(arg => arg.replaceAll(HINDSIGHT_PAGES_BASE, folder).replaceAll("p=/proc", `p=${join(root, "processes")}`)),
      error => resolve(error ? Number(error.code) : 0));
  });
  const names = async () => (await readdir(folder)).sort();

  it("leaves nothing but the publisher's lock and an epoch no late command of an older one passes", async () => {
    expect(await remove()).toBe(0);
    expect(await names()).toEqual([".epoch", ".lock"]);
    expect(await readFile(join(folder, ".epoch"), "utf8")).toBe("4");
    expect(await remove({ epoch: 2 })).toBe(0);
    expect(await readFile(join(folder, ".epoch"), "utf8")).toBe("4"); // it never sinks
  });

  it("has nothing to do on a box that never had pages", async () => {
    await rm(folder, { recursive: true });
    expect(await remove()).toBe(0);
    expect(existsSync(folder)).toBe(false);
  });

  it("closes the set but keeps it while a process reads a page, which it reads to its end; then the set goes", async () => {
    const child = await reader();
    expect(await remove()).toBe(PAGES_STILL_READ);
    expect(await names()).toEqual([".epoch", ".lock", "gen-abcdefgh-1"]); // no longer selected
    expect((await stat(join(folder, "gen-abcdefgh-1"))).mode & 0o077).toBe(0);
    expect((await stat(page)).mode & 0o077).toBe(0);

    const chunks: string[] = [];
    child.stdout!.on("data", chunk => chunks.push(chunk));
    child.stdin!.write("go\n");
    await expect.poll(() => chunks.join("").length).toBe(PAGE.length);
    expect(chunks.join("")).toBe(PAGE);
    await expect.poll(() => remove()).toBe(0);
    expect(await names()).toEqual([".epoch", ".lock"]);
    expect(child.exitCode).toBeNull(); // the reader itself goes on
  });

  it("ends a process that keeps a page open, when told to, and counts one of a set that is already deleted", async () => {
    const child = await reader();
    await rm(join(folder, "gen-abcdefgh-1"), { recursive: true }); // as a publisher that wiped it and then answered no more
    expect(await remove()).toBe(PAGES_STILL_READ);
    const ended = once(child, "exit");
    expect(await remove({ endReaders: true })).toBe(0);
    expect((await ended)[1]).toBe("SIGKILL");
    expect(await names()).toEqual([".epoch", ".lock"]);
  });

  it("closes the set and keeps it as long as it may not be deleted", async () => {
    expect(await remove({ deleteSets: false })).toBe(KEPT);
    expect(await names()).toEqual([".epoch", ".lock", "gen-abcdefgh-1"]);
    expect((await stat(page)).mode & 0o077).toBe(0);
    expect(await remove()).toBe(0);
    expect(await names()).toEqual([".epoch", ".lock"]);
  });

  it("ends a publisher at work first, so that it writes nothing behind the removal", async () => {
    const child = await start("/bin/sh", ["-c", 'while :; do mkdir -p "$1/gen-abcdefgh-2" && echo page > "$1/gen-abcdefgh-2/late.md"; echo wrote; sleep 0.01; done',
      "\n# paperclip-hindsight-pages-publisher v1\n", folder]);
    await once(child.stdout!, "data");
    const ended = once(child, "exit");
    expect(await remove()).toBe(0);
    expect((await ended)[1]).toBe("SIGKILL");
    expect(await names()).toEqual([".epoch", ".lock"]);
  });
});
