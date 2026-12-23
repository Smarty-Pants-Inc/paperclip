// Fork: one file that the box's user can't read must not keep all other files of the task from being saved. It is left
// out: the task says so in one line without a name, and the agent hears the names on its next turn. Real queue, worker, PostgreSQL, executor, Runner, capture
// and object storage; the provider is a stand-in at its plug-in's RPC edge, and the box's commands run without the
// rights that let root read every file.
import { execFileSync } from "node:child_process";
import { chmod, mkdir, readFile, readdir, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { instanceSettingsService } from "../instance-settings.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const git = (cwd: string, args: string[]) => execFileSync("git", args, { cwd, encoding: "utf8",
  env: { ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null" } });
const WORDS = "Check April too.", MORE = "And May, please.";
const LEFT_OUT = "that the save is not allowed to read. All other files are saved.";

describeEmbeddedPostgres("a file in the task's folder that the box's user can't read", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture, { plainBoxUser: true }); });
  /** What a case closed is opened again, so that the fixture can take its folders away. */
  let closed: string[] = [];
  const close = async (path: string) => { closed.push(path); await chmod(path, 0o000); };
  afterEach(async () => {
    for (const path of closed.splice(0)) await chmod(path, 0o700).catch(() => undefined);
    await t?.close();
  });

  const cwdOf = (run: typeof heartbeatRuns.$inferSelect) =>
    (run.runnerProfileJson as { remoteWorkspace: { remoteCwd: string } }).remoteWorkspace.remoteCwd;
  /** The task's folder in the newest box, as the host names it. */
  const folder = async () => [...t.boxes.values()].at(-1)!.outside(cwdOf((await t.runs()).at(-1)!));
  const notices = async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId),
    eq(issueComments.authorType, "system")))).filter(comment => comment.body.includes(LEFT_OUT));
  const logged = async (runId: string) => (await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)))
    .filter(event => event.message?.includes(LEFT_OUT));
  async function report() {
    const saves = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.companyId, t.companyId));
    return [...(await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`),
      ...saves.map(save => `${save.phase} ${save.failureCode ?? "-"} ${JSON.stringify(save.failureDetail)}`),
      ...(await t.holds()).map(hold => `${hold.cause} ${hold.status}`)].join("\n");
  }
  async function turn(words: string) {
    await t.say(words);
    await t.drain();
    const last = (await t.runs()).at(-1)!, seen = await report();
    expect(last.status, seen).toBe("succeeded");
    expect(await t.heard(words), seen).toBe(1);
    const [save] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, last.id));
    expect(save?.failureCode ?? null, seen).toBeNull();
    expect((await t.holds()).filter(hold => hold.status === "active"), seen).toEqual([]);
    return last;
  }
  async function firstTurn() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    return first!;
  }
  /** The box is gone for good: the next one has only what was saved. */
  async function loseTheBox() {
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    t.provider.resume = () => "expired";
  }
  /** What the model read in the turn with these words. */
  const read = async (words: string) => (await t.turns()).filter(({ text }) => text!.includes(words)).map(({ text }) => text!).join("\n");

  boxIt("is left out, all others are saved, the task goes on, and the agent hears the name", async () => {
    await firstTurn();
    const files = await folder();
    await mkdir(join(files, "cache/deep"), { recursive: true });
    await writeFile(join(files, "notes.txt"), "March\n");
    await writeFile(join(files, "cache/index"), "only a cache\n");
    await writeFile(join(files, "cache/deep/readable"), "kept\n");
    await close(join(files, "cache/index"));
    // A name that ends the same way is another file: it can be read, so it must be saved.
    await mkdir(join(files, "other/cache"), { recursive: true });
    await writeFile(join(files, "other/cache/index"), "another file\n");
    // Nobody but its owner may read or write this one. The owner is the box's user.
    await writeFile(join(files, "private.txt"), "mine\n");
    await chmod(join(files, "private.txt"), 0o600);

    const run = await turn(WORDS);
    const lines = await logged(run.id);
    expect(lines.length, await report()).toBeGreaterThan(0);
    for (const line of lines) expect([line.message, line.payload]).toEqual([expect.stringContaining("left out 1 file or folder"), { count: 1 }]);
    const [notice, ...more] = await notices();
    expect(more).toEqual([]);
    expect(notice).toMatchObject({ body: expect.stringContaining("left out 1 file or folder"), presentation: { kind: "system_notice", tone: "warning" } });
    expect(JSON.stringify([lines, notice]), "no name for a person").not.toContain("cache");
    expect(await read(WORDS)).not.toContain("cache/index");

    // The same file again: that run says so too, the person isn't told twice.
    const again = await turn(MORE);
    const heard = await read(MORE);
    expect(heard).toContain("cache/index");
    expect(heard).toContain("rights 0000");
    for (const saved of ["notes.txt", "cache/deep", "other/cache", "private.txt"]) expect(heard).not.toContain(saved);
    expect((await logged(again.id)).length).toBeGreaterThan(0);
    expect(await notices()).toHaveLength(1);

    await loseTheBox();
    const box = [...t.boxes.keys()].at(-1);
    await turn("And June.");
    expect([...t.boxes.keys()].at(-1), "a new box").not.toBe(box);
    expect(await read("And June."), "missing there, not deleted").toContain("Nobody deleted these entries");
    const restored = await folder();
    expect(await readFile(join(restored, "notes.txt"), "utf8")).toBe("March\n");
    expect(await readFile(join(restored, "cache/deep/readable"), "utf8")).toBe("kept\n");
    expect(await readFile(join(restored, "other/cache/index"), "utf8")).toBe("another file\n");
    expect(await readFile(join(restored, "private.txt"), "utf8")).toBe("mine\n");
    expect((await stat(join(restored, "private.txt"))).mode & 0o777).toBe(0o600);
    expect(await readdir(join(restored, "cache"))).toEqual(["deep"]);
  }, 240_000);

  boxIt("a folder that can't be opened is left out as one, and its repository has no deletion", async () => {
    await firstTurn();
    const files = await folder();
    await mkdir(join(files, "vault/deep"), { recursive: true });
    await writeFile(join(files, "vault/deep/a"), "a\n");
    await writeFile(join(files, "notes.txt"), "March\n");
    // A closed file that Git tracks: the next box lacks it, and Git must not take that for a deletion.
    await mkdir(join(files, "repo"));
    await writeFile(join(files, "repo/tracked.db"), "state\n");
    await writeFile(join(files, "repo/open.txt"), "open\n");
    for (const args of [["init", "-q"], ["add", "."], ["-c", "user.name=a", "-c", "user.email=a@example.test", "commit", "-qm", "first"]]) git(join(files, "repo"), args);
    await close(join(files, "repo/tracked.db"));
    await close(join(files, "vault"));
    const run = await turn(WORDS);
    expect((await logged(run.id)).map(line => line.payload)).toContainEqual({ count: 2 });
    expect(await notices()).toHaveLength(1);
    await loseTheBox();
    await turn(MORE);
    const restored = await folder();
    expect(await readFile(join(restored, "notes.txt"), "utf8")).toBe("March\n");
    expect(await readdir(restored)).not.toContain("vault");
    expect((await readdir(join(restored, "repo"))).sort()).toEqual([".git", "open.txt"]);
    git(join(restored, "repo"), ["add", "-A"]);
    expect(git(join(restored, "repo"), ["status", "--porcelain"])).toBe("");
    const heard = await read(MORE);
    expect(heard).toContain("repo/tracked.db");
    expect(heard).toContain("vault");
    expect(heard).not.toContain("vault/deep");
  }, 240_000);

  boxIt("a folder kept on the server gets all other files, and keeps its own earlier copy", async () => {
    await instanceSettingsService(t.db).updateExperimental({ remoteWorkspaceStorageEnabled: false });
    const first = await firstTurn();
    const { remoteCwd } = (first.runnerProfileJson as { nativeWorkspaceSync: { remoteCwd: string } }).nativeWorkspaceSync;
    const files = [...t.boxes.values()].at(-1)!.outside(remoteCwd);
    const [workspace] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.sourceIssueId, t.issueId));
    const kept = workspace!.cwd!;
    await mkdir(join(files, "cache"), { recursive: true });
    await writeFile(join(files, "cache/index"), "earlier\n");
    await turn(WORDS);
    expect(await readFile(join(kept, "cache/index"), "utf8")).toBe("earlier\n");
    expect(await notices()).toEqual([]);

    await writeFile(join(files, "cache/index"), "later\n");
    await close(join(files, "cache/index"));
    await writeFile(join(files, "cache/new"), "never saved\n");
    await close(join(files, "cache/new"));
    await writeFile(join(files, "notes.txt"), "March\n");
    const run = await turn(MORE);
    expect((await logged(run.id)).map(line => line.payload)).toEqual([{ count: 2 }]);
    expect(await notices()).toHaveLength(1);
    expect(await readFile(join(kept, "notes.txt"), "utf8")).toBe("March\n");
    expect(await readFile(join(kept, "cache/index"), "utf8"), "not deleted either").toBe("earlier\n");
    expect(await readdir(join(kept, "cache"))).toEqual(["index"]);
    await turn("And June.");
    expect(await read("And June.")).toContain("cache/new");
  }, 240_000);

  boxIt("nothing is left out, and nobody is told so, when every file can be read", async () => {
    await firstTurn();
    const files = await folder();
    await writeFile(join(files, "notes.txt"), "March\n");
    await writeFile(join(files, "read-only.txt"), "sealed\n");
    await chmod(join(files, "read-only.txt"), 0o400);
    const run = await turn(WORDS);
    expect(await logged(run.id)).toEqual([]);
    expect(await notices()).toEqual([]);
    await loseTheBox();
    await turn(MORE);
    expect(await readFile(join(await folder(), "read-only.txt"), "utf8")).toBe("sealed\n");
  }, 240_000);
});
