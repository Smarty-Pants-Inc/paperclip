// Fork: a turn ends while a Git repository that was fetched only in part, or a damaged one, lies in the task's folder. The first is
// saved like every other file. The second ends the save after three tries, and the run names its folder. If the object only seemed
// to be missing, because something still wrote to the repository, the next try saves it. Real queue, PostgreSQL,
// executor, Runner, storage, scripts and Git; the sandbox's provider and the model are stand-ins.
import { execFile } from "node:child_process";
import { mkdir, mkdtemp, readdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

describeEmbeddedPostgres("a turn that leaves a repository fetched only in part in the task's folder", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, source: string, packed: number, stopPass = async () => {};
  const git = async (cwd: string, ...args: string[]) => (await promisify(execFile)("git", ["-C", cwd, ...args], { env: { PATH: process.env.PATH,
    HOME: source, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
    GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid" } })).stdout.trim();
  beforeEach(async () => {
    if (!boxSupported) return;
    source = await mkdtemp(join(fixture.current.runtimeRoot, "source-"));
    await git(source, "init", "--quiet", "--initial-branch=main");
    await git(source, "config", "uploadpack.allowFilter", "true");
    for (const version of ["first", "second"]) {
      await writeFile(join(source, "code.txt"), `${version}\n`); await git(source, "add", "code.txt"); await git(source, "commit", "--quiet", "-m", version);
    }
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // How often the server had the sandbox pack the task's folder.
    packed = 0;
    t.provider.needs = command => { if (command.includes("canonical=path.join(directory,'captured')")) packed += 1; return 0; };
  });
  afterEach(async () => { await stopPass(); await t?.close(); });

  /** The task's folder in the sandbox of its newest run, as the host sees it. */
  const folder = async () => {
    const reference = remoteWorkspaceRunReferenceSchema.parse((await t.runs()).at(-1)!.runnerProfileJson?.remoteWorkspace);
    return { box: reference.providerLeaseId!, path: t.boxes.get(reference.providerLeaseId!)!.outside(reference.remoteCwd!) };
  };
  const files = async (root: string) => Object.fromEntries(await Promise.all((await readdir(root, { recursive: true, withFileTypes: true }))
    .filter(entry => entry.isFile() && !/\/(?:\.paperclip-runtime|\.git)(?:\/|$)/u.test(entry.parentPath.slice(root.length)))
    .map(async entry => { const file = join(entry.parentPath, entry.name); return [file.slice(root.length), await readFile(file, "utf8")]; })));
  const told = (repository: string) => Promise.all([["log", "--all", "--format=%H %s"], ["for-each-ref"], ["ls-files", "--stage"],
    ["status", "--porcelain"], ["rev-list", "--objects", "--all", "--missing=print"]].map(args => git(repository, ...args)));
  /** The turn after which the save runs. Its folder holds the repository by then. */
  async function turnWith(repository: (at: string) => Promise<void>) {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const { box, path } = await folder(), at = join(path, "work/repository");
    await mkdir(join(path, "work")); await writeFile(join(path, "notes.txt"), "the rest of the folder\n");
    await repository(at);
    await t.writeMonthOnNextTurn();
    packed = 0;
    await t.say("Check April.");
    const run = (await t.drain()).at(-1)!;
    const [finalization] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id));
    return { box, path, at, run, finalization: finalization! };
  }

  boxIt("is saved at once, and the next sandbox gets the folder as it was", async () => {
    const turn = await turnWith(async at => {
      await git(source, "clone", "--quiet", "--filter=blob:none", `file://${source}`, at);
      await writeFile(join(at, "own.txt"), "never pushed\n"); await git(at, "add", "own.txt"); await git(at, "commit", "--quiet", "-m", "Own work");
      await git(at, "remote", "remove", "origin");
    });
    expect({ status: turn.run.status, phase: turn.finalization.phase, packed }, JSON.stringify(turn.finalization.failureDetail))
      .toEqual({ status: "succeeded", phase: "committed", packed: 1 });
    const before = { files: await files(turn.path), git: await told(turn.at) };
    expect(before.git.at(-1)).toMatch(/^\?/mu);

    // Another image in the environment's settings: the sandbox no longer fits, and the next turn gets a new one.
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    await t.say("And May.");
    const next = (await t.drain()).at(-1)!;
    expect(next.status, next.error ?? "next turn").toBe("succeeded");
    const { box, path } = await folder();
    expect(box).not.toBe(turn.box);
    expect({ files: await files(path), git: await told(join(path, "work/repository")) }).toEqual(before);
  }, 240_000);

  /** A complete clone in which the object of its newest file is a file of its own. */
  const looseClone = async (at: string) => {
    await git(source, "clone", "--quiet", `file://${source}`, at);
    const id = await git(at, "rev-parse", "HEAD:code.txt");
    // Git keeps a clone's objects in packs. Unpacked, one can go.
    const packs = join(at, ".git/objects/pack"), aside = join(at, "aside");
    await mkdir(aside);
    for (const name of await readdir(packs)) await writeFile(join(aside, name), await readFile(join(packs, name))).then(() => rm(join(packs, name), { force: true }));
    for (const name of await readdir(aside)) if (name.endsWith(".pack")) await promisify(execFile)("sh", ["-c", 'git -C "$1" unpack-objects -q < "$2"', "sh", at, join(aside, name)]);
    await rm(aside, { recursive: true });
    return join(at, ".git/objects", id.slice(0, 2), id.slice(2));
  };
  const finalization = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
  const taskStatus = async () => (await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
  /** After the first refusal: the next try is written down, and nobody is asked for anything. */
  async function expectAnotherTry(turn: Awaited<ReturnType<typeof turnWith>>) {
    expect({ run: turn.run.status, phase: turn.finalization.phase, again: turn.finalization.nextAttemptAt, packed }, JSON.stringify(turn.finalization.failureDetail))
      .toEqual({ run: "running", phase: "retryable_failure", again: expect.any(Date), packed: 1 });
    expect(await taskStatus()).not.toBe("blocked");
    const said = [JSON.stringify(turn.finalization.failureDetail), ...(await t.holds()).map(hold => hold.nextAction)];
    expect(said.join(" ")).toContain("saves the workspace again by itself");
    expect(said.join(" ")).not.toContain("trusted copy");
  }
  /** The ordinary next tries, by the two passes that index.ts registers for them, until the save has come to this phase. */
  async function nextTries(runId: string, phase: string, meanwhile = async () => {}) {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const passes = [t.heartbeat.registerNativeWorkspaceFinalizationWork(work, () => true), t.heartbeat.registerNativeResultCommitWork(work, () => true)];
    stopPass = async () => { stopPass = async () => {}; await work.stop(); };
    await Promise.all(passes.map(pass => pass.ready));
    await expect.poll(async () => { await meanwhile(); return (await finalization(runId)).phase; }, { timeout: 120_000, interval: 250 }).toBe(phase);
    await stopPass();
  }

  boxIt("whose object only seemed to be missing is saved on the next try, and the task is never blocked", async () => {
    let object = "";
    const turn = await turnWith(async at => { object = await looseClone(at); await rename(object, `${object}.later`); });
    await expectAnotherTry(turn);
    await rename(`${object}.later`, object);
    await nextTries(turn.run.id, "committed");
    expect({ run: (await t.runs()).at(-1)!.status, packed }).toEqual({ run: "succeeded", packed: 2 });
    expect(await taskStatus()).not.toBe("blocked");
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 240_000);

  boxIt("whose object seemed to be missing twice is saved on the third try, and the task is never blocked", async () => {
    let object = "", back = false;
    const turn = await turnWith(async at => { object = await looseClone(at); await rename(object, `${object}.later`); }), seen = new Set<string>();
    await expectAnotherTry(turn);
    await nextTries(turn.run.id, "committed", async () => {
      seen.add(await taskStatus());
      // The second try was refused as well, and the third one is written down with a time of its own.
      const { phase, nextAttemptAt } = await finalization(turn.run.id);
      if (back || packed !== 2 || phase !== "retryable_failure" || !(nextAttemptAt! > turn.finalization.nextAttemptAt!)) return;
      back = true;
      await rename(`${object}.later`, object);
    });
    expect({ run: (await t.runs()).at(-1)!.status, packed }).toEqual({ run: "succeeded", packed: 3 });
    expect([...seen, await taskStatus()]).not.toContain("blocked");
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 240_000);

  boxIt("that lost an object of its own is tried three times and not again and again, and the run and the hold name its folder", async () => {
    const turn = await turnWith(async at => { await rm(await looseClone(at)); });
    await expectAnotherTry(turn);
    await nextTries(turn.run.id, "terminal_failure");
    turn.finalization = await finalization(turn.run.id);
    turn.run = (await t.runs()).at(-1)!;
    expect({ phase: turn.finalization.phase, code: turn.finalization.failureCode, again: turn.finalization.nextAttemptAt, packed,
      cause: (turn.finalization.failureDetail as { failureCause?: string }).failureCause }).toEqual({ phase: "terminal_failure",
      code: "native_workspace_sync_out_retry_exhausted", again: null, packed: 3,
      cause: "remote_workspace_archive_git_object_missing: repo=work/repository" });
    expect(turn.run.error).toContain("a Git object is missing from the Git repository at work/repository");
    // The server's recovery of kept files takes the hold over. It tries once itself, and then leaves it to a person.
    const recovery = async () => { await Promise.all(await reconcileRetainedWorkspaces(t.db,
      environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), t.heartbeat.resumeRemoteStopComments) ?? []); };
    // The first refusal's own hold was overtaken by this one.
    const newestHold = async () => (await t.holds()).find(row => row.cause === "native_workspace_sync_out_retry_exhausted");
    await expect.poll(async () => { await recovery(); return readSystemRecovery((await newestHold())!.evidence)?.state; },
      { timeout: 60_000, interval: 1_000 }).toBe("exhausted");
    for (let sweep = 0; sweep < 3; sweep++) await recovery();
    const hold = await newestHold();
    expect(readSystemRecovery(hold!.evidence)).toMatchObject({ state: "exhausted", attempts: 1, nextAttemptAt: null, failure: {
      retryClass: "user_action_required", refusal: "remote_workspace_archive_git_object_missing: repo=work/repository" } });
    expect(hold!.nextAction).toContain("a Git object is missing from the Git repository at work/repository");
    expect(packed).toBe(4);
    // The files stay where they are.
    expect((await files(turn.path))["/notes.txt"]).toBe("the rest of the folder\n");
  }, 240_000);
});
