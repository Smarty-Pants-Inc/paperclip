// Fork: a turn ends while a Git repository that was fetched only in part, or a damaged one, lies in the task's folder. The first is
// saved like every other file. The second ends the save after one try, and the run names its folder. Real queue, PostgreSQL,
// executor, Runner, storage, scripts and Git; the sandbox's provider and the model are stand-ins.
import { execFile } from "node:child_process";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environments, nativeRunFinalizations } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

describeEmbeddedPostgres("a turn that leaves a repository fetched only in part in the task's folder", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, source: string, packed: number;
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
  afterEach(async () => { await t?.close(); });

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

  boxIt("that lost an object of its own is not tried again and again, and the run and the hold name its folder", async () => {
    const turn = await turnWith(async at => {
      await git(source, "clone", "--quiet", `file://${source}`, at);
      const lost = await git(at, "rev-parse", "HEAD:code.txt");
      // Git keeps a clone's objects in packs. Unpacked, one can go.
      const packs = join(at, ".git/objects/pack"), aside = join(at, "aside");
      await mkdir(aside);
      for (const name of await readdir(packs)) await writeFile(join(aside, name), await readFile(join(packs, name))).then(() => rm(join(packs, name), { force: true }));
      for (const name of await readdir(aside)) if (name.endsWith(".pack")) await promisify(execFile)("sh", ["-c", 'git -C "$1" unpack-objects -q < "$2"', "sh", at, join(aside, name)]);
      await rm(aside, { recursive: true });
      await rm(join(at, ".git/objects", lost.slice(0, 2), lost.slice(2)));
    });
    expect({ phase: turn.finalization.phase, code: turn.finalization.failureCode, again: turn.finalization.nextAttemptAt, packed,
      cause: (turn.finalization.failureDetail as { failureCause?: string }).failureCause }).toEqual({ phase: "terminal_failure",
      code: "native_workspace_sync_out_retry_exhausted", again: null, packed: 1,
      cause: "remote_workspace_archive_git_object_missing: repo=work/repository" });
    expect(turn.run.error).toContain("a Git object is missing from the Git repository at work/repository");
    // The server's recovery of kept files takes the hold over. It tries once itself, and then leaves it to a person.
    const recovery = async () => { await Promise.all(await reconcileRetainedWorkspaces(t.db,
      environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), t.heartbeat.resumeRemoteStopComments) ?? []); };
    for (let sweep = 0; sweep < 4; sweep++) await recovery();
    const [hold] = await t.holds();
    expect(readSystemRecovery(hold!.evidence)).toMatchObject({ state: "exhausted", attempts: 1, nextAttemptAt: null, failure: {
      retryClass: "user_action_required", refusal: "remote_workspace_archive_git_object_missing: repo=work/repository" } });
    expect(hold!.nextAction).toContain("a Git object is missing from the Git repository at work/repository");
    expect(packed).toBe(2);
    // The files stay where they are.
    expect((await files(turn.path))["/notes.txt"]).toBe("the rest of the folder\n");
  }, 240_000);
});
