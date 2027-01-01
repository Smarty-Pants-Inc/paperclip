import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { remoteWorkspaceArchiveScript } from "./remote-workspace-snapshot-archive.js";

const execute = promisify(execFile);
const env = {
  PATH: process.env.PATH, HOME: os.tmpdir(), GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull, GIT_OPTIONAL_LOCKS: "0",
  GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture", GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid",
};

// The shipped archive program runs as its own process on real repositories, as it does in a sandbox.
describe.skipIf(process.platform === "win32")("the refs of a saved repository", () => {
  let root: string, helper: string;
  const git = async (cwd: string, ...args: string[]) =>
    (await execute("git", ["-C", cwd, ...args], { env, maxBuffer: 64 * 1024 * 1024 })).stdout;
  const archive = async (...args: string[]) =>
    JSON.parse((await execute(process.execPath, [helper, ...args], { env })).stdout) as { manifestDigest: string; stashesNotFetched?: number };

  beforeEach(async () => {
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "saved-refs-")));
    helper = path.join(root, "archive.cjs");
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
  });
  afterEach(async () => { await fs.rm(root, { recursive: true, force: true }); });

  const commit = async (repository: string, text: string) => {
    await fs.writeFile(path.join(repository, "work.txt"), `${text}\n`);
    await git(repository, "add", "."); await git(repository, "commit", "--quiet", "-m", text);
  };

  async function origin() {
    const source = path.join(root, "origin");
    await git(root, "init", "--quiet", "--initial-branch=main", source);
    for (const text of ["first", "second", "third"]) await commit(source, text);
    await git(source, "branch", "feature/deep/name", "HEAD~1");
    await git(source, "tag", "light", "HEAD~2");
    await git(source, "tag", "--annotate", "-m", "Released", "v1.0", "HEAD~1");
    return source;
  }

  const shapes: Record<string, (workspace: string) => Promise<unknown>> = {
    "a full clone": async workspace => git(root, "clone", "--quiet", await origin(), workspace),
    "a shallow clone": async workspace => git(root, "clone", "--quiet", "--depth=1", "--no-single-branch", `file://${await origin()}`, workspace),
    "a linked worktree": async workspace => git(await origin(), "worktree", "add", "--quiet", "-b", "linked", workspace),
    "a detached HEAD": async workspace => {
      await git(root, "clone", "--quiet", await origin(), workspace);
      await git(workspace, "checkout", "--quiet", "--detach", "HEAD~1");
    },
    "a stash": async workspace => {
      await git(root, "clone", "--quiet", await origin(), workspace);
      await stash(workspace, "only");
    },
    "three stashes": async workspace => {
      await git(root, "clone", "--quiet", await origin(), workspace);
      await stash(workspace, "oldest", "middle", "newest");
    },
    "three stashes in a shallow clone": async workspace => {
      await git(root, "clone", "--quiet", "--depth=1", "--no-single-branch", `file://${await origin()}`, workspace);
      await stash(workspace, "oldest", "middle", "newest");
    },
    "three stashes in a linked worktree": async workspace => {
      await git(await origin(), "worktree", "add", "--quiet", "-b", "linked", workspace);
      await stash(workspace, "oldest", "middle", "newest");
    },
    "three stashes among borrowed objects": async workspace => {
      await git(root, "clone", "--quiet", "--shared", await origin(), workspace);
      await stash(workspace, "oldest", "middle", "newest");
      await git(workspace, "gc", "--quiet");
    },
  };

  const stash = async (workspace: string, ...names: string[]) => {
    for (const name of names) {
      await fs.writeFile(path.join(workspace, "work.txt"), `${name}\n`);
      await fs.writeFile(path.join(workspace, `${name}.txt`), `untracked ${name}\n`);
      await git(workspace, "stash", "push", "--quiet", "--include-untracked", "-m", name);
    }
  };
  /** What an agent sees of the work it put aside: the list, and every stash in it with its changes. */
  const stashes = async (repository: string) => {
    const list = await git(repository, "stash", "list", "--format=%gd %H %gs");
    return [list, ...await Promise.all(list.split("\n").filter(Boolean)
      .map(line => git(repository, "stash", "show", "--include-untracked", "--patch", line.split(" ")[0]!)))];
  };

  const state = (repository: string) => Promise.all([["for-each-ref"], ["show-ref", "--dereference"], ["rev-parse", "HEAD"],
    ["status", "--porcelain=v2", "--branch"], ["ls-files", "--stage"], ["log", "--all", "--format=%H %s"],
    ["rev-parse", "--is-shallow-repository"]].map(args => git(repository, ...args)));

  it.each(Object.keys(shapes))("are one file without invented reflogs, and come back unchanged, for %s", async shape => {
    const workspace = path.join(root, "workspace"), restored = path.join(root, "restored"), saved = path.join(root, "workspace.pcws");
    await shapes[shape]!(workspace);
    // A save keeps a remote only by an address that another machine can reach, too.
    await git(workspace, "config", "remote.origin.url", "https://example.invalid/team/repository.git");
    // Work after the clone has its own reflog, which a save doesn't keep. It keeps only the list of stashes.
    await commit(workspace, "local");
    const before = await state(workspace), aside = await stashes(workspace), reflog = await git(workspace, "reflog", "show", "--all");
    expect(before[1]).toContain("refs/tags/v1.0^{}");

    const { manifestDigest } = await archive("capture", workspace, saved);
    await archive("restore", saved, restored, manifestDigest);

    expect(await state(restored)).toEqual(before);
    expect(await stashes(restored)).toEqual(aside);
    await git(restored, "fsck", "--full", "--strict");
    const names = await fs.readdir(path.join(restored, ".git"), { recursive: true, withFileTypes: true });
    const files = names.filter(entry => entry.isFile()).map(entry => path.relative(path.join(restored, ".git"), path.join(entry.parentPath, entry.name)));
    expect(files.filter(file => /^(?:refs|logs)\//u.test(file))).toEqual(aside.length > 1 ? ["logs/refs/stash"] : []);
    expect(files).toContain("packed-refs");
    // The save reads the agent's repository and changes nothing in it.
    expect(await state(workspace)).toEqual(before);
    expect(await git(workspace, "reflog", "show", "--all")).toBe(reflog);

    // The restored folder can be worked in and saved again.
    await commit(restored, "after the restore");
    await git(restored, "branch", "later", "HEAD~1");
    const next = path.join(root, "next.pcws"), again = path.join(root, "again"), later = await state(restored);
    await archive("restore", next, again, (await archive("capture", restored, next)).manifestDigest);
    expect(await state(again)).toEqual(later);
    expect(await stashes(again)).toEqual(aside);
  }, 60_000);

  const roundTrip = async (workspace: string) => {
    const saved = path.join(root, "workspace.pcws"), restored = path.join(root, "restored");
    await archive("restore", saved, restored, (await archive("capture", workspace, saved)).manifestDigest);
    return restored;
  };

  it("lets an agent take back an older stash, drop one and put more work aside", async () => {
    const workspace = path.join(root, "workspace");
    await shapes["three stashes"]!(workspace);
    await git(workspace, "config", "remote.origin.url", "https://example.invalid/team/repository.git");
    const restored = await roundTrip(workspace);
    await git(restored, "stash", "drop", "--quiet", "stash@{0}");
    await git(restored, "stash", "pop", "--quiet", "stash@{1}");
    expect(await fs.readFile(path.join(restored, "work.txt"), "utf8")).toBe("oldest\n");
    expect(await fs.readFile(path.join(restored, "oldest.txt"), "utf8")).toBe("untracked oldest\n");
    await stash(restored, "later");
    expect(await git(restored, "stash", "list", "--format=%gs")).toBe("On main: later\nOn main: middle\n");
  }, 60_000);

  const unknown = "12".repeat(20);
  const damages: Record<string, { damage: (list: string) => Promise<unknown>; left: string[] }> = {
    "an empty list": { damage: list => fs.writeFile(list, ""), left: [] },
    "bytes that are no list": { damage: list => fs.writeFile(list, Buffer.from(Array.from({ length: 4096 }, (_, at) => at * 167 % 256))), left: [] },
    "a last line that was cut off": { damage: async list => fs.truncate(list, (await fs.stat(list)).size - 30), left: ["middle", "oldest"] },
    "a line that makes no sense": { damage: async list => {
      const lines = (await fs.readFile(list, "utf8")).split("\n");
      await fs.writeFile(list, [lines[0], "nonsense", ...lines.slice(2)].join("\n"));
    }, left: ["newest", "oldest"] },
    "a stash that is nowhere": { damage: async list => {
      const lines = (await fs.readFile(list, "utf8")).split("\n");
      await fs.writeFile(list, [lines[0], lines[1]!.replace(/ [0-9a-f]{40} /u, ` ${unknown} `), ...lines.slice(2)].join("\n"));
    }, left: ["newest", "oldest"] },
    "no list": { damage: list => fs.rm(list), left: [] },
    "a folder in its place": { damage: async list => { await fs.rm(list); await fs.mkdir(list); }, left: [] },
    "a link to another file": { damage: async list => {
      await fs.rename(list, path.join(root, "elsewhere")); await fs.symlink(path.join(root, "elsewhere"), list);
    }, left: [] },
    "a pipe in its place": { damage: async list => { await fs.rm(list); await execute("mkfifo", [list]); }, left: [] },
    "a list of more than 4 MiB": { damage: list => fs.appendFile(list, "x".repeat(4 * 1024 * 1024)), left: [] },
  };
  for (const shape of ["three stashes", "three stashes among borrowed objects"]) {
    it.each(Object.keys(damages))(`saves ${shape} with %s`, async name => {
      const workspace = path.join(root, "workspace"), { damage, left } = damages[name]!;
      await shapes[shape]!(workspace);
      await git(workspace, "config", "remote.origin.url", "https://example.invalid/team/repository.git");
      const before = await state(workspace);
      await damage(path.join(workspace, ".git/logs/refs/stash"));
      const restored = await roundTrip(workspace);
      expect(await state(restored)).toEqual(before);
      expect((await git(restored, "stash", "list", "--format=%gs")).split("\n").filter(Boolean)).toEqual(left.map(text => `On main: ${text}`));
      // The newest stash has a reference of its own, so it can be taken back without the list, too.
      await git(restored, "stash", "apply", "--quiet", "refs/stash");
      expect(await fs.readFile(path.join(restored, "work.txt"), "utf8")).toBe("newest\n");
    }, 60_000);
  }

  it("keeps the other stashes when the source has lost the files of one", async () => {
    const workspace = path.join(root, "workspace");
    await shapes["three stashes"]!(workspace);
    await git(workspace, "config", "remote.origin.url", "https://example.invalid/team/repository.git");
    // All objects but the changed file of the middle stash move to another store, from which the workspace borrows them.
    const lost = (await git(workspace, "rev-parse", "stash@{1}:work.txt")).trim(), objects = path.join(workspace, ".git/objects");
    await fs.rm(path.join(objects, lost.slice(0, 2), lost.slice(2)));
    await fs.cp(objects, path.join(root, "store"), { recursive: true });
    for (const name of await fs.readdir(objects)) if (/^[0-9a-f]{2}$/u.test(name)) await fs.rm(path.join(objects, name), { recursive: true });
    await fs.writeFile(path.join(objects, "info/alternates"), `${path.join(root, "store")}\n`);
    const restored = await roundTrip(workspace);
    for (const [at, text] of [[0, "newest"], [2, "oldest"]] as const)
      expect(await git(restored, "show", `stash@{${at}}:work.txt`)).toBe(`${text}\n`);
  }, 60_000);

  /** Moves every object of the workspace to another store, from which it then borrows them, and returns that store. */
  const lend = async (workspace: string) => {
    const objects = path.join(workspace, ".git/objects"), store = path.join(root, "store");
    await fs.cp(objects, store, { recursive: true });
    for (const name of await fs.readdir(objects)) if (/^(?:[0-9a-f]{2}|pack)$/u.test(name)) await fs.rm(path.join(objects, name), { recursive: true });
    await fs.writeFile(path.join(objects, "info/alternates"), `${store}\n`);
    return store;
  };

  it("keeps every stash but the one that is damaged in a borrowed store, and says so", async () => {
    const workspace = path.join(root, "workspace"), names = Array.from({ length: 9 }, (_, at) => `work ${at}`);
    await git(root, "clone", "--quiet", await origin(), workspace);
    await stash(workspace, ...names);
    await git(workspace, "config", "remote.origin.url", "https://example.invalid/team/repository.git");
    const tree = (await git(workspace, "rev-parse", "stash@{4}^{tree}")).trim(), store = await lend(workspace);
    await fs.chmod(path.join(store, tree.slice(0, 2), tree.slice(2)), 0o600);
    await fs.writeFile(path.join(store, tree.slice(0, 2), tree.slice(2)), "damaged");
    await fs.writeFile(path.join(workspace, "new.txt"), "not saved yet\n");

    const saved = path.join(root, "workspace.pcws"), restored = path.join(root, "restored");
    const { manifestDigest, stashesNotFetched } = await archive("capture", workspace, saved);
    await archive("restore", saved, restored, manifestDigest);

    expect(stashesNotFetched).toBe(1);
    expect(await fs.readFile(path.join(restored, "new.txt"), "utf8")).toBe("not saved yet\n");
    for (const [at, name] of [...names].reverse().entries())
      if (at !== 4) expect(await git(restored, "show", `stash@{${at}}:work.txt`)).toBe(`${name}\n`);
  }, 60_000);

  it("goes on without the older stashes when a borrowed store takes too long", async () => {
    const workspace = path.join(root, "workspace"), slow = path.join(root, "slow");
    await shapes["three stashes among borrowed objects"]!(workspace);
    await git(workspace, "config", "remote.origin.url", "https://example.invalid/team/repository.git");
    await fs.writeFile(path.join(workspace, "new.txt"), "not saved yet\n");
    // A disk that answers too late: Git has begun to write the stashes and doesn't come to an end.
    await fs.mkdir(slow);
    await fs.writeFile(path.join(slow, "git"), `#!/bin/sh
case " $* " in *" pack-objects "*" --missing=allow-any "*) for base in "$@"; do :; done; echo part > "$base-0.pack"; exec sleep 50;; esac
PATH="\${PATH#*:}"; exec git "$@"
`, { mode: 0o755 });

    const saved = path.join(root, "workspace.pcws"), restored = path.join(root, "restored"), started = Date.now();
    const { stdout } = await execute(process.execPath, [helper, "capture", workspace, saved], { env: { ...env, PATH: `${slow}:${env.PATH}` } });
    expect(Date.now() - started).toBeLessThan(40_000);
    const { manifestDigest, stashesNotFetched } = JSON.parse(stdout) as Awaited<ReturnType<typeof archive>>;
    await archive("restore", saved, restored, manifestDigest);

    expect(stashesNotFetched).toBe(3);
    expect(await fs.readFile(path.join(restored, "new.txt"), "utf8")).toBe("not saved yet\n");
    expect(await git(restored, "show", "stash@{0}:work.txt")).toBe("newest\n");
    expect(await fs.readdir(path.join(restored, ".git/objects/pack"))).not.toContain("pack-0.pack");
    await git(restored, "fsck", "--full", "--strict", "--no-reflogs");
  }, 90_000);
});
