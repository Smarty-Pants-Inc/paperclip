// test-budget:allow-standalone-db: writing a save against its base needs the real ledger, its triggers, the object store, both sandbox scripts and real processes together.
import { execFile, spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { and, asc, eq, sql } from "drizzle-orm";
import { beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { activityLog, environmentLeases, executionWorkspaceSnapshots as snapshots, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { baseListPath, sandboxedTasks } from "../__tests__/helpers/sandboxed-workspace-tasks.js";
import { loadConfig } from "../config.js";
import { COMPRESSED_WORKSPACE_ARCHIVE_FORMAT, DELTA_WORKSPACE_ARCHIVE_FORMAT, WORKSPACE_ARCHIVE_FORMAT } from "./remote-workspace-archive-io.js";
import { restoreRemoteWorkspaceArchive, workspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { compareLater } from "./remote-workspace-delta-compare.fork.js";
import { chooseDeltaBase, deltaRule } from "./remote-workspace-delta-save.fork.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "./remote-workspace-epoch-abandonment.js";
import { hasFolderWithoutItsBase } from "./remote-workspace-lost-base.fork.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { baseReference, beginWorkspaceSnapshot, besideReference, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "./remote-workspace-snapshot-storage.js";

const exec = promisify(execFile), DAY = 86_400_000;
const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-c", "user.name=T", "-c", "user.email=t@example.invalid", "-c", "gc.auto=0", "-C", cwd, ...args])).stdout.trim();
const SETTING = "PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_DELTA";

/** Every path below a folder with its kind, mode and content, except the server's own runtime folder and Git's index, which holds file times. */
async function tree(root: string) {
  const seen: Record<string, string> = {};
  const visit = async (relative: string) => {
    for (const name of (await fs.readdir(path.join(root, relative))).sort()) {
      const next = relative ? `${relative}/${name}` : name, file = path.join(root, next), stat = await fs.lstat(file);
      if (next === ".paperclip-runtime") continue;
      if (stat.isDirectory()) { if (!next.includes(".git/")) seen[next] = "folder"; await visit(next); }
      else if (stat.isSymbolicLink()) seen[next] = `link ${await fs.readlink(file)}`;
      // Of Git's own files a save keeps the objects as they are, and writes the others anew.
      else if (!next.includes(".git/") || next.includes(".git/objects/"))
        seen[next] = `${next.includes(".git/") ? "" : (stat.mode & 0o777).toString(8)} ${createHash("sha256").update(await fs.readFile(file)).digest("hex")}`;
    }
  };
  await visit("");
  return seen;
}

describe("a save that keeps only what has changed", () => {
  const boxes = sandboxedTasks("delta-writer-"), { task, save, object, store, requests, refuse } = boxes;
  let db: typeof boxes.db;
  beforeAll(() => { ({ db } = boxes); });
  beforeEach(() => { for (const key of ["", "_COMPANIES", "_REPOSITORIES", "_MAX_SAVES", "_MAX_HOURS", "_COMPARE_MB_PER_SECOND"]) vi.stubEnv(SETTING + key, undefined);
    vi.stubEnv(`${SETTING}_COMPARE`, "off");
    // The suite has the server's own cleanup on. A server that writes such saves has it off.
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION", "off"); });

  /** The operator's setting, for one company and every repository. */
  function setting(companyId: string, mode: "on" | "beside" | "off" = "on", more: Record<string, string> = {}) {
    vi.stubEnv(SETTING, mode); vi.stubEnv(`${SETTING}_COMPANIES`, companyId); vi.stubEnv(`${SETTING}_REPOSITORIES`, "*");
    for (const [key, value] of Object.entries(more)) vi.stubEnv(key, value);
  }
  /** A task with the setting on and one whole save: a repository and a large file. */
  async function wholeSaved(mode: "on" | "beside" | "off" = "on", more?: Record<string, string>) {
    const work = await task(); setting(work.companyId, mode, more);
    const run = await work.start(), repo = path.join(run.root, "repo");
    await fs.mkdir(repo); await git(repo, "init", "-q", "-b", "main");
    await fs.writeFile(path.join(repo, "code.ts"), "export const answer = 41;\n".repeat(200));
    await git(repo, "add", "."); await git(repo, "commit", "-qm", "first");
    await fs.writeFile(path.join(run.root, "large.bin"), randomBytes(2 * 1024 * 1024));
    for (const [name, text] of [["kept.txt", "current\n"], ["moved.txt", "moved\n"], ["run.sh", "#!/bin/sh\n"], ["gone.txt", "gone\n"], ["file.d", "a file\n"]]) await fs.writeFile(path.join(run.root, name!), text!, { mode: 0o644 });
    await fs.mkdir(path.join(run.root, "folder")); await fs.writeFile(path.join(run.root, "folder/inside.txt"), "inside\n");
    const base = await save((await run.save()).snapshotId);
    expect(base).toMatchObject({ status: "committed", format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null });
    return { ...work, base, box: run.providerLeaseId, root: run.root, repo };
  }
  type Work = Awaited<ReturnType<typeof wholeSaved>>;
  /** The next run in the same box. It changes one small file, unless it is told what to do. */
  async function turn(work: Work, change: (root: string) => Promise<unknown> = root => fs.writeFile(path.join(root, "turn.txt"), randomUUID()), options: Parameters<Awaited<ReturnType<Work["start"]>>["save"]>[0] = {}) {
    const run = await work.start(work.box);
    await change(run.root);
    const saved = await run.save(options);
    return { ...await save(saved.snapshotId), unchanged: "unchanged" in saved && saved.unchanged === true, runId: run.runId };
  }
  /** What a run in a new box finds: exactly what is in the old one. */
  async function opens(work: Work) {
    const now = await tree(work.root), run = await work.start();
    expect(run.root).not.toBe(work.root);
    expect(await tree(run.root)).toEqual(now);
    return run;
  }
  const small = (base: string) => ({ status: "committed", format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: base });
  const WHOLE = { status: "committed", format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null };
  const saves = async (work: Work) => db.select().from(snapshots).where(eq(snapshots.companyId, work.companyId)).orderBy(asc(snapshots.generation));
  const missing = async (work: Work) => (await db.select().from(activityLog).where(and(eq(activityLog.companyId, work.companyId), eq(activityLog.action, "workspace.snapshot_missing")))).map(({ details }) => details);

  it("is small after a small change, and opens as the whole folder in a new box", async () => {
    const work = await wholeSaved();
    expect(work.base.metadata).toMatchObject({ folder: { files: expect.any(Number), bytes: expect.any(Number) } });
    const second = await turn(work, async root => {
      await fs.writeFile(path.join(work.repo, "code.ts"), "export const answer = 42;\n".repeat(200)); await git(work.repo, "commit", "-qam", "second");
      await fs.writeFile(path.join(work.repo, "code.ts"), "stashed and dropped\n"); await git(work.repo, "stash", "-q"); await git(work.repo, "stash", "drop", "-q");
      await fs.writeFile(path.join(root, "notes.md"), "new here\n");
      // Only the content counts. This change keeps the file's size and time.
      const kept = path.join(root, "kept.txt"), { atime, mtime } = await fs.stat(kept); await fs.writeFile(kept, "changed\n"); await fs.utimes(kept, atime, mtime);
      await fs.rename(path.join(root, "moved.txt"), path.join(root, "moved-on.txt")); await fs.chmod(path.join(root, "run.sh"), 0o755);
      await fs.mkdir(path.join(root, "empty")); await fs.symlink("notes.md", path.join(root, "link")); await fs.rm(path.join(root, "gone.txt"));
      // A file becomes a folder of the same name, and a folder a file.
      await fs.rm(path.join(root, "file.d")); await fs.mkdir(path.join(root, "file.d")); await fs.writeFile(path.join(root, "file.d/inside.txt"), "in the file's place\n");
      await fs.rm(path.join(root, "folder"), { recursive: true }); await fs.writeFile(path.join(root, "folder"), "in the folder's place\n");
    });
    expect(second).toMatchObject(small(work.base.id));
    expect(second.byteSize!).toBeLessThan(work.base.byteSize! / 20);
    // What its capture checked in the repository is on its row too, as on a whole save's, so the next capture needn't check it again.
    expect(second.metadata).toMatchObject({ gitCheck: { snapshotId: second.id, states: [expect.any(String)] } });
    // Its own size says nothing about the folder, so that is on the row.
    const files = Object.entries(await tree(work.root)).filter(([, kind]) => kind !== "folder").length;
    const { bytes, files: counted } = second.metadata!.folder as { bytes: number; files: number };
    expect(bytes).toBeGreaterThan(2 * 1024 * 1024); expect(counted).toBeGreaterThanOrEqual(files);
    await opens(work);
  }, 120_000);

  /** Opens one save as a server that has just started does, and puts it into a folder. */
  async function placed(id: string) {
    const { companyId, executionWorkspaceId: workspaceId } = await save(id), archivePath = path.join(boxes.directory, `${randomUUID()}.pcws`), targetDir = path.join(boxes.directory, randomUUID());
    const reference = (await getWorkspaceSnapshot(db, { companyId, workspaceId, snapshotId: id }))!;
    await loadWorkspaceSnapshotArchive({ storage: boxes.server(), reference, targetPath: archivePath });
    await restoreRemoteWorkspaceArchive({ archivePath, targetDir, expectedManifestDigest: reference.manifestDigest });
    return targetDir;
  }
  const opened = async (id: string) => tree(await placed(id));
  const current = async (work: Pick<Work, "workspace">) => readRemoteWorkspaceAuthority((await work.workspace()).metadata)!;
  const keysBeside = (work: Work) => `${work.companyId}/workspace-snapshots-beside/`;

  /**
   * A clone that lacks objects of its repository, as a sandbox makes it: only the files it has needed so far (filtered), or only the newest
   * commit (shallow). It has a commit of its own, and nobody can fetch what it lacks: its repository is out of reach.
   */
  async function partClone(work: Work, kind: "filtered" | "shallow", sparse = false) {
    const source = path.join(boxes.directory, randomUUID()), to = path.join(work.root, "clone"); await fs.mkdir(source); await git(source, "init", "-q", "-b", "main");
    for (let round = 0; round < 3; round++) {
      for (const file of ["kept/a", "left/b", "left/deep/c"]) { await fs.mkdir(path.dirname(path.join(source, file)), { recursive: true }); await fs.writeFile(path.join(source, file), `${file} ${round}\n`.repeat(50)); }
      await git(source, "add", "."); await git(source, "commit", "-qm", `Round ${round}`);
    }
    for (const allow of ["allowFilter", "allowAnySHA1InWant"]) await git(source, "config", `uploadpack.${allow}`, "true");
    await git(boxes.directory, "clone", "-q", ...(sparse ? ["--sparse"] : []), kind === "filtered" ? "--filter=blob:none" : "--depth=1", `file://${source}`, to);
    if (sparse) await git(to, "sparse-checkout", "set", "--cone", "--sparse-index", "kept");
    await fs.writeFile(path.join(to, "kept/own"), "own work\n"); await git(to, "add", "kept/own"); await git(to, "commit", "-qm", "Own work");
    await git(to, "remote", "set-url", "origin", "https://example.invalid/team/repository.git");
    return to;
  }
  /** What Git says about a clone, and every object that it has. */
  const gitSees = (root: string) => Promise.all([["status", "--porcelain=v2"], ["ls-files", "--stage"], ["show-ref", "--dereference"], ["log", "--format=%H"], ["cat-file", "--batch-all-objects", "--batch-check=%(objectname)"]]
    .map(command => git(root, "--no-optional-locks", ...command)));

  it.each([["filtered", false], ["filtered", true], ["shallow", false], ["shallow", true]] as const)("holds a clone that lacks objects of its repository exactly as a whole save does (%s, sparse: %s)", async (kind, sparse) => {
    const work = await wholeSaved(); let clone = "";
    expect(await turn(work, async () => { clone = await partClone(work, kind, sparse); })).toMatchObject(small(work.base.id));
    expect((await turn(work, async () => undefined)).unchanged).toBe(true);
    const second = await turn(work, async () => { await fs.writeFile(path.join(clone, "kept/a"), "changed\n"); await git(clone, "commit", "-qam", "More of it"); });
    expect(second).toMatchObject(small(work.base.id));
    const now = await gitSees(clone), folder = await tree(work.root);
    // The same folder once more, whole.
    setting(work.companyId, "off"); const whole = await turn(work, async () => undefined);
    expect(whole).toMatchObject({ ...WHOLE, manifestDigest: second.manifestDigest });
    for (const { id } of [second, whole]) { const there = await placed(id); expect(await tree(there)).toEqual(folder); expect(await gitSees(path.join(there, "clone"))).toEqual(now); }
  }, 180_000);

  it("writes nothing when nothing has changed, and that doesn't use up a place on the base", async () => {
    const work = await wholeSaved("on", { [`${SETTING}_MAX_SAVES`]: "2" });
    const first = await turn(work), written = requests("PUT");
    for (let i = 0; i < 2; i++) expect(await turn(work, async () => undefined)).toMatchObject({ id: first.id, unchanged: true });
    expect(requests("PUT")).toBe(written);
    // Neither when Git has looked at the folder.
    expect(await turn(work, () => git(work.repo, "status"))).toMatchObject({ id: first.id, unchanged: true });
    expect(await turn(work)).toMatchObject(small(work.base.id));
    expect(await turn(work)).toMatchObject(WHOLE);
  }, 180_000);

  it.each<[string, Record<string, string>, (work: Work) => Promise<unknown>]>([
    ["so many saves name the base", { [`${SETTING}_MAX_SAVES`]: "1" }, async () => undefined],
    ["the base is so old", { [`${SETTING}_MAX_HOURS`]: "2" }, work => db.update(snapshots).set({ createdAt: new Date(Date.now() - 2 * 3_600_000) }).where(eq(snapshots.id, work.base.id))],
    ["the last one was a quarter of the base", {}, async work => {
      const large = await turn(work, root => fs.writeFile(path.join(root, "more.bin"), randomBytes(700 * 1024)));
      expect(large).toMatchObject(small(work.base.id));
    }],
    ["the box doesn't hold the list of that base", {}, async work => fs.rm(baseListPath(work.root))],
    ["the box holds the list of another save", {}, async work => {
      const list = JSON.parse(await fs.readFile(baseListPath(work.root), "utf8")) as object;
      await fs.writeFile(baseListPath(work.root), JSON.stringify({ ...list, snapshotId: randomUUID() }));
    }],
    ["the folder is small by now", {}, async work => fs.rm(path.join(work.root, "large.bin"))],
    ["a newer whole save has come between, which the store has lost since", {}, async work => {
      // As after a start that didn't find the newest save, and went on from the one before it.
      const { generation, manifestDigest: _, id: __, sourceOperationId: ___, ...row } = await save(work.base.id);
      await db.insert(snapshots).values({ ...row, manifestDigest: "0".repeat(64), sourceOperationId: randomUUID(), generation: generation + 5 });
    }],
  ])("is whole again when %s, and the next one is small", async (_, limits, before) => {
    const work = await wholeSaved("on", limits);
    await turn(work);
    await before(work);
    const whole = await turn(work);
    expect(whole).toMatchObject(WHOLE);
    expect(whole.metadata).toMatchObject({ folder: { files: expect.any(Number) } });
    expect(await opened(whole.id)).toEqual(await tree(work.root));
    if ((whole.metadata!.folder as { bytes: number }).bytes > 1_000_000) expect(await turn(work)).toMatchObject(small(whole.id));
  }, 180_000);

  it.each<[string, (work: Work) => void, boolean]>([
    ["the setting is off", work => setting(work.companyId, "off"), false],
    ["the company isn't listed", () => setting(randomUUID()), false],
    ["no repository is listed", work => setting(work.companyId, "on", { [`${SETTING}_REPOSITORIES`]: "" }), false],
    ["the folder's repository isn't listed", work => setting(work.companyId, "on", { [`${SETTING}_REPOSITORIES`]: "example-org/first" }), false],
    ["the server deletes old saves of the company itself", work => setting(work.companyId, "on", { PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION: "on" }), true],
  ])("stays whole when %s", async (_, change, sized) => {
    const work = await wholeSaved(); change(work);
    const second = await turn(work);
    expect(second).toMatchObject(WHOLE);
    expect("folder" in (second.metadata ?? {})).toBe(sized);
    await opens(work);
  }, 120_000);

  it("stops the server's start at a wrong value, and a base may never be two days old", () => {
    const company = randomUUID();
    for (const [key, value] of [["", "yes"], ["_COMPANIES", "acme"], ["_REPOSITORIES", "first"], ["_MAX_SAVES", "101"], ["_MAX_SAVES", "0"], ["_MAX_HOURS", "48"], ["_MAX_HOURS", "0"], ["_MAX_HOURS", "1.5"], ["_COMPARE", "maybe"], ["_COMPARE_MB_PER_SECOND", "0"]]) {
      setting(company, "on", { [SETTING + key!]: value! }); expect(() => loadConfig(), `${key}=${value}`).toThrow(SETTING + key!);
      vi.stubEnv(SETTING + key!, undefined);
    }
    setting(company, "on", { [`${SETTING}_MAX_HOURS`]: "47", [`${SETTING}_COMPARE`]: "off" });
    expect(loadConfig().remoteWorkspaceDeltaSaves).toMatchObject({ mode: "on", companyIds: [company], maxSaves: 10, maxAgeMs: 47 * 3_600_000 });
  });

  it("goes by the folder's repositories: each has to be listed", async () => {
    const remote = path.join(boxes.directory, randomUUID(), "Example-Org", "first.git"), seed = path.join(boxes.directory, randomUUID());
    await fs.mkdir(seed); await git(seed, "init", "-q", "-b", "main"); await fs.writeFile(path.join(seed, "large.bin"), randomBytes(2 * 1024 * 1024));
    await git(seed, "add", "."); await git(seed, "commit", "-qm", "first"); await fs.mkdir(path.dirname(remote), { recursive: true }); await exec("git", ["clone", "-q", "--bare", seed, remote]);
    for (const [listed, format] of [["example-org/first,example-org/second", DELTA_WORKSPACE_ARCHIVE_FORMAT], ["example-org/second", WORKSPACE_ARCHIVE_FORMAT]]) {
      const work = await task(); setting(work.companyId, "on", { [`${SETTING}_REPOSITORIES`]: listed! });
      const source = { kind: "git" as const, repoUrl: remote, ref: "main" }, run = await work.start(undefined, source);
      await fs.writeFile(path.join(run.root, "one.txt"), "one"); await run.save();
      const next = await work.start(run.providerLeaseId, source);
      await fs.writeFile(path.join(next.root, "two.txt"), "two");
      expect((await save((await next.save()).snapshotId)).format).toBe(format);
    }
  }, 180_000);

  it.each(["on", "beside"] as const)("stays whole when only one of the folder's two repositories is listed, and nothing lies beside it (%s)", async mode => {
    const parent = path.join(boxes.directory, randomUUID(), "example-org"), seed = path.join(boxes.directory, randomUUID());
    await fs.mkdir(parent, { recursive: true }); await fs.mkdir(seed); await git(seed, "init", "-q", "-b", "main"); await fs.writeFile(path.join(seed, "large.bin"), randomBytes(2 * 1024 * 1024));
    await git(seed, "add", "."); await git(seed, "commit", "-qm", "first");
    for (const name of ["first", "another"]) await exec("git", ["clone", "-q", "--bare", seed, path.join(parent, `${name}.git`)]);
    const source = { kind: "git" as const, repoUrl: path.join(parent, "first.git"), ref: "main",
      repositories: [{ id: randomUUID(), relativePath: "second", repoUrl: path.join(parent, "another.git"), ref: "main" }] };
    for (const [listed, both] of [["example-org/first", false], ["example-org/first,example-org/another", true]] as const) {
      const work = await task(); setting(work.companyId, mode, { [`${SETTING}_REPOSITORIES`]: listed });
      const run = await work.start(undefined, source);
      await fs.writeFile(path.join(run.root, "one.txt"), "one"); await run.save();
      const next = await work.start(run.providerLeaseId, source);
      await fs.writeFile(path.join(next.root, "two.txt"), "two");
      const row = await save((await next.save()).snapshotId);
      expect([row.format, "beside" in (row.metadata ?? {})]).toEqual([both && mode === "on" ? DELTA_WORKSPACE_ARCHIVE_FORMAT : WORKSPACE_ARCHIVE_FORMAT, both && mode === "beside"]);
    }
  }, 180_000);

  it("opens on a base in the compressed format", async () => {
    const work = await task(); setting(work.companyId);
    const run = await work.start();
    await fs.writeFile(path.join(run.root, "even.log"), "the same line again\n".repeat(100_000)); await fs.writeFile(path.join(run.root, "large.bin"), randomBytes(1024 * 1024));
    // The server's switch leaves a folder of this size alone, so the box does it.
    const base = await save((await run.save({ handsOver: archivePath => workspaceArchive({ kind: "capture", cwd: run.root, archivePath, compressFiles: true }) })).snapshotId);
    expect(base.format).toBe(COMPRESSED_WORKSPACE_ARCHIVE_FORMAT);
    const next = { ...work, root: run.root, box: run.providerLeaseId } as Work;
    expect(await turn(next)).toMatchObject(small(base.id));
    await opens(next);
    // The other way round: a compressed whole archive gives a small one that keeps its files compressed.
    const file = (name: string) => path.join(boxes.directory, `${randomUUID()}-${name}`), whole = file("whole"), countsPath = file("counts"), listPath = file("list");
    const { manifestDigest } = await workspaceArchive({ kind: "capture", cwd: run.root, archivePath: whole, compressFiles: true, countsPath });
    await fs.writeFile(listPath, JSON.stringify({ schema: "paperclip.remote-workspace-base-list.v1", snapshotId: base.id, manifestDigest: base.manifestDigest, files: [] }));
    const all = await workspaceArchive({ kind: "rebuild", archivePath: whole, outputPath: file("delta"), expectedManifestDigest: manifestDigest,
      delta: { saveId: randomUUID(), base: { snapshotId: base.id, manifestDigest: base.manifestDigest! }, listPath, countsPath, overBytes: 0, upToBytes: Infinity } });
    expect(all).toMatchObject({ schema: DELTA_WORKSPACE_ARCHIVE_FORMAT }); expect(all.byteSize).toBeLessThan(1_100_000);
  }, 120_000);

  it.each(["on", "beside"] as const)("hangs a small save on a base that the server's own switch has compressed (%s)", async mode => {
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_COMPRESSION", "on");
    const work = await task(); setting(work.companyId, mode);
    // The switch compresses the save of a run whose turn has begun, from 64 MB on.
    const began = (runId: string) => db.insert(heartbeatRunEvents).values({ companyId: work.companyId, agentId: work.agentId, runId, seq: 1, eventType: "turn.started" });
    const run = await work.start(); await began(run.runId);
    await fs.writeFile(path.join(run.root, "even.log"), "the same line again\n".repeat(4_000_000)); await fs.writeFile(path.join(run.root, "large.bin"), randomBytes(1024 * 1024));
    const base = await save((await run.save()).snapshotId);
    expect(base).toMatchObject({ format: COMPRESSED_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null }); expect((base.metadata!.folder as { bytes: number }).bytes).toBeGreaterThan(80_000_000);
    const next = await work.start(run.providerLeaseId); await began(next.runId); await fs.writeFile(path.join(next.root, "turn.txt"), "one small change\n");
    const row = await save((await next.save()).snapshotId);
    expect(row).toMatchObject(mode === "on" ? small(base.id) : { format: COMPRESSED_WORKSPACE_ARCHIVE_FORMAT, metadata: { beside: { base: { snapshotId: base.id } } } });
    expect((mode === "on" ? row : row.metadata!.beside as { byteSize: number }).byteSize!).toBeLessThan(base.byteSize! / 20);
    await opens({ ...work, root: run.root, box: run.providerLeaseId } as unknown as Work);
  }, 240_000);

  it("is whole in every new box, and small again from there, when a folder goes back and forth between two", async () => {
    const work = await wholeSaved(), first = work.box, formats: string[] = [];
    const at = async (box: string | undefined) => {
      const run = await work.start(box); work.root = run.root; work.box = run.providerLeaseId;
      await fs.writeFile(path.join(run.root, "turn.txt"), randomUUID());
      const saved = await save((await run.save()).snapshotId), now = await tree(run.root);
      formats.push(saved.format.slice(-2)); expect(await opened(saved.id)).toEqual(now);
      return run.providerLeaseId;
    };
    await at(first); const second = await at(undefined); await at(second); await at(first); await at(first); await at(second); await at(second);
    expect(formats).toEqual(["v3", "v1", "v3", "v1", "v3", "v1", "v3"]);
  }, 240_000);

  describe("whose base the store has lost", () => {
    it.each([["is gone", true], ["is gone", false], ["is cut short", true], ["is damaged at its full length", true], ["is damaged at its full length", false]] as const)("is whole, and the loss goes on record (the base %s, a change in the folder: %s)", async (how, change) => {
      const work = await wholeSaved(); await turn(work);
      const stored = await object(work.base.id);
      if (how === "is gone") await stored.remove();
      else if (how === "is cut short") await stored.write((await stored.read()).subarray(0, 1_000_000));
      // One bit in the middle of the large file. A start would find it, and nothing before that.
      else { const bytes = await stored.read(); bytes[bytes.length >> 1]! ^= 1; await stored.write(bytes); }
      const next = await turn(work, change ? undefined : async () => undefined);
      expect(next).toMatchObject({ ...WHOLE, unchanged: false });
      expect(await missing(work)).toEqual([expect.objectContaining({ snapshotId: work.base.id, objectKey: work.base.objectKey, setAside: false })]);
      expect(await opened(next.id)).toEqual(await tree(work.root));
      expect(await turn(work)).toMatchObject(small(next.id));
    }, 180_000);

    // The store damages or loses the save that the folder stands on now, while the next run works in the same box.
    it.each((["whole", "small"] as const).flatMap(what => (["is gone", "is damaged at its full length"] as const).flatMap(how => [[what, how, true], [what, how, false]] as const)))(
      "or that has lost the %s save which the folder stands on, is whole as well (it %s, a change in the folder: %s)", async (what, how, change) => {
        const work = await wholeSaved(), before = what === "whole" ? work.base : await turn(work), stored = await object(before.id);
        const next = await turn(work, async root => {
          if (how === "is gone") await stored.remove(); else { const bytes = await stored.read(); bytes[bytes.length >> 1]! ^= 1; await stored.write(bytes); }
          if (change) await fs.writeFile(path.join(root, "turn.txt"), randomUUID());
        });
        expect(next).toMatchObject({ ...WHOLE, unchanged: false });
        expect(await missing(work)).toEqual([expect.objectContaining({ snapshotId: before.id, objectKey: before.objectKey, setAside: false })]);
        expect(await opened(next.id)).toEqual(await tree(work.root));
        expect(await turn(work)).toMatchObject(small(next.id));
      }, 180_000);

    it.each([false, true])("isn't handed on from a small save by a run that ended before its turn, if that save is damaged (damaged: %s)", async damaged => {
      const work = await wholeSaved(), saved = await turn(work), run = await work.start(work.box);
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.runId));
      if (damaged) { const stored = await object(saved.id), bytes = await stored.read(); bytes[bytes.length >> 1]! ^= 1; await stored.write(bytes); }
      const next = await save((await run.save()).snapshotId);
      const handedOn = await db.select().from(activityLog).where(and(eq(activityLog.companyId, work.companyId), eq(activityLog.action, "workspace.snapshot_skipped_unchanged"), eq(activityLog.runId, run.runId)));
      expect(handedOn).toHaveLength(damaged ? 0 : 1); expect(next).toMatchObject(damaged ? WHOLE : { id: saved.id });
      expect((await missing(work)).map(details => details?.snapshotId)).toEqual(damaged ? [saved.id] : []);
      expect(await opened(next.id)).toEqual(await tree(work.root));
    }, 120_000);

    it("leaves the sandbox as the only one that has the folder when the small save is lost and the whole one fails, and the server knows that", async () => {
      const work = await wholeSaved(), saved = await turn(work), run = await work.start(work.box), only = () => hasFolderWithoutItsBase(db, { companyId: work.companyId, provider: "fake", providerLeaseId: work.box });
      // The server's own start ties the sandbox to the folder when it takes it.
      await db.update(environmentLeases).set({ executionWorkspaceId: (await work.workspace()).id }).where(eq(environmentLeases.id, run.leaseId));
      await (await object(saved.id)).remove(); expect(await only()).toBe(false);
      store.onRequest = ({ method }) => method === "PUT" ? refuse() : undefined;
      await expect(run.save()).rejects.toThrow(); expect(await only()).toBe(true);
      store.onRequest = undefined; expect(await save((await run.save()).snapshotId)).toMatchObject(WHOLE); expect(await only()).toBe(false);
    }, 180_000);

    it("keeps an unchanged small save that the store calls by another name, if its bytes are the same", async () => {
      const work = await wholeSaved(), saved = await turn(work), stored = await object(saved.id);
      await db.update(snapshots).set({ metadata: sql`${snapshots.metadata} || '{"storeMark": "another name"}'::jsonb` }).where(eq(snapshots.id, saved.id));
      const sent = requests("PUT"); expect(await turn(work, async () => undefined)).toMatchObject({ id: saved.id, unchanged: true }); expect(requests("PUT")).toBe(sent);
      expect((await save(saved.id)).metadata!.storeMark).not.toBe("another name"); expect(await missing(work)).toEqual([]);
      expect(await opened(saved.id)).toEqual(await tree(work.root)); expect(stored).toBeDefined();
    }, 120_000);

    it("is whole when the base's list is damaged in the store, though it has its length and nothing says what the store called it", async () => {
      const work = await wholeSaved(); await turn(work);
      await db.update(snapshots).set({ metadata: sql`${snapshots.metadata} - 'storeMark'` }).where(eq(snapshots.id, work.base.id));
      const stored = await object(work.base.id), bytes = await stored.read(); bytes[200]! ^= 1; await stored.write(bytes);
      const next = await turn(work); expect(next).toMatchObject(WHOLE); await opens(work);
    }, 120_000);

    it("reads a base once that the store calls by another name than before, and goes on with it when its bytes are the same", async () => {
      const work = await wholeSaved(), mark = async () => (await save(work.base.id)).metadata!.storeMark, own = await mark();
      expect(own).toBe(`"${createHash("md5").update(await (await object(work.base.id)).read()).digest("hex")}"`);
      /** How often the store is asked for bytes of the base during one turn. */
      const reads = async () => {
        let asked = 0; store.onRequest = ({ method, key }) => { if (method === "GET" && key === work.base.objectKey) asked++; };
        try { expect(await turn(work)).toMatchObject(small(work.base.id)); return asked; } finally { store.onRequest = undefined; }
      };
      const usual = await reads();
      // As after a move into another store.
      await db.update(snapshots).set({ metadata: sql`${snapshots.metadata} || '{"storeMark": "another"}'::jsonb` }).where(eq(snapshots.id, work.base.id));
      expect(await reads()).toBeGreaterThan(usual); expect(await mark()).toBe(own);
      expect(await reads()).toBe(usual);
      expect(await missing(work)).toEqual([]); await opens(work);
    }, 180_000);

    it("starts over whole when the base goes while the save is being uploaded, with the folder of the first moment", async () => {
      const work = await wholeSaved(); let before: Record<string, string> = {}, kept = "";
      const stored = await object(work.base.id);
      store.onRequest = async ({ method, key, at }) => { if (method === "PUT" && at === "stored" && !kept) { kept = key; await stored.remove(); } };
      const next = await turn(work, undefined, { onStep: async step => {
        if (step !== "half fetched" || kept) return;
        // Whatever the folder becomes from here on, this save is the one that was captured.
        before = await tree(work.root); await fs.writeFile(path.join(work.root, "later.txt"), "after the capture\n");
      } });
      expect(next).toMatchObject(WHOLE);
      // The refused upload stays on the list for the cleanup, and is not what was published.
      expect((next.metadata!.uploads as Array<{ objectKey: string }>).map(attempt => attempt.objectKey)).toEqual([kept, next.objectKey]);
      expect(await opened(next.id)).toEqual(before);
      expect(before).not.toHaveProperty(["later.txt"]);
    }, 120_000);
  });

  it.each([["on", "refuses to answer"], ["on", "doesn't answer"], ["beside", "refuses to answer"], ["beside", "doesn't answer"]] as const)(
    "is whole when the store gives no word about the base, and nothing goes on record (%s, it %s)", async (mode, how) => {
    const work = await wholeSaved(mode); let asked = 0; const never = new Promise<void>(() => undefined);
    store.onRequest = ({ method, key }) => { if (method !== "HEAD" || key !== work.base.objectKey) return; asked++; return how === "refuses to answer" ? refuse() : never; };
    const began = Date.now(), row = await turn(work);
    expect(asked).toBeGreaterThan(0); expect(row).toMatchObject(WHOLE); expect(row.metadata).not.toHaveProperty("beside"); expect(Date.now() - began).toBeLessThan(mode === "on" ? 40_000 : 15_000);
    expect(row.metadata!.besideResult).toEqual(mode === "on" ? undefined : { result: "given_up", reason: "base_unanswered", base: { snapshotId: work.base.id }, heldMs: expect.any(Number) });
    expect(await missing(work)).toEqual([]); expect(await opened(row.id)).toEqual(await tree(work.root));
  }, 120_000);

  it("starts over whole when the server refuses what the box left out", async () => {
    const work = await wholeSaved(), large = await fs.readFile(path.join(work.root, "large.bin"));
    // A new base with a second large file, so that the folder stays large enough without the first.
    await turn(work, root => fs.writeFile(path.join(root, "other.bin"), randomBytes(1_100_000))); const base = await turn(work);
    expect(base).toMatchObject(WHOLE);
    expect(await turn(work, root => fs.rm(path.join(root, "large.bin")))).toMatchObject(small(base.id));
    // The box is the agent's. It takes a file from the base that the last save no longer had.
    const list = JSON.parse(await fs.readFile(baseListPath(work.root), "utf8")) as { files: unknown[] };
    list.files.push(["large.bin", large.length, createHash("sha256").update(large).digest("hex")]);
    const next = await turn(work, async root => { await fs.writeFile(path.join(root, "large.bin"), large); await fs.writeFile(baseListPath(root), JSON.stringify(list)); });
    expect(next).toMatchObject(WHOLE);
    await opens(work);
  }, 120_000);

  describe("and two at once", () => {
    /** Opens when it is told to. */
    const gate = () => { let open!: () => void; const opened = new Promise<void>(resolve => { open = resolve; }); return { open, opened }; };

    it("never publishes a late delta once another server has started the same save over whole", async () => {
      const work = await wholeSaved(), slow = gate(), sending = gate(), run = await work.start(work.box);
      await fs.writeFile(path.join(run.root, "turn.txt"), "one"); let late: Promise<string> | undefined, puts = 0;
      store.onRequest = async ({ method, at }) => {
        if (method !== "PUT" || at !== "start") return;
        if (++puts === 1) { sending.open(); await slow.opened; }
        // The delta's upload ends just now: the row has let its base go, and the whole upload isn't there yet.
        else if (puts === 2) { slow.open(); await late; }
      };
      late = run.save().then(() => "committed", (error: Error) => error.message);
      await sending.opened; await (await object(work.base.id)).remove();
      const whole = await run.save();
      expect(await late).toBe("remote_workspace_snapshot_publication_changed");
      const row = await save(whole.snapshotId);
      expect(row).toMatchObject(WHOLE); expect(row.metadata!.uploads as unknown[]).toHaveLength(2);
      expect(await opened(row.id)).toEqual(await tree(work.root));
    }, 120_000);

    it("lets one of two servers commit, and the other one's upload replaces nothing", async () => {
      const work = await wholeSaved(), slow = gate(), sending = gate(), run = await work.start(work.box);
      await fs.writeFile(path.join(run.root, "turn.txt"), "one");
      store.onRequest = async ({ method, at }) => { if (method === "PUT" && at === "stored" && !store.beforeGet) { store.beforeGet = async () => undefined; sending.open(); await slow.opened; } };
      const first = run.save().then(() => "committed", (error: Error) => error.message);
      await sending.opened;
      // The other server has given this run's folder up meanwhile, and the task has gone on from its last save.
      const { epoch, location, snapshotId } = await current(work);
      await run.end();
      await db.transaction(async tx => abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: work.companyId, workspaceId: (await work.workspace()).id, runId: run.runId, epoch, snapshotId, location: location! }));
      const next = await work.start(); await fs.writeFile(path.join(next.root, "turn.txt"), "two");
      const { snapshotId: kept } = await next.save(); slow.open();
      expect(await first).toBe("remote_workspace_publication_fenced");
      expect(await current(work)).toMatchObject({ snapshotId: kept, dirty: false });
      expect((await opened(kept))["turn.txt"]).toBe((await tree(next.root))["turn.txt"]);
      expect(await (await object(work.base.id)).exists()).toBe(true);
    }, 120_000);

    it("either names a base or lets it be deleted, a hundred times and in both orders", async () => {
      const work = await wholeSaved(), folder = { companyId: work.companyId, workspaceId: (await work.workspace()).id }, base = baseReference(work.base)!;
      const rule = deltaRule(work.companyId, [{ kind: "empty" }])!, seen = { named: 0, deleted: 0 };
      for (let round = 0; round < 100; round++) {
        const operationId = randomUUID(), wait = () => new Promise(resolve => setTimeout(resolve, Math.random() * 4));
        // Both as the product does them: the reservation's transaction, and the claim of the cleanup.
        const choose = () => db.transaction(async tx => {
          const chosen = await chooseDeltaBase(tx, folder, { ...rule, maxSaves: 1_000 }, work.base.id, base); await wait();
          if (chosen) await beginWorkspaceSnapshot(tx as unknown as Db, { ...folder, operationId, parentSnapshotId: work.base.id, generation: work.base.generation + round + 1, epoch: 1, baseSnapshotId: work.base.id });
          return chosen;
        });
        const clear = () => db.transaction(async tx => {
          await tx.select().from(snapshots).where(eq(snapshots.id, work.base.id)).for("update"); await wait();
          await tx.update(snapshots).set({ status: "delete_requested" }).where(eq(snapshots.id, work.base.id)); await wait();
        }).then(() => true, (error: { cause?: Error }) => { expect(error.cause?.message).toBe("remote_workspace_snapshot_base_in_use"); return false; });
        const both = round % 2 ? [choose(), wait().then(clear)] : [clear(), wait().then(choose)];
        const results = await Promise.all(both), [named, deleted] = round % 2 ? results : results.reverse();
        expect(named && deleted, `round ${round}`).toBe(false);
        expect((await save(work.base.id)).status).toBe(deleted ? "delete_requested" : "committed");
        if (named) seen.named++; if (deleted) seen.deleted++;
        await db.update(snapshots).set({ status: "deleted" }).where(eq(snapshots.sourceOperationId, operationId));
        await db.update(snapshots).set({ status: "committed" }).where(eq(snapshots.id, work.base.id));
      }
      expect(Math.min(seen.named, seen.deleted), JSON.stringify(seen)).toBeGreaterThan(5);
    }, 120_000);
  });

  /** Saves this run's folder in a server process of its own. */
  async function ownProcess(work: Work, run: Awaited<ReturnType<Work["start"]>>, step: string) {
    const child = spawn(process.execPath, ["--import", "tsx", fileURLToPath(new URL("../__tests__/helpers/save-in-own-process.ts", import.meta.url)), JSON.stringify({ endpoint: boxes.endpoint,
      workspaceId: (await work.workspace()).id, runId: run.runId, leaseId: run.leaseId, folder: run.folder, stopAt: step, test: process.pid })],
      { cwd: fileURLToPath(new URL("../..", import.meta.url)), env: process.env, stdio: ["ignore", "pipe", "inherit"] });
    return { child, gone: new Promise(resolve => child.once("exit", (_, signal) => resolve(signal))) };
  }

  describe("killed with its server", () => {
    /** Kills a save of its own process at a step, and waits until it is gone. */
    async function killedAt(work: Work, run: Awaited<ReturnType<Work["start"]>>, step: string) {
      const { child, gone } = await ownProcess(work, run, step); let sent = false;
      const kill = async () => { child.kill("SIGKILL"); await gone; };
      store.onRequest = async ({ method, key, at }) => {
        if (method === "PUT" && at === "stored") sent = true;
        // The store answers a dead server. Only what it had stored before counts.
        if (step === "attempt noted" && method === "PUT" && at === "start" || step === "half uploaded" && method === "PUT" && at === "half"
          || step === "uploaded" && sent && method === "HEAD" && key === work.base.objectKey) { await kill(); refuse(); }
      };
      // Its log comes the same way. The steps in the store kill it from there.
      let said = ""; child.stdout.on("data", (part: Buffer) => { said += part; if (/^reached$/m.test(said)) void kill(); });
      expect(await gone, said).toBe("SIGKILL"); store.onRequest = undefined;
    }

    it.each(["reserved", "captured", "half fetched", "attempt noted", "half uploaded", "uploaded", "committed"])("keeps the last good state, and the next save succeeds (%s)", async step => {
      const work = await wholeSaved(), last = await turn(work), before = await tree(work.root), run = await work.start(work.box);
      await fs.writeFile(path.join(run.root, "turn.txt"), "the killed one"); const after = await tree(run.root);
      await killedAt(work, run, step);
      const { snapshotId } = await current(work), done = step === "committed";
      expect(snapshotId === last.id).toBe(!done);
      expect(await opened(snapshotId!)).toEqual(done ? after : before);
      // Another server takes the same save up again. It ends as a delta in the same row, and the base stays named once more.
      const again = await save((await run.save()).snapshotId);
      expect(again).toMatchObject({ ...small(work.base.id), sourceRunId: run.runId });
      expect((await saves(work)).filter(row => row.sourceRunId === run.runId)).toHaveLength(1);
      expect(await opened(again.id)).toEqual(after);
      expect(await turn(work)).toMatchObject(small(work.base.id));
      await opens(work);
    }, 180_000);

    it.each(["captured", "uploaded"])("is finished by a server on which the setting is off (%s)", async step => {
      const work = await wholeSaved(); await turn(work);
      const run = await work.start(work.box); await fs.writeFile(path.join(run.root, "turn.txt"), "the killed one"); const after = await tree(run.root);
      await killedAt(work, run, step); setting(work.companyId, "off");
      const again = await save((await run.save()).snapshotId);
      // What is complete in the store is published. Everything else is saved whole, in the same row.
      expect(again).toMatchObject(step === "uploaded" ? small(work.base.id) : WHOLE);
      expect((await saves(work)).filter(row => row.sourceRunId === run.runId)).toHaveLength(1);
      expect(await opened(again.id)).toEqual(after);
      expect(await turn(work)).toMatchObject(WHOLE);
    }, 120_000);
  });

  it("says in one question which folders can't go back to a server without deltas yet", async () => {
    const document = await fs.readFile(fileURLToPath(new URL("../../../doc/workspace-storage.md", import.meta.url)), "utf8");
    const question = /select w\.id as folder[^;]+/.exec(document)![0], left = async (work: Work) => { const own = (await work.workspace()).id;
      return [...await db.execute<{ folder: string; save: string; status: string }>(sql.raw(question))].filter(row => row.folder === own).map(({ save: id, status }) => [id, status]); };
    const work = await wholeSaved(); expect(await left(work)).toEqual([]);
    const saved = await turn(work); expect(await left(work)).toEqual([[saved.id, "committed"]]);
    setting(work.companyId, "off"); expect(await left(work)).toEqual([[saved.id, "committed"]]);
    expect(await turn(work, async () => undefined)).toMatchObject(WHOLE); expect(await left(work)).toEqual([]);
  }, 120_000);

  it("keeps the good folder without an end date when a poor one takes its place, and its base with it", async () => {
    const work = await wholeSaved(), good = await turn(work), content = await tree(work.root);
    const poor = await turn(work, async root => {
      for (const name of await fs.readdir(root)) if (name !== ".paperclip-runtime") await fs.rm(path.join(root, name), { recursive: true });
      await fs.writeFile(path.join(root, ".gitignore"), "node_modules\n");
    });
    expect(await current(work)).toMatchObject({ snapshotId: poor.id });
    for (const id of [good.id, work.base.id]) expect(await save(id)).toMatchObject({ status: "superseded", deleteAfter: null });
    expect(await opened(good.id)).toEqual(content);
    // Neither does this server's own cleanup give them one, wherever it is turned on.
    await db.update(snapshots).set({ status: "deleted", deleteAfter: null }).where(sql`${snapshots.companyId} <> ${work.companyId} and ${snapshots.baseSnapshotId} is not null`);
    const at = new Date(Date.now() + 400 * DAY); await remoteWorkspaceSnapshotRetentionService(db, { storage: boxes.storage, mode: "on", now: () => at }).tick();
    for (const id of [good.id, work.base.id]) expect(await save(id)).toMatchObject({ status: "superseded", deleteAfter: null });
    // The documentation's command before the way back to a build that doesn't know the mark: its cleanup goes by the date alone.
    await db.execute(sql`update execution_workspace_snapshots set delete_after = '9999-12-31' where metadata ? 'keptBeforeShrink' and status = 'superseded'`);
    await db.update(snapshots).set({ metadata: sql`${snapshots.metadata} - 'keptBeforeShrink'` }).where(eq(snapshots.companyId, work.companyId));
    for (const days of [401, 410]) await remoteWorkspaceSnapshotRetentionService(db, { storage: boxes.storage, mode: "on", now: () => new Date(Date.now() + days * DAY) }).tick();
    expect(await save(good.id)).toMatchObject({ status: "superseded" }); expect(await opened(good.id)).toEqual(content);
    // A save after one that lost less keeps its end date.
    const next = await turn(work, root => fs.writeFile(path.join(root, "large.bin"), randomBytes(1_500_000))); await turn(work, root => fs.rm(path.join(root, ".gitignore")));
    expect((await save(next.id)).deleteAfter).toBeInstanceOf(Date);
  }, 120_000);

  it("finds the last whole save behind eleven that need a lost base", async () => {
    const work = await wholeSaved("on", { [`${SETTING}_MAX_SAVES`]: "11" });
    // Other tests lost their saves within this hour too, and three such folders would make the start wait for a person.
    await db.update(activityLog).set({ createdAt: new Date(Date.now() - DAY) }).where(eq(activityLog.action, "workspace.snapshot_missing"));
    const content = await tree(work.root);
    // A base of its own: the folder is saved whole once more, and that one takes the eleven.
    await fs.rm(baseListPath(work.root)); const base = await turn(work), deltas = [];
    for (let i = 0; i < 11; i++) deltas.push(await turn(work));
    expect(deltas.map(row => row.baseSnapshotId)).toEqual(deltas.map(() => base.id));
    const last = await turn(work); expect(last).toMatchObject(WHOLE);
    for (const id of [base.id, last.id]) await (await object(id)).remove(); boxes.restart();
    const run = await work.start();
    expect(await tree(run.root)).toEqual(content);
    // It says which one it took, and which ones it looked for in vain.
    const [found] = await missing(work);
    expect(found).toMatchObject({ snapshotId: last.id, olderSnapshotId: work.base.id });
    expect((found as { passedOver: string[] }).passedOver.sort()).toEqual([base.id, ...deltas.slice(3).map(row => row.id)].sort());
  }, 180_000);

  it("is refused as ever when an object is missing in the folder's repository", async () => {
    const work = await wholeSaved(), last = await turn(work), run = await work.start(work.box);
    await fs.rm(path.join(work.repo, ".git/objects", (await git(work.repo, "rev-parse", "HEAD:code.ts")).replace(/^(..)/, "$1/")));
    const refused = () => run.save().then(() => "saved", (error: Error) => error.message), answer = await refused();
    expect(answer).toMatch(/^remote_workspace_archive_git_object_missing: /);
    expect(await current(work)).toMatchObject({ snapshotId: last.id });
    // The same answer as without the setting.
    setting(work.companyId, "off"); expect(await refused()).toBe(answer);
    expect(await current(work)).toMatchObject({ snapshotId: last.id });
  }, 120_000);

  describe("beside the whole save", () => {
    type Beside = { id: string; objectKey: string; byteSize: number; manifestDigest: string; base: { snapshotId: string }; comparing?: string; compared?: Record<string, unknown> };
    const beside = (row: { metadata: Record<string, unknown> | null }) => row.metadata?.beside as Beside | undefined;
    type Outcome = { result: string; reason: string; base: { snapshotId: string }; heldMs: number; objectKey?: string };
    const outcome = (row: { metadata: Record<string, unknown> | null }) => row.metadata?.besideResult as Outcome | undefined;
    /** What a trial came to. The turn doesn't wait until that is on the row. */
    const ended = async (id: string) => { await expect.poll(async () => outcome(await save(id))?.reason, { timeout: 30_000 }).not.toBe("server_ended"); return outcome(await save(id)); };
    /** Whoever asks it waits until it is opened. */
    const gate = () => { let open!: () => void; const opened = new Promise<void>(resolve => { open = resolve; }); return { open, opened }; };
    /** Somebody else holds something in the database from now on, until the answer is called. */
    async function holds(take: (tx: Parameters<Parameters<Db["transaction"]>[0]>[0]) => PromiseLike<unknown>) {
      const held = gate(), free = gate(), over = db.transaction(async tx => { await take(tx); held.open(); await free.opened; });
      await Promise.race([held.opened, over]); return async () => { free.open(); await over; };
    }
    const holdsRow = (id: string) => holds(tx => tx.select({ id: snapshots.id }).from(snapshots).where(eq(snapshots.id, id)).for("update"));
    const waitingForRows = sql`from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock' and query ilike '%execution_workspace_snapshots%'`;
    /** The one question of the documentation. */
    const counted = async (work: Work) => (await db.execute<{ result: string; reason: string | null; pairs: number }>(sql`with found as (
        select details->>'snapshotId' as save, min(details->>'reason') as reason from activity_log
        where company_id = ${work.companyId} and action = 'workspace.snapshot_trial_different' group by 1)
      select case when found.save is not null then 'different' else coalesce(metadata->'besideResult'->>'result', metadata->'beside'->'compared'->>'result',
          case when metadata->'beside' ? 'comparing' then 'unfinished' else 'not yet' end) end as result,
        coalesce(found.reason, metadata->'besideResult'->>'reason', metadata->'beside'->'compared'->>'reason') as reason, count(*)::int as pairs
      from execution_workspace_snapshots left join found on found.save = id::text
      where company_id = ${work.companyId} and metadata ?| array['beside', 'besideResult'] group by 1, 2 order by 1, 2`)).map(({ result, reason, pairs }) => [result, reason, pairs]);
    /** The other question: the saves whose trial nobody knows the end of. */
    const unresolved = async (work: Work) => (await db.execute<{ id: string }>(sql`select id, created_at from execution_workspace_snapshots
      where company_id = ${work.companyId} and (metadata->'besideResult'->>'reason' = 'server_ended' or metadata->'beside' ? 'comparing' and not metadata->'beside' ? 'compared')
        and not exists (select 1 from activity_log where activity_log.company_id = execution_workspace_snapshots.company_id
          and action = 'workspace.snapshot_trial_different' and details->>'snapshotId' = execution_workspace_snapshots.id::text)`)).map(({ id }) => id);
    async function flipped(work: Work, key: string, at: number) {
      const parts: Buffer[] = []; for await (const part of (await boxes.storage.getObject(work.companyId, key)).stream) parts.push(Buffer.from(part));
      const bytes = Buffer.concat(parts); bytes[bytes.length + at]! ^= 1;
      await boxes.storage.putFile({ companyId: work.companyId, namespace: "workspace-snapshots", objectKey: key, originalFilename: null, contentType: "application/octet-stream", body: bytes });
    }

    it("lies the delta of the same moment, which makes the same folder and which nothing else ever asks for", async () => {
      const work = await wholeSaved("beside", { [`${SETTING}_MAX_SAVES`]: "2" }), pairs = [];
      for (let i = 0; i < 4; i++) {
        const row = await turn(work), folder = await tree(work.root), own = besideReference(row); pairs.push(row);
        expect(row).toMatchObject(WHOLE); expect(await opened(row.id)).toEqual(folder);
        if (!own) continue;
        expect(beside(row)).toMatchObject({ manifestDigest: row.manifestDigest, objectKey: expect.stringContaining(keysBeside(work)) });
        expect(own.byteSize).toBeLessThan(row.byteSize! / 20);
        const archivePath = path.join(boxes.directory, `${randomUUID()}.pcws`), targetDir = path.join(boxes.directory, randomUUID()), base = baseReference(await save(beside(row)!.base.snapshotId))!;
        await loadWorkspaceSnapshotArchive({ storage: boxes.server(), reference: { ...own, base }, targetPath: archivePath });
        await restoreRemoteWorkspaceArchive({ archivePath, targetDir, expectedManifestDigest: row.manifestDigest! }); expect(await tree(targetDir)).toEqual(folder);
      }
      // Two on the first base, then whole alone, and the next one on that.
      expect(pairs.map(row => beside(row)?.base.snapshotId)).toEqual([work.base.id, work.base.id, undefined, pairs[2]!.id]);
      // The whole save has today's bytes: with the setting off, the same folder is the same archive.
      setting(work.companyId, "off"); expect(await turn(work, async () => undefined)).toMatchObject({ id: pairs[3]!.id, unchanged: true });
      // A start, the search for an older save and the cleanup go by the whole ones alone.
      const asked: string[] = []; store.onRequest = ({ key }) => { asked.push(key); };
      await db.update(activityLog).set({ createdAt: new Date(Date.now() - DAY) }).where(eq(activityLog.action, "workspace.snapshot_missing"));
      await (await object(pairs[3]!.id)).remove(); boxes.restart();
      const run = await work.start(); expect((await tree(run.root))["turn.txt"]).toBeDefined(); await run.save();
      expect(await missing(work)).toMatchObject([{ snapshotId: pairs[3]!.id, olderSnapshotId: pairs[2]!.id }]);
      const at = new Date(Date.now() + 400 * DAY); await remoteWorkspaceSnapshotRetentionService(db, { storage: boxes.storage, mode: "on", now: () => at }).tick();
      expect(asked.filter(key => key.startsWith(keysBeside(work)))).toEqual([]); expect(asked.length).toBeGreaterThan(3);
    }, 240_000);

    it.each<[string, string, (work: Work) => Promise<void>]>([
      ["the store refuses it", "failed", async work => { store.onRequest = ({ method, key }) => { if (method === "PUT" && key.startsWith(keysBeside(work))) refuse(); }; }],
      ["the box can't make it", "sandbox", work => fs.writeFile(baseListPath(work.root), "{ not a list")],
      ["its base is gone", "base_gone", async work => (await object(work.base.id)).remove()],
    ])("costs the whole save nothing when %s, and is counted as given up (%s)", async (_, reason, breaks) => {
      const work = await wholeSaved("beside"); await breaks(work);
      const row = await turn(work);
      expect(row).toMatchObject(WHOLE); expect(beside(row)).toBeUndefined();
      expect(outcome(row)).toEqual({ result: "given_up", reason, base: { snapshotId: work.base.id }, heldMs: expect.any(Number), ...(reason === "failed" ? { objectKey: expect.stringContaining(keysBeside(work)) } : {}) }); expect(await counted(work)).toEqual([["given_up", reason, 1]]);
      expect(await opened(row.id)).toEqual(await tree(work.root)); expect(await missing(work)).toEqual([]);
    }, 120_000);

    it.each(["the store doesn't answer about the base", "the box takes too long to make it", "the box doesn't hand it over", "the store doesn't take it", "the store has it and doesn't say so", "the store doesn't say how long it is",
      "somebody else holds the save's row", "somebody else holds the save's row, and then the whole table"])("holds the turn for ten seconds at most, and is given up then: %s", async where => {
      const work = await wholeSaved("beside"), hang = gate(), searched = process.env.PATH!; let fetched = 0, partOf = "", free: (() => Promise<void>) | undefined;
      const bin = path.join(boxes.directory, randomUUID()), inventories = path.join(bin, "inventories"), real = (await exec("sh", ["-c", "command -v git"])).stdout.trim(); await fs.mkdir(bin);
      await fs.writeFile(path.join(bin, "git"), `#!/bin/sh\ncase " $* " in *" --batch-all-objects "*) echo one >> ${inventories};; esac\nexec ${real} "$@"\n`, { mode: 0o755 }); vi.stubEnv("PATH", `${bin}:${searched}`);
      // Nobody ever writes to this pipe, so whoever reads the list waits.
      if (where.includes("to make it")) { await fs.rm(baseListPath(work.root)); await exec("mkfifo", [baseListPath(work.root)]); }
      store.onRequest = async ({ method, key, at }) => {
        if (where.includes("the base") && method === "HEAD" && key === work.base.objectKey) return hang.opened;
        if (!key.startsWith(keysBeside(work))) return;
        if (method === "PUT" && (where.includes("take it") || where.includes("say so") && at === "stored") || method === "HEAD" && where.includes("how long")) return hang.opened;
        if (method !== "PUT" || at !== "stored" || !where.includes("row")) return;
        const row = await holdsRow((await current(work)).snapshotId!); free = row; if (!where.includes("table")) return;
        // As while an index is made. The row is free after three seconds, and the table only after the turn.
        free = await holds(tx => tx.execute(sql`lock table execution_workspace_snapshots in share mode`)); setTimeout(() => void row(), 3_000);
      };
      try {
        // The whole archive comes first, then the delta.
        const began = Date.now(), row = await turn(work, undefined, { onStep: (step, target) => { if (where.includes("hand it over") && step === "half fetched" && ++fetched === 2) { partOf = path.dirname(target!); return hang.opened; } } }), took = Date.now() - began;
        expect(row).toMatchObject(WHOLE); expect(took).toBeLessThan(20_000);
        // Nothing is left on the server, and nobody in the box counts Git's objects for a trial that has no time left.
        if (partOf) await expect(fs.stat(partOf)).rejects.toThrow("ENOENT");
        expect((await fs.readFile(inventories, "utf8").catch(() => "")).length > 0).toBe(!where.includes("the base"));
        expect(free !== undefined).toBe(where.includes("row")); await free?.();
        const result = (await ended(row.id))!; expect(result).toMatchObject({ result: "given_up", reason: where.includes("the base") ? "base_unanswered" : "too_slow" });
        expect(result.heldMs).toBeGreaterThanOrEqual(9_900); expect(result.heldMs).toBeLessThan(10_500);
        // What the store may have is named. Whatever answers later changes nothing. An upload that it never took was broken off.
        expect(result.objectKey).toEqual(where.includes("store") && !where.includes("the base") || where.includes("row") ? expect.stringContaining(keysBeside(work)) : undefined);
        if (!where.includes("take it")) hang.open(); await new Promise(resolve => setTimeout(resolve, 1_000));
        if (partOf) await expect(fs.stat(partOf)).rejects.toThrow("ENOENT");
        expect(beside(await save(row.id))).toBeUndefined(); expect(await ended(row.id)).toEqual(result); expect(await opened(row.id)).toEqual(await tree(work.root));
      } finally { if (!where.includes("take it")) hang.open(); await free?.(); vi.stubEnv("PATH", searched); }
    }, 120_000);

    it("counts the wait for the save's row as time that the turn was held", async () => {
      const work = await wholeSaved("beside"); let free: (() => Promise<void>) | undefined;
      store.onRequest = async ({ method, key, at }) => { if (method !== "PUT" || at !== "stored" || !key.startsWith(keysBeside(work))) return;
        free = await holdsRow((await current(work)).snapshotId!); void expect.poll(async () => (await db.execute(sql`select 1 ${waitingForRows}`)).length, { timeout: 9_000 }).toBeGreaterThan(0)
          .then(() => new Promise(resolve => setTimeout(resolve, 3_000))).finally(() => free!()); };
      const row = await turn(work); expect(free).toBeDefined(); expect(outcome(row)).toBeUndefined();
      expect((beside(row) as unknown as { heldMs: number }).heldMs).toBeGreaterThanOrEqual(3_000); expect((beside(row) as unknown as { heldMs: number }).heldMs).toBeLessThan(10_000);
    }, 120_000);

    it("has its difference on record at once, also while somebody else holds the save's row", async () => {
      const work = await wholeSaved("beside"); let free: (() => Promise<void>) | undefined;
      // The list of the base is damaged in the store. The server reads it only for the trial, when the whole save counts already.
      await flipped(work, work.base.objectKey!, 100 - work.base.byteSize!);
      store.onRequest = async ({ method, key }) => { if (method === "GET" && key === work.base.objectKey && !free) free = await holdsRow((await current(work)).snapshotId!); };
      const row = await turn(work); expect(row).toMatchObject(WHOLE); expect(free).toBeDefined(); expect(outcome(row)).toMatchObject({ result: "given_up", reason: "server_ended" });
      // A server that ends now could no longer write it to the row.
      expect(await counted(work)).toEqual([["different", "base", 1]]);
      await free!(); expect(await ended(row.id)).toMatchObject({ result: "different", reason: "base" }); expect(await counted(work)).toEqual([["different", "base", 1]]);
      expect(await opened(row.id)).toEqual(await tree(work.root));
    }, 120_000);

    it.each<[string, (root: string) => Promise<unknown>]>([
      ["one other byte", async root => { const file = path.join(root, "turn.txt"), bytes = await fs.readFile(file); bytes[0]! ^= 1; await fs.writeFile(file, bytes); }],
      ["another right", root => fs.chmod(path.join(root, "run.sh"), 0o755)],
      ["a missing file", root => fs.rm(path.join(root, "gone.txt"))],
      ["an extra file", root => fs.writeFile(path.join(root, "extra.txt"), "only in the whole one\n")],
    ])("is counted as different when the whole save has %s", async (_, change) => {
      const work = await wholeSaved("beside");
      // The delta is made of the folder as it was. What the box hands over as the whole archive was read after the change.
      const row = await turn(work, undefined, { handsOver: async archivePath => { await change(work.root); return workspaceArchive({ kind: "capture", cwd: work.root, archivePath }); } });
      expect(row).toMatchObject(WHOLE); expect(beside(row)).toBeUndefined(); expect(await opened(row.id)).toEqual(await tree(work.root));
      expect(outcome(row)).toMatchObject({ result: "different", reason: "delta", base: { snapshotId: work.base.id } });
      // It stays there while the next pairs come, and one question counts all of it.
      await turn(work); await turn(work); expect(await counted(work)).toEqual([["different", "delta", 1], ["not yet", null, 1]]); expect(outcome(await save(row.id))).toEqual(outcome(row));
    }, 120_000);

    it("is counted as given up when its server ends in the middle of it", async () => {
      const work = await wholeSaved("beside"), run = await work.start(work.box); await fs.writeFile(path.join(run.root, "turn.txt"), "one");
      const { child, gone } = await ownProcess(work, run, "saved");
      store.onRequest = async ({ method, key }) => { if (method === "PUT" && key.startsWith(keysBeside(work))) { child.kill("SIGKILL"); await gone; refuse(); } };
      expect(await gone).toBe("SIGKILL"); store.onRequest = undefined;
      const row = await save((await current(work)).snapshotId!); expect(row).toMatchObject({ ...WHOLE, sourceRunId: run.runId });
      expect(await counted(work)).toEqual([["given_up", "server_ended", 1]]); await run.end(); await opens(work);
    }, 120_000);

    describe("and is compared with it by the server itself", () => {
      /** The server's own settings for its database and store, which the comparing process reads too. */
      const compares = () => { for (const [key, value] of Object.entries({ PROVIDER: "s3", S3_BUCKET: "maintenance-test", S3_REGION: "us-east-1", S3_ENDPOINT: boxes.endpoint, S3_FORCE_PATH_STYLE: "true", S3_PREFIX: "" }))
        vi.stubEnv(`PAPERCLIP_STORAGE_${key}`, value); vi.stubEnv(`${SETTING}_COMPARE`, "on"); };
      const compared = async (id: string) => (await expect.poll(async () => beside(await save(id))?.compared, { timeout: 90_000 }).toBeDefined(), beside(await save(id))!.compared!);
      const pairOf = async (work: Work, row: Awaited<ReturnType<typeof turn>>) => ({ companyId: work.companyId, workspaceId: (await work.workspace()).id, saveId: row.id, besideId: beside(row)!.id,
        bytes: row.byteSize! + beside(row)!.byteSize + work.base.byteSize!, folderBytes: (row.metadata!.folder as { bytes: number }).bytes });
      /** The processes that work for these saves just now. */
      const processes = async (...ids: string[]) => {
        const found: number[] = [];
        for (const pid of (await fs.readdir("/proc")).filter(name => /^\d+$/.test(name))) {
          const line = await fs.readFile(`/proc/${pid}/cmdline`, "utf8").catch(() => "");
          if (line.includes("delta-compare-process") && ids.some(id => line.includes(id))) found.push(Number(pid));
        }
        return found;
      };

      it("after the turn, which doesn't wait for it, and one question to the database counts the results", async () => {
        const work = await wholeSaved("beside"); compares(); let go!: () => void; const held = new Promise<void>(resolve => { go = resolve; });
        // Of the whole saves only the comparison reads any but the base.
        store.onRequest = ({ method, key }) => method === "GET" && !key.startsWith(keysBeside(work)) && key !== work.base.objectKey ? held : undefined;
        const first = await turn(work), second = await turn(work);
        for (const row of [first, second]) { expect(beside(row)).toBeDefined(); expect(beside(row)!.compared).toBeUndefined(); }
        go();
        for (const row of [first, second]) expect(await compared(row.id)).toEqual({ result: "equal", at: expect.any(String), seconds: expect.any(Number), entries: expect.any(Number), written: expect.any(Number),
          bytes: { whole: row.byteSize, delta: beside(row)!.byteSize, base: work.base.byteSize } });
        expect(await counted(work)).toEqual([["equal", null, 2]]); expect((await save(first.id)).metadata).not.toHaveProperty("besideResult");
        // Nothing of it stays on the server's disk, and the rest of the row is as it was.
        // The server may have begun to compare before the turn's own row was read.
        const without = (row: typeof first | Awaited<ReturnType<typeof save>>) => { const { compared: _, comparing: __, ...left } = beside(row)!; return left; };
        expect(without(await save(first.id))).toEqual(without(first));
        await opens(work);
      }, 240_000);

      it.each(["filtered", "shallow"] as const)("and calls the two equal with a clone that lacks objects of its repository (%s)", async kind => {
        const work = await wholeSaved("beside"); compares(); let clone = "";
        const first = await turn(work, async () => { clone = await partClone(work, kind); }), second = await turn(work, async () => { await fs.writeFile(path.join(clone, "kept/a"), "changed\n"); await git(clone, "commit", "-qam", "More of it"); });
        for (const row of [first, second]) { expect(beside(row)).toBeDefined(); expect(await compared(row.id)).toMatchObject({ result: "equal" }); }
      }, 180_000);

      it.each<[string, object, (work: Work, row: Awaited<ReturnType<typeof turn>>) => Promise<unknown>]>([
        ["the delta is damaged", { result: "different", reason: "delta" }, async (work, row) => flipped(work, beside(row)!.objectKey, -40)],
        ["the whole save is damaged", { result: "different", reason: "whole" }, async (work, row) => flipped(work, row.objectKey!, -40)],
        ["the base is damaged", { result: "different", reason: "base" }, async work => flipped(work, work.base.objectKey!, -40)],
        ["the two sums aren't the same", { result: "different", reason: "sum" }, async (_, row) => db.update(snapshots).set({ metadata: sql`jsonb_set(${snapshots.metadata}, '{beside,manifestDigest}', ${JSON.stringify("0".repeat(64))}::jsonb)` }).where(eq(snapshots.id, row.id))],
        ["the two sums aren't the same and the base is gone", { result: "different", reason: "sum" }, async (work, row) => { await (await object(work.base.id)).remove();
          await db.update(snapshots).set({ metadata: sql`jsonb_set(${snapshots.metadata}, '{beside,manifestDigest}', ${JSON.stringify("0".repeat(64))}::jsonb)` }).where(eq(snapshots.id, row.id)); }],
        ["the base is gone", { result: "not_compared", reason: "base_gone" }, async work => (await object(work.base.id)).remove()],
        // It was there when the comparison began.
        ["the base goes before it is read", { result: "not_compared", reason: "base_gone" }, async work => { const base = await object(work.base.id); store.onRequest = async ({ method, key }) => { if (method === "GET" && key === work.base.objectKey) await base.remove(); }; }],
        ["the delta is gone", { result: "not_compared", reason: "delta_gone" }, async (work, row) => boxes.storage.deleteObject(work.companyId, beside(row)!.objectKey)],
        ["the comparing process is killed", { result: "not_compared", reason: "process_ended" }, async (work, row) => { store.onRequest = async ({ key }) => { if (key === beside(row)!.objectKey) { for (const pid of await processes(row.id)) process.kill(pid, "SIGKILL"); refuse(); } }; }],
      ])("never calls it equal when %s", async (_, expected, breaks) => {
        const work = await wholeSaved("beside"), row = await turn(work); expect(beside(row)).toBeDefined();
        await breaks(work, row); compares(); compareLater(db, await pairOf(work, row));
        expect(await compared(row.id)).toMatchObject(expected);
      }, 180_000);

      it("finds a whole save whose bytes don't fit its own list, though both sums are the same", async () => {
        const work = await wholeSaved("beside"); compares();
        // The box is the agent's: it hands over a whole archive with one other byte in a file, in good order in itself. No upload looks at that.
        const row = await turn(work, undefined, { handsOver: async archivePath => {
          const made = await workspaceArchive({ kind: "capture", cwd: work.root, archivePath }), bytes = await fs.readFile(archivePath); bytes[bytes.length - 1]! ^= 1; await fs.writeFile(archivePath, bytes);
          return { ...made, sha256: createHash("sha256").update(bytes).digest("hex") };
        } });
        expect(beside(row)!.manifestDigest).toBe(row.manifestDigest);
        expect(await compared(row.id)).toMatchObject({ result: "different", reason: "whole" });
      }, 180_000);

      it.each(["", ", also if the store loses the base before it has said so"])("says that it's different when a start would refuse the folder for its Git objects%s", async loses => {
        const work = await wholeSaved("beside"), stored = await object(work.base.id); let read = false, lost = false;
        // The whole save is the last of the three that is read. A question about the base after that comes too late to change what was found.
        if (loses) store.onRequest = async ({ method, key }) => {
          if (method === "GET" && !key.startsWith(keysBeside(work)) && key !== work.base.objectKey) read = true;
          if (read && !lost && method === "HEAD" && key === work.base.objectKey) { lost = true; await stored.remove(); }
        };
        compares();
        // The box is the agent's: its delta names other objects than the repository has. The list and every file are right, so nothing else sees it.
        const row = await turn(work, undefined, { handsOver: async (archivePath, stdout) => {
          const made = await workspaceArchive({ kind: "capture", cwd: work.root, archivePath }), { delta } = JSON.parse(stdout) as { delta: { name: string } };
          const file = path.join(path.dirname(path.dirname(archivePath)), delta.name), bytes = await fs.readFile(file), at = bytes.indexOf('"digest":"') + 10;
          bytes[at] = bytes[at] === 48 ? 49 : 48; await fs.writeFile(file, bytes);
          return { ...made, delta: { ...delta, sha256: createHash("sha256").update(bytes).digest("hex") } };
        } });
        expect(await compared(row.id)).toMatchObject({ result: "different", reason: "git" }); if (loses) return;
        const archivePath = path.join(boxes.directory, `${randomUUID()}.pcws`), base = baseReference(work.base)!;
        await loadWorkspaceSnapshotArchive({ storage: boxes.server(), reference: { ...besideReference(await save(row.id))!, base }, targetPath: archivePath });
        await expect(workspaceArchive({ kind: "restore", archivePath, targetDir: path.join(boxes.directory, randomUUID()), expectedManifestDigest: row.manifestDigest!, countGitObjects: true })).rejects.toThrow("git_objects_missing");
        // The same folder as it should be.
        expect(await compared((await turn(work)).id)).toMatchObject({ result: "equal" });
      }, 180_000);

      it("one at a time, and of too many it leaves some out by lot and says so", async () => {
        const work = await wholeSaved("beside"), rows = []; for (let i = 0; i < 9; i++) rows.push(await turn(work));
        compares(); let most = 0, done = false;
        for (const row of rows) compareLater(db, await pairOf(work, row));
        const watch = (async () => { while (!done) { most = Math.max(most, (await processes(...rows.map(row => row.id))).length); await new Promise(resolve => setTimeout(resolve, 50)); } })();
        const results = []; for (const row of rows) results.push((await compared(row.id)).result);
        done = true; await watch;
        // One was being compared, five waited, and three of the nine had no room.
        expect(results.filter(result => result === "left_out")).toHaveLength(3); expect(results.filter(result => result === "equal")).toHaveLength(6); expect(most).toBe(1);
      }, 400_000);

      it("no faster than the setting lets it write, the folder's Git objects included, because it shares the disk with the saves", async () => {
        const work = await wholeSaved("beside", { [`${SETTING}_COMPARE_MB_PER_SECOND`]: "4" }), packed = path.join(work.repo, "packed.bin");
        // Six megabytes that only Git's pack holds. A delta as large as that makes the next save whole alone, and that one is the base of the two that count here.
        await turn(work, async () => { await fs.writeFile(packed, randomBytes(6_000_000)); await git(work.repo, "add", "."); await git(work.repo, "commit", "-qm", "packed"); await git(work.repo, "gc", "-q"); await git(work.repo, "rm", "-q", "packed.bin"); await git(work.repo, "commit", "-qm", "gone"); });
        const base = await turn(work), rows = [await turn(work), await turn(work)]; expect(rows.map(row => beside(row)?.base.snapshotId)).toEqual([base.id, base.id]);
        compares(); const pairs = []; for (const row of rows) pairs.push(await pairOf({ ...work, base }, row));
        // A comparison asks for its own delta first.
        const began: Record<string, number> = {}; store.onRequest = ({ key }) => { if (key.startsWith(keysBeside(work))) began[key] ??= Date.now(); };
        for (const pair of pairs) compareLater(db, pair);
        const [first] = [await compared(rows[0]!.id), await compared(rows[1]!.id)] as Array<{ result: string; written: number }>;
        // Each of the three objects was written twice, encrypted and not, and the pack once more for Git. The second one has to wait until four megabytes a second cover that.
        const least = 2 * pairs[0]!.bytes + 6_000_000; expect(first).toMatchObject({ result: "equal" }); expect(first!.written).toBeGreaterThanOrEqual(least); expect(first!.written).toBeLessThan(1.1 * least);
        expect(began[beside(rows[1]!)!.objectKey]! - began[beside(rows[0]!)!.objectKey]!).toBeGreaterThanOrEqual(least / 4_000 - 1_000);
      }, 240_000);

      it("and the result gets to the row also when the database breaks the first try off", async () => {
        const work = await wholeSaved("beside"), row = await turn(work), second = await turn(work); compares();
        const free = await holdsRow(row.id);
        try {
          compareLater(db, await pairOf(work, row)); compareLater(db, await pairOf(work, second));
          // One that waits for a row keeps no other from its turn.
          expect(await compared(second.id)).toMatchObject({ result: "equal" });
          await expect.poll(async () => (await db.execute<{ ended: boolean }>(sql`select pg_cancel_backend(pid) as ended ${waitingForRows}`)).length, { timeout: 60_000, interval: 50 }).toBeGreaterThan(0);
          expect(beside(await save(row.id))!.compared).toBeUndefined();
        } finally { await free(); }
        expect(await compared(row.id)).toMatchObject({ result: "equal" });
      }, 240_000);

      it.each([["lives on", "different"], ["ends before the row is free", "different"], ["ends before it could write anything", "unfinished"]])("and a difference that it has found is never counted as a pair that nobody has looked at: the server %s (%s)", async (how, result) => {
        const work = await wholeSaved("beside"); compares(); const run = await work.start(work.box); await fs.writeFile(path.join(run.root, "turn.txt"), "one");
        const { child, gone } = await ownProcess(work, run, "saved"), free: Array<() => Promise<void>> = []; let id = "", stored: "good" | "being damaged" | "damaged" = "good";
        store.onRequest = async ({ method, key, at }) => {
          if (!key.startsWith(keysBeside(work))) return;
          if (method === "PUT" && at === "stored" && stored === "good") { stored = "being damaged"; await flipped(work, key, -40); stored = "damaged"; return; }
          // The server has begun to compare. From now on somebody holds the row, and in one case nobody can write to the activity log either.
          if (method !== "GET" || stored !== "damaged" || id) return;
          id = (await current(work)).snapshotId!; free.push(await holdsRow(id));
          if (result === "unfinished") free.push(await holds(tx => tx.execute(sql`lock table activity_log in exclusive mode`)));
        };
        try { try {
          // It has found the difference once its write waits.
          await expect.poll(async () => id && (await db.execute(sql`select 1 ${waitingForRows} and query ilike 'update%'`)).length, { timeout: 90_000, interval: 50 }).toBeGreaterThan(0);
          if (result === "different") await expect.poll(() => counted(work), { timeout: 10_000 }).toEqual([["different", "delta", 1]]);
          if (how === "lives on") await expect.poll(async () => (await db.execute(sql`select pg_cancel_backend(pid) ${waitingForRows} and query ilike 'update%'`)).length, { interval: 50 }).toBeGreaterThan(0);
          else { child.kill("SIGKILL"); await gone; }
        } finally { for (const release of free) await release(); }
        if (how === "lives on") { expect(await compared(id)).toMatchObject({ result: "different", reason: "delta" }); } else expect(beside(await save(id))!.compared).toBeUndefined();
        } finally { child.kill("SIGKILL"); await gone; }
        store.onRequest = undefined; expect(await counted(work)).toEqual([[result, result === "different" ? "delta" : null, 1]]);
        expect(await unresolved(work)).toEqual(result === "unfinished" ? [id] : []);
        // The next save of the same folder changes nothing about that.
        await run.end(); vi.stubEnv(`${SETTING}_COMPARE`, "off"); await turn(work); expect(await counted(work)).toContainEqual([result, result === "different" ? "delta" : null, 1]);
      }, 240_000);

      it("in a process that ends with its server and leaves nothing on the disk", async () => {
        const work = await wholeSaved("beside"); compares(); const run = await work.start(work.box); await fs.writeFile(path.join(run.root, "turn.txt"), "one");
        const scratch = async () => (await fs.readdir(os.tmpdir())).filter(name => name.startsWith("pc-workspace-compare-")), before = await scratch();
        const { child, gone } = await ownProcess(work, run, "saved"); let reached!: () => void; const asked = new Promise<void>(resolve => { reached = resolve; });
        store.onRequest = ({ method, key }) => { if (method !== "GET" || !key.startsWith(keysBeside(work))) return undefined; reached(); return gone; };
        await asked; const { snapshotId } = await current(work); expect(await processes(snapshotId!)).toHaveLength(1); expect(await scratch()).toHaveLength(before.length + 1);
        child.kill("SIGKILL"); await gone;
        await expect.poll(async () => [(await processes(snapshotId!)).length, (await scratch()).length], { timeout: 30_000 }).toEqual([0, before.length]);
        const row = await save(snapshotId!); expect(row).toMatchObject(WHOLE); expect(beside(row)).toBeDefined(); expect(beside(row)!.compared).toBeUndefined();
        store.onRequest = undefined; await opens(work);
      }, 240_000);
    });
  });
});
