// test-budget:allow-standalone-db: a delta needs the real ledger, its triggers, the object store and both sandbox scripts together.
import { execFile } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { executionWorkspaces, executionWorkspaceSnapshots as snapshots, heartbeatRuns, issueRecoveryActions, workspaceOperations } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { sandboxedTasks, type BoxTarget } from "../__tests__/helpers/sandboxed-workspace-tasks.js";
import { DELTA_WORKSPACE_ARCHIVE_FORMAT, WORKSPACE_ARCHIVE_FORMAT } from "./remote-workspace-archive-io.js";
import { passiveRemoteWorkspace } from "./remote-workspace-idle-proof.js";
import { createRemoteWorkspaceFiles } from "./remote-workspace-files.js";
import { workspaceFileResourceService } from "./workspace-file-resources.js";
import { createSavedWorkspaceArchiveOpener } from "./saved-workspace-archive.js";
import { attachPreservedRemoteWorkspaceSnapshots } from "./remote-workspace-recovery-attachments.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { beginWorkspaceSnapshot, configureWorkspaceSnapshotArchiveCacheForTests, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "./remote-workspace-snapshot-storage.js";
import { createSavedWorkspaceLoader } from "./remote-workspaces.js";
import { postgresErrorCode } from "./transient-lock-contention.js";

const exec = promisify(execFile), DAY = 86_400_000;
const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-c", "user.name=T", "-c", "user.email=t@example.invalid", "-c", "gc.auto=0", "-C", cwd, ...args])).stdout.trim();
const objectNames = (repo: string) => git(repo, "cat-file", "--batch-all-objects", "--batch-check=%(objectname)");
const read = async (stream: AsyncIterable<Buffer>) => { const parts: Buffer[] = []; for await (const part of stream) parts.push(part); return Buffer.concat(parts); };

/** Every path below a folder with its kind, mode and content, except the server's own runtime folder. */
async function tree(root: string) {
  const seen: Record<string, string> = {};
  const visit = async (relative: string) => {
    for (const name of (await fs.readdir(path.join(root, relative))).sort()) {
      const next = relative ? `${relative}/${name}` : name, file = path.join(root, next), stat = await fs.lstat(file);
      if (next === ".paperclip-runtime") continue;
      if (stat.isDirectory()) { seen[next] = "folder"; await visit(next); }
      else if (stat.isSymbolicLink()) seen[next] = `link ${await fs.readlink(file)}`;
      // Git writes its object files read-only, and a save has never kept that.
      else seen[next] = `${next.includes(".git/") ? "" : (stat.mode & 0o777).toString(8)} ${createHash("sha256").update(await fs.readFile(file)).digest("hex")}`;
    }
  };
  await visit("");
  return seen;
}

type Row = { how: number; body: Buffer };
type Parts = { list: { entries: Array<{ path: string; type: string; size?: number; sha256?: string }> }; rows: Row[]; notes: Record<string, unknown> };
/** Opens an archive that needs a base, lets `change` alter it, and writes it again in good order. */
async function rewrite(file: string, change: (parts: Parts) => void) {
  const bytes = await fs.readFile(file);
  expect(bytes.subarray(0, 6).toString()).toBe("PCWS3\n");
  let at = 10 + bytes.readUInt32BE(6);
  const list = JSON.parse(bytes.subarray(10, at).toString()) as Parts["list"], files = list.entries.filter(entry => entry.type === "file");
  const table = bytes.subarray(at + 8, at += 8 + 7 * files.length);
  const notes = JSON.parse(bytes.subarray(at + 4, at += 4 + bytes.readUInt32BE(at)).toString()) as Parts["notes"];
  const parts: Parts = { list, notes, rows: files.map((_, index) => {
    const size = table.readUIntBE(7 * index + 1, 6), body = bytes.subarray(at, at += size); return { how: table[7 * index]!, body }; }) };
  change(parts);
  const kept = parts.list.entries.filter(entry => entry.type === "file"), listed = Buffer.from(JSON.stringify(parts.list)), noted = Buffer.from(JSON.stringify(parts.notes));
  const number = (value: number) => { const buffer = Buffer.alloc(4); buffer.writeUInt32BE(value); return buffer; };
  const rows = Buffer.alloc(8 + 7 * kept.length); rows.writeBigUInt64BE(BigInt(kept.reduce((sum, entry) => sum + entry.size!, 0)));
  parts.rows.forEach((row, index) => { rows[8 + 7 * index] = row.how; rows.writeUIntBE(row.body.length, 9 + 7 * index, 6); });
  const whole = Buffer.concat([Buffer.from("PCWS3\n"), number(listed.length), listed, rows, number(noted.length), noted, ...parts.rows.map(row => row.body)]);
  await fs.writeFile(file, whole);
  return { manifestDigest: createHash("sha256").update(listed).digest("hex"), sha256: createHash("sha256").update(whole).digest("hex"), byteSize: whole.length };
}
/** The agent is root in its box: between the capture and the download it can change what the box made. */
const changedInTheBox = (change: (parts: Parts) => void) => (target: BoxTarget): BoxTarget => ({ ...target, runner: { ...target.runner!,
  execute: async input => {
    const result = await target.runner!.execute(input), args = input.args ?? [], published = args.indexOf("captured-delta");
    if (published < 0 || result.exitCode !== 0) return result;
    const changed = await rewrite(path.join(args[published - 2]!, "captured-delta", "workspace.pcws"), change);
    return { ...result, stdout: JSON.stringify({ ...JSON.parse(result.stdout), ...changed }) };
  } } });
const dropFile = (match: RegExp) => (parts: Parts) => {
  const files = parts.list.entries.filter(entry => entry.type === "file"), index = files.findIndex(entry => match.test(entry.path));
  expect(index).toBeGreaterThanOrEqual(0);
  parts.rows.splice(index, 1); parts.list.entries.splice(parts.list.entries.indexOf(files[index]!), 1);
};

describe("a save that leaves out what the workspace's last whole save has", () => {
  const boxes = sandboxedTasks("delta-save-"), { task, save, objectPath } = boxes;
  let db: typeof boxes.db;
  beforeAll(() => { ({ db } = boxes); });
  const listOf = (root: string) => path.join(root, ".paperclip-runtime", "workspace-save-base", "list.json");

  /** A task with one whole save: a repository, a large file, one of a quarter of the save, and a small one. */
  async function wholeSaved() {
    const work = await task(), run = await work.start(), repo = path.join(run.root, "repo");
    await fs.mkdir(repo); await git(repo, "init", "-q", "-b", "main");
    await fs.writeFile(path.join(repo, "code.ts"), "export const answer = 41;\n".repeat(200));
    await git(repo, "add", "."); await git(repo, "commit", "-qm", "first");
    await fs.writeFile(path.join(run.root, "large.bin"), randomBytes(3 * 1024 * 1024));
    await fs.writeFile(path.join(run.root, "part.bin"), randomBytes(1024 * 1024));
    await fs.writeFile(path.join(run.root, "small.txt"), "only in the first save\n");
    const base = await run.save({ allowDelta: true });
    expect(await save(base.snapshotId)).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null });
    return { ...work, base: base.snapshotId, box: run.providerLeaseId, root: run.root, repo };
  }
  /** The same task, saved whole once more: a box that has lost its list leaves nothing out. */
  async function wholeSavedTwice() {
    const work = await wholeSaved();
    await fs.rm(listOf(work.root));
    const base = await nextSave(work, true);
    expect(await save(base)).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, parentSnapshotId: work.base });
    return { ...work, older: work.base, base };
  }
  /** The next run in the same box: it changes, removes and adds, commits, and drops a stash that no reference names any more. */
  async function deltaSaved(tamper?: (stash: string) => (target: BoxTarget) => BoxTarget) { return deltaOn(await wholeSaved(), tamper); }
  async function deltaOn<Work extends Awaited<ReturnType<typeof wholeSaved>>>(work: Work, tamper?: (stash: string) => (target: BoxTarget) => BoxTarget) {
    const run = await work.start(work.box);
    await fs.writeFile(path.join(work.repo, "code.ts"), "export const answer = 42;\n".repeat(200));
    await git(work.repo, "commit", "-qam", "second");
    await fs.writeFile(path.join(work.repo, "code.ts"), "a change that was stashed and dropped\n");
    await git(work.repo, "stash", "-q"); const stash = await git(work.repo, "rev-parse", "stash@{0}"); await git(work.repo, "stash", "drop", "-q");
    await fs.rm(path.join(work.root, "small.txt")); await fs.writeFile(path.join(work.root, "notes.md"), "new here\n".repeat(500));
    const before = await tree(work.root), saved = await run.save({ allowDelta: true, target: tamper?.(stash) });
    return { ...work, before, stash, delta: saved.snapshotId };
  }
  /** A start that has to fail. Then the run ends and its box stops, as on the server, and the workspace is free for the next one. */
  async function refusedStart(work: Awaited<ReturnType<typeof wholeSaved>>) {
    const boxesNow = async () => (await fs.readdir(boxes.directory)).filter(name => name.startsWith("box-")), before = await boxesNow();
    const error = await work.start().then(() => { throw new Error("the start was not refused"); }, (failure: Error) => failure);
    // Nothing of the save is in the new box, not even a part.
    for (const name of await boxesNow()) if (!before.includes(name)) {
      expect((await fs.readdir(path.join(boxes.directory, name), { recursive: true })).filter(file => /notes\.md|large\.bin|code\.ts/.test(file))).toEqual([]);
    }
    const [run] = await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.nativeIssueId, work.issueId), eq(heartbeatRuns.status, "running"))).returning({ id: heartbeatRuns.id });
    await work.runtime.releaseRunLeases(run!.id, "released", undefined, "stop_and_retain");
    expect(readRemoteWorkspaceAuthority((await work.workspace()).metadata)).toMatchObject({ dirty: false, snapshotId: expect.any(String) });
    return error as Error & { retryable?: boolean };
  }

  it("restores in a new box exactly what was there, unreachable Git objects included", async () => {
    const work = await deltaSaved(), [base, delta] = [await save(work.base), await save(work.delta)];
    expect(delta).toMatchObject({ status: "committed", format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: work.base });
    expect(delta.byteSize!).toBeLessThan(base.byteSize! / 20);
    const next = await work.start();
    expect(next.root).not.toBe(work.root);
    expect(Object.keys(await tree(next.root)).filter(file => !file.includes(".git/"))).toEqual(Object.keys(work.before).filter(file => !file.includes(".git/")));
    const restored = await tree(next.root);
    for (const [file, content] of Object.entries(work.before)) if (!file.includes(".git/") || file.includes(".git/objects/")) expect([file, restored[file]]).toEqual([file, content]);
    const repo = path.join(next.root, "repo");
    expect(await objectNames(repo)).toBe(await objectNames(work.repo));
    expect(await git(repo, "show", `${work.stash}:code.ts`)).toBe("a change that was stashed and dropped");
    expect(await git(repo, "status", "--porcelain")).toBe("");
    // The list has the digest that a whole save of this folder has, and a box made from a delta starts with a whole save.
    const whole = await next.save({ allowDelta: true });
    expect(await save(whole.snapshotId)).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null });
  }, 180_000);

  it("keeps one base for all its deltas, and carries again what was changed or removed once", async () => {
    const work = await wholeSaved(), part = await fs.readFile(path.join(work.root, "part.bin")), size = async (id: string) => (await save(id)).byteSize!;
    const second = await work.start(work.box);
    await fs.rm(path.join(work.root, "part.bin"));
    const without = (await second.save({ allowDelta: true })).snapshotId;
    expect(await size(without)).toBeLessThan(100_000);
    expect(await fs.readFile(listOf(work.root), "utf8")).not.toContain("part.bin");
    const third = await work.start(work.box);
    await fs.writeFile(path.join(work.root, "part.bin"), part);
    const again = (await third.save({ allowDelta: true })).snapshotId;
    expect(await save(again)).toMatchObject({ format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: work.base });
    expect(await size(again)).toBeGreaterThan(part.length);
    // The box is the agent's: it can put the removed file back on the list. The server knows better, and has it saved whole.
    const fourth = await work.start(work.box), list = JSON.parse(await fs.readFile(listOf(work.root), "utf8")) as { files: unknown[] };
    list.files.push(["part.bin", part.length, createHash("sha256").update(part).digest("hex")]);
    await fs.writeFile(listOf(work.root), JSON.stringify(list)); await fs.writeFile(path.join(work.root, "turn"), "4");
    expect(await save((await fourth.save({ allowDelta: true })).snapshotId)).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, status: "committed", metadata: { savesWhole: true } });
    const next = await work.start();
    expect((await fs.readFile(path.join(next.root, "part.bin"))).equals(part)).toBe(true);
  }, 180_000);

  it("saves whole when the box holds another save's list, and when its list says what the base does not have", async () => {
    const work = await wholeSaved(), kept = JSON.parse(await fs.readFile(listOf(work.root), "utf8")) as { files: unknown[] };
    for (const wrong of [{ ...kept, snapshotId: randomUUID() }, { ...kept, manifestDigest: "0".repeat(64) }]) {
      const run = await work.start(work.box);
      await fs.writeFile(listOf(work.root), JSON.stringify(wrong)); await fs.writeFile(path.join(work.root, "turn"), randomUUID());
      expect(await save((await run.save({ allowDelta: true })).snapshotId)).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, status: "committed" });
    }
    // The right names on a wrong list: the box leaves a file out that the base never had. The server finds it and has it saved whole.
    const run = await work.start(work.box), secret = Buffer.from("not in the base\n"), list = JSON.parse(await fs.readFile(listOf(work.root), "utf8")) as { files: unknown[] };
    await fs.writeFile(path.join(work.root, "claimed"), secret);
    list.files.push(["claimed", secret.length, createHash("sha256").update(secret).digest("hex")]);
    await fs.writeFile(listOf(work.root), JSON.stringify(list));
    const saved = await save((await run.save({ allowDelta: true })).snapshotId);
    expect(saved).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, status: "committed", metadata: { savesWhole: true } });
    expect(await fs.readFile(path.join((await work.start()).root, "claimed"), "utf8")).toBe("not in the base\n");
  }, 240_000);

  it("refuses the start when one dropped stash is missing from the delta", async () => {
    // Nothing refers to it, so Git's own check of the restored repository would pass.
    const work = await deltaSaved(stash => changedInTheBox(dropFile(new RegExp(`/objects/${stash.slice(0, 2)}/${stash.slice(2)}$`))));
    const error = await refusedStart(work);
    expect(error.message).toBe("remote_workspace_restore_failed: step=sandbox_restore; remote_workspace_snapshot_delta_invalid");
    expect(error.retryable).toBe(false);
    expect(await save(work.delta)).toMatchObject({ status: "committed" });
  }, 180_000);

  it("saves whole if a repository has no inventory to check at restore", async () => {
    const work = await deltaSaved(stash => changedInTheBox(parts => {
      dropFile(new RegExp(`/objects/${stash.slice(0, 2)}/${stash.slice(2)}$`))(parts);
      parts.notes.git = [];
    }));
    expect(await save(work.delta)).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null });
    expect(await git(path.join((await work.start()).root, "repo"), "show", `${work.stash}:code.ts`)).toBe("a change that was stashed and dropped");
  }, 180_000);

  it("saves whole when a compressed body has the right digest but is shorter than its list says", async () => {
    const work = await deltaSaved(() => changedInTheBox(parts => {
      const entry = parts.list.entries.find(file => file.path === "notes.md")!;
      entry.size = entry.size! + 1;
    }));
    expect(await save(work.delta)).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null });
    expect(await fs.readFile(path.join((await work.start()).root, "notes.md"), "utf8")).toBe("new here\n".repeat(500));
  }, 180_000);

  it("names a base that is missing, damaged or locked, writes nothing, and starts again when the base is back", async () => {
    // The server keeps checked copies for a while. Without them every start reads the store.
    await configureWorkspaceSnapshotArchiveCacheForTests(boxes.storage, { maxBytes: 0, clear: true });
    const work = await deltaSaved(), file = await objectPath(work.base), good = await fs.readFile(file), row = await save(work.base);
    const damaged = Buffer.from(good); damaged[damaged.length - 40]! ^= 1;
    const named = "remote_workspace_restore_failed: step=snapshot_download; remote_workspace_snapshot_base_invalid";
    for (const spoil of [() => fs.rm(file), () => fs.writeFile(file, damaged),
      () => db.update(snapshots).set({ key: { ...(row.key as Record<string, unknown>), ciphertext: "AAAA" } as typeof row.key }).where(eq(snapshots.id, work.base))]) {
      await spoil();
      const error = await refusedStart(work);
      expect(error.message).toBe(named); expect(error.retryable).toBe(false);
      await fs.writeFile(file, good); await db.update(snapshots).set({ key: row.key }).where(eq(snapshots.id, work.base));
    }
    // An outage has its own name and may be tried again. The base is not called invalid for it.
    await fs.rename(file, `${file}.away`); await fs.symlink(file, file);
    const outage = await refusedStart(work);
    expect(outage.message).not.toContain("invalid"); expect(outage.retryable).toBe(true);
    await fs.rm(file); await fs.rename(`${file}.away`, file);
    const own = await objectPath(work.delta), delta = await fs.readFile(own);
    delta[delta.length - 40]! ^= 1; await fs.writeFile(own, delta);
    const broken = await refusedStart(work);
    expect(broken.message).toBe("remote_workspace_restore_failed: step=snapshot_download; remote_workspace_snapshot_delta_invalid");
    delta[delta.length - 40]! ^= 1; await fs.writeFile(own, delta);
    expect(await fs.readFile(path.join((await work.start()).root, "notes.md"), "utf8")).toContain("new here");
    await configureWorkspaceSnapshotArchiveCacheForTests(boxes.storage, { maxBytes: 4 * 1024 ** 3 });
  }, 300_000);

  it("shows both Files views, each file from the save that has it", async () => {
    const work = await deltaSaved(), { companyId } = work, workspaceId = (await work.workspace()).id, ref = { companyId, workspaceId, snapshotId: work.delta };
    const open = createSavedWorkspaceArchiveOpener(db, boxes.storage), archive = await open(ref);
    const content = async (name: string) => { const entry = archive.entry(name)!; return read(await archive.read(entry, 0, entry.size)); };
    expect(archive.entry("large.bin")).toMatchObject({ inBase: true }); expect(archive.entry("notes.md")!.inBase).toBeUndefined();
    for (const name of ["large.bin", "notes.md", "repo/code.ts"]) expect((await content(name)).equals(await fs.readFile(path.join(work.root, name)))).toBe(true);
    // The base's other files are not the chosen save's.
    expect(archive.entry("small.txt")).toBeUndefined();
    archive.close();
    const loaded = await createSavedWorkspaceLoader(db, boxes.storage)(ref);
    try { expect((await tree(loaded.root))["large.bin"]).toBe(work.before["large.bin"]); expect(await tree(loaded.root)).not.toHaveProperty(["small.txt"]); }
    finally { await loaded.cleanup(); }
    // An idle workspace with this save lets the server sleep, as long as its base is on record.
    const idle = async () => (await db.execute<{ idle: boolean }>(sql`select ${sql.raw(passiveRemoteWorkspace("w"))} as idle from execution_workspaces w where w.id = ${workspaceId}`))[0]!.idle;
    // Its box is not the question here, so the workspace has none.
    await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,location}', 'null'::jsonb)` }).where(eq(executionWorkspaces.id, workspaceId));
    await db.update(snapshots).set({ deleteAfter: null, lastError: null }).where(eq(snapshots.id, work.delta));
    expect(await idle()).toBe(true);
    // Without its base the save's own files can still be opened, and no other.
    await fs.rm(await objectPath(work.base));
    const alone = await createSavedWorkspaceArchiveOpener(db, boxes.storage)(ref), notes = alone.entry("notes.md")!, large = alone.entry("large.bin")!;
    expect((await read(await alone.read(notes, 0, notes.size))).toString()).toContain("new here");
    await expect(alone.read(large, 0, large.size)).rejects.toThrow("remote_workspace_snapshot_base_invalid");
    alone.close();
    // A copy that the server checked and still has would do. A server without one refuses.
    await expect(createSavedWorkspaceLoader(db, { ...boxes.storage })(ref)).rejects.toThrow("remote_workspace_snapshot_base_invalid");
  }, 180_000);

  it("shows a folder that is smaller than the save's own notes", async () => {
    const work = await task(), first = await work.start();
    await fs.writeFile(path.join(first.root, "a"), "a"); await first.save({ allowDelta: true });
    const second = await work.start(first.providerLeaseId);
    await fs.writeFile(path.join(first.root, "b"), "b");
    const { snapshotId } = await second.save({ allowDelta: true }), saved = await save(snapshotId);
    expect(saved.format).toBe(DELTA_WORKSPACE_ARCHIVE_FORMAT);
    const loaded = await createSavedWorkspaceLoader(db, boxes.storage)({ companyId: work.companyId, workspaceId: saved.executionWorkspaceId, snapshotId });
    try { expect(await tree(loaded.root)).toEqual(await tree(first.root)); } finally { await loaded.cleanup(); }
  }, 120_000);

  it("opens Changed when the disk fits the peak but not the sum of all stages", async () => {
    const work = await task(), first = await work.start();
    await git(first.root, "init", "-q", "-b", "main");
    await fs.writeFile(path.join(first.root, "a"), randomBytes(2 * 1024 * 1024));
    await first.save({ allowDelta: true });
    const second = await work.start(first.providerLeaseId);
    await fs.writeFile(path.join(second.root, "b"), "b");
    const { snapshotId } = await second.save({ allowDelta: true });
    expect((await save(snapshotId)).format).toBe(DELTA_WORKSPACE_ARCHIVE_FORMAT);
    const changed = (mib: number) => workspaceFileResourceService(db, undefined, { remoteFiles: createRemoteWorkspaceFiles(db, {
      loadSavedWorkspace: createSavedWorkspaceLoader(db, boxes.storage, { limits: { maxEntries: 100, maxScratchBytes: mib * 1024 * 1024 } }),
      openSavedWorkspaceArchive: createSavedWorkspaceArchiveOpener(db, boxes.storage),
    }) }).list(work.issueId, { workspace: "execution", mode: "changed" });
    // Cache, parts and rebuilt archive take just over 6 MiB; the entry allowance is another 1.56 MiB.
    const listed = await changed(9);
    expect(listed).toMatchObject({ state: "available", workspace: { source: { kind: "saved", snapshotId } } });
    expect(listed.items.map(item => item.relativePath)).toEqual(expect.arrayContaining(["a", "b"]));
    expect(await changed(7)).toMatchObject({ state: "unavailable" });
  }, 120_000);

  it.each(["lost base", "damaged save"])("reports workspace_unavailable in Files Changed for a %s", async damage => {
    const work = await task(), first = await work.start();
    await fs.writeFile(path.join(first.root, "a"), "a");
    const base = await first.save({ allowDelta: true }), second = await work.start(first.providerLeaseId);
    await fs.writeFile(path.join(second.root, "b"), "b");
    const { snapshotId } = await second.save({ allowDelta: true });
    expect((await save(snapshotId)).format).toBe(DELTA_WORKSPACE_ARCHIVE_FORMAT);
    if (damage === "lost base") await fs.rm(await objectPath(base.snapshotId));
    else {
      // Damage the body, not the list: only a full read can detect this.
      const file = await objectPath(snapshotId), bytes = await fs.readFile(file);
      bytes[bytes.length - 17]! ^= 1;
      await fs.writeFile(file, bytes);
    }
    const files = workspaceFileResourceService(db, undefined, { remoteFiles: createRemoteWorkspaceFiles(db, {
      loadSavedWorkspace: createSavedWorkspaceLoader(db, boxes.storage),
      openSavedWorkspaceArchive: createSavedWorkspaceArchiveOpener(db, boxes.storage),
    }) });
    expect(await files.list(work.issueId, { workspace: "execution", mode: "changed" })).toMatchObject({
      state: "unavailable", unavailableReason: "workspace_unavailable", items: [],
    });
  }, 120_000);

  it("keeps its own files readable and refuses a start by name if the base receipt loses its key", async () => {
    const work = await deltaSaved(), { companyId } = work, workspaceId = (await work.workspace()).id;
    await db.update(snapshots).set({ key: null }).where(eq(snapshots.id, work.base));
    const error = await refusedStart(work);
    expect(error.message).toBe("remote_workspace_restore_failed: step=snapshot_download; remote_workspace_snapshot_base_invalid");
    expect(error.retryable).toBe(false);
    const archive = await createSavedWorkspaceArchiveOpener(db, boxes.storage)({ companyId, workspaceId, snapshotId: work.delta });
    try {
      const entry = archive.entry("notes.md")!;
      expect((await read(await archive.read(entry, 0, entry.size))).toString()).toContain("new here");
      await expect(archive.read(archive.entry("large.bin")!, 0, 1)).rejects.toThrow("remote_workspace_snapshot_base_invalid");
    } finally { archive.close(); }
  }, 180_000);

  it("keeps its own files readable when the base list is damaged", async () => {
    const work = await deltaSaved(), file = await objectPath(work.base), bytes = await fs.readFile(file);
    bytes[100]! ^= 1;
    await fs.writeFile(file, bytes);
    const archive = await createSavedWorkspaceArchiveOpener(db, boxes.storage)({
      companyId: work.companyId, workspaceId: (await work.workspace()).id, snapshotId: work.delta,
    });
    try {
      const entry = archive.entry("notes.md")!;
      expect((await read(await archive.read(entry, 0, entry.size))).toString()).toContain("new here");
      await expect(archive.read(archive.entry("large.bin")!, 0, 1)).rejects.toThrow("remote_workspace_snapshot_base_invalid");
    } finally { archive.close(); }
  }, 180_000);

  it("saves whole if the base vanishes at the ownership check after upload", async () => {
    const work = await wholeSaved(), run = await work.start(work.box), file = await objectPath(work.base);
    await fs.writeFile(path.join(run.root, "b"), "b");
    const { snapshotId } = await run.save({ allowDelta: true, assertOwned: async () => {
      const [uploaded] = await db.select().from(snapshots).where(and(eq(snapshots.sourceRunId, run.runId), eq(snapshots.status, "uploaded")));
      if (uploaded?.baseSnapshotId === work.base) await fs.rm(file, { force: true });
    } });
    expect(await save(snapshotId)).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, status: "committed" });
    expect(await fs.readFile(path.join((await work.start()).root, "b"), "utf8")).toBe("b");
  }, 180_000);

  it.each(["box", "folder"])("keeps an uploaded delta when its base disappears and the %s is gone", async missing => {
    const work = await wholeSaved(), run = await work.start(work.box);
    await fs.writeFile(path.join(run.root, "b"), "only in the upload");
    const row = async () => (await db.select().from(snapshots).where(eq(snapshots.sourceRunId, run.runId)))[0]!;
    await expect(run.save({ allowDelta: true, assertOwned: async () => {
      if ((await row())?.status === "uploaded") throw new Error("publication interrupted");
    } })).rejects.toThrow("publication interrupted");
    const uploaded = await row(), file = await objectPath(work.base);
    expect(uploaded.format).toBe(DELTA_WORKSPACE_ARCHIVE_FORMAT);
    await fs.rename(file, file + ".away");
    const source = missing === "box" ? path.dirname(path.dirname(run.root)) : run.root;
    await fs.rename(source, source + ".away");
    await expect(run.save({ allowDelta: true })).rejects.toThrow();
    expect(await row()).toMatchObject({ status: "uploaded", baseSnapshotId: work.base, objectKey: uploaded.objectKey });
    await fs.rename(file + ".away", file);
    const { snapshotId } = await run.save({ allowDelta: true });
    expect(await save(snapshotId)).toMatchObject({ status: "committed", baseSnapshotId: work.base, objectKey: uploaded.objectKey });
    expect(await fs.readFile(path.join((await work.start()).root, "b"), "utf8")).toBe("only in the upload");
  }, 180_000);

  it("retries a key file read failure without declaring the base damaged", async () => {
    const work = await deltaSaved();
    // The test store normally uses an in-memory key. A directory in place of its key file gives a real read error.
    const directory = await fs.mkdtemp(path.join(boxes.directory, "key-"));
    const original = process.env.PAPERCLIP_SECRETS_MASTER_KEY, previous = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    try {
      delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
      process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = directory;
      const error = await refusedStart(work);
      expect(error.message).not.toContain("_invalid");
      expect(error.retryable).toBe(true);
    } finally {
      process.env.PAPERCLIP_SECRETS_MASTER_KEY = original!;
      if (previous === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
      else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = previous;
    }
    const restored = (await work.start()).root;
    expect(await fs.readFile(path.join(restored, "notes.md"), "utf8")).toBe("new here\n".repeat(500));
    expect(await objectNames(path.join(restored, "repo"))).toBe(await objectNames(work.repo));
  }, 180_000);

  it("retries an interrupted Git inventory instead of blaming the repository", async () => {
    const work = await deltaSaved(), bin = await fs.mkdtemp(path.join(boxes.directory, "interrupt-"));
    const original = process.env.PATH!;
    // Deliver a real signal only to the inventory command. No exit status or Git output is fabricated.
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
case " $* " in *" --batch-all-objects "*) kill -TERM $$;; esac
PATH=\${PATH#*:}
exec git "$@"
`, { mode: 0o755 });
    try {
      process.env.PATH = bin + path.delimiter + original;
      const error = await refusedStart(work);
      expect(error.message).toContain("step=sandbox_restore");
      expect(error.message).not.toContain("invalid_git_repository");
      expect(error.retryable).toBe(true);
    } finally { process.env.PATH = original; }
    const restored = await work.start();
    expect(await git(path.join(restored.root, "repo"), "show", `${work.stash}:code.ts`)).toBe("a change that was stashed and dropped");
  }, 180_000);

  it("recovers a finished whole upload when the next attempt allows deltas", async () => {
    const work = await wholeSaved(), run = await work.start(work.box);
    await fs.writeFile(path.join(run.root, "b"), "whole");
    // Interrupt the pending-to-uploaded transaction, after the real store has accepted the object.
    await db.execute(sql`alter table execution_workspace_snapshots add constraint interrupt_upload
      check (status <> 'uploaded') not valid`);
    try { await expect(run.save()).rejects.toThrow(); }
    finally { await db.execute(sql`alter table execution_workspace_snapshots drop constraint interrupt_upload`); }
    const [pending] = await db.select().from(snapshots).where(eq(snapshots.sourceRunId, run.runId));
    expect(pending).toMatchObject({ status: "pending", baseSnapshotId: null, metadata: { uploads: [{}] } });
    const [attempt] = pending!.metadata!.uploads as { objectKey: string }[];
    expect((await fs.stat(path.join(boxes.objects, attempt!.objectKey))).isFile()).toBe(true);
    const { snapshotId } = await run.save({ allowDelta: true });
    expect(await save(snapshotId)).toMatchObject({ status: "committed", format: WORKSPACE_ARCHIVE_FORMAT,
      baseSnapshotId: null, objectKey: attempt!.objectKey });
    expect(await fs.readFile(path.join((await work.start()).root, "b"), "utf8")).toBe("whole");
  }, 180_000);

  it("is published after a lost reply, and is saved whole when its base was lost meanwhile", async () => {
    for (const lostBase of [false, true]) {
      const work = await wholeSaved(), run = await work.start(work.box);
      await fs.writeFile(path.join(work.root, "notes.md"), "written before the server went away\n");
      const row = async () => (await db.select().from(snapshots).where(eq(snapshots.sourceRunId, run.runId)))[0];
      await expect(run.save({ allowDelta: true, assertOwned: async () => { if ((await row())?.status === "uploaded") throw new Error("the server went away"); } })).rejects.toThrow("the server went away");
      expect(await row()).toMatchObject({ status: "uploaded", format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: work.base });
      const uploaded = (await row())!, file = path.join(boxes.objects, uploaded.objectKey!);
      if (lostBase) await fs.rm(await objectPath(work.base));
      const { snapshotId } = await run.save({ allowDelta: true });
      expect(snapshotId).toBe(uploaded.id);
      expect(await save(snapshotId)).toMatchObject(lostBase
        ? { status: "committed", format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, metadata: { savesWhole: true, uploads: [{ objectKey: uploaded.objectKey }, {}] } }
        : { status: "committed", format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: work.base, objectKey: uploaded.objectKey });
      // The upload that was refused is still there for cleanup, and no longer the save.
      expect((await fs.stat(file)).isFile()).toBe(true);
      expect(await fs.readFile(path.join((await work.start()).root, "notes.md"), "utf8")).toBe("written before the server went away\n");
    }
  }, 240_000);

  it("is recovered into another workspace as the chosen save alone, or left out when its base is lost", async () => {
    const work = await deltaSaved(), saved = await save(work.delta), workspace = await work.workspace(), runId = randomUUID();
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, saved.sourceRunId!));
    const remote = source!.runnerProfileJson!.remoteWorkspace as Record<string, unknown>, agentId = source!.agentId;
    // What the server records when it has saved the files of a failed run.
    const [action] = await db.insert(issueRecoveryActions).values({ companyId: work.companyId, sourceIssueId: work.issueId, kind: "workspace_restore", ownerType: "board",
      cause: "workspace_restore", fingerprint: randomUUID(), nextAction: "none", evidence: { workspaceRecovery: {
        schema: "paperclip.workspace-recovery.v1", runId: source!.id, status: "recovered", stage: "saving_receipts", attempt: 1, requestIds: [] } } }).returning();
    await db.insert(workspaceOperations).values({ companyId: work.companyId, executionWorkspaceId: workspace.id, heartbeatRunId: source!.id, issueId: work.issueId,
      phase: "workspace_recovery", status: "succeeded", metadata: { storage: "remote_workspace", recoveryActionId: action!.id, snapshotId: saved.id, sha256: saved.sha256,
        generation: saved.generation, leaseId: remote.leaseId, providerLeaseId: remote.providerLeaseId, epoch: remote.epoch } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId: work.companyId, agentId, nativeIssueId: work.issueId, runtimeMode: "native", status: "running" });
    const attach = async (storage: typeof boxes.storage) => { const cwd = await fs.mkdtemp(path.join(boxes.directory, "other-"));
      return { cwd, files: await attachPreservedRemoteWorkspaceSnapshots({ db, storage, companyId: work.companyId, issueId: work.issueId, runId, workspaceId: randomUUID(), sourceRunIds: [source!.id], cwd }) }; };
    const attached = await attach(boxes.storage);
    expect(attached.files).toMatchObject([{ sourceRunId: source!.id }]);
    const files = await tree(path.join(attached.files[0]!.path, "files"));
    expect(files["large.bin"]).toBe(work.before["large.bin"]); expect(files["notes.md"]).toBe(work.before["notes.md"]); expect(files).not.toHaveProperty(["small.txt"]);
    await fs.rm(await objectPath(work.base));
    const without = await attach({ ...boxes.storage });
    expect(without.files).toEqual([]);
    expect(await fs.readdir(path.join(without.cwd, ".paperclip-recovered"))).toEqual([]);
  }, 180_000);

  it("reads a base only for the workspace that made it", async () => {
    const [mine, other] = [await deltaSaved(), await wholeSaved()], ref = await getWorkspaceSnapshot(db, { companyId: mine.companyId, workspaceId: (await mine.workspace()).id, snapshotId: mine.delta });
    const strange = (await getWorkspaceSnapshot(db, { companyId: other.companyId, workspaceId: (await other.workspace()).id, snapshotId: other.base }))!;
    const targetPath = path.join(boxes.directory, `${randomUUID()}.pcws`);
    await expect(loadWorkspaceSnapshotArchive({ storage: boxes.storage, reference: { ...ref!, base: strange }, targetPath })).rejects.toThrow("remote_workspace_snapshot_base_invalid");
    await expect(fs.stat(targetPath)).rejects.toMatchObject({ code: "ENOENT" });
  }, 180_000);

  /** The cleanup worker, switched on, at a time of its own. `beforeGet` is told of each object just before the store reads it. */
  async function cleanUp(at = new Date(), beforeGet?: (key: string) => Promise<void>) {
    const { storage } = boxes, watched = beforeGet ? { ...storage, getObject: async (...read: Parameters<typeof storage.getObject>) => {
      await beforeGet(read[1]);
      return storage.getObject(...read);
    } } : storage;
    const worker = remoteWorkspaceSnapshotRetentionService(db, { storage: watched, mode: "on", now: () => at });
    let result = await worker.tick(); while (result.truncated) result = await worker.tick();
  }
  /** The next save of the same box, whole or not. */
  async function nextSave(work: Awaited<ReturnType<typeof wholeSaved>>, allowDelta: boolean, own?: Buffer) {
    const run = await work.start(work.box);
    await fs.writeFile(path.join(work.root, "turn"), randomUUID());
    if (own) await fs.writeFile(path.join(work.root, "own.bin"), own);
    return (await run.save({ allowDelta })).snapshotId;
  }
  const later = (at: Date | null, ms: number) => new Date(at!.getTime() + ms);
  const states = async (...ids: string[]) => Promise.all(ids.map(async id => (await save(id)).status));
  const stored = async (id: string) => fs.stat(await objectPath(id)).then(file => file.isFile(), () => false);
  /** The base as it was left: with its status, its first deadline and the save that needs it. */
  const heldBy = (delta: string, first: Date) => ({ status: "superseded", deleteAfter: null,
    metadata: { retentionDueAt: first.toISOString(), retentionPin: { kind: "child", snapshotId: delta } } });
  /** Whether another transaction could change this row now. */
  const isFree = async (id: string) => {
    try { await db.transaction(tx => tx.select({ id: snapshots.id }).from(snapshots).where(eq(snapshots.id, id)).for("update", { noWait: true })); return true; }
    catch (error) { if (postgresErrorCode(error) !== "55P03") throw error; return false; }
  };

  describe("as the replacement of an older save", () => {
    it("lets that save go once it restores together with its base, and both are read again under lock", async () => {
      const work = await deltaOn(await wholeSavedTwice()), first = (await save(work.base)).deleteAfter!, older = await save(work.older);
      expect(await save(work.delta)).toMatchObject({ status: "committed", format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: work.base });
      const objects = new Map([[(await save(work.base)).objectKey!, "base"], [(await save(work.delta)).objectKey!, "save"]]), reads: Array<[string, boolean, boolean]> = [];
      // A temporary folder of its own, in which the cleanup must leave nothing.
      const temporary = await fs.mkdtemp(path.join(boxes.directory, "cleanup-"));
      vi.stubEnv("TMPDIR", temporary);
      try {
        await cleanUp(older.deleteAfter!, async key => { if (objects.has(key)) reads.push([objects.get(key)!, await isFree(work.base), await isFree(work.delta)]); });
        expect(await fs.readdir(temporary)).toEqual([]);
      } finally { vi.stubEnv("TMPDIR", undefined); }
      // The older save and the workspace's first, empty one are due. One restore, with both rows free, serves both.
      // Then both objects are read with both rows locked, at each claim and before each deletion.
      const locked = [["base", false, false], ["save", false, false]];
      expect(reads).toEqual([["base", true, true], ["save", true, true], ...locked, ...locked, ...locked, ...locked]);
      expect(await states(older.parentSnapshotId!, work.older, work.base, work.delta)).toEqual(["deleted", "deleted", "superseded", "committed"]);
      expect(await stored(work.older)).toBe(false);
      await cleanUp(later(first, 1));
      expect(await save(work.base)).toMatchObject(heldBy(work.delta, first));
      const next = await work.start();
      expect((await tree(next.root))["large.bin"]).toBe(work.before["large.bin"]); expect((await tree(next.root))["notes.md"]).toBe(work.before["notes.md"]);
    }, 180_000);

    it.each(["a damaged base", "a lost base", "a base whose key doesn't open", "a damaged save", "a dropped stash that is missing"])("proves nothing with %s", async fault => {
      const missing = (stash: string) => changedInTheBox(dropFile(new RegExp(`/objects/${stash.slice(0, 2)}/${stash.slice(2)}$`)));
      const work = await deltaOn(await wholeSavedTwice(), fault === "a dropped stash that is missing" ? missing : undefined);
      const base = await save(work.base), first = base.deleteAfter!, file = await objectPath(fault === "a damaged save" ? work.delta : work.base), good = await fs.readFile(file);
      if (fault === "a lost base") await fs.rm(file);
      if (fault === "a damaged base" || fault === "a damaged save") { const bad = Buffer.from(good); bad[bad.length - 40]! ^= 1; await fs.writeFile(file, bad); }
      if (fault === "a base whose key doesn't open") await db.update(snapshots).set({ key: { ...base.key, ciphertext: "AAAA" } }).where(eq(snapshots.id, base.id));
      const kept = async () => {
        expect(await save(work.older)).toMatchObject({ status: "committed", deleteAfter: null });
        expect(createHash("sha256").update(await fs.readFile(await objectPath(work.older))).digest("hex")).toBe((await save(work.older)).sha256);
        expect(await save(work.base)).toMatchObject(heldBy(work.delta, first));
        expect((await save(work.delta)).status).toBe("committed");
      };
      await cleanUp(later(first, 1)); await kept();
      if (fault === "a dropped stash that is missing") {
        await cleanUp(later(first, 15 * 60_000 + 1)); await kept();
        return;
      }
      // Once both can be read again, the older save goes like any other.
      await fs.writeFile(file, good); await db.update(snapshots).set({ key: base.key }).where(eq(snapshots.id, base.id));
      await cleanUp(later(first, 15 * 60_000 + 1));
      expect(await states(work.older)).toEqual(["superseded"]);
      await cleanUp((await save(work.older)).deleteAfter!);
      expect([await states(work.older, work.base, work.delta), await stored(work.older)]).toEqual([["deleted", "superseded", "committed"], false]);
    }, 180_000);

    it("ends with a damaged base too, once a newer whole save restores", async () => {
      const work = await deltaOn(await wholeSavedTwice()), base = await save(work.base), file = await objectPath(work.base), bytes = await fs.readFile(file);
      bytes[bytes.length - 40]! ^= 1; await fs.writeFile(file, bytes);
      for (const days of [0, 7, 180]) await cleanUp(later(base.deleteAfter, days * DAY));
      expect(await states(work.older, work.base, work.delta)).toEqual(["committed", "superseded", "committed"]);
      const latest = await nextSave(work, false), ids = [work.older, work.base, work.delta];
      await cleanUp(later(base.deleteAfter, 181 * DAY)); await cleanUp((await save(work.older)).deleteAfter!);
      expect(await states(...ids, latest)).toEqual(["deleted", "deleted", "deleted", "committed"]);
      expect(await Promise.all(ids.map(stored))).toEqual([false, false, false]);
      expect((await tree((await work.start()).root))["large.bin"]).toBe(work.before["large.bin"]);
    }, 240_000);

    it.each(["superseded", "delete_requested"])("keeps the %s older save if the base is lost between the restore and the read under lock", async status => {
      const work = await deltaOn(await wholeSavedTwice()), older = await save(work.older), base = await save(work.base), file = await objectPath(work.base), reads: boolean[] = [];
      // The workspace's first, empty save is due before.
      await cleanUp((await save(older.parentSnapshotId!)).deleteAfter!);
      await cleanUp(older.deleteAfter!, async key => {
        if (key !== base.objectKey) return;
        reads.push(await isFree(work.base));
        if (!reads.at(-1) && (await save(work.older)).status === status) await fs.rm(file);
      });
      expect(reads).toEqual(status === "superseded" ? [true, false] : [true, false, false]);
      expect(await save(work.older)).toMatchObject({ status: "committed", deleteAfter: null });
      expect([await stored(work.older), await stored(work.base)]).toEqual([true, false]);
      expect((await save(work.delta)).status).toBe("committed");
    }, 180_000);
  });

  describe("its base", () => {
    const name = (dependent: string, base: string | null) => db.update(snapshots).set({ baseSnapshotId: base }).where(eq(snapshots.id, dependent));
    const refused = (constraint: string) => expect.objectContaining({ cause: expect.objectContaining({ message: constraint }) });

    it.each([true, false])("stays in every state of the save that needs it, and keeps its first deadline (a newer whole save: %s)", async newer => {
      const work = await wholeSaved(), first = await nextSave(work, true), due = new Date(Date.now() + DAY), workspaceId = (await work.workspace()).id;
      // Cleanup workers from before the base's own column keep it for this entry.
      expect((await save(first)).metadata).toMatchObject({ importedWorkspaceChildren: [{ workspaceId, snapshotId: work.base }] });
      // Only the base's own deadline is due. One other save names the base, and there is a newer save that could replace it, or none.
      const { generation } = await save(newer ? await nextSave(work, false) : first);
      const { id: delta } = await beginWorkspaceSnapshot(db, { companyId: work.companyId, workspaceId, operationId: randomUUID(), parentSnapshotId: first, generation: generation + 1, epoch: 1 });
      await name(delta, work.base);
      await db.update(snapshots).set({ status: "deleted" }).where(eq(snapshots.id, first));
      await db.update(snapshots).set({ status: "superseded", deleteAfter: due }).where(eq(snapshots.id, work.base));
      for (const status of ["pending", "uploaded", "committed", "superseded", "delete_requested"] as const) {
        await db.update(snapshots).set({ status, deleteAfter: later(due, DAY) }).where(eq(snapshots.id, delta));
        await cleanUp(later(due, 1));
        expect(await save(work.base), status).toMatchObject(heldBy(delta, due));
        for (const claim of ["delete_requested", "deleted"] as const) {
          await expect(db.update(snapshots).set({ status: claim }).where(eq(snapshots.id, work.base))).rejects.toEqual(refused("remote_workspace_snapshot_base_in_use"));
        }
      }
      await db.update(snapshots).set({ status: "deleted" }).where(eq(snapshots.id, delta));
      await cleanUp(later(due, 1));
      // Without a newer save it is the only one that is left.
      expect([await states(work.base), await stored(work.base)]).toEqual(newer ? [["deleted"], false] : [["committed"], true]);
    }, 180_000);

    it("goes by its first deadline once the last save that needs it is gone, and that save goes once a newer one restores", async () => {
      const work = await wholeSaved(), delta = await nextSave(work, true), first = (await save(work.base)).deleteAfter!;
      expect(await save(delta)).toMatchObject({ status: "committed", format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: work.base });
      // Just after the base's first deadline, and again. Only the save that needs it is newer.
      for (const minute of [1, 2]) {
        await cleanUp(later(first, minute * 60_000));
        expect(await save(work.base)).toMatchObject(heldBy(delta, first));
        expect([await states(delta), await stored(work.base), await stored(delta)]).toEqual([["committed"], true, true]);
      }
      const latest = await nextSave(work, false);
      for (const days of [10, 20]) {
        await cleanUp(later(first, days * DAY));
        expect([await states(work.base, delta, latest), await stored(work.base), await stored(delta)]).toEqual([["deleted", "deleted", "committed"], false, false]);
      }
      expect(await tree((await work.start()).root)).toMatchObject({ turn: (await tree(work.root)).turn, "large.bin": (await tree(work.root))["large.bin"] });
    }, 180_000);

    it("stays with a replaced save that still needs it, however old it is, and goes with it", async () => {
      const work = await wholeSaved(), delta = await nextSave(work, true), next = await nextSave(work, false);
      const hour = 3_600_000, now = Date.now(), grace = 48 * hour, all = [work.base, delta, next];
      // The base was replaced three days ago, and its last delta one hour ago. A newer whole save is current.
      await db.update(snapshots).set({ status: "superseded", deleteAfter: new Date(now - 72 * hour + grace) }).where(eq(snapshots.id, work.base));
      await db.update(snapshots).set({ status: "superseded", deleteAfter: new Date(now - hour + grace) }).where(eq(snapshots.id, delta));
      await cleanUp(new Date(now));
      expect([await states(...all), await stored(work.base)]).toEqual([["superseded", "superseded", "committed"], true]);
      await cleanUp(new Date(now - hour + grace + 1));
      expect([await states(...all), await stored(work.base)]).toEqual([["deleted", "deleted", "committed"], false]);
      expect((await fs.readFile(path.join((await work.start()).root, "large.bin"))).equals(await fs.readFile(path.join(work.root, "large.bin")))).toBe(true);
    }, 180_000);

    /** The save that the next run makes is whole, and is the base of the one after it. */
    async function startsOver(work: Awaited<ReturnType<typeof wholeSaved>>) {
      const whole = await nextSave(work, true);
      expect(await save(whole)).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, status: "committed" });
      expect((await save(whole)).metadata).not.toHaveProperty("savesWhole");
      expect(await save(await nextSave(work, true))).toMatchObject({ format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: whole });
    }
    const needs = async (id: string, base: string) => expect(await save(id)).toMatchObject({ format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: base, status: "committed" });

    it("takes no new save once it is seven days old", async () => {
      const work = await wholeSaved(), aged = (ms: number) => db.update(snapshots).set({ createdAt: new Date(Date.now() - ms) }).where(eq(snapshots.id, work.base));
      await aged(7 * DAY - 3_600_000); await needs(await nextSave(work, true), work.base);
      await aged(7 * DAY); await startsOver(work);
    }, 180_000);

    it("takes no new save after one that is more than half as large", async () => {
      const work = await wholeSaved(), size = (await save(work.base)).byteSize!, large = await nextSave(work, true, randomBytes(Math.ceil(size / 2)));
      await needs(large, work.base); await startsOver(work);
    }, 180_000);

    it("takes no new save once the saves on it have carried as much as it holds, the deleted ones counted too", async () => {
      const work = await wholeSaved(), size = (await save(work.base)).byteSize!, third = () => randomBytes(Math.ceil(size * 0.35)), saves: string[] = [];
      for (let index = 0; index < 3; index++) {
        saves.push(await nextSave(work, true, third()));
        await needs(saves[index]!, work.base);
        if (index === 1) {
          await cleanUp((await save(saves[0]!)).deleteAfter!);
          expect([await states(saves[0]!), await stored(saves[0]!)]).toEqual([["deleted"], false]);
        }
      }
      await startsOver(work);
    }, 240_000);

    /** A committed whole save, and reservations of later saves of the same workspace. */
    async function pair() {
      const kept = await task(), run = await kept.start(), base = (await run.save()).snapshotId;
      const { id: workspaceId } = await kept.workspace(), { generation } = await save(base);
      const reserve = async (offset = 1) => (await beginWorkspaceSnapshot(db, { companyId: kept.companyId, workspaceId,
        operationId: randomUUID(), parentSnapshotId: base, generation: generation + 10 + offset, epoch: 1 })).id;
      return { base, reserve };
    }

    it("is a whole, committed save of the same workspace, chosen once", async () => {
      const mine = await pair(), other = await pair();
      const dependent = await mine.reserve();
      await expect(name(dependent, other.base)).rejects.toEqual(refused("remote_workspace_snapshot_base_unavailable"));
      await expect(name(dependent, randomUUID())).rejects.toEqual(refused("remote_workspace_snapshot_base_unavailable"));
      await name(dependent, mine.base);
      const second = await mine.reserve(2);
      await expect(name(second, dependent)).rejects.toEqual(refused("remote_workspace_snapshot_base_unavailable"));
      await db.update(snapshots).set({ status: "committed" }).where(eq(snapshots.id, dependent));
      // A committed save can't drop its base, and a save that needs a base is never one itself.
      await expect(name(dependent, null)).rejects.toEqual(refused("remote_workspace_snapshot_base_fixed"));
      await expect(name(second, dependent)).rejects.toEqual(refused("remote_workspace_snapshot_base_unavailable"));
      // An unfinished one may start over as a whole save. Then it no longer holds the base.
      await name(second, mine.base);
      await name(second, null);
      await db.update(snapshots).set({ status: "deleted" }).where(eq(snapshots.id, dependent));
      await db.update(snapshots).set({ status: "delete_requested" }).where(eq(snapshots.id, mine.base));
      await expect(name(second, mine.base)).rejects.toEqual(refused("remote_workspace_snapshot_base_unavailable"));
    }, 120_000);

    const waits = async (work: Promise<unknown>) => {
      for (;;) {
        const [row] = await db.execute<{ waiting: boolean }>(sql`select exists (select 1 from pg_stat_activity
          where wait_event_type = 'Lock' and query like '%execution_workspace_snapshots%') as waiting`);
        if (row?.waiting) return;
        if (await Promise.race([work.then(() => true, () => true), new Promise(resolve => setImmediate(() => resolve(false)))])) return;
      }
    };

    it("saves whole and leaves the claim alone if cleanup wins the reservation race", async () => {
      const work = await task(), first = await work.start();
      await fs.writeFile(path.join(first.root, "a"), "a");
      const base = await first.save({ allowDelta: true }), second = await work.start(first.providerLeaseId);
      await fs.writeFile(path.join(second.root, "b"), "b");
      let saving!: ReturnType<typeof second.save>;
      await db.transaction(async tx => {
        await tx.update(snapshots).set({ status: "delete_requested" }).where(eq(snapshots.id, base.snapshotId));
        saving = second.save({ allowDelta: true });
        await waits(saving);
      });
      const { snapshotId } = await saving;
      expect(await save(snapshotId)).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, status: "committed" });
      expect((await save(base.snapshotId)).status).toBe("delete_requested");
      expect(await fs.readFile(path.join((await work.start()).root, "a"), "utf8")).toBe("a");
    }, 120_000);

    it("is either named or deleted when both happen at once", async () => {
      const pinFirst = await pair(), dependent = await pinFirst.reserve();
      let deletion!: Promise<unknown>;
      await db.transaction(async tx => {
        await tx.update(snapshots).set({ baseSnapshotId: pinFirst.base }).where(eq(snapshots.id, dependent));
        deletion = db.update(snapshots).set({ status: "delete_requested" }).where(eq(snapshots.id, pinFirst.base)).then(() => "deleted", error => error);
        await waits(deletion);
      });
      expect(await deletion).toEqual(refused("remote_workspace_snapshot_base_in_use"));

      const deleteFirst = await pair(), late = await deleteFirst.reserve();
      let pin!: Promise<unknown>;
      await db.transaction(async tx => {
        await tx.update(snapshots).set({ status: "delete_requested" }).where(eq(snapshots.id, deleteFirst.base));
        pin = name(late, deleteFirst.base).then(() => "named", error => error);
        await waits(pin);
      });
      expect(await pin).toEqual(refused("remote_workspace_snapshot_base_unavailable"));
    }, 120_000);
  });
});
