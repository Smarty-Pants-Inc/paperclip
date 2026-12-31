// test-budget:allow-standalone-db: a save that needs its base needs the real ledger, its triggers, the object store and both sandbox scripts together.
import { execFile } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { executionWorkspaces, executionWorkspaceSnapshots as snapshots, heartbeatRuns, issueRecoveryActions, workspaceOperations } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { baseListPath, captureAgainstBase, sandboxedTasks, UNPUBLISHED } from "../__tests__/helpers/sandboxed-workspace-tasks.js";
import { readCurrentControllerProcessStamp } from "./controller-process-identity.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "./recovery/ownership-invariant-report.js";
import { OWNABLE_KINDS } from "./recovery/ownership-registry.js";
import { workspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { COMPRESSED_WORKSPACE_ARCHIVE_FORMAT, DELTA_WORKSPACE_ARCHIVE_FORMAT, WORKSPACE_ARCHIVE_FORMAT } from "./remote-workspace-archive-io.js";
import { passiveRemoteWorkspace } from "./remote-workspace-idle-proof.js";
import { createRemoteWorkspaceFiles } from "./remote-workspace-files.js";
import { workspaceFileResourceService } from "./workspace-file-resources.js";
import { createSavedWorkspaceArchiveOpener } from "./saved-workspace-archive.js";
import { attachPreservedRemoteWorkspaceSnapshots } from "./remote-workspace-recovery-attachments.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { beginWorkspaceSnapshot, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "./remote-workspace-snapshot-storage.js";
import { createSavedWorkspaceLoader } from "./remote-workspaces.js";

const exec = promisify(execFile), DAY = 86_400_000;
const BASE_INVALID = /^remote_workspace_snapshot_base_invalid$/, DELTA_INVALID = /^remote_workspace_snapshot_delta_invalid$/;
const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-c", "user.name=T", "-c", "user.email=t@example.invalid", "-c", "gc.auto=0", "-C", cwd, ...args])).stdout.trim();
const objectNames = (repo: string) => git(repo, "cat-file", "--batch-all-objects", "--batch-check=%(objectname)");
const read = async (stream: AsyncIterable<Buffer>) => { const parts: Buffer[] = []; for await (const part of stream) parts.push(part); return Buffer.concat(parts); };
const flip = (bytes: Buffer, at: number) => { const bad = Buffer.from(bytes); bad[at < 0 ? bad.length + at : at]! ^= 1; return bad; };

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
type Parts = { list: { entries: Array<{ path: string; type: string; mode?: number; size?: number; sha256?: string }> }; rows: Row[]; notes: Record<string, unknown> };
/** Opens an archive that needs a base, lets `change` alter it, and writes it again in good order. */
const rewrite = (change: (parts: Parts) => void) => async (file: string) => {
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
  await fs.writeFile(file, Buffer.concat([Buffer.from("PCWS3\n"), number(listed.length), listed, rows, number(noted.length), noted, ...parts.rows.map(row => row.body)]));
};
const fileAt = (parts: Parts, match: RegExp) => {
  const files = parts.list.entries.filter(entry => entry.type === "file"), index = files.findIndex(entry => match.test(entry.path));
  expect(index).toBeGreaterThanOrEqual(0);
  return { index, entry: files[index]! };
};
const dropFile = (match: RegExp) => (parts: Parts) => {
  const { index, entry } = fileAt(parts, match);
  parts.rows.splice(index, 1); parts.list.entries.splice(parts.list.entries.indexOf(entry), 1);
};
/** How a stored save begins: a mark of seven bytes and the nonce of its encryption. */
const STORED_HEADER = 7 + 12;
const objectFile = (name: string) => new RegExp(`/objects/${name.slice(0, 2)}/${name.slice(2)}$`);

describe("a save that leaves out what the workspace's last whole save has", () => {
  const boxes = sandboxedTasks("delta-save-"), { task, save, object, store, requests, refuse } = boxes;
  let db: typeof boxes.db;
  beforeAll(() => { ({ db } = boxes); });
  const files = () => workspaceFileResourceService(db, undefined, { remoteFiles: createRemoteWorkspaceFiles(db, {
    loadSavedWorkspace: createSavedWorkspaceLoader(db, boxes.storage), openSavedWorkspaceArchive: createSavedWorkspaceArchiveOpener(db, boxes.storage) }) });
  const rowOf = async (runId: string) => (await db.select().from(snapshots).where(eq(snapshots.sourceRunId, runId)))[0]!;

  /** A task with one whole save: a repository, a large file and a small one. No product code compresses a save yet, so for that the box does. */
  async function wholeSaved(options: { compress?: boolean } = {}) {
    const work = await task(), run = await work.start(), repo = path.join(run.root, "repo");
    await fs.mkdir(repo); await git(repo, "init", "-q", "-b", "main");
    await fs.writeFile(path.join(repo, "code.ts"), "export const answer = 41;\n".repeat(200));
    await git(repo, "add", "."); await git(repo, "commit", "-qm", "first");
    await fs.writeFile(path.join(run.root, "large.bin"), randomBytes(3 * 1024 * 1024));
    await fs.writeFile(path.join(run.root, "even.log"), "the same line again\n".repeat(100_000));
    await fs.writeFile(path.join(run.root, "small.txt"), "only in the first save\n");
    const base = await run.save(options.compress ? { handsOver: archivePath => workspaceArchive({ kind: "capture", cwd: run.root, archivePath, compressFiles: true }) } : {});
    expect(await save(base.snapshotId)).toMatchObject({ format: options.compress ? COMPRESSED_WORKSPACE_ARCHIVE_FORMAT : WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null });
    return { ...work, base: base.snapshotId, box: run.providerLeaseId, root: run.root, repo };
  }
  type Work = Awaited<ReturnType<typeof wholeSaved>>;
  /** The next run in the same box: it changes, removes and adds, commits, and drops a stash that no reference names any more. */
  async function changed(work: Work) {
    const run = await work.start(work.box);
    await fs.writeFile(path.join(work.repo, "code.ts"), "export const answer = 42;\n".repeat(200));
    await git(work.repo, "commit", "-qam", "second");
    await fs.writeFile(path.join(work.repo, "code.ts"), "a change that was stashed and dropped\n");
    await git(work.repo, "stash", "-q"); const stash = await git(work.repo, "rev-parse", "stash@{0}"); await git(work.repo, "stash", "drop", "-q");
    await fs.rm(path.join(work.root, "small.txt")); await fs.writeFile(path.join(work.root, "notes.md"), "new here\n".repeat(500));
    return { ...work, run, stash, before: await tree(work.root) };
  }
  async function deltaSaved(options: { compress?: boolean; change?: (stash: string) => (parts: Parts) => void } = {}) {
    const work = await changed(await wholeSaved(options));
    const delta = await work.run.saveAgainstBase(options.change ? { change: rewrite(options.change(work.stash)) } : {});
    expect(await save(delta)).toMatchObject({ status: "committed", format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: work.base });
    return { ...work, delta };
  }
  /** The next save of the same box, after one small change. */
  async function nextSave(work: Work, how: "whole" | "against its base" = "whole") {
    const run = await work.start(work.box);
    await fs.writeFile(path.join(work.root, "turn"), randomUUID());
    return how === "whole" ? (await run.save()).snapshotId : run.saveAgainstBase();
  }
  /** A start that has to fail. Then the run ends and its box stops, as on the server, and the workspace is free for the next one. */
  async function refusedStart(work: Work) {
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

  it.each([["an ordinary", false], ["a compressed", true]] as const)("restores in a new box exactly what was there, with %s base, unreachable Git objects included", async (_, compress) => {
    const work = await deltaSaved({ compress }), [base, delta] = [await save(work.base), await save(work.delta)];
    expect(delta.byteSize!).toBeLessThan(base.byteSize! / 20);
    const next = await work.start();
    expect(next.root).not.toBe(work.root);
    const restored = await tree(next.root);
    expect(Object.keys(restored).filter(file => !file.includes(".git/"))).toEqual(Object.keys(work.before).filter(file => !file.includes(".git/")));
    for (const [file, content] of Object.entries(work.before)) if (!file.includes(".git/") || file.includes(".git/objects/")) expect([file, restored[file]]).toEqual([file, content]);
    const repo = path.join(next.root, "repo");
    expect(await objectNames(repo)).toBe(await objectNames(work.repo));
    expect(await git(repo, "show", `${work.stash}:code.ts`)).toBe("a change that was stashed and dropped");
    expect(await git(repo, "status", "--porcelain")).toBe("");
    // With the setting off, what is saved next is whole.
    expect(await save((await next.save()).snapshotId)).toMatchObject({ status: "committed", format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null });
  }, 180_000);

  it("carries again what was changed or removed once, and is refused if the box takes it from the base", async () => {
    const work = await wholeSaved(), large = await fs.readFile(path.join(work.root, "large.bin")), listPath = baseListPath(work.root);
    const second = await work.start(work.box);
    await fs.rm(path.join(work.root, "large.bin"));
    expect((await save(await second.saveAgainstBase())).byteSize!).toBeLessThan(100_000);
    expect(await fs.readFile(listPath, "utf8")).not.toContain("large.bin");
    const third = await work.start(work.box);
    await fs.writeFile(path.join(work.root, "large.bin"), large);
    const again = await save(await third.saveAgainstBase());
    expect(again).toMatchObject({ status: "committed", format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: work.base });
    expect(again.byteSize!).toBeGreaterThan(large.length);
    // The box is the agent's: it can put the removed file back on the list. The server knows better.
    const fourth = await work.start(work.box), list = JSON.parse(await fs.readFile(listPath, "utf8")) as { files: unknown[] };
    list.files.push(["large.bin", large.length, createHash("sha256").update(large).digest("hex")]);
    await fs.writeFile(listPath, JSON.stringify(list));
    await expect(fourth.saveAgainstBase()).rejects.toThrow(DELTA_INVALID);
  }, 180_000);

  it("is whole when the box holds another save's list", async () => {
    const folder = await fs.mkdtemp(path.join(boxes.directory, "list-")), listPath = baseListPath(folder), snapshotId = randomUUID();
    await fs.writeFile(path.join(folder, "a"), "a");
    const file = () => path.join(boxes.directory, `${randomUUID()}.pcws`), archivePath = file(), countsPath = file();
    const { manifestDigest } = await workspaceArchive({ kind: "capture", cwd: folder, archivePath, countsPath });
    const delta = async (base: { snapshotId: string; manifestDigest: string } | null) => (await workspaceArchive({ kind: "rebuild", archivePath, outputPath: file(),
      expectedManifestDigest: manifestDigest, delta: { saveId: snapshotId, base, listPath, countsPath, overBytes: 0, upToBytes: Infinity } })).schema;
    expect(await delta(null)).toBe(WORKSPACE_ARCHIVE_FORMAT);
    expect(await delta({ snapshotId, manifestDigest })).toBe(DELTA_WORKSPACE_ARCHIVE_FORMAT);
    expect(await delta({ snapshotId: randomUUID(), manifestDigest })).toBe(WORKSPACE_ARCHIVE_FORMAT);
    expect(await delta({ snapshotId, manifestDigest: "0".repeat(64) })).toBe(WORKSPACE_ARCHIVE_FORMAT);
  });

  it("is refused by name when a sandbox hands it over by itself, before anything is stored", async () => {
    const work = await changed(await wholeSaved()), base = await save(work.base), written = requests("PUT");
    await expect(work.run.save({ handsOver: archivePath => captureAgainstBase({ db, storage: boxes.storage, base, folder: work.root, archivePath, snapshotId: randomUUID() }) }))
      .rejects.toThrow(BASE_INVALID);
    expect(requests("PUT")).toBe(written);
    const refused = await rowOf(work.run.runId);
    expect(refused).toMatchObject({ status: "pending", objectKey: null, baseSnapshotId: null });
    expect(refused.metadata ?? {}).not.toHaveProperty("uploads");
    expect(readRemoteWorkspaceAuthority((await work.workspace()).metadata)).toMatchObject({ dirty: true, snapshotId: work.base });
  }, 180_000);

  // What the upload checks for a row that names its base.
  it.each<[string, RegExp, (work: Work & { stash: string }) => (archivePath: string) => Promise<void>]>([
    ["the archive names another base", DELTA_INVALID, () => rewrite(parts => { (parts.notes.base as Record<string, unknown>).snapshotId = randomUUID(); })],
    ["the base is lost", BASE_INVALID, work => async () => (await object(work.base)).remove()],
    ["the base has no key on record", BASE_INVALID, work => async () => { await db.update(snapshots).set({ key: null }).where(eq(snapshots.id, work.base)); }],
    ["a file is neither in the archive nor in the base", DELTA_INVALID, () => rewrite(parts => { parts.rows[fileAt(parts, /^notes\.md$/).index] = { how: 2, body: Buffer.alloc(0) }; })],
    ["a file is shorter than its list says", DELTA_INVALID, () => rewrite(parts => { fileAt(parts, /^notes\.md$/).entry.size! += 1; })],
    ["a repository has no count of its Git objects", DELTA_INVALID, work => rewrite(parts => { dropFile(objectFile(work.stash))(parts); parts.notes.git = []; })],
    ["it expands to more than the server allows", /^remote_workspace_snapshot_expanded_too_large$/, () => rewrite(parts => { fileAt(parts, /^notes\.md$/).entry.size = 32 * 1024 ** 3; })],
  ])("stores nothing and names the refusal when %s", async (_, refusal, change) => {
    const work = await changed(await wholeSaved()), written = requests("PUT");
    await expect(work.run.saveAgainstBase({ change: change(work) })).rejects.toThrow(refusal);
    expect(requests("PUT")).toBe(written);
    const refused = await rowOf(work.run.runId);
    expect(refused).toMatchObject({ status: "pending", objectKey: null, baseSnapshotId: work.base });
    expect(refused.metadata ?? {}).not.toHaveProperty("uploads");
  }, 180_000);

  // The save's row has the sum of the whole folder, made in the sandbox. What the store gives back is another folder, in good order in itself.
  it.each<[string, (parts: Parts) => void]>([
    ["a file has other rights", parts => { fileAt(parts, /^notes\.md$/).entry.mode = 0o755; }],
    ["a file has become a folder", parts => { const { index, entry } = fileAt(parts, /^notes\.md$/); parts.rows.splice(index, 1); entry.type = "directory"; delete entry.size; delete entry.sha256; }],
    ["a file that only the save had is missing", dropFile(/^notes\.md$/)],
    ["a file that comes from the base is missing", dropFile(/^large\.bin$/)],
  ])("refuses the start when %s, by the sum of the whole folder", async (_, change) => {
    const work = await changed(await wholeSaved()); let sum = "";
    const delta = await work.run.saveAgainstBase({ change: async file => {
      const bytes = await fs.readFile(file); sum = createHash("sha256").update(bytes.subarray(10, 10 + bytes.readUInt32BE(6))).digest("hex");
      await rewrite(change)(file);
    } });
    expect((await save(delta)).manifestDigest).not.toBe(sum);
    // Without the right sum on the row this other folder opens: nothing else would notice.
    const reference = (await getWorkspaceSnapshot(db, { companyId: work.companyId, workspaceId: (await work.workspace()).id, snapshotId: delta }))!;
    await loadWorkspaceSnapshotArchive({ storage: boxes.server(), reference, targetPath: path.join(boxes.directory, `${randomUUID()}.pcws`) });
    await db.update(snapshots).set({ manifestDigest: sum }).where(eq(snapshots.id, delta)); boxes.restart();
    expect((await refusedStart(work)).message).toContain("remote_workspace_snapshot_delta_invalid");
    expect(await save(delta)).toMatchObject({ status: "committed", baseSnapshotId: work.base });
  }, 180_000);

  it("refuses the start when one dropped stash is missing from the save", async () => {
    // Nothing refers to it, so Git's own check of the restored repository would pass.
    const work = await deltaSaved({ change: stash => dropFile(objectFile(stash)) });
    const error = await refusedStart(work);
    expect(error.message).toBe("remote_workspace_restore_failed: step=sandbox_restore; remote_workspace_snapshot_delta_invalid");
    expect(error.retryable).toBe(false);
    expect(await save(work.delta)).toMatchObject({ status: "committed" });
  }, 180_000);

  it("names a base that is missing, damaged or locked, writes nothing, and starts again when the base is back", async () => {
    const work = await deltaSaved(), base = await object(work.base), good = await base.read(), row = await save(work.base);
    const named = "remote_workspace_restore_failed: step=snapshot_download; remote_workspace_snapshot_base_invalid";
    for (const spoil of [() => base.remove(), () => base.write(flip(good, -40)),
      () => db.update(snapshots).set({ key: { ...row.key!, ciphertext: "AAAA" } }).where(eq(snapshots.id, work.base)),
      () => db.update(snapshots).set({ key: null }).where(eq(snapshots.id, work.base))]) {
      await spoil();
      const error = await refusedStart(work);
      expect(error.message).toBe(named); expect(error.retryable).toBe(false);
      await base.write(good); await db.update(snapshots).set({ key: row.key }).where(eq(snapshots.id, work.base));
    }
    // A store that answers with an error has its own name, and the start may be tried again. The base is not called invalid for it.
    store.beforeGet = async key => { if (key === row.objectKey) refuse(); };
    const outage = await refusedStart(work);
    expect(outage.message).not.toContain("invalid"); expect(outage.retryable).toBe(true);
    store.beforeGet = undefined;
    // The save's own object. A save that is refused for its base is named after the base, so the base is good here.
    const own = await object(work.delta), whole = await own.read();
    for (const spoil of [() => own.write(flip(whole, -40)), () => own.write(whole.subarray(0, -1)), () => own.remove()]) {
      await spoil(); boxes.restart();
      const broken = await refusedStart(work);
      expect(broken.message).toBe("remote_workspace_restore_failed: step=snapshot_download; remote_workspace_snapshot_delta_invalid");
      expect(broken.retryable).toBe(false);
      await own.write(whole);
    }
    expect(await fs.readFile(path.join((await work.start()).root, "notes.md"), "utf8")).toContain("new here");
  }, 300_000);

  it("shows both Files views, each file from the save that has it", async () => {
    const work = await deltaSaved({ compress: true }), { companyId } = work, workspaceId = (await work.workspace()).id, ref = { companyId, workspaceId, snapshotId: work.delta };
    const archive = await createSavedWorkspaceArchiveOpener(db, boxes.storage)(ref);
    const content = async (name: string) => { const entry = archive.entry(name)!; return read(await archive.read(entry, 0, entry.size)); };
    expect(archive.entry("large.bin")).toMatchObject({ inBase: true }); expect(archive.entry("notes.md")!.inBase).toBeUndefined();
    // One stored as it is and one compressed, both in the base; two that the save carries.
    for (const name of ["large.bin", "even.log", "notes.md", "repo/code.ts"]) expect((await content(name)).equals(await fs.readFile(path.join(work.root, name))), name).toBe(true);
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
    const { key } = await save(work.base);
    await db.update(snapshots).set({ key: null }).where(eq(snapshots.id, work.base));
    expect(await idle()).toBe(false);
    await db.update(snapshots).set({ key }).where(eq(snapshots.id, work.base));
    // A copy that the server checked and still has would do. A server without one refuses.
    await (await object(work.base)).remove();
    await expect(createSavedWorkspaceLoader(db, boxes.server())(ref)).rejects.toThrow(BASE_INVALID);
  }, 180_000);

  it.each<[string, (work: Work) => Promise<unknown>]>([
    ["is lost", async work => (await object(work.base)).remove()],
    ["has no key on record", work => db.update(snapshots).set({ key: null }).where(eq(snapshots.id, work.base))],
    ["has a damaged list", async work => { const base = await object(work.base); await base.write(flip(await base.read(), 100)); }],
  ])("keeps its own files readable when its base %s, and opens no other", async (_, spoil) => {
    const work = await deltaSaved(); await spoil(work);
    const archive = await createSavedWorkspaceArchiveOpener(db, boxes.storage)({ companyId: work.companyId, workspaceId: (await work.workspace()).id, snapshotId: work.delta });
    try {
      const notes = archive.entry("notes.md")!, large = archive.entry("large.bin")!;
      expect((await read(await archive.read(notes, 0, notes.size))).toString()).toContain("new here");
      await expect(archive.read(large, 0, large.size)).rejects.toThrow(BASE_INVALID);
    } finally { archive.close(); }
    expect(await files().readContent(work.issueId, { workspace: "execution", path: "notes.md" })).toMatchObject({ content: { data: "new here\n".repeat(500) } });
    await expect(files().readContent(work.issueId, { workspace: "execution", path: "even.log" })).rejects.toMatchObject({ status: 422, details: { code: "workspace_unavailable" } });
  }, 180_000);

  /** A Git folder with one large file, and a next save that carries only the few bytes of another. */
  async function smallDelta() {
    const work = await task(), first = await work.start();
    await git(first.root, "init", "-q", "-b", "main");
    await fs.writeFile(path.join(first.root, "a"), randomBytes(2 * 1024 * 1024));
    const base = (await first.save()).snapshotId, second = await work.start(first.providerLeaseId);
    await fs.writeFile(path.join(second.root, "b"), "b");
    const snapshotId = await second.saveAgainstBase();
    expect((await save(snapshotId)).format).toBe(DELTA_WORKSPACE_ARCHIVE_FORMAT);
    return { ...work, base, snapshotId };
  }

  it("opens Changed when the disk fits the peak but not the sum of all stages", async () => {
    const work = await smallDelta();
    const list = (mib: number) => workspaceFileResourceService(db, undefined, { remoteFiles: createRemoteWorkspaceFiles(db, {
      loadSavedWorkspace: createSavedWorkspaceLoader(db, boxes.storage, { limits: { maxEntries: 100, maxScratchBytes: mib * 1024 * 1024 } }),
      openSavedWorkspaceArchive: createSavedWorkspaceArchiveOpener(db, boxes.storage),
    }) }).list(work.issueId, { workspace: "execution", mode: "changed" });
    // Cache, parts and rebuilt archive take just over 6 MiB; the entry allowance is another 1.56 MiB.
    const listed = await list(9);
    expect(listed).toMatchObject({ state: "available", workspace: { source: { kind: "saved", snapshotId: work.snapshotId } } });
    expect(listed.items.map(item => item.relativePath)).toEqual(expect.arrayContaining(["a", "b"]));
    expect(await list(7)).toMatchObject({ state: "unavailable" });
  }, 120_000);

  it("shows a folder that is smaller than the save's own notes", async () => {
    const work = await task(), first = await work.start();
    await fs.writeFile(path.join(first.root, "a"), "a"); await first.save();
    const second = await work.start(first.providerLeaseId);
    await fs.writeFile(path.join(first.root, "b"), "b");
    const snapshotId = await second.saveAgainstBase(), saved = await save(snapshotId);
    expect(saved.format).toBe(DELTA_WORKSPACE_ARCHIVE_FORMAT);
    const loaded = await createSavedWorkspaceLoader(db, boxes.storage)({ companyId: work.companyId, workspaceId: saved.executionWorkspaceId, snapshotId });
    try { expect(await tree(loaded.root)).toEqual(await tree(first.root)); } finally { await loaded.cleanup(); }
  }, 120_000);

  it.each<[string, RegExp, boolean, (work: { base: string; snapshotId: string }) => Promise<unknown>]>([
    ["the base is lost", BASE_INVALID, true, async work => (await object(work.base)).remove()],
    // The store has nothing of the next range then, and says so in another way than for a lost object.
    ["the base ends after its header", BASE_INVALID, true, async work => { const base = await object(work.base); await base.write((await base.read()).subarray(0, STORED_HEADER)); }],
    ["the base has no key on record", BASE_INVALID, true, work => db.update(snapshots).set({ key: null }).where(eq(snapshots.id, work.base))],
    // The last byte of a body, not of the list: only a full read can detect this.
    ["the last file in the save is damaged", DELTA_INVALID, true, async work => { const own = await object(work.snapshotId); await own.write(flip(await own.read(), -17)); }],
    ["the save's own list is damaged", DELTA_INVALID, false, async work => { const own = await object(work.snapshotId); await own.write(flip(await own.read(), 100)); }],
    ["the save's own object ends after its header", DELTA_INVALID, false, async work => { const own = await object(work.snapshotId); await own.write((await own.read()).subarray(0, STORED_HEADER)); }],
    ["the save's own object is lost", DELTA_INVALID, false, async work => (await object(work.snapshotId)).remove()],
  ])("names it and reports workspace_unavailable in Files when %s", async (_, named, listed, spoil) => {
    const work = await smallDelta(), ref = { companyId: work.companyId, workspaceId: (await work.workspace()).id, snapshotId: work.snapshotId };
    await spoil(work);
    await expect(createSavedWorkspaceLoader(db, boxes.storage)(ref)).rejects.toThrow(named);
    const list = (mode: "changed" | "all") => files().list(work.issueId, { workspace: "execution", mode });
    if (listed) {
      expect(await list("changed")).toMatchObject({ state: "unavailable", unavailableReason: "workspace_unavailable", items: [] });
      expect(await list("all")).toMatchObject({ state: "available" });
    } else {
      await expect(createSavedWorkspaceArchiveOpener(db, boxes.storage)(ref)).rejects.toThrow(named);
      for (const mode of ["changed", "all"] as const) await expect(list(mode)).rejects.toMatchObject({ status: 422, details: { code: "workspace_unavailable" } });
    }
  }, 120_000);

  it("is followed by a whole save when nothing has changed since", async () => {
    const work = await deltaSaved(), again = await work.start(work.box);
    const { snapshotId } = await again.save();
    expect(snapshotId).not.toBe(work.delta);
    expect(await save(snapshotId)).toMatchObject({ status: "committed", format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, parentSnapshotId: work.delta,
      manifestDigest: (await save(work.delta)).manifestDigest });
    // It needs nothing of the two before it.
    await (await object(work.base)).remove(); await (await object(work.delta)).remove();
    expect((await tree((await work.start()).root))["large.bin"]).toBe(work.before["large.bin"]);
  }, 180_000);

  it("takes the place of a newer whole save that the store has lost, together with its base", async () => {
    const work = await deltaSaved(), lost = await nextSave(work);
    await (await object(lost)).remove(); boxes.restart();
    const next = await work.start(), restored = await tree(next.root);
    for (const name of ["large.bin", "even.log", "notes.md", "repo/code.ts"]) expect([name, restored[name]]).toEqual([name, work.before[name]]);
    expect(restored).not.toHaveProperty(["turn"]);
    expect(await objectNames(path.join(next.root, "repo"))).toBe(await objectNames(work.repo));
    expect(readRemoteWorkspaceAuthority((await work.workspace()).metadata)).toMatchObject({ snapshotId: work.delta });
    expect(await save(work.delta)).toMatchObject({ status: "committed", deleteAfter: null });
    expect(await save((await next.save()).snapshotId)).toMatchObject({ status: "committed", format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, parentSnapshotId: work.delta });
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
    const recovered = await tree(path.join(attached.files[0]!.path, "files"));
    expect(recovered["large.bin"]).toBe(work.before["large.bin"]); expect(recovered["notes.md"]).toBe(work.before["notes.md"]); expect(recovered).not.toHaveProperty(["small.txt"]);
    await (await object(work.base)).remove();
    const without = await attach(boxes.server());
    expect(without.files).toEqual([]);
    expect(await fs.readdir(path.join(without.cwd, ".paperclip-recovered"))).toEqual([]);
  }, 180_000);

  it("reads a base only for the workspace that made it", async () => {
    const [mine, other] = [await deltaSaved(), await wholeSaved()], ref = await getWorkspaceSnapshot(db, { companyId: mine.companyId, workspaceId: (await mine.workspace()).id, snapshotId: mine.delta });
    const strange = (await getWorkspaceSnapshot(db, { companyId: other.companyId, workspaceId: (await other.workspace()).id, snapshotId: other.base }))!;
    const targetPath = path.join(boxes.directory, `${randomUUID()}.pcws`);
    await expect(loadWorkspaceSnapshotArchive({ storage: boxes.storage, reference: { ...ref!, base: strange }, targetPath })).rejects.toThrow(BASE_INVALID);
    await expect(fs.stat(targetPath)).rejects.toMatchObject({ code: "ENOENT" });
  }, 180_000);

  /** The cleanup worker at a time of its own, page by page, and what it counted. */
  async function cleanUp(at: Date, mode: "on" | "dry-run" = "on") {
    const worker = remoteWorkspaceSnapshotRetentionService(db, { storage: boxes.storage, mode, now: () => at }), total = { pinned: 0, deleted: 0, failed: 0 };
    for (;;) {
      const page = await worker.tick();
      total.pinned += page.pinned; total.deleted += page.deleted; total.failed += page.failed;
      if (!page.truncated) return total;
    }
  }
  /** Other tests left their saves in the same database, but in stores that are gone. */
  const onlyOf = (work: { companyId: string }) => db.update(snapshots).set({ status: "deleted", deleteAfter: null }).where(sql`${snapshots.companyId} <> ${work.companyId} and ${snapshots.baseSnapshotId} is not null`)
    .then(() => db.update(snapshots).set({ status: "deleted", deleteAfter: null }).where(sql`${snapshots.companyId} <> ${work.companyId}`));

  describe("left unfinished by a later build", () => {
    /** The stamp of a server process that is gone: a real one that has ended. */
    async function endedServer() {
      const child = exec(process.execPath, ["-e", ""]), { pid } = child.child;
      await child;
      return { ...readCurrentControllerProcessStamp(), bootId: randomUUID(), pid: pid!, processStartedAt: null };
    }
    const operationOf = async (snapshotId: string) => (await db.select().from(workspaceOperations)
      .where(eq(workspaceOperations.id, (await save(snapshotId)).sourceOperationId)))[0]!;
    /** The reconciler's own pass over abandoned saves and their rows. */
    const reconcile = () => runOwnershipReconciliationPass(db, { state: createOwnershipReportState(),
      kinds: OWNABLE_KINDS.filter(kind => ["remote_snapshot_save", "remote_snapshot_ledger"].includes(kind.id)) });

    it.each((["reserved", "sent", "uploaded"] as const).flatMap(at => (["failed", "running"] as const).map(status => [at, status] as const)))(
      "stays as it is, and the run saves whole beside it (%s, its operation %s)", async (at, status) => {
      const work = await changed(await wholeSaved());
      const left = await work.run.saveAgainstBase({ leave: { at, ...(status === "running" ? { owner: await endedServer() } : {}) } });
      const row = await save(left), operation = await operationOf(left);
      expect(row).toMatchObject({ status: at === "uploaded" ? "uploaded" : "pending", baseSnapshotId: work.base });
      expect(operation.status).toBe(status);
      const upload = at === "reserved" ? null : (row.metadata!.uploads as Array<{ objectKey: string }>)[0]!.objectKey;
      const { snapshotId } = await work.run.save(), published = await save(snapshotId);
      expect(published).toMatchObject({ status: "committed", format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, parentSnapshotId: work.base, sourceRunId: work.run.runId });
      expect(published.generation).toBe(row.generation + 1);
      expect(await save(left)).toEqual(row);
      expect(await operationOf(left)).toEqual(operation);

      // The reconciler closes the abandoned operation, and the row if nothing was sent. An upload stays, also beside the newer whole
      // save of its run. That one stays the current save, also for a late retry of the same run.
      await reconcile();
      expect(await operationOf(left)).toMatchObject({ status: "failed" });
      if (status === "running") expect((await operationOf(left)).metadata).toMatchObject({ lastFailure: { code: "remote_workspace_save_abandoned" } });
      expect((await save(left)).status).toBe({ reserved: "deleted", sent: "pending", uploaded: "uploaded" }[at]);
      expect((await work.run.save()).snapshotId).toBe(snapshotId);
      const current = async () => readRemoteWorkspaceAuthority((await work.workspace()).metadata);
      expect(await current()).toMatchObject({ snapshotId, dirty: false, writerRunId: null });
      expect(await save(snapshotId)).toEqual(published);
      expect(await (await object(work.base)).exists()).toBe(true);

      // The next run goes on in the same sandbox, and one in a new sandbox gets the same files.
      const next = await work.start(work.box);
      expect(next.root).toBe(work.root);
      expect(await tree(next.root)).toEqual(work.before);
      expect(await current()).toMatchObject({ snapshotId });
      await fs.writeFile(path.join(next.root, "notes.md"), "the next run was here\n");
      const latest = await next.save();
      expect(await save(latest.snapshotId)).toMatchObject({ status: "committed", parentSnapshotId: snapshotId, baseSnapshotId: null });
      const restored = await tree((await work.start()).root);
      for (const name of ["large.bin", "even.log", "repo/code.ts"]) expect([name, restored[name]]).toEqual([name, work.before[name]]);
      expect(restored["notes.md"]).toBe((await tree(next.root))["notes.md"]);

      // The cleanup lets the replaced saves go. An upload and its base go seven days after the report, which comes after 90 days.
      const begun = row.createdAt.getTime(), stored = async () => upload !== null && (await boxes.storage.headObject(work.companyId, upload)).exists;
      await onlyOf(work); await cleanUp(new Date(begun + 60 * DAY)); await cleanUp(new Date(begun + 90 * DAY));
      expect([await stored(), await (await object(work.base)).exists()]).toEqual([upload !== null, upload !== null]);
      await cleanUp(new Date(begun + 97 * DAY)); await cleanUp(new Date(begun + 98 * DAY));
      for (const id of [snapshotId, left, work.base]) expect((await save(id)).status).toBe("deleted");
      for (const key of [upload, (await save(work.base)).objectKey]) if (key) expect((await boxes.storage.headObject(work.companyId, key)).exists).toBe(false);
    }, 240_000);

    it("is finished whole when that build let the base go first, and not from the upload that needs it", async () => {
      const work = await changed(await wholeSaved()), left = await work.run.saveAgainstBase({ leave: { at: "uploaded" } }), { objectKey: upload } = await save(left);
      // How a later build starts a save over as a whole one. Its first upload stays listed for the cleanup.
      await db.update(snapshots).set({ ...UNPUBLISHED, baseSnapshotId: null }).where(eq(snapshots.id, left));
      const { snapshotId } = await work.run.save(), saved = await save(snapshotId);
      expect(saved).toMatchObject({ id: left, status: "committed", format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null });
      expect((saved.metadata!.uploads as Array<{ objectKey: string }>).map(attempt => attempt.objectKey)).toEqual([upload, saved.objectKey]);
      await (await object(work.base)).remove();
      const { root } = await work.start();
      expect((await tree(root))["large.bin"]).toBe(work.before["large.bin"]);
      expect(await objectNames(path.join(root, "repo"))).toBe(await objectNames(work.repo));
    }, 180_000);
  });

  describe("its base", () => {
    const name = (dependent: string, base: string | null) => db.update(snapshots).set({ baseSnapshotId: base }).where(eq(snapshots.id, dependent));
    const refused = (constraint: string) => expect.objectContaining({ cause: expect.objectContaining({ message: constraint }) });
    const later = (at: Date | null, ms: number) => new Date(at!.getTime() + ms);
    const state = async (id: string) => [(await save(id)).status, await (await object(id)).exists()];

    it.each([true, false])("is not offered to the cleanup in any state of the save that needs it (a newer whole save: %s)", async newer => {
      const work = await wholeSaved(), first = await nextSave(work, "against its base"), due = new Date(Date.now() + DAY), workspaceId = (await work.workspace()).id;
      await onlyOf(work);
      // Only the base's own deadline is due. One other save names the base, and there is a newer save that could replace it, or none.
      const { generation } = await save(newer ? await nextSave(work) : first);
      const { id: dependent } = await beginWorkspaceSnapshot(db, { companyId: work.companyId, workspaceId, operationId: randomUUID(), parentSnapshotId: first, generation: generation + 1, epoch: 1 });
      await name(dependent, work.base);
      await db.update(snapshots).set({ status: "deleted" }).where(eq(snapshots.id, first));
      await db.update(snapshots).set({ status: "deleted", deleteAfter: null }).where(and(eq(snapshots.companyId, work.companyId), eq(snapshots.generation, 1)));
      // The first pass clears the current save's own upload deadline. From then on only the base is due.
      await cleanUp(new Date());
      for (const status of ["pending", "uploaded", "committed", "superseded", "delete_requested"] as const) {
        await db.update(snapshots).set({ status, deleteAfter: later(due, DAY) }).where(eq(snapshots.id, dependent));
        await db.update(snapshots).set({ status: "superseded", deleteAfter: due, metadata: null }).where(eq(snapshots.id, work.base));
        const before = await save(work.base), asked = requests();
        // The preview says so too, and changes nothing. Neither asks the store: the base is not up for deletion at all.
        expect(await cleanUp(later(due, 1), "dry-run"), status).toMatchObject({ pinned: 1, deleted: 0, failed: 0 });
        expect(await save(work.base), status).toEqual(before);
        expect(await cleanUp(later(due, 1)), status).toMatchObject({ pinned: 1, deleted: 0, failed: 0 });
        // It is on record what holds it, so the next pass does not look at it again.
        expect(await cleanUp(later(due, 2)), status).toMatchObject({ pinned: 0, deleted: 0, failed: 0 });
        expect(requests(), status).toBe(asked);
        expect(await state(work.base), status).toEqual(["superseded", true]);
        for (const claim of ["delete_requested", "deleted"] as const) {
          await expect(db.update(snapshots).set({ status: claim }).where(eq(snapshots.id, work.base))).rejects.toEqual(refused("remote_workspace_snapshot_base_in_use"));
        }
      }
      // Once no save names it, it is an ordinary replaced save. Without a newer one it is the only one that is left.
      await db.update(snapshots).set({ status: "deleted", deleteAfter: null }).where(eq(snapshots.id, dependent));
      await db.update(snapshots).set({ status: "superseded", deleteAfter: due, metadata: null }).where(eq(snapshots.id, work.base));
      await cleanUp(later(due, 1));
      expect(await state(work.base)).toEqual(newer ? ["deleted", false] : ["committed", true]);
    }, 180_000);

    it("stays with a replaced save that needs it, which this cleanup neither deletes nor takes as a replacement", async () => {
      const work = await wholeSaved();
      const older = work.base, base = await nextSave(work), delta = await nextSave(work, "against its base"), content = await tree(work.root);
      await onlyOf(work);
      expect([await save(base), await save(delta)]).toMatchObject([{ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null }, { format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: base }]);
      // The one save that is newer than all others needs a base. So it proves nothing, and the older save stays.
      await cleanUp(later((await save(older)).deleteAfter, 1));
      expect([await state(older), await state(base), await state(delta)]).toEqual([["committed", true], ["superseded", true], ["committed", true]]);
      const latest = await nextSave(work), end = later(new Date(), 60 * DAY);
      await cleanUp(end); await cleanUp(later(end, 30 * DAY));
      // The next whole save lets the older one go. The save that needs its base stays, and the base with it.
      expect(await state(older)).toEqual(["deleted", false]);
      expect([await state(base), await state(delta), await state(latest)]).toEqual([["superseded", true], ["committed", true], ["committed", true]]);
      const ref = { companyId: work.companyId, workspaceId: (await work.workspace()).id, snapshotId: delta }, targetPath = path.join(boxes.directory, `${randomUUID()}.pcws`);
      await loadWorkspaceSnapshotArchive({ storage: boxes.server(), reference: (await getWorkspaceSnapshot(db, ref))!, targetPath });
      expect((await tree((await work.start()).root))["large.bin"]).toBe(content["large.bin"]);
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
