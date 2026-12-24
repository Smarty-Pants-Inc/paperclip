// test-budget:allow-standalone-db: one cleanup pass visits every company's saves, so each case needs a ledger and a bucket of its own.
import { execFile, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, request } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import { afterAll, aroundEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { agents, companies, createDb, executionWorkspaceSnapshots as snapshots, heartbeatRuns, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { startMaintenancePostgresProxy } from "../__tests__/helpers/maintenance/postgres-proxy.js";
import { createMaintenanceS3Boundary } from "../__tests__/helpers/maintenance/s3-boundary.js";
import { withMaintenanceProvider } from "../__tests__/helpers/maintenance/server-harness.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageProvider, StorageService } from "../storage/types.js";
import { beginWorkspaceSnapshot, uploadWorkspaceSnapshot } from "./remote-workspace-snapshot-storage.js";
import { postgresErrorCode } from "./transient-lock-contention.js";

const MINUTE = 60_000, DUE = new Date("2031-03-03T00:00:00Z"), LATER = new Date("2031-03-05T00:00:00Z");
const workerPath = fileURLToPath(new URL("../__tests__/helpers/maintenance/retention-worker.fork.ts", import.meta.url));
const tsxLoader = fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url));

let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>, root: string, endpoint: string, companyId: string;
let provider: StorageProvider, storage: StorageService, cleanup: ChildProcess | null = null;
let s3: ReturnType<typeof createMaintenanceS3Boundary>, refuseDelete: 403 | undefined;
/** What the test does while the store handles one request of the cleanup. */
let during: { get?: (key: string) => Promise<void>; head?: (key: string) => Promise<void>; deleted?: (key: string) => Promise<void> };

beforeAll(async () => {
  root = await mkdtemp(path.join(tmpdir(), "retention-switch-"));
  pg = await startEmbeddedPostgresTestDatabase("retention-switch-", { localOnly: true });
  db = createDb(pg.connectionString);
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  vi.stubEnv("AWS_ACCESS_KEY_ID", "owned-fixture");
  vi.stubEnv("AWS_SECRET_ACCESS_KEY", "owned-fixture");
  vi.stubEnv("AWS_SESSION_TOKEN", undefined);
}, 120_000);
afterAll(async () => {
  vi.unstubAllEnvs();
  await pg?.cleanup();
  if (root) await rm(root, { recursive: true, force: true });
});
aroundEach(async run => {
  during = {}; refuseDelete = undefined;
  s3 = createMaintenanceS3Boundary({ workspaceSnapshots: true, versioned: true, refuseDelete: () => refuseDelete, beforeGet: async key => during.get?.(key),
    beforeHead: async key => during.head?.(key), afterDelete: async key => during.deleted?.(key) });
  await withMaintenanceProvider(s3.server, async origin => {
    endpoint = origin;
    provider = createS3StorageProvider({ bucket: "maintenance-test", region: "us-east-1", endpoint, forcePathStyle: true });
    storage = createStorageService(provider);
    await run();
    expect(s3.snapshot().errors).toEqual([]);
  });
});
beforeEach(async () => {
  await db.delete(snapshots);
  companyId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "TEST saves", issuePrefix: `S${companyId.slice(0, 7)}` });
});

type Saved = Awaited<ReturnType<typeof save>>;
type Row = typeof snapshots.$inferSelect;
/** A save as the product makes and stores it. A replaced one is due unless the test says otherwise. */
async function save(workspaceId: string, generation: number, parent: Pick<Row, "id"> | null, change: Partial<Row> = {}) {
  const { id } = await beginWorkspaceSnapshot(db, { companyId, workspaceId, generation, epoch: generation, operationId: randomUUID(),
    parentSnapshotId: parent?.id ?? null });
  const bytes = randomBytes(4096), archivePath = path.join(root, id);
  await writeFile(archivePath, bytes);
  const { objectKey, byteSize } = await uploadWorkspaceSnapshot({ db, storage, companyId, workspaceId, snapshotId: id, archivePath,
    manifestDigest: createHash("sha256").update(bytes).digest("hex") });
  await db.update(snapshots).set({ status: "committed", deleteAfter: null, ...change }).where(eq(snapshots.id, id));
  return { id, workspaceId, objectKey, byteSize };
}
const replaced = { status: "superseded", deleteAfter: DUE } as const;
async function pair(change: Partial<Row> = {}) {
  const workspaceId = randomUUID(), older = await save(workspaceId, 1, null, { ...replaced, ...change });
  return { older, newer: await save(workspaceId, 2, older) };
}
const ledger = async () => new Map((await db.select().from(snapshots)).map(row => [row.id, row]));
const row = async (saved: Saved) => (await ledger()).get(saved.id)!;
const isStored = async (saved: Saved) => (await storage.headObject(companyId, saved.objectKey)).exists;
const put = (saved: Saved, body: Buffer) => provider.putObject({ objectKey: saved.objectKey, body, contentLength: body.length, contentType: "application/octet-stream" });
const damage = (saved: Saved) => put(saved, randomBytes(saved.byteSize));
async function stored(saved: Saved) {
  const chunks: Buffer[] = [];
  for await (const chunk of (await storage.getObject(companyId, saved.objectKey)).stream) chunks.push(chunk);
  return Buffer.concat(chunks);
}

/** The minutes at which the cleanup may try again after each refusal: 15 minutes, 1, 4, 16 and 64 hours apart. */
const TRIES = [0, 15, 75, 315, 1275, 5115];
const after = (...minutes: number[]) => minutes.map(minute => new Date(LATER.getTime() + minute * MINUTE));
/** The requests that reach the store during `work`, such as "HEAD older". */
async function asked(saves: Record<string, Saved>, work: () => Promise<unknown>) {
  const from = s3.snapshot().requests.length;
  await work();
  return s3.snapshot().requests.slice(from).map(({ method, path }) => `${method === "GET" && path.includes("prefix=") ? "LIST" : method} ${Object.keys(saves).find(name => path.includes(saves[name]!.id)) ?? "other"}`);
}

/** One cleanup process with the operator's settings, a full pass for each time. Gives back its log. */
async function cleanUp(mode: "on" | "dry-run", times: Date[] = [LATER], excludedWorkspaces: string[] = [], databaseUrl = pg.connectionString,
  store: { endpoint?: string; port?: number; bucket?: string; prefix?: string } = {}) {
  const log = await new Promise<string>((resolve, reject) => {
    cleanup = execFile(process.execPath, ["--import", tsxLoader, workerPath, JSON.stringify({ endpoint, bucket: "maintenance-test", times, ...store })],
      { maxBuffer: 16 * 1024 * 1024, env: { ...process.env, NODE_ENV: "production", PAPERCLIP_HOME: root, DATABASE_URL: databaseUrl,
        AWS_ENDPOINT_URL_S3: endpoint, // Where the client goes when the server names no endpoint, instead of to Amazon.
        PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION: mode,
        ...(excludedWorkspaces.length ? { PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION_EXCLUDE_WORKSPACES: excludedWorkspaces.join(",") } : {}) } },
      (error, stdout, stderr) => error && !cleanup?.killed ? reject(new Error(`${error.message}\n${stderr}`)) : resolve(stdout));
  });
  return log.split("\n").filter(line => line.startsWith("{")).map(line => JSON.parse(line) as Record<string, unknown>);
}
const warningsNaming = (log: Array<Record<string, unknown>>, saved: Saved) => log.filter(line => Number(line.level) >= 40 && line.code
  && line.companyId === companyId && line.snapshotId === saved.id && line.workspaceId === saved.workspaceId).map(line => line.code);
type Listed = { companyId: string; workspaceId: string; snapshotId: string; byteSize: number };
const listedIn = (log: Array<Record<string, unknown>>) => log.flatMap(line => line.wouldClaim as Listed[] ?? []);
const deletedNow = async () => [...(await ledger()).values()].filter(entry => entry.status === "deleted")
  .map(entry => ({ companyId, workspaceId: entry.executionWorkspaceId, snapshotId: entry.id, byteSize: entry.byteSize! }));
const byId = (list: Listed[]) => list.toSorted((a, b) => a.snapshotId.localeCompare(b.snapshotId));
const codes = (log: Array<Record<string, unknown>>) => log.map(line => line.code).filter(code => String(code).startsWith("snapshot_preview"));
/** The store breaks off each read of this save during the first pass, and answers again from the next pass on. */
function outageDuringFirstPass(saved: Saved) {
  let broken = 0;
  during.get = async key => { if (key === saved.objectKey && broken >= 0) { broken++; s3.server.closeAllConnections(); } };
  // A pass asks for the older save before it reads the newer one.
  during.head = async () => { if (broken > 0) broken = -1; };
}
/** Whether the workspace's next save could replace this one now, which means to update its row. */
async function canBeReplaced(saved: Saved) {
  try {
    await db.transaction(tx => tx.select({ id: snapshots.id }).from(snapshots).where(eq(snapshots.id, saved.id)).for("update", { noWait: true }));
    return true;
  } catch (error) {
    if (postgresErrorCode(error) !== "55P03") throw error;
    return false;
  }
}

it("reads the newest save once for all the saves it replaced, and the next save does not wait for that", async () => {
  const workspaceId = randomUUID(), old: Saved[] = [];
  for (const generation of [1, 2, 3]) old.push(await save(workspaceId, generation, old.at(-1) ?? null, replaced));
  const newest = await save(workspaceId, 4, old.at(-1)!);
  const nextSaveCouldGoOn: boolean[] = [];
  during.get = async key => { if (key === newest.objectKey) nextSaveCouldGoOn.push(await canBeReplaced(newest)); };
  await cleanUp("on");
  for (const saved of old) expect([(await row(saved)).status, await isStored(saved)]).toEqual(["deleted", false]);
  expect([(await row(newest)).status, await isStored(newest)]).toEqual(["committed", true]);
  expect(nextSaveCouldGoOn).toEqual([true]);
}, 60_000);

it("reads a newer save that fails six times in all, restarts included, names it once, and then asks for neither save", async () => {
  const { older, newer } = await pair();
  await damage(newer);
  const log: Array<Record<string, unknown>> = [], each = ["HEAD older", "HEAD newer", "GET newer"];
  // A minute before each try, at each try, and long after. The second process starts in the middle.
  const requests = await asked({ older, newer }, async () => {
    log.push(...await cleanUp("on", after(0, 14, 15, 74, 75)));
    log.push(...await cleanUp("on", after(75, 314, 315, 1274, 1275, 5114, 5115, 5116, 90 * 1440)));
  });
  // The first pass also looks whether the older save is there, before its row says committed again.
  expect(requests).toEqual([...each, "HEAD older", ...TRIES.slice(1).flatMap(() => each)]);
  expect(warningsNaming(log, newer)).toEqual(["snapshot_restore_exhausted"]);
  expect([(await row(older)).status, await isStored(older)]).toEqual(["committed", true]);
}, 60_000);

it("stops after six refused deletions, names the save and keeps it", async () => {
  const { older } = await pair();
  refuseDelete = 403;
  let log: Array<Record<string, unknown>> = [];
  const requests = await asked({ older }, async () => { log = await cleanUp("on", after(...TRIES)); });
  expect(requests.filter(request => request === "DELETE older")).toHaveLength(6);
  expect(await asked({}, () => cleanUp("on", after(5116, 90 * 1440)))).toEqual([]);
  expect(warningsNaming(log, older).sort()).toEqual([...TRIES.map(() => "snapshot_cleanup_failed"), "snapshot_release_exhausted"]);
  expect([(await row(older)).status, await isStored(older)]).toEqual(["committed", true]);
}, 60_000);

it("stops retrying an unfinished upload across restarts without ever publishing it", async () => {
  const upload = await save(randomUUID(), 1, null, { status: "uploaded", deleteAfter: DUE });
  refuseDelete = 403;
  const log: Array<Record<string, unknown>> = [];
  const requests = await asked({ upload }, async () => {
    log.push(...await cleanUp("on", after(0, 14, 15, 74, 75)));
    log.push(...await cleanUp("on", after(314, 315, 1274, 1275, 5114, 5115)));
  });
  expect(requests.filter(request => request === "DELETE upload")).toHaveLength(6);
  expect(requests.some(request => request === "GET upload" || request === "HEAD upload")).toBe(false);
  expect(warningsNaming(log, upload).sort()).toEqual([...TRIES.map(() => "snapshot_cleanup_failed"), "snapshot_release_exhausted"]);
  refuseDelete = undefined;
  expect(await asked({}, () => cleanUp("on", after(5116, 90 * 1440)))).toEqual([]);
  expect(await row(upload)).toMatchObject({ status: "delete_requested", deleteAfter: null, lastError: "snapshot_release_exhausted" });
  expect(await isStored(upload)).toBe(true);
}, 60_000);

it("does not take a null or malformed claim for evidence that the store showed a missing object", async () => {
  const claims: Saved[] = [];
  for (const claimedObject of [null, "", "[]", "not an object name"]) {
    const { older } = await pair({ status: "delete_requested", metadata: { claimedObject } });
    await storage.deleteObject(companyId, older.objectKey);
    claims.push(older);
  }
  const preview = await cleanUp("dry-run");
  const log = await cleanUp("on");
  expect(listedIn(preview)).toEqual([]);
  for (const saved of claims) {
    expect(warningsNaming(log, saved)).toEqual(["snapshot_object_missing"]);
    expect(await row(saved)).toMatchObject({ status: "delete_requested", lastError: "snapshot_object_missing" });
    expect(s3.snapshot().versions.filter(v => v.key === saved.objectKey).map(v => v.marker)).toEqual([false, true]);
  }
}, 60_000);

it.each([
  ["an upload with no key", "snapshot_upload_reference_invalid"],
  ["an upload belonging to another save", "snapshot_upload_scope_invalid"],
  ["a replacement changing on every check", "remote_workspace_snapshot_restore_limit"],
] as const)("finishes the list around a save with %s", async (_, errorCode) => {
  // Sort the due rows exactly as a page does, so the refusal always sits between two deletions.
  type Pair = Awaited<ReturnType<typeof pair>>;
  const pairs: [Pair, Pair, Pair] = [await pair(), await pair(), await pair()];
  const [first, middle, last] = pairs.sort((a, b) => a.older.id.localeCompare(b.older.id));
  const { older, newer } = middle;
  if (errorCode === "remote_workspace_snapshot_restore_limit") {
    // Publish identical bytes under a new version before each HEAD. Neither read can prove the next version.
    const bytes = await stored(newer);
    during.head = async key => { if (key === newer.objectKey) await put(newer, bytes); };
  } else {
    const upload = errorCode === "snapshot_upload_reference_invalid" ? { sha256: "x" } : { objectKey: last.newer.objectKey };
    await db.update(snapshots).set({ metadata: { uploads: [upload] } }).where(eq(snapshots.id, older.id));
  }
  const before = await ledger();
  const preview = await cleanUp("dry-run", after(...TRIES));
  expect(await ledger()).toEqual(before);
  const real = await cleanUp("on");
  const deleted = await deletedNow();
  expect(byId(deleted).map(entry => entry.snapshotId)).toEqual([first.older.id, last.older.id]);
  expect(codes(preview)).toEqual(["snapshot_preview_finished"]);
  expect(preview.find(line => line.code === "snapshot_preview_finished")).toMatchObject({ attempt: 1, saves: 2 });
  expect(byId(listedIn(preview))).toEqual(byId(deleted));
  for (const log of [preview, real]) {
    expect(log.filter(line => line.code === "snapshot_cleanup_failed")).toMatchObject([
      { companyId, workspaceId: older.workspaceId, snapshotId: older.id, errorCode, count: 1 },
    ]);
  }
  expect(await row(older)).toMatchObject({ status: "superseded", lastError: "snapshot_cleanup_failed",
    deleteAfter: after(15)[0], metadata: { releaseRetry: { count: 1 } } });
  expect(await isStored(older)).toBe(true);
  expect(await isStored(last.newer)).toBe(true);
  // Checking the upload list happens before the usual replacement retry gate.
  // The sixth refusal still has to be the last, even when further scans find the row.
  const later = await cleanUp("on", after(...TRIES.slice(1), 90 * 1440));
  expect(warningsNaming(later, older).sort()).toEqual([...TRIES.slice(1).map(() => "snapshot_cleanup_failed"), "snapshot_release_exhausted"]);
  expect(await isStored(older)).toBe(true);
}, 90_000);

it("names an invalid replacement key without interrupting other workspaces", async () => {
  const { older, newer } = await pair(), good = await pair();
  // The prefix is right, but storage rejects this key before making a request.
  await db.update(snapshots).set({ objectKey: newer.objectKey + ".." }).where(eq(snapshots.id, newer.id));
  const before = await ledger(), preview = await cleanUp("dry-run");
  expect(await ledger()).toEqual(before);
  const real = await cleanUp("on");
  expect(codes(preview)).toEqual(["snapshot_preview_finished"]);
  expect(listedIn(preview).map(entry => entry.snapshotId)).toEqual([good.older.id]);
  expect(listedIn(preview)).toEqual(await deletedNow());
  for (const log of [preview, real]) {
    expect(log).toContainEqual(expect.objectContaining({ companyId, workspaceId: newer.workspaceId,
      snapshotId: newer.id, errorCode: "snapshot_upload_scope_invalid" }));
  }
  expect(await isStored(older)).toBe(true);
}, 60_000);

it("discards a preview and names the candidate when a database reply is lost", async () => {
  const { older, newer } = await pair(), before = await ledger();
  let armed = false, lost = false;
  const proxy = await startMaintenancePostgresProxy(pg.connectionString, false, () => {
    if (!armed || lost) return false;
    lost = true;
    return true;
  });
  during.get = async key => { if (key === newer.objectKey) armed = true; };
  try {
    const log = await cleanUp("dry-run", after(0, 15), [], proxy.url);
    expect(lost).toBe(true);
    expect(proxy.errors).toEqual([]);
    expect(codes(log)).toEqual(["snapshot_preview_incomplete", "snapshot_preview_finished"]);
    expect(log.find(line => line.code === "snapshot_preview_incomplete")).toMatchObject({
      companyId, workspaceId: older.workspaceId, snapshotId: older.id, attempt: 1,
    });
    expect(listedIn(log).map(entry => entry.snapshotId)).toEqual([older.id]);
    expect(await ledger()).toEqual(before);
  } finally { await proxy.stop(); }
}, 60_000);

it("checks the replacement again after a preview claim just as it does before deletion", async () => {
  const { older, newer } = await pair(), bytes = await stored(newer), before = await ledger();
  // The store loses the replacement after the read and its confirmation, before the final check.
  let looks = 0;
  during.head = async key => {
    if (key === newer.objectKey && ++looks === 3) await storage.deleteObject(companyId, key);
  };
  const preview = await cleanUp("dry-run");
  expect(await ledger()).toEqual(before);
  await put(newer, bytes);
  looks = 0;
  await cleanUp("on");
  expect(await deletedNow()).toEqual([]);
  expect(listedIn(preview)).toEqual([]);
  expect(codes(preview)).toEqual(["snapshot_preview_finished"]);
  expect([(await row(older)).status, await isStored(older)]).toEqual(["committed", true]);
}, 60_000);

it("ends an incomplete preview after six attempts even if new work keeps waking it", async () => {
  const { older, newer } = await pair(), before = await ledger();
  during.get = async key => { if (key === newer.objectKey) s3.server.closeAllConnections(); };
  const log = await cleanUp("dry-run", after(...TRIES.flatMap(t => [t, t + 1]), 90 * 1440));
  expect(codes(log)).toEqual(TRIES.map(() => "snapshot_preview_incomplete"));
  for (const line of log.filter(line => line.code === "snapshot_preview_incomplete")) {
    expect(line).toMatchObject({ companyId, workspaceId: older.workspaceId, snapshotId: older.id });
  }
  expect(log.filter(line => line.code === "snapshot_preview_incomplete").map(line => line.nextTryAt))
    .toEqual([...after(...TRIES.slice(1)).map(time => time.toISOString()), null]);
  expect(listedIn(log)).toEqual([]);
  expect(await ledger()).toEqual(before);
}, 90_000);

it("does not park a new future deadline behind a pin on a stale page", async () => {
  const { older, newer } = await pair(), retry = after(15)[0]!, agentId = randomUUID();
  await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner" });
  during.get = async key => {
    if (key !== newer.objectKey || !await canBeReplaced(older)) return;
    during.get = undefined;
    // While this worker is reading without locks, a retry moves the deadline and a run pins the save.
    await db.transaction(async tx => {
      await tx.update(snapshots).set({ deleteAfter: retry, lastError: "snapshot_cleanup_failed" }).where(eq(snapshots.id, older.id));
      await tx.insert(heartbeatRuns).values({ companyId, agentId, runtimeMode: "native", status: "queued",
        runnerProfileJson: { remoteWorkspace: { workspaceId: older.workspaceId, snapshotId: older.id } } });
    });
  };
  await cleanUp("on");
  expect(await row(older)).toMatchObject({ status: "superseded", deleteAfter: retry, lastError: "snapshot_cleanup_failed" });
  expect((await row(older)).metadata?.retentionDueAt).toBeUndefined();
  await cleanUp("on", [retry]);
  expect(await row(older)).toMatchObject({ deleteAfter: null, metadata: {
    retentionPin: { kind: "run" }, retentionDueAt: retry.toISOString(),
  } });
  expect(await isStored(older)).toBe(true);
}, 60_000);

it("releases an imported save in the same pass when PostgreSQL's deletion COMMIT reply is lost", async () => {
  const nested = await pair();
  const outer = await pair({ metadata: { importedWorkspaceChildren: [{ workspaceId: nested.older.workspaceId, snapshotId: nested.older.id }] } });
  // Park the import behind its parent. The replacement fails once, then recovers, so the deletion
  // must also finish that replacement's retry record.
  const bytes = await stored(outer.newer);
  await damage(outer.newer);
  await cleanUp("on");
  await put(outer.newer, bytes);
  await cleanUp("on", after(15));
  const before = await row(outer.newer), due = (await row(outer.older)).deleteAfter!;
  expect(due).toBeInstanceOf(Date);
  expect(await row(nested.older)).toMatchObject({ deleteAfter: null,
    metadata: { retentionPin: { kind: "import", snapshotId: outer.older.id } } });

  let armed = false, lost = 0;
  const proxy = await startMaintenancePostgresProxy(pg.connectionString, false, () => {
    if (!armed) return false;
    armed = false; lost++;
    return true;
  });
  during.deleted = async key => { if (key === outer.older.objectKey) armed = true; };
  try {
    // One wake. There are no other deadlines to rescue a missed rescan.
    await cleanUp("on", [due], [], proxy.url);
    expect(lost).toBe(1);
    expect(proxy.errors).toEqual([]);
  } finally { await proxy.stop(); }
  for (const saved of [outer.older, nested.older]) {
    expect([(await row(saved)).status, await isStored(saved)]).toEqual(["deleted", false]);
  }
  expect(before.metadata?.restoreRefusal).toMatchObject({ count: 1 });
  expect((await row(outer.newer)).metadata?.restoreRefusal).toBeUndefined();
}, 90_000);

it("does not let an outage of the store cost a try or the older save's deadline", async () => {
  const { older, newer } = await pair(), before = await row(newer);
  outageDuringFirstPass(newer);
  await cleanUp("on");
  expect(await row(older)).toMatchObject({ status: "superseded", lastError: "snapshot_cleanup_failed", deleteAfter: after(15)[0] });
  expect(await row(newer)).toEqual(before);
  await cleanUp("on", after(15));
  expect([(await row(older)).status, await isStored(older)]).toEqual(["deleted", false]);
}, 60_000);

it("says that a dry run is not whole when the store does not answer, and lists all of it later", async () => {
  const workspaceId = randomUUID(), old: Saved[] = [];
  for (const generation of [1, 2, 3]) old.push(await save(workspaceId, generation, old.at(-1) ?? null, replaced));
  const newest = await save(workspaceId, 4, old.at(-1)!), before = await ledger();
  outageDuringFirstPass(newest);
  const log = await cleanUp("dry-run", after(0, 14, 15));
  expect(codes(log)).toEqual(["snapshot_preview_incomplete", "snapshot_preview_finished"]);
  expect(log.find(line => line.code === "snapshot_preview_incomplete")).toMatchObject({ level: 40, nextTryAt: after(15)[0]!.toISOString() });
  expect(await ledger()).toEqual(before);
  await cleanUp("on", after(15));
  const deleted = await deletedNow();
  expect(deleted.map(entry => entry.snapshotId).sort()).toEqual(old.map(saved => saved.id).sort());
  expect(byId(listedIn(log))).toEqual(byId(deleted));
}, 60_000);

it("lists the same as the real run deletes when the newest save is gone and an older one takes its place", async () => {
  // Which of the older ones go depends on the order of their ids, so take a few workspaces.
  const newest: Saved[] = [];
  for (let workspace = 0; workspace < 4; workspace++) {
    const workspaceId = randomUUID();
    let parent: Saved | null = null;
    for (const generation of [1, 2, 3, 4, 5]) parent = await save(workspaceId, generation, parent, replaced);
    newest.push(await save(workspaceId, 6, parent));
  }
  for (const saved of newest) await storage.deleteObject(companyId, saved.objectKey);
  const preview = await cleanUp("dry-run");
  await cleanUp("on");
  const deleted = await deletedNow();
  expect(deleted.length).toBeGreaterThan(0);
  expect(byId(listedIn(preview))).toEqual(byId(deleted));
  expect(codes(preview)).toEqual(["snapshot_preview_finished"]);
  // Each workspace keeps a save that opens.
  for (const { workspaceId } of newest) expect([...(await ledger()).values()].filter(entry => entry.executionWorkspaceId === workspaceId
    && entry.status === "committed" && !newest.some(saved => saved.id === entry.id)).length).toBeGreaterThan(0);
}, 90_000);

it("lists in a dry run exactly what the real run then deletes", async () => {
  const good = await pair(), damaged = await pair(), missing = await pair(), gone = await pair(), early = await pair({ deleteAfter: new Date(LATER.getTime() + MINUTE) });
  await damage(damaged.newer);
  await storage.deleteObject(companyId, missing.newer.objectKey);
  await storage.deleteObject(companyId, gone.older.objectKey);
  // An older server claimed this one without saying which object it saw. The store shows none, but still has a version of it.
  const unclear = await pair({ status: "delete_requested" });
  await storage.deleteObject(companyId, unclear.older.objectKey);
  const last = await save(randomUUID(), 1, null, replaced), claimed = await pair({ status: "delete_requested" });
  // A queued run starts from the older save.
  const running = await pair(), agentId = randomUUID();
  await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner" });
  await db.insert(heartbeatRuns).values({ companyId, agentId, runtimeMode: "native", status: "queued",
    runnerProfileJson: { remoteWorkspace: { workspaceId: running.older.workspaceId, snapshotId: running.older.id } } });
  // Two saves that are held only by a save that is due itself: by an upload that nobody finished, and by the folder it was imported into.
  const resumed = await pair(), unfinished = await save(resumed.older.workspaceId, 3, resumed.older, { status: "uploaded", deleteAfter: DUE });
  const nested = await pair(), outer = await pair({ metadata: { importedWorkspaceChildren: [{ workspaceId: nested.older.workspaceId, snapshotId: nested.older.id }] } });
  const goes = [good.older, claimed.older, resumed.older, unfinished, nested.older, outer.older];

  const before = await ledger();
  let preview: Array<Record<string, unknown>> = [];
  const once = await asked({}, async () => { preview = await cleanUp("dry-run"); });
  expect(await ledger()).toEqual(before);
  for (const saved of goes.filter(saved => saved !== unfinished)) expect(await isStored(saved)).toBe(true);
  // One dry run gives one list. However often a new save wakes it, it asks the store for nothing more.
  const again = await asked({}, async () => { expect(byId(listedIn(await cleanUp("dry-run", after(0, 0, 15, 90 * 1440))))).toEqual(byId(listedIn(preview))); });
  expect(again).toHaveLength(once.length);

  await cleanUp("on");
  const deleted = await deletedNow();
  expect(byId(listedIn(preview))).toEqual(byId(deleted));
  expect(preview.filter(line => line.code === "snapshot_preview_finished")).toMatchObject([
    { saves: goes.length, bytes: goes.reduce((sum, saved) => sum + saved.byteSize, 0) }]);
  expect(deleted.map(entry => entry.snapshotId).sort()).toEqual(goes.map(saved => saved.id).sort());
  for (const saved of goes) expect(await isStored(saved)).toBe(false);
  for (const saved of [damaged.older, missing.older, early.older, last, running.older]) expect(await isStored(saved)).toBe(true);
  // Every save that counts as committed has its object, but for the one that this test took away.
  for (const entry of [...(await ledger()).values()].filter(entry => entry.status === "committed" && entry.id !== missing.newer.id)) {
    expect((await storage.headObject(companyId, entry.objectKey!)).exists).toBe(true);
  }
  expect(await row(gone.older)).toMatchObject({ status: "superseded", lastError: "snapshot_object_missing" });
  expect(await row(unclear.older)).toMatchObject({ status: "delete_requested", lastError: "snapshot_object_missing" });
  expect(s3.snapshot().versions.filter(version => version.key === unclear.older.objectKey).map(version => version.marker)).toEqual([false, true]);
}, 120_000);

it("keeps the saves of an excluded workspace, and does not start with one that the ledger does not know in that company", async () => {
  const kept = await pair(), other = await pair(), before = await ledger(), workspace = `${companyId}/${kept.older.workspaceId}`;
  for (const unknown of [`${companyId}/${randomUUID()}`, `${randomUUID()}/${other.older.workspaceId}`]) {
    const refused = await cleanUp("on", [LATER], [workspace, unknown]);
    expect(refused.map(line => line.code)).toContain("snapshot_retention_unknown_workspace");
  }
  await expect(cleanUp("on", [LATER], [kept.older.workspaceId])).rejects.toThrow("_EXCLUDE_WORKSPACES must be comma-separated <company UUID>/<execution workspace UUID> pairs");
  expect(await ledger()).toEqual(before);
  await cleanUp("on", [LATER], [workspace]);
  expect(await row(kept.older)).toEqual(before.get(kept.older.id));
  expect([await isStored(kept.older), await isStored(other.older)]).toEqual([true, false]);
}, 60_000);

it.each([
  ["finishes the delete while the newer save is good", { newerGood: true, uploads: 1, stopAt: "deleted" }, ["deleted", null, false]],
  ["does not call the save committed when the newer one no longer opens", { newerGood: false, uploads: 1, stopAt: "deleted" }, ["delete_requested", "snapshot_object_missing", false]],
  ["does not take an earlier version of the object for the claimed one", { newerGood: false, uploads: 2, stopAt: "deleted" }, ["delete_requested", "snapshot_object_missing", true]],
  ["brings the save back when the store still shows the claimed object", { newerGood: false, uploads: 1, stopAt: "claimed" }, ["committed", null, true]],
] as const)("after a server died before the store's answer to a delete: %s", async (_, { newerGood, uploads, stopAt }, [status, lastError, stays]) => {
  const { older, newer } = await pair();
  if (uploads === 2) await put(older, await stored(older));
  const die = async (key: string) => {
    if (key !== older.objectKey || (await row(older)).status !== "delete_requested") return;
    const ended = new Promise(resolve => cleanup!.once("exit", resolve));
    cleanup!.kill("SIGKILL");
    await ended;
  };
  if (stopAt === "deleted") during.deleted = die; else during.head = die;
  await cleanUp("on");
  during = {};
  expect((await row(older)).status).toBe("delete_requested");
  expect(await isStored(older)).toBe(stopAt === "claimed" || uploads === 2);
  if (!newerGood) await damage(newer);

  const log = await cleanUp("on", [new Date(LATER.getTime() + 15 * MINUTE)]);
  expect(await row(older)).toMatchObject({ status, lastError });
  expect(await isStored(older)).toBe(stays);
  expect(warningsNaming(log, older)).toEqual(lastError ? [lastError] : []);
}, 60_000);

/** Ten old saves of one task that fall due a day apart, and the newest one. */
async function tenOld() {
  const workspaceId = randomUUID(), old: Saved[] = [];
  for (let n = 0; n < 10; n++) old.push(await save(workspaceId, n + 1, old.at(-1) ?? null, { ...replaced, deleteAfter: new Date(DUE.getTime() + n * 1440 * MINUTE) }));
  return { old, newest: await save(workspaceId, 11, old.at(-1)!) };
}
const daysLater = (day: number) => new Date(DUE.getTime() + (day * 1440 + 1) * MINUTE);

it("reads the newest save once for ten old ones that fall due day after day, restarts included, and again after seven days", async () => {
  const { old, newest } = await tenOld(), saves = { newest, ...Object.fromEntries(old.map((saved, n) => [`old${n}`, saved])) };
  const requests: string[] = [], reads: number[] = [];
  // Five servers one after the other, some for several days.
  for (const days of [[0], [1], [2, 3, 4], [5, 6], [7, 8, 9]]) {
    const now = await asked(saves, () => cleanUp("on", days.map(daysLater)));
    requests.push(...now); reads.push(now.filter(request => request === "GET newest").length);
  }
  for (const saved of old) expect([(await row(saved)).status, await isStored(saved)]).toEqual(["deleted", false]);
  expect([(await row(newest)).status, await isStored(newest)]).toEqual(["committed", true]);
  // This store isn't Amazon's: one read is enough for seven days.
  expect(reads).toEqual([1, 0, 0, 0, 1]);
  expect(requests.filter(request => request.startsWith("GET "))).toEqual(["GET newest", "GET newest"]);
  // Nothing goes before that read, and the store is asked for the newest save's name before every deletion.
  expect(requests.indexOf("GET newest")).toBeLessThan(requests.findIndex(request => request.startsWith("DELETE")));
  let asksSinceDelete = 0;
  for (const request of requests) {
    if (request === "HEAD newest") asksSinceDelete++;
    if (request.startsWith("DELETE")) { expect(asksSinceDelete).toBeGreaterThan(0); asksSinceDelete = 0; }
  }
}, 120_000);

it("reads the newest save again once the store shows another object for it, and deletes nothing when that one is bad", async () => {
  const { old, newest } = await tenOld(), days = (...numbers: number[]) => asked({ newest }, () => cleanUp("on", numbers.map(daysLater)));
  expect((await days(0)).filter(request => request === "GET newest")).toHaveLength(1);
  await put(newest, await stored(newest)); // The same bytes, as another version.
  expect((await days(1)).filter(request => request === "GET newest")).toHaveLength(1);
  expect((await days(2)).filter(request => request === "GET newest")).toEqual([]);
  await damage(newest);
  expect((await days(3)).filter(request => request === "GET newest")).toHaveLength(1);
  expect(await Promise.all(old.slice(0, 5).map(isStored))).toEqual([false, false, false, true, true]);
}, 120_000);

it("reads the newest save again when its row names another object, although the bytes are the same", async () => {
  const { newest } = await tenOld(), days = (...numbers: number[]) => asked({ newest }, () => cleanUp("on", numbers.map(daysLater)));
  await days(0);
  const moved = { ...newest, objectKey: newest.objectKey.replace(/[^/]+$/, `${randomUUID()}.pcws`) };
  await put(moved, await stored(newest));
  await db.update(snapshots).set({ objectKey: moved.objectKey }).where(eq(snapshots.id, newest.id));
  expect((await days(1)).filter(request => request === "GET newest")).toHaveLength(1);
  expect((await days(2)).filter(request => request === "GET newest")).toEqual([]);
}, 120_000);

it("deletes nothing when the newest save's record can't be opened any more, although it was read before", async () => {
  const { old, newest } = await tenOld();
  await cleanUp("on", [daysLater(0)]);
  const other = await save(randomUUID(), 1, null);
  await db.update(snapshots).set({ key: (await row(other)).key }).where(eq(snapshots.id, newest.id));
  const requests = await asked({ newest }, () => cleanUp("on", [daysLater(1)]));
  expect(requests).not.toContain("GET newest");
  expect(await Promise.all(old.slice(0, 2).map(isStored))).toEqual([false, true]);
}, 120_000);

it("uses what a real run has read in a dry run, and writes nothing down itself", async () => {
  const { old, newest } = await tenOld(), fresh = await pair();
  await cleanUp("on", [daysLater(0)], [`${companyId}/${fresh.older.workspaceId}`]);
  const before = await ledger();
  let preview: Array<Record<string, unknown>> = [];
  const requests = await asked({ newest, fresh: fresh.newer }, async () => { preview = await cleanUp("dry-run", [daysLater(1)]); });
  expect(requests.filter(request => request.startsWith("GET "))).toEqual(["GET fresh"]);
  expect(listedIn(preview).map(entry => entry.snapshotId).sort()).toEqual([old[1]!.id, fresh.older.id].sort());
  expect(await ledger()).toEqual(before);
}, 120_000);

it.each([
  ["Amazon's store, without an endpoint", undefined, 30, "amazon"],
  ["Amazon's store by its name", "http://s3.eu-central-1.amazonaws.com", 30, "amazon"],
  ["any other store", "http://objects.example.test", 7, "s3 objects.example.test"],
  ["a store whose name only begins like Amazon's", "http://amazonaws.com.example.test", 7, "s3 amazonaws.com.example.test"],
] as const)("reads the newest save again to the millisecond when its time is over: %s", async (_, name, days, provider) => {
  const workspaceId = randomUUID(), read = LATER.getTime(), over = read + days * 1440 * MINUTE;
  const times = [read, over - 1, over].map(time => new Date(time)), old: Saved[] = [];
  for (const [n, deleteAfter] of times.entries()) old.push(await save(workspaceId, n + 1, old.at(-1) ?? null, { ...replaced, deleteAfter }));
  const newest = await save(workspaceId, 4, old.at(-1)!), saves = { newest, first: old[0]!, second: old[1]!, third: old[2]! };
  const requests = await asked(saves, () => cleanUp("on", times, [], undefined, { endpoint: name, port: Number(new URL(endpoint).port) }));
  expect(requests.filter((request, n) => /^(GET|DELETE) /.test(request) && request !== requests[n - 1]))
    .toEqual(["GET newest", "DELETE first", "DELETE second", "GET newest", "DELETE third"]);
  expect((await row(newest)).metadata?.fullRead).toMatchObject({ provider, bucket: "maintenance-test", key: newest.objectKey, at: times[2]!.toISOString() });
}, 60_000);

it("says nothing about the same object at another address, in another bucket or under another prefix, nor by a receipt without a place", async () => {
  const { newest } = await tenOld();
  // One and the same object, with the same version, can be reached at each of these places.
  const front = createServer((req, res) => req.pipe(request({ host: "127.0.0.1", port: new URL(endpoint).port, method: req.method, headers: req.headers,
    path: req.url!.replace(/^\/(other|maintenance-test\/live)\//, "/maintenance-test/") }, answer => { res.writeHead(answer.statusCode!, answer.headers); answer.pipe(res); })));
  await withMaintenanceProvider(front, async origin => {
    const readsAt = async (store: Parameters<typeof cleanUp>[4]) =>
      (await asked({ newest }, () => cleanUp("dry-run", [daysLater(1)], [], undefined, { endpoint: origin, ...store }))).filter(request => request === "GET newest").length;
    await cleanUp("on", [daysLater(0)], [], undefined, { endpoint: origin });
    expect(await readsAt({})).toBe(0);
    for (const place of [{ endpoint }, { bucket: "other" }, { prefix: "live" }]) expect([place, await readsAt(place)]).toEqual([place, 1]);
    expect(await readsAt({})).toBe(0);
    const { provider: _provider, bucket: _bucket, key: _key, ...before } = (await row(newest)).metadata!.fullRead as Record<string, unknown>;
    await db.update(snapshots).set({ metadata: { fullRead: before } }).where(eq(snapshots.id, newest.id));
    expect(await readsAt({})).toBe(1);
  });
}, 120_000);
