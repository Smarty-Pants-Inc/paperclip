// test-budget:allow-standalone-db: one cleanup pass visits every company's saves, so each case needs a ledger and a bucket of its own.
import { execFile, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import { afterAll, aroundEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { agents, companies, createDb, executionWorkspaceSnapshots as snapshots, heartbeatRuns, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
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
  during = {};
  const s3 = createMaintenanceS3Boundary({ workspaceSnapshots: true, versioned: true, beforeGet: async key => during.get?.(key),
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
async function save(workspaceId: string, generation: number, parent: Saved | null, change: Partial<Row> = {}) {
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

/** One cleanup process with the operator's settings, a full pass for each time. Gives back its log. */
async function cleanUp(mode: "on" | "dry-run", times: Date[] = [LATER], excludedWorkspaces: string[] = []) {
  const log = await new Promise<string>((resolve, reject) => {
    cleanup = execFile(process.execPath, ["--import", tsxLoader, workerPath, JSON.stringify({ endpoint, bucket: "maintenance-test", times })],
      { maxBuffer: 16 * 1024 * 1024, env: { ...process.env, NODE_ENV: "production", PAPERCLIP_HOME: root, DATABASE_URL: pg.connectionString,
        PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION: mode,
        ...(excludedWorkspaces.length ? { PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION_EXCLUDE_WORKSPACES: excludedWorkspaces.join(",") } : {}) } },
      (error, stdout, stderr) => error && !cleanup?.killed ? reject(new Error(`${error.message}\n${stderr}`)) : resolve(stdout));
  });
  return log.split("\n").filter(line => line.startsWith("{")).map(line => JSON.parse(line) as Record<string, unknown>);
}
const errorsNaming = (log: Array<Record<string, unknown>>, saved: Saved) =>
  log.filter(line => Number(line.level) >= 50 && line.snapshotId === saved.id && line.workspaceId === saved.workspaceId).map(line => line.code);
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

it("reads a newer save that fails three times, names it once, and looks again only at another object", async () => {
  const { older, newer } = await pair(), good = await stored(newer);
  await damage(newer);
  let reads = 0, looks = 0;
  during.get = async key => { if (key === newer.objectKey) reads++; };
  // Each pass looks at the older save, and once more after it has read the newer one: 2 + 1 + 2 + 2 + 1 + 1 before the last pass.
  during.head = async key => { if (key === older.objectKey && ++looks === 10) await put(newer, good); };
  const log = await cleanUp("on", [0, 5, 15, 30, 45, 60, 24 * 60].map(minutes => new Date(LATER.getTime() + minutes * MINUTE)));
  expect({ reads, looks }).toEqual({ reads: 4, looks: 11 });
  expect(errorsNaming(log, newer)).toEqual(["snapshot_replacement_unverified"]);
  expect(await isStored(older)).toBe(true);
  // The object that was put back opens, so the older save is replaced after all, with a fresh grace.
  expect((await row(older)).status).toBe("superseded");
}, 60_000);

it("lists in a dry run exactly what the real run then deletes", async () => {
  const good = await pair(), damaged = await pair(), missing = await pair(), gone = await pair(), early = await pair({ deleteAfter: new Date(LATER.getTime() + MINUTE) });
  await damage(damaged.newer);
  await storage.deleteObject(companyId, missing.newer.objectKey);
  await storage.deleteObject(companyId, gone.older.objectKey);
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
  const preview = (await cleanUp("dry-run", [LATER, LATER])).flatMap(line => line.wouldClaim ? [line.wouldClaim as Array<Record<string, unknown>>] : []);
  expect(await ledger()).toEqual(before);
  for (const saved of goes.filter(saved => saved !== unfinished)) expect(await isStored(saved)).toBe(true);
  // Two passes of one dry run give the same list.
  expect(preview).toHaveLength(2);
  const byId = (list: Array<Record<string, unknown>>) => list.toSorted((a, b) => String(a.snapshotId).localeCompare(String(b.snapshotId)));
  expect(byId(preview[1]!)).toEqual(byId(preview[0]!));

  await cleanUp("on");
  const after = [...(await ledger()).values()], deleted = after.filter(entry => entry.status === "deleted");
  expect(byId(preview[0]!)).toEqual(byId(deleted.map(entry => ({ companyId, workspaceId: entry.executionWorkspaceId, snapshotId: entry.id, byteSize: entry.byteSize }))));
  expect(deleted.map(entry => entry.id).sort()).toEqual(goes.map(saved => saved.id).sort());
  for (const saved of goes) expect(await isStored(saved)).toBe(false);
  for (const saved of [damaged.older, missing.older, early.older, last, running.older]) expect(await isStored(saved)).toBe(true);
  // Every save that counts as committed has its object, but for the two that this test took away.
  for (const entry of after.filter(entry => entry.status === "committed" && entry.id !== missing.newer.id)) {
    expect((await storage.headObject(companyId, entry.objectKey!)).exists).toBe(true);
  }
  expect((await row(gone.older)).status).toBe("superseded");
}, 120_000);

it("keeps the saves of an excluded workspace, and does not start with one that the ledger does not know", async () => {
  const kept = await pair(), other = await pair(), before = await ledger();
  const refused = await cleanUp("on", [LATER], [kept.older.workspaceId, randomUUID()]);
  expect(refused.map(line => line.code)).toContain("snapshot_retention_unknown_workspace");
  expect(await ledger()).toEqual(before);
  await cleanUp("on", [LATER], [kept.older.workspaceId]);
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
  expect(errorsNaming(log, older)).toEqual(lastError ? [lastError] : []);
}, 60_000);
